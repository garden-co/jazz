//! Jazz's E2EE system tables under the policies Jazz derives for them
//! (E2EE protocol §1.2–§1.4): the fragment every encrypted app's schema
//! gains, `derive_e2ee_policies`, the write guard that keeps system rows
//! immutable for every writer, and the deployment's check that only Jazz
//! defines system tables.
//!
//! ```text
//! projects ◄──(scopeId = table_id('projects'), identifier = id)── __e2ee_members
//!    │  read:   M(projects)          (a member row of the project)
//!    │  update: ownerId = session    (the owner manages members)
//!    ▼
//! __e2ee_spaces, __e2ee_space_successors, __e2ee_space_deliveries
//! ```
//!
//! Writes are staged at the authority as each account's session, so the
//! derived policies decide them.

use crate::common;
use crate::common::net::cells;

use crate::common::duplex_transport;

use std::collections::{BTreeMap, HashMap};

use duplex_transport::duplex;
use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, InsertOptions, ReadOpts, RestoreOptions, TxReceipt,
    UpdateOptions, WriteIdentity, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::deployment::artifact::DeclaredEncryption;
use jazz::tools::deployment::artifact::system_tables::{
    self, MEMBERS, SPACE_DELIVERIES, SPACE_SUCCESSORS, SPACES, derive_e2ee_policies,
    with_e2ee_fragment,
};
use jazz::tools::deployment::{
    DeploymentCatalogue, DeploymentError, DeploymentRequest, prepare_encrypted_deployment,
};
use jazz::tools::public_schema::{
    EncryptedColumn, EncryptionEntry, HistoryPolicy, OperationPolicy, PlainType,
};
use jazz::tools::{
    CmpOp, ColumnType, OpenTransactionId, PolicyExpr, PolicyValue, Schema, SchemaBuilder,
    SchemaHash, TableName, TablePolicies, TableSchemaBuilder,
};
use jazz::tx::DurabilityTier;

const DEVICE_REQUESTS: &str = system_tables::DEVICE_REQUESTS;
const DEVICE_KEYS: &str = system_tables::DEVICE_KEYS;

fn me() -> PolicyValue {
    PolicyValue::SessionRef(vec!["user".to_owned()])
}

fn owner_is_me() -> PolicyExpr {
    PolicyExpr::Cmp {
        column: "ownerId".to_owned(),
        op: CmpOp::Eq,
        value: me(),
    }
}

/// `M(projects)`: the session has a member row of this project.
fn member_of_this_project() -> PolicyExpr {
    let cmp = |column: &str, value: PolicyValue| PolicyExpr::Cmp {
        column: column.to_owned(),
        op: CmpOp::Eq,
        value,
    };
    PolicyExpr::Exists {
        table: MEMBERS.to_owned(),
        condition: Box::new(PolicyExpr::And(vec![
            cmp(
                "scopeId",
                PolicyValue::TableIdentity {
                    table: "projects".to_owned(),
                },
            ),
            cmp(
                "identifier",
                PolicyValue::SessionRef(vec!["__jazz_outer_row".to_owned(), "id".to_owned()]),
            ),
            cmp("accountId", me()),
        ])),
    }
}

/// The app's own tables: projects are spaces, tasks encrypt their title
/// in their project's space. Boards are spaces too, still read by their
/// owner alone, before any column is encrypted in them (E2EE_SCHEMA_CHANGES.md §4).
fn app() -> Schema {
    SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("boards")
                .column("ownerId", ColumnType::Uuid)
                .policies(
                    TablePolicies::new()
                        .with_select(owner_is_me())
                        .with_insert(common::session_eq("$createdBy.account", &["user"]))
                        .with_update(Some(owner_is_me()), owner_is_me()),
                ),
        )
        .table(
            TableSchemaBuilder::new("projects")
                .column("ownerId", ColumnType::Uuid)
                .policies(
                    TablePolicies::new()
                        .with_select(member_of_this_project())
                        .with_insert(common::session_eq("$createdBy.account", &["user"]))
                        .with_update(Some(owner_is_me()), owner_is_me())
                        .with_delete(owner_is_me()),
                ),
        )
        .table(
            TableSchemaBuilder::new("tasks")
                .fk_column("projectId", "projects")
                .column("title", ColumnType::Bytea)
                .policies(TablePolicies::new().with_select(PolicyExpr::Inherits {
                    operation: jazz::tools::Operation::Select,
                    via_column: "projectId".to_owned(),
                    max_depth: None,
                })),
        )
        .build()
}

fn entries() -> BTreeMap<String, EncryptionEntry> {
    BTreeMap::from([
        (
            "boards".to_owned(),
            EncryptionEntry {
                space: "id".to_owned(),
                scope: "boards".to_owned(),
                columns: BTreeMap::new(),
                equality: Vec::new(),
            },
        ),
        (
            "tasks".to_owned(),
            EncryptionEntry {
                space: "projectId".to_owned(),
                scope: "projects".to_owned(),
                columns: BTreeMap::from([(
                    "title".to_owned(),
                    EncryptedColumn {
                        plain: PlainType {
                            column_type: ColumnType::Text,
                            nullable: false,
                            default: None,
                        },
                        sealed_type: None,
                        merge: None,
                    },
                )]),
                equality: Vec::new(),
            },
        ),
    ])
}

/// The app's first version, before it turned encryption on: the same
/// tables without the system tables, and policies that need none.
fn first_version() -> JazzSchema {
    common::compile_schema(&first_version_public())
}

fn first_version_public() -> Schema {
    {
        SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("boards")
                    .column("ownerId", ColumnType::Uuid)
                    .policies(common::allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("projects")
                    .column("ownerId", ColumnType::Uuid)
                    .policies(common::allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("tasks")
                    .fk_column("projectId", "projects")
                    .column("title", ColumnType::Bytea)
                    .policies(common::allow_all_policies()),
            )
            .build()
    }
}

/// The server's or a client's config for the app whose encryption came
/// with a later version: it ships both versions and the lens between them.
fn late_config(
    node: NodeUuid,
    author: AuthorSubject,
    settings: &jazz::tools::public_schema::EncryptionSettings,
) -> DbConfig {
    let (first, second) = (first_version(), schema_with(settings));
    let lens = jazz::protocol::MigrationLens::new(first.version_id(), second.version_id(), vec![])
        .unwrap();
    DbConfig::new(second, DbIdentity { node, author }).with_migrations(vec![first], vec![lens])
}

fn late_settings() -> jazz::tools::public_schema::EncryptionSettings {
    jazz::tools::public_schema::EncryptionSettings {
        allow_account_reset: true,
        ..Default::default()
    }
}

/// The settings of an app on system policies version 2, the first that
/// lets members delete a superseded key delivery: what every compaction
/// test here runs on.
fn compacting() -> jazz::tools::public_schema::EncryptionSettings {
    jazz::tools::public_schema::EncryptionSettings {
        system_policies: system_tables::COMPACTION_SYSTEM_POLICIES,
        ..Default::default()
    }
}

/// [`late_settings`] on system policies version 2.
fn late_compacting() -> jazz::tools::public_schema::EncryptionSettings {
    jazz::tools::public_schema::EncryptionSettings {
        system_policies: system_tables::COMPACTION_SYSTEM_POLICIES,
        ..late_settings()
    }
}

/// The app's schema with the system tables and their derived policies.
fn schema() -> JazzSchema {
    schema_with(&Default::default())
}

/// [`schema`] under the app-wide encryption `settings`.
fn schema_with(settings: &jazz::tools::public_schema::EncryptionSettings) -> JazzSchema {
    common::compile_schema(&public_schema_with(settings))
}

fn public_schema_with(settings: &jazz::tools::public_schema::EncryptionSettings) -> Schema {
    let mut schema = with_e2ee_fragment(&app());
    for (table, policies) in derive_e2ee_policies(&schema, &entries(), settings).unwrap() {
        schema.get_mut(&table).unwrap().policies = policies;
    }
    schema
}

type Cells = BTreeMap<String, Value>;

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn bob() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xb0; 16])
}

fn carol() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xc0; 16])
}

fn account(who: AuthorSubject) -> Value {
    Value::Uuid(who.account_id().expect("a test account").0)
}

fn new_row() -> RowUuid {
    RowUuid(uuid::Uuid::new_v4())
}

fn bytes(text: &str) -> Value {
    Value::Bytes(text.as_bytes().to_vec())
}

struct World {
    server: Db,
    projects: Value,
    replicas: std::cell::RefCell<HashMap<AuthorSubject, std::rc::Rc<Db>>>,
    streams: std::cell::RefCell<Vec<jazz::db::SubscriptionStream>>,
    next_node: std::cell::Cell<u8>,
    /// Whether the encryption fragment came with a later migration, so the
    /// system tables are stored under `name~hash`.
    late_fragment: bool,
    /// The bundle the replicas' sessions are pinned to, when the fragment
    /// was deployed to a running server, whose owner schema then lacks it.
    bundle: Option<jazz::catalogue::BundleId>,
    /// Whether writes are made on the writer's own replica and uploaded,
    /// not staged at the authority.
    uploading: std::cell::Cell<bool>,
}

impl World {
    fn new() -> Self {
        Self::with_settings(&Default::default())
    }

    fn with_settings(settings: &jazz::tools::public_schema::EncryptionSettings) -> Self {
        let server = block_on(Db::open_history_complete(DbConfig::new(
            schema_with(settings),
            DbIdentity {
                node: NodeUuid::from_bytes([0xee; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        Self::around(server, false)
    }

    /// An app that turned encryption on after its first version: the server
    /// holds the version without the fragment and the lens into the one
    /// with it, so the system tables are stored under `name~hash`.
    fn late_fragment() -> Self {
        Self::late_fragment_with(&late_settings())
    }

    /// [`World::late_fragment`] under the app-wide encryption `settings`.
    fn late_fragment_with(settings: &jazz::tools::public_schema::EncryptionSettings) -> Self {
        let server = block_on(Db::open_history_complete(late_config(
            NodeUuid::from_bytes([0xee; 16]),
            AuthorSubject::SYSTEM,
            settings,
        )))
        .unwrap();
        let world = Self::around(server, true);
        let (stored, _) = world.server.stored_column_for_test(MEMBERS, "scopeId");
        assert!(
            stored.contains('~'),
            "the fragment's tables are stored under later names: {stored}"
        );
        world
    }

    /// The same app, but the server opened on the version without the
    /// fragment and had the one with it deployed while running, through the
    /// server's own pipeline: the catalogue change admits the version and
    /// publishes its permissions as a bundle the replicas' sessions are
    /// pinned to, and the server's first schema stays its owner. Every
    /// write is then an upload from a replica.
    fn late_fragment_deployed() -> Self {
        Self::late_fragment_deployed_with(&late_settings())
    }

    /// [`World::late_fragment_deployed`] under the app-wide encryption
    /// `settings`.
    fn late_fragment_deployed_with(
        settings: &jazz::tools::public_schema::EncryptionSettings,
    ) -> Self {
        use jazz::catalogue::CataloguePut;
        use jazz::tools::deployment::{DeploymentRequest, prepare_catalogue_change};
        use jazz::tools::public_schema::{SchemaHash, TablePolicies};
        let structural = |schema: &Schema| {
            let mut schema = schema.clone();
            for table in schema.values_mut() {
                table.policies = TablePolicies::default();
            }
            schema
        };
        let (first, second) = (first_version_public(), public_schema_with(settings));
        let (first_hash, second_hash) = (
            SchemaHash::compute(&structural(&first)),
            SchemaHash::compute(&structural(&second)),
        );
        let server = block_on(Db::open_history_complete(DbConfig::new(
            common::compile_schema(&structural(&first)),
            DbIdentity {
                node: NodeUuid::from_bytes([0xee; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        let rows = jazz::db::block_on(server.catalogue()).unwrap();
        let permissions: HashMap<_, _> = second
            .iter()
            .map(|(name, table)| (*name, table.policies.clone()))
            .collect();
        let declared = DeclaredEncryption {
            settings: settings.clone(),
            versions: BTreeMap::from([(second_hash.to_string(), entries())]),
        };
        let (prepared, _) = prepare_encrypted_deployment(
            &DeploymentCatalogue {
                schemas: rows.schemas.iter().map(|s| s.schema.clone()).collect(),
                migrations: Vec::new(),
                ..Default::default()
            },
            DeploymentRequest {
                target_schema_hash: second_hash,
                schemas: vec![
                    (first_hash, structural(&first)),
                    (second_hash, structural(&second)),
                ],
                migrations: vec![jazz::tools::Lens::new(
                    first_hash,
                    second_hash,
                    jazz::tools::LensTransform {
                        ops: structural(&second)
                            .iter()
                            .filter(|(name, _)| system_tables::is_system_table(name.as_str()))
                            .map(|(name, table)| jazz::tools::LensOp::AddTable {
                                table: name.to_string(),
                                schema: table.clone(),
                            })
                            .collect(),
                        draft_ops: Vec::new(),
                    },
                )],
                // The app's own permissions: Jazz derives the system
                // tables' and the bundle carries both.
                permissions: permissions
                    .iter()
                    .filter(|(name, _)| !system_tables::is_system_table(name.as_str()))
                    .map(|(name, policies)| (*name, policies.clone()))
                    .collect(),
                allow_dropping_history: false,
            },
            &declared,
        )
        .unwrap();
        let permissions: jazz::catalogue::Permissions = permissions.into_iter().collect();
        let change = prepare_catalogue_change(
            &prepared,
            &rows,
            CataloguePut {
                schemas: prepared.schemas().iter().map(|s| (s.clone(), 1)).collect(),
                bundles: vec![(second_hash, permissions.clone(), 1)],
                ..Default::default()
            },
        )
        .unwrap();
        block_on(server.apply_catalogue(change)).unwrap();
        let mut world = Self::around(server, true);
        world.bundle = Some(jazz::catalogue::bundle_id(&second_hash, &permissions).unwrap());
        world.uploading.set(true);
        world
    }

    /// Tick the authority and every replica until nothing more moves.
    fn pump(&self) {
        for _ in 0..20 {
            for replica in self.replicas.borrow().values() {
                block_on(replica.tick()).unwrap();
            }
            block_on(self.server.tick()).unwrap();
        }
    }

    /// Whether the authority holds a live row `row` of `table`.
    fn holds(&self, table: &str, row: RowUuid) -> bool {
        if self.bundle.is_some() {
            return block_on(self.server.holds_row_for_test(table, row)).unwrap();
        }
        let prepared = self.server.prepare_query(&Query::from(table)).unwrap();
        block_on(self.server.all(&prepared, ReadOpts::default()))
            .unwrap()
            .iter()
            .any(|found| found.row_uuid() == row)
    }

    fn around(server: Db, late_fragment: bool) -> Self {
        let projects = Value::Uuid(
            jazz::db::block_on(server.table_identity("projects"))
                .unwrap()
                .unwrap()
                .0,
        );
        Self {
            server,
            projects,
            replicas: Default::default(),
            streams: Default::default(),
            next_node: std::cell::Cell::new(1),
            late_fragment,
            bundle: None,
            uploading: Default::default(),
        }
    }

    /// Commit `writes` as one unit by `who`, either staged at the authority
    /// as `who`'s session or uploaded from their replica.
    fn commit(&self, who: AuthorSubject, writes: &[(&str, RowUuid, Cells)]) -> Result<(), String> {
        if !self.uploading.get() {
            return commit_on(
                &self.server,
                WriteIdentity::session(who, Default::default()),
                writes,
            )
            .map(drop);
        }
        let replica = self.replica(who);
        let receipt = commit_on(&replica, WriteIdentity::Database, writes)
            .expect("the replica commits the rows before upload");
        let settled = self.settle(&replica, receipt.0);
        for (table, row, _) in writes {
            assert_eq!(
                self.holds(table, *row),
                settled.is_ok(),
                "authority row {table}/{row:?} must agree with the upload verdict {settled:?}"
            );
        }
        settled
    }

    /// Tick while the replica waits for the authority's verdict.
    fn settle(&self, replica: &Db, tx: u64) -> Result<(), String> {
        let mut wait = std::pin::pin!(replica.wait_for_transaction(tx, DurabilityTier::Global));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..100 {
            if let std::task::Poll::Ready(result) = wait.as_mut().poll(&mut context) {
                return result.map(drop).map_err(|error| {
                    assert!(
                        error.is_authorization_denied(),
                        "unexpected upload error: {error}"
                    );
                    error.message
                });
            }
            block_on(replica.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
        }
        panic!("the authority did not settle transaction {tx}");
    }

    fn address(&self, project: RowUuid) -> Cells {
        BTreeMap::from([
            ("scopeId".to_owned(), self.projects.clone()),
            ("identifier".to_owned(), Value::Uuid(project.0)),
        ])
    }

    fn member(&self, project: RowUuid, who: AuthorSubject) -> Cells {
        let mut cells = self.address(project);
        cells.insert("accountId".to_owned(), account(who));
        cells
    }

    fn root(&self, project: RowUuid, creator: AuthorSubject) -> Cells {
        let mut cells = self.address(project);
        cells.extend([
            ("creatorAccountId".to_owned(), account(creator)),
            ("deviceId".to_owned(), Value::Uuid(uuid::Uuid::new_v4())),
            (
                "accountEpochId".to_owned(),
                Value::Uuid(uuid::Uuid::new_v4()),
            ),
            ("epochId".to_owned(), Value::Uuid(uuid::Uuid::new_v4())),
            ("mechanism".to_owned(), Value::String("m".to_owned())),
            ("version".to_owned(), Value::I64(1)),
            ("verification".to_owned(), bytes("v")),
            ("accountEnvelope".to_owned(), bytes("e")),
            ("signature".to_owned(), bytes("s")),
        ]);
        cells
    }

    fn successor(&self, project: RowUuid, author: AuthorSubject) -> Cells {
        let mut cells = self.address(project);
        cells.extend([
            ("predecessor".to_owned(), Value::Uuid(uuid::Uuid::new_v4())),
            (
                "historyEpochId".to_owned(),
                Value::Uuid(uuid::Uuid::new_v4()),
            ),
            ("epochId".to_owned(), Value::Uuid(uuid::Uuid::new_v4())),
            ("authorAccountId".to_owned(), account(author)),
            (
                "authorDeviceId".to_owned(),
                Value::Uuid(uuid::Uuid::new_v4()),
            ),
            (
                "authorEpochId".to_owned(),
                Value::Uuid(uuid::Uuid::new_v4()),
            ),
            ("verification".to_owned(), bytes("v")),
            ("history".to_owned(), bytes("h")),
            ("accountEnvelope".to_owned(), bytes("e")),
            ("signature".to_owned(), bytes("s")),
        ]);
        cells
    }

    fn delivery(&self, project: RowUuid, from: AuthorSubject, to: AuthorSubject) -> Cells {
        let mut cells = self.address(project);
        cells.extend([
            ("keyEpochId".to_owned(), Value::Uuid(uuid::Uuid::new_v4())),
            ("senderAccountId".to_owned(), account(from)),
            ("recipientAccountId".to_owned(), account(to)),
            (
                "recipientAccountEpochId".to_owned(),
                Value::Uuid(uuid::Uuid::new_v4()),
            ),
            ("envelope".to_owned(), bytes("e")),
        ]);
        cells
    }

    /// `who`'s replica, connected to the authority as `who`, subscribed to
    /// the space tables.
    fn replica(&self, who: AuthorSubject) -> std::rc::Rc<Db> {
        if let Some(db) = self.replicas.borrow().get(&who) {
            return db.clone();
        }
        let node = self.next_node.get() + 1;
        self.next_node.set(node);
        let db = std::rc::Rc::new(
            block_on(Db::open(if self.late_fragment {
                late_config(NodeUuid::from_bytes([node; 16]), who, &late_settings())
            } else {
                DbConfig::new(
                    schema(),
                    DbIdentity {
                        node: NodeUuid::from_bytes([node; 16]),
                        author: who,
                    },
                )
            }))
            .unwrap(),
        );
        let (client_side, server_side) = duplex();
        block_on(db.connect_upstream(client_side));
        match self.bundle {
            Some(bundle) => {
                jazz::db::block_on(self.server.accept_pinned_subscriber(
                    server_side,
                    who,
                    None,
                    Some(bundle),
                ))
                .unwrap();
            }
            None => {
                jazz::db::block_on(self.server.accept_subscriber(server_side, who)).unwrap();
            }
        }
        for table in [MEMBERS, SPACES, "projects"] {
            let prepared = db.prepare_query(&Query::from(table)).unwrap();
            let stream = block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap();
            self.streams.borrow_mut().push(stream);
        }
        self.replicas.borrow_mut().insert(who, db.clone());
        db
    }

    /// The rows of `table` that reach `who`'s replica.
    fn visible(&self, who: AuthorSubject, table: &str) -> Vec<RowUuid> {
        let replica = self.replica(who);
        for _ in 0..10 {
            block_on(replica.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
        }
        let prepared = replica.prepare_query(&Query::from(table)).unwrap();
        block_on(replica.all(&prepared, ReadOpts::default()))
            .unwrap()
            .iter()
            .map(|row| row.row_uuid())
            .collect()
    }

    fn system_insert(&self, table: &str, row: RowUuid, cells: Cells) {
        block_on(self.server.insert(
            table,
            cells,
            InsertOptions {
                row_id: Some(row),
                ..Default::default()
            },
        ))
        .unwrap();
    }
}

/// Commit `writes` as one unit on `db`, written as `identity`.
fn commit_on(
    db: &Db,
    identity: WriteIdentity,
    writes: &[(&str, RowUuid, Cells)],
) -> Result<TxReceipt, String> {
    let id = OpenTransactionId::new();
    block_on(db.begin_mergeable(id)).unwrap();
    let tx = db.tx_ref(id);
    for (table, row, cells) in writes {
        let staged = block_on(tx.insert(
            table,
            cells.clone(),
            InsertOptions {
                row_id: Some(*row),
                identity: identity.clone(),
                ..Default::default()
            },
        ));
        if let Err(error) = staged {
            let _ = db.abandon_transaction_handle(id);
            return Err(error.message);
        }
    }
    block_on(db.commit_mergeable_handle(id)).map_err(|error| error.message)
}

fn project(owner: AuthorSubject) -> Cells {
    BTreeMap::from([("ownerId".to_owned(), account(owner))])
}

/// Bob can look up his deliveries for one epoch in one room.
/// Alice can look up every recipient of a single epoch. EXPLAIN checks
/// that SQLite uses every filter as an index key for both reads.
#[test]
fn delivery_lookups_seek_by_room_recipient_and_epoch() {
    let world = World::new();
    let room = Query::from(SPACE_DELIVERIES)
        .filter(eq(col("scopeId"), lit(world.projects.clone())))
        .filter(eq(col("identifier"), lit(Value::Uuid(new_row().0))));
    let own = room
        .clone()
        .filter(eq(col("recipientAccountId"), lit(account(bob()))));
    let epoch = eq(col("keyEpochId"), lit(Value::Uuid(new_row().0)));
    let by_recipient = "scopeId,identifier,recipientAccountId,keyEpochId";
    for (query, reader, index, seek) in [
        (
            own.filter(epoch.clone()),
            bob(),
            by_recipient,
            "scopeId=? AND identifier=? AND recipientAccountId=? AND keyEpochId=?",
        ),
        (
            room.filter(epoch),
            alice(),
            "scopeId,identifier,keyEpochId",
            "scopeId=? AND identifier=? AND keyEpochId=?",
        ),
    ] {
        let (_, plan) = jazz::db::block_on(
            world
                .server
                .explain_query_plan(&world.server.prepare_query(&query).unwrap(), Some(reader)),
        )
        .unwrap();
        let expected = format!("SEARCH t USING INDEX {SPACE_DELIVERIES}__ix({index}) ({seek})");
        assert!(common::unhashed(&plan).contains(&expected), "{plan}");
    }
}

/// A project's owner opens its space in one transaction (the project, her
/// own member row and the space root), then manages members; only members
/// read and deliver keys, and only the owner rotates.
///
/// ```text
/// alice ──{project, member(alice), root}──► authority ✓ (creator clause)
/// bob   ──member(bob)──────────────────────► ✗ (neither creator nor updater)
/// alice ──member(bob)──────────────────────► ✓ (updater)
/// bob   ──delivery to carol────────────────► ✗ (carol is no member)
/// bob   ──successor────────────────────────► ✗ (bob may not update the project)
/// ```
#[test]
fn derived_policies_admit_the_creator_and_updaters_and_refuse_everyone_else() {
    let world = World::new();
    let p = new_row();
    world
        .commit(
            alice(),
            &[
                ("projects", p, project(alice())),
                (MEMBERS, new_row(), world.member(p, alice())),
                (SPACES, new_row(), world.root(p, alice())),
            ],
        )
        .expect("the creator opens the space with its first member and root");

    world
        .commit(bob(), &[(MEMBERS, new_row(), world.member(p, bob()))])
        .expect_err("a non-member who may not update the project can't add itself");
    // Carol creates a project alice owns: the creator clause admits
    // carol's own member row in that transaction, and never again.
    let q = new_row();
    world
        .commit(
            carol(),
            &[
                ("projects", q, project(alice())),
                (MEMBERS, new_row(), world.member(q, carol())),
            ],
        )
        .expect("the creator adds itself while creating the project");
    world
        .commit(carol(), &[(MEMBERS, new_row(), world.member(q, carol()))])
        .expect_err("the creator clause holds only in the transaction creating the project");
    world
        .commit(alice(), &[(MEMBERS, new_row(), world.member(p, bob()))])
        .expect("the owner adds bob");

    assert_eq!(
        world.visible(bob(), SPACES).len(),
        1,
        "a member reads the root"
    );
    assert!(
        world.visible(carol(), SPACES).is_empty(),
        "a non-member reads no root"
    );
    assert_eq!(
        world.visible(carol(), MEMBERS).len(),
        1,
        "carol sees only her own member row, of the project she created"
    );

    world
        .commit(
            bob(),
            &[(
                SPACE_DELIVERIES,
                new_row(),
                world.delivery(p, bob(), carol()),
            )],
        )
        .expect_err("a delivery goes to members only");
    world
        .commit(
            bob(),
            &[(
                SPACE_DELIVERIES,
                new_row(),
                world.delivery(p, bob(), alice()),
            )],
        )
        .expect("a member delivers to a member");
    world
        .commit(
            bob(),
            &[(
                SPACE_DELIVERIES,
                new_row(),
                world.delivery(p, alice(), alice()),
            )],
        )
        .expect_err("the sender column is the session's account");
    world
        .commit(
            bob(),
            &[(SPACE_SUCCESSORS, new_row(), world.successor(p, bob()))],
        )
        .expect_err("a member who may not update the project can't rotate");
    world
        .commit(
            alice(),
            &[(SPACE_SUCCESSORS, new_row(), world.successor(p, alice()))],
        )
        .expect("the owner rotates");
}

/// No writer updates or restores a system row or deletes one other than a member row:
/// not a session, and not the system, which policies don't bind.
#[test]
fn system_rows_are_immutable_for_every_writer() {
    let world = World::new();
    let p = new_row();
    world.system_insert("projects", p, project(alice()));
    let member = new_row();
    world.system_insert(MEMBERS, member, world.member(p, alice()));
    let root = new_row();
    world.system_insert(SPACES, root, world.root(p, alice()));

    let update = block_on(world.server.update(
        MEMBERS,
        member,
        BTreeMap::from([("accountId".to_owned(), account(bob()))]),
        UpdateOptions::default(),
    ))
    .expect_err("the system can't update a member row");
    assert!(update.message.contains("never updated"), "{update:?}");
    let delete = block_on(world.server.delete(SPACES, root, DeleteOptions::default()))
        .expect_err("the system can't delete a space root");
    assert!(delete.message.contains("never deleted"), "{delete:?}");
    let session_update = block_on(world.server.update(
        SPACES,
        root,
        BTreeMap::from([("version".to_owned(), Value::I64(2))]),
        UpdateOptions {
            identity: WriteIdentity::session(alice(), Default::default()),
            ..Default::default()
        },
    ))
    .expect_err("nor can a session");
    assert!(session_update.message.contains("never updated"));

    block_on(
        world
            .server
            .delete(MEMBERS, member, DeleteOptions::default()),
    )
    .expect("member rows are deleted under their policies, and the system bypasses them");

    // Nor is a deleted member row written back, with other content or as it was.
    for content in [
        Some(BTreeMap::from([("accountId".to_owned(), account(bob()))])),
        None,
    ] {
        let restore = block_on(world.server.restore(
            MEMBERS,
            member,
            content,
            RestoreOptions::default(),
        ))
        .expect_err("a deleted system row stays deleted");
        assert!(restore.message.contains("never restored"), "{restore:?}");
    }
}

/// A public device approval is admitted only with the private approval
/// that shares its row id, inserted in the same transaction (R8).
///
/// ```text
/// alice ──{private approval X, public approval X}──► ✓
/// alice ──{public approval Y} (no private Y)───────► ✗
/// alice ──{private approval Z}, later {public Z}───► ✗ (not this transaction)
/// ```
#[test]
fn a_public_approval_pairs_with_its_private_approval_by_row_id() {
    let world = World::new();
    let device = world.device(alice());
    let challenge_id = new_row();
    world
        .commit(
            alice(),
            &[(
                system_tables::DEVICE_CHALLENGES,
                challenge_id,
                challenge(device),
            )],
        )
        .expect("a challenge");
    let private = || approval(challenge_id, device);
    let public = || public_approval(alice(), device, device, None);
    let private_table = system_tables::DEVICE_APPROVALS;
    let public_table = system_tables::PUBLIC_DEVICE_APPROVALS;
    let x = new_row();
    world
        .commit(
            alice(),
            &[(private_table, x, private()), (public_table, x, public())],
        )
        .expect("the halves of one approval, together");
    world
        .commit(alice(), &[(public_table, new_row(), public())])
        .expect_err("a public approval without its private one");
    world
        .commit(
            alice(),
            &[
                (private_table, new_row(), private()),
                (public_table, new_row(), public()),
            ],
        )
        .expect_err("a public approval beside a private one of another id");
    let z = new_row();
    world
        .commit(alice(), &[(private_table, z, private())])
        .expect("a private approval alone");
    world
        .commit(alice(), &[(public_table, z, public())])
        .expect_err("its public half in a later transaction");
}

/// The account registry as a test sets it: which accounts a device-account
/// identity founded.
struct Founders(Vec<jazz::account_registry::AccountId>);

impl jazz::db::AccountRegistryView for Founders {
    fn founded_by_device_account<'a>(
        &'a self,
        _store: &'a jazz::storage::Storage,
        account: jazz::account_registry::AccountId,
    ) -> futures::future::LocalBoxFuture<'a, Result<Option<bool>, String>> {
        Box::pin(async move { Ok(Some(self.0.contains(&account))) })
    }
}

/// A device-account session: its account is the one its key founded.
fn lena() -> AuthorSubject {
    let subject = uuid::Uuid::from_bytes([0x1f; 16]).to_string();
    AuthorSubject::reserved(jazz::identity::DEVICE_ACCOUNT_ISSUER, &subject)
        .unwrap()
        .with_account(jazz::account_registry::device_account_id(
            uuid::Uuid::from_bytes([0xaa; 16]),
            &subject,
        ))
}

impl World {
    /// `who`'s device request, as the device id.
    fn device(&self, who: AuthorSubject) -> RowUuid {
        let device = new_row();
        self.commit(
            who,
            &[(
                DEVICE_REQUESTS,
                device,
                BTreeMap::from([
                    ("publicKey".to_owned(), bytes("pk")),
                    ("mechanism".to_owned(), Value::String("m".to_owned())),
                    ("version".to_owned(), Value::I64(1)),
                    ("signingPublicKey".to_owned(), bytes("spk")),
                    ("signingMechanism".to_owned(), Value::String("s".to_owned())),
                    ("signingVersion".to_owned(), Value::I64(1)),
                    ("nonceCommitment".to_owned(), bytes("n")),
                ]),
            )],
        )
        .expect("a device request");
        device
    }

    /// Insert `who`'s account identity of `generation` with its root of
    /// `kind`, in one transaction.
    fn identity(
        &self,
        who: AuthorSubject,
        device: RowUuid,
        generation: i64,
        kind: &str,
    ) -> Result<(), String> {
        let epoch = Value::Uuid(uuid::Uuid::new_v4());
        let id = if generation == 0 {
            RowUuid(who.account_id().unwrap().0)
        } else {
            new_row()
        };
        self.commit(
            who,
            &[
                (
                    system_tables::ACCOUNT_IDENTITIES,
                    id,
                    BTreeMap::from([
                        ("ledgerVersion".to_owned(), Value::I64(1)),
                        ("generation".to_owned(), Value::I64(generation)),
                        ("deviceId".to_owned(), Value::Uuid(device.0)),
                        ("epochId".to_owned(), epoch.clone()),
                        ("envelope".to_owned(), bytes("e")),
                        ("verification".to_owned(), bytes("v")),
                    ]),
                ),
                (
                    system_tables::ACCOUNT_ROOTS,
                    new_row(),
                    BTreeMap::from([
                        ("ledgerVersion".to_owned(), Value::I64(1)),
                        ("generation".to_owned(), Value::I64(generation)),
                        ("accountId".to_owned(), account(who)),
                        ("deviceId".to_owned(), Value::Uuid(device.0)),
                        ("epochId".to_owned(), epoch),
                        ("kind".to_owned(), Value::String(kind.to_owned())),
                    ]),
                ),
            ],
        )
    }
}

/// An account bootstraps at generation 0 with a root naming how it was
/// founded, and resets to the next generation only when the app allows
/// resets, the session isn't a device-account session and the account
/// wasn't founded by a device-account identity (R5, R6).
///
/// ```text
/// alice (external) ── gen 0 + root "app" ──► ✓     root "device-account" ✗
/// alice ── gen 1 ──► ✓ with allowAccountReset, ✗ without; gen 3 ✗ (no gen 2)
/// lena (device account) ── gen 0 + root "device-account" ✓; gen 1 ✗
/// bob (external, account founded by a device account) ── gen 1 ✗; root "app" ✗
/// ```
#[test]
fn account_identities_follow_the_founder_and_the_reset_setting() {
    let resets = jazz::tools::public_schema::EncryptionSettings {
        allow_account_reset: true,
        ..Default::default()
    };
    let world = World::with_settings(&resets);
    world
        .server
        .set_account_registry(std::rc::Rc::new(Founders(vec![
            bob().account_id().unwrap(),
            lena().account_id().unwrap(),
        ])));
    let device = world.device(alice());
    world
        .identity(alice(), device, 0, "device-account")
        .expect_err("a root's kind names how its account was founded");
    world
        .identity(alice(), device, 0, "app")
        .expect("an account bootstraps at generation 0");
    world
        .identity(alice(), device, 0, "app")
        .expect_err("an account has one first identity");
    world
        .identity(alice(), device, 2, "app")
        .expect_err("a reset follows the generation before it");
    world
        .identity(alice(), device, 1, "app")
        .expect("an account founded by its app resets");
    world
        .identity(alice(), device, 2, "app")
        .expect("and resets again");

    let device = world.device(lena());
    world
        .identity(lena(), device, 0, "device-account")
        .expect("a device account bootstraps with a device-account root");
    world
        .identity(lena(), device, 1, "device-account")
        .expect_err("a device-account session never resets");

    let device = world.device(bob());
    world
        .identity(bob(), device, 0, "app")
        .expect_err("bob's account was founded by a device-account identity");
    world
        .identity(bob(), device, 0, "device-account")
        .expect("so its root says so");
    world
        .identity(bob(), device, 1, "device-account")
        .expect_err("an account founded by a device-account identity never resets");

    let closed = World::new();
    let device = closed.device(alice());
    closed.identity(alice(), device, 0, "app").unwrap();
    closed
        .identity(alice(), device, 1, "app")
        .expect_err("no reset unless the app allows resets");
}

/// A device's public keys are the account's own request's keys (R4).
#[test]
fn device_keys_must_repeat_the_accounts_own_request() {
    let world = World::new();
    let request = new_row();
    let keys = BTreeMap::from([
        ("publicKey".to_owned(), bytes("pk")),
        ("mechanism".to_owned(), Value::String("m".to_owned())),
        ("version".to_owned(), Value::I64(1)),
        ("signingPublicKey".to_owned(), bytes("spk")),
        ("signingMechanism".to_owned(), Value::String("s".to_owned())),
        ("signingVersion".to_owned(), Value::I64(1)),
    ]);
    let mut request_cells = keys.clone();
    request_cells.insert("nonceCommitment".to_owned(), bytes("n"));
    world
        .commit(alice(), &[(DEVICE_REQUESTS, request, request_cells)])
        .expect("an account requests a device");
    let projection = |cells: &Cells| {
        let mut cells = cells.clone();
        cells.insert("deviceId".to_owned(), Value::Uuid(request.0));
        cells
    };
    world
        .commit(bob(), &[(DEVICE_KEYS, new_row(), projection(&keys))])
        .expect_err("another account can't publish keys for alice's device");
    let mut other = keys.clone();
    other.insert("publicKey".to_owned(), bytes("other"));
    world
        .commit(alice(), &[(DEVICE_KEYS, new_row(), projection(&other))])
        .expect_err("the projection must repeat the request's keys");
    world
        .commit(alice(), &[(DEVICE_KEYS, new_row(), projection(&keys))])
        .expect("the account publishes its device's keys");
}

/// The app's own permissions.
fn app_permissions() -> HashMap<TableName, TablePolicies> {
    app()
        .iter()
        .map(|(table, schema)| (*table, schema.policies.clone()))
        .collect()
}

/// Deploy `schema` as the target, declaring [`entries`] for it when it
/// holds Jazz's system tables (unless `declare` says otherwise).
fn deploy_declaring(
    schema: &Schema,
    permissions: HashMap<TableName, TablePolicies>,
    declare: bool,
) -> Result<Vec<String>, DeploymentError> {
    let hash = SchemaHash::compute(schema);
    let encryption = DeclaredEncryption {
        versions: if declare {
            BTreeMap::from([(hash.to_string(), entries())])
        } else {
            BTreeMap::new()
        },
        ..Default::default()
    };
    prepare_encrypted_deployment(
        &DeploymentCatalogue::default(),
        DeploymentRequest {
            target_schema_hash: hash,
            schemas: vec![(hash, schema.clone())],
            migrations: Vec::new(),
            permissions,
            allow_dropping_history: false,
        },
        &encryption,
    )
    .map(|(_, warnings)| warnings)
}

fn deploy(
    schema: &Schema,
    permissions: HashMap<TableName, TablePolicies>,
) -> Result<Vec<String>, DeploymentError> {
    deploy_declaring(
        schema,
        permissions,
        schema.contains_key(&TableName::from(MEMBERS)),
    )
}

/// A raw deploy's policies are held to the rule the permissions file is: no
/// rule of an app table, `readHistory` included, reaches a system table
/// other than the members table.
#[test]
fn a_deployed_policy_may_not_reach_a_system_table() {
    let mut fragment = with_e2ee_fragment(&app());
    for table in fragment.values_mut() {
        table.policies = TablePolicies::default();
    }
    let exists = |table: &str| PolicyExpr::Exists {
        table: table.to_owned(),
        condition: Box::new(PolicyExpr::True),
    };
    let with_history = |rule: PolicyExpr| {
        let mut permissions = app_permissions();
        permissions
            .get_mut(&TableName::from("projects"))
            .unwrap()
            .history = HistoryPolicy::Rule(rule);
        permissions
    };
    let mut read = app_permissions();
    let select = &mut read.get_mut(&TableName::from("projects")).unwrap().select;
    select.using = Some(PolicyExpr::And(vec![
        select.using.clone().unwrap(),
        exists(SPACES),
    ]));
    for (clause, permissions) in [
        ("read", read),
        ("readHistory", with_history(exists(SPACES))),
        (
            "readHistory, past",
            with_history(PolicyExpr::AtVersion(Box::new(exists(SPACES)))),
        ),
    ] {
        let error = deploy(&fragment, permissions)
            .expect_err(clause)
            .to_string();
        assert!(
            error.contains(&format!("a policy of projects reaches {SPACES}")),
            "{clause}: {error}"
        );
    }
    deploy(&fragment, with_history(exists(MEMBERS))).expect("a history rule may test membership");
}

/// A deployment accepts Jazz's system tables in versions that declare
/// encryption or inherit the fragment from a predecessor. Jazz defines
/// the tables and derives their policies.
#[test]
fn deployment_accepts_only_jazzs_own_system_tables() {
    let structural = |mut schema: Schema| {
        for table in schema.values_mut() {
            table.policies = TablePolicies::default();
        }
        schema
    };
    let fragment = structural(with_e2ee_fragment(&app()));
    let warnings = deploy(&fragment, app_permissions()).expect("the encrypted app deploys");
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].contains("space table boards"),
        "only the boards still read without members: {warnings:?}"
    );
    deploy_declaring(&fragment, app_permissions(), false)
        .expect_err("system tables in a version that declares no encryption");
    deploy_declaring(&structural(app()), app_permissions(), true)
        .expect_err("declarations for a version without the system tables");

    let mut wrong_rule = app_permissions();
    wrong_rule
        .get_mut(&TableName::from("projects"))
        .unwrap()
        .select = OperationPolicy::using(owner_is_me());
    let error = deploy(&fragment, wrong_rule).expect_err("a space table read without members");
    assert!(
        error
            .to_string()
            .contains("space table projects: its read rule must come from the members table"),
        "{error}"
    );

    let mut tampered = fragment.clone();
    tampered
        .get_mut(&TableName::from(MEMBERS))
        .unwrap()
        .indexed_columns = None;
    let error = deploy(&tampered, app_permissions()).expect_err("a changed system table");
    assert!(error.to_string().contains("not the definition"), "{error}");

    let mut partial = fragment.clone();
    partial.remove(&TableName::from(SPACES));
    deploy(&partial, app_permissions()).expect_err("a missing system table");

    let foreign = structural(
        SchemaBuilder::new()
            .table(TableSchemaBuilder::new("__e2ee_notes").column("body", ColumnType::Text))
            .build(),
    );
    let error = deploy(&foreign, HashMap::new()).expect_err("an app table with the prefix");
    assert!(error.to_string().contains("reserved prefix"), "{error}");

    let mut referencing = fragment.clone();
    referencing.insert(
        TableName::from("invites"),
        TableSchemaBuilder::new("invites")
            .fk_column("member", MEMBERS)
            .build(),
    );
    deploy(&referencing, app_permissions()).expect_err("an app reference to a system table");

    let mut own = app_permissions();
    own.insert(TableName::from(MEMBERS), common::allow_all_policies());
    let error = deploy(&fragment, own).expect_err("app permissions for a system table");
    assert!(
        matches!(error, DeploymentError::InvalidPermissions { .. }),
        "{error}"
    );
}

/// Core finds a system table by the name the admitted versions give it and
/// reads its columns by name, so a migration that renames one, or changes
/// its columns, is refused at deploy: it would give an older version's
/// uploads another name or layout than the newest version's.
///
/// ```text
/// v1: __e2ee_members  ──RenameTable──►  v2: members_old    ✗
/// v1: old_members     ──RenameTable──►  v2: __e2ee_members ✗
/// scopeId ⇄ identifier swapped through a temporary name    ✗
/// a column added to __e2ee_members                         ✗
/// ```
#[test]
fn a_migration_may_not_change_a_system_table() {
    use jazz::tools::{Lens, LensOp, LensTransform};
    let structural = |mut schema: Schema| {
        for table in schema.values_mut() {
            table.policies = TablePolicies::default();
        }
        schema
    };
    let fragment = structural(with_e2ee_fragment(&app()));
    let plain = |table: &str| {
        let mut schema = structural(app());
        schema.insert(
            TableName::from(table),
            TableSchemaBuilder::new(table)
                .column("body", ColumnType::Text)
                .build(),
        );
        schema
    };
    let try_ops = |from_schema: Schema, to_schema: Schema, ops: Vec<LensOp>| {
        let (from, to) = (
            SchemaHash::compute(&from_schema),
            SchemaHash::compute(&to_schema),
        );
        let declares = |schema: &Schema| schema.contains_key(&TableName::from(MEMBERS));
        let versions = [(from, &from_schema), (to, &to_schema)]
            .into_iter()
            .filter(|(_, schema)| declares(schema))
            .map(|(hash, _)| (hash.to_string(), entries()))
            .collect();
        prepare_encrypted_deployment(
            &DeploymentCatalogue::default(),
            DeploymentRequest {
                target_schema_hash: to,
                schemas: vec![(from, from_schema), (to, to_schema)],
                migrations: vec![Lens::new(
                    from,
                    to,
                    LensTransform {
                        ops,
                        draft_ops: Vec::new(),
                    },
                )],
                permissions: app_permissions(),
                allow_dropping_history: false,
            },
            &DeclaredEncryption {
                versions,
                ..Default::default()
            },
        )
    };
    let rename_table = |old: &str, new: &str| LensOp::RenameTable {
        old_name: old.to_owned(),
        new_name: new.to_owned(),
    };
    let rename_column = |table: &str, old: &str, new: &str| LensOp::RenameColumn {
        table: table.to_owned(),
        old_name: old.to_owned(),
        new_name: new.to_owned(),
    };
    // Both versions hold the fragment exactly, so only the lens differs.
    let mut next = fragment.clone();
    next.insert(
        TableName::from("notes"),
        TableSchemaBuilder::new("notes")
            .column("body", ColumnType::Text)
            .build(),
    );
    // The lens introduces `notes`, so that apart from its column operations
    // it is a valid migration between the two versions.
    let add_notes = LensOp::AddTable {
        table: "notes".to_owned(),
        schema: next[&TableName::from("notes")].clone(),
    };
    let cases = [
        (
            fragment.clone(),
            plain("members_old"),
            vec![rename_table(MEMBERS, "members_old")],
        ),
        (
            plain("old_members"),
            fragment.clone(),
            vec![rename_table("old_members", MEMBERS)],
        ),
        (
            // `scopeId` and `identifier` swapped through a temporary name.
            fragment.clone(),
            next.clone(),
            vec![
                add_notes.clone(),
                rename_column(MEMBERS, "scopeId", "swap"),
                rename_column(MEMBERS, "identifier", "scopeId"),
                rename_column(MEMBERS, "swap", "identifier"),
            ],
        ),
        (
            fragment.clone(),
            next.clone(),
            vec![
                add_notes,
                LensOp::AddColumn {
                    table: MEMBERS.to_owned(),
                    column: "extra".to_owned(),
                    column_type: ColumnType::Text,
                    default: jazz::tools::Value::Text("x".to_owned()),
                },
            ],
        ),
    ];
    for (from, to, ops) in cases {
        let error = try_ops(from, to, ops).expect_err("a lens that changes a system table");
        assert!(
            matches!(error, DeploymentError::InvalidMigration { .. })
                && error.to_string().contains("may not change"),
            "{error}"
        );
    }
    // A lens on an app table is not this rule's business.
    let outcome = try_ops(
        fragment.clone(),
        next,
        vec![rename_column("boards", "ownerId", "owner")],
    );
    assert!(
        !outcome
            .err()
            .is_some_and(|error| error.to_string().contains("may not change")),
        "the rule names system tables only"
    );
}

// ---------------------------------------------------------------------------
// Each derived rule, one by one (protocol R3–R15)
// ---------------------------------------------------------------------------

fn fresh() -> Value {
    Value::Uuid(uuid::Uuid::new_v4())
}

fn id_of(row: RowUuid) -> Value {
    Value::Uuid(row.0)
}

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

/// A session with no account, signed in anonymously.
fn anonymous() -> AuthorSubject {
    AuthorSubject::reserved(AuthorSubject::ANONYMOUS_ISSUER, "visitor").unwrap()
}

fn challenge(device: RowUuid) -> Cells {
    cells(&[
        ("deviceId", id_of(device)),
        ("epochId", fresh()),
        ("envelope", bytes("e")),
        ("nonce", bytes("n")),
        ("signerId", id_of(device)),
        ("signature", bytes("s")),
    ])
}

fn proof(challenge: RowUuid) -> Cells {
    cells(&[
        ("challengeId", id_of(challenge)),
        ("proof", bytes("p")),
        ("nonce", bytes("n")),
        ("signature", bytes("s")),
    ])
}

fn approval(challenge: RowUuid, signer: RowUuid) -> Cells {
    cells(&[
        ("challengeId", id_of(challenge)),
        ("signerId", id_of(signer)),
        ("verification", bytes("v")),
        ("signature", bytes("s")),
    ])
}

fn device_delivery(challenge: RowUuid) -> Cells {
    cells(&[
        ("challengeId", id_of(challenge)),
        ("envelope", bytes("e")),
        ("verification", bytes("v")),
    ])
}

fn public_approval(
    who: AuthorSubject,
    device: RowUuid,
    signer: RowUuid,
    recovery: Option<RowUuid>,
) -> Cells {
    let mut row = cells(&[
        ("accountId", account(who)),
        ("epochId", fresh()),
        ("deviceId", id_of(device)),
        ("signerId", id_of(signer)),
        ("signature", bytes("s")),
    ]);
    if let Some(root) = recovery {
        row.insert("recoveryRootId".to_owned(), id_of(root));
        row.insert("recoverySignature".to_owned(), bytes("r"));
    }
    row
}

/// An account successor's columns; the private one adds its key history.
fn account_successor(
    who: AuthorSubject,
    signer: RowUuid,
    action: &str,
    removed: Option<RowUuid>,
    private: bool,
) -> Cells {
    let mut row = cells(&[
        ("accountId", account(who)),
        ("predecessor", fresh()),
        ("epochId", fresh()),
        ("signerId", id_of(signer)),
        ("action", text(action)),
        ("retiredRecoveryRootIds", bytes("[]")),
        ("membership", bytes("[]")),
        ("revision", bytes("[]")),
        ("signature", bytes("s")),
    ]);
    if let Some(device) = removed {
        row.insert("removedDeviceId".to_owned(), id_of(device));
    }
    if private {
        row.insert("verification".to_owned(), bytes("v"));
        row.insert("history".to_owned(), bytes("h"));
        row.insert("deliveries".to_owned(), bytes("[]"));
    }
    row
}

fn recovery_root(who: AuthorSubject, signer: RowUuid) -> Cells {
    cells(&[
        ("accountId", account(who)),
        ("signerId", id_of(signer)),
        ("epochId", fresh()),
        ("publicKey", bytes("pk")),
        ("mechanism", text("m")),
        ("version", Value::I64(1)),
        ("signingPublicKey", bytes("spk")),
        ("signingMechanism", text("s")),
        ("signingVersion", Value::I64(1)),
        ("signature", bytes("s")),
    ])
}

fn recovery_delivery(root: RowUuid) -> Cells {
    cells(&[
        ("rootId", id_of(root)),
        ("epochId", fresh()),
        ("envelope", bytes("e")),
    ])
}

fn removal_request(who: AuthorSubject, device: RowUuid) -> Cells {
    cells(&[
        ("accountId", account(who)),
        ("epochId", fresh()),
        ("deviceId", id_of(device)),
        ("signature", bytes("s")),
    ])
}

fn account_key(who: AuthorSubject, signer: RowUuid) -> Cells {
    cells(&[
        ("accountId", account(who)),
        ("epochId", fresh()),
        ("signerId", id_of(signer)),
        ("mechanism", text("m")),
        ("version", Value::I64(1)),
        ("publicKey", bytes("pk")),
        ("signature", bytes("s")),
    ])
}

fn identity_row(device: RowUuid, generation: i64, ledger: i64, epoch: Value) -> Cells {
    cells(&[
        ("ledgerVersion", Value::I64(ledger)),
        ("generation", Value::I64(generation)),
        ("deviceId", id_of(device)),
        ("epochId", epoch),
        ("envelope", bytes("e")),
        ("verification", bytes("v")),
    ])
}

fn root_row(who: AuthorSubject, device: RowUuid, epoch: Value, kind: &str) -> Cells {
    cells(&[
        ("ledgerVersion", Value::I64(1)),
        ("generation", Value::I64(0)),
        ("accountId", account(who)),
        ("deviceId", id_of(device)),
        ("epochId", epoch),
        ("kind", text(kind)),
    ])
}

impl World {
    /// The rows of `table` a read by `who` at the authority returns.
    fn reads(&self, who: AuthorSubject, table: &str) -> Vec<RowUuid> {
        let prepared = self.server.prepare_query(&Query::from(table)).unwrap();
        block_on(
            self.server
                .all_for_identity(&prepared, ReadOpts::default(), who),
        )
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect()
    }

    /// Delete `row` of `table` as `who`'s session, alone in its unit.
    fn delete(&self, who: AuthorSubject, table: &str, row: RowUuid) -> Result<(), String> {
        if self.uploading.get() {
            let replica = self.replica(who);
            self.pump();
            let written = block_on(replica.delete(table, row, DeleteOptions::default()))
                .expect("the replica commits the delete before upload");
            let settled = self.settle(&replica, written.mergeable_tx_id());
            assert_eq!(
                self.holds(table, row),
                settled.is_err(),
                "authority row {table}/{row:?} must agree with the delete verdict {settled:?}"
            );
            return settled;
        }
        let id = OpenTransactionId::new();
        block_on(self.server.begin_mergeable(id)).unwrap();
        let staged = block_on(self.server.tx_ref(id).delete(
            table,
            row,
            DeleteOptions {
                identity: WriteIdentity::session(who, Default::default()),
                ..Default::default()
            },
        ));
        if let Err(error) = staged {
            let _ = self.server.abandon_transaction_handle(id);
            return Err(error.message);
        }
        block_on(self.server.commit_mergeable_handle(id))
            .map(drop)
            .map_err(|error| error.message)
    }

    fn insert(&self, who: AuthorSubject, table: &str, cells: Cells) -> Result<RowUuid, String> {
        let row = new_row();
        self.commit(who, &[(table, row, cells)]).map(|()| row)
    }
}

/// Every account record of alice's, one of each kind, by table.
struct Ledger {
    rows: Vec<(&'static str, RowUuid)>,
}

/// Alice's account records: a bootstrap, an approved second device, a
/// recovery root and its delivery, a device removal (successor and
/// request) and an account key.
fn alices_ledger(world: &World) -> Ledger {
    use system_tables::*;
    let mut rows = Vec::new();
    let device = world.device(alice());
    rows.push((DEVICE_REQUESTS, device));
    world.identity(alice(), device, 0, "app").unwrap();
    rows.push((ACCOUNT_IDENTITIES, RowUuid(alice().account_id().unwrap().0)));
    rows.extend(
        world
            .reads(alice(), ACCOUNT_ROOTS)
            .into_iter()
            .map(|row| (ACCOUNT_ROOTS, row)),
    );
    let second = world.device(alice());
    let keys = world
        .insert(
            alice(),
            DEVICE_KEYS,
            cells(&[
                ("deviceId", id_of(second)),
                ("publicKey", bytes("pk")),
                ("mechanism", text("m")),
                ("version", Value::I64(1)),
                ("signingPublicKey", bytes("spk")),
                ("signingMechanism", text("s")),
                ("signingVersion", Value::I64(1)),
            ]),
        )
        .unwrap();
    rows.push((DEVICE_KEYS, keys));
    let challenge_row = world
        .insert(alice(), DEVICE_CHALLENGES, challenge(second))
        .unwrap();
    rows.push((DEVICE_CHALLENGES, challenge_row));
    rows.push((
        DEVICE_PROOFS,
        world
            .insert(alice(), DEVICE_PROOFS, proof(challenge_row))
            .unwrap(),
    ));
    rows.push((
        DEVICE_DELIVERIES,
        world
            .insert(alice(), DEVICE_DELIVERIES, device_delivery(challenge_row))
            .unwrap(),
    ));
    let root = world
        .insert(alice(), RECOVERY_ROOTS, recovery_root(alice(), device))
        .unwrap();
    rows.push((RECOVERY_ROOTS, root));
    rows.push((
        RECOVERY_DELIVERIES,
        world
            .insert(alice(), RECOVERY_DELIVERIES, recovery_delivery(root))
            .unwrap(),
    ));
    let approved = new_row();
    world
        .commit(
            alice(),
            &[
                (DEVICE_APPROVALS, approved, approval(challenge_row, device)),
                (
                    PUBLIC_DEVICE_APPROVALS,
                    approved,
                    public_approval(alice(), second, device, Some(root)),
                ),
            ],
        )
        .expect("an approval with its recovery root");
    rows.push((DEVICE_APPROVALS, approved));
    rows.push((PUBLIC_DEVICE_APPROVALS, approved));
    let removal = new_row();
    world
        .commit(
            alice(),
            &[
                (
                    ACCOUNT_SUCCESSORS,
                    removal,
                    account_successor(alice(), device, "remove-device", Some(second), true),
                ),
                (
                    PUBLIC_ACCOUNT_SUCCESSORS,
                    removal,
                    account_successor(alice(), device, "remove-device", Some(second), false),
                ),
            ],
        )
        .expect("a device removal");
    rows.push((ACCOUNT_SUCCESSORS, removal));
    rows.push((PUBLIC_ACCOUNT_SUCCESSORS, removal));
    rows.push((
        DEVICE_REMOVAL_REQUESTS,
        world
            .insert(
                alice(),
                DEVICE_REMOVAL_REQUESTS,
                removal_request(alice(), second),
            )
            .unwrap(),
    ));
    rows.push((
        ACCOUNT_KEYS,
        world
            .insert(alice(), ACCOUNT_KEYS, account_key(alice(), device))
            .unwrap(),
    ));
    Ledger { rows }
}

/// Private account records reach only their own account (R3, R5, R7, R9);
/// public ones every device-account or external session, never an anonymous
/// one (R10).
#[test]
fn account_records_are_read_by_their_account_or_by_signed_in_sessions() {
    use system_tables::*;
    let world = World::new();
    let ledger = alices_ledger(&world);
    let public = [
        DEVICE_KEYS,
        ACCOUNT_ROOTS,
        PUBLIC_DEVICE_APPROVALS,
        PUBLIC_ACCOUNT_SUCCESSORS,
        RECOVERY_ROOTS,
        DEVICE_REMOVAL_REQUESTS,
        ACCOUNT_KEYS,
    ];
    for (table, row) in &ledger.rows {
        assert!(
            world.reads(alice(), table).contains(row),
            "alice reads her own {table}"
        );
        assert_eq!(
            world.reads(bob(), table).contains(row),
            public.contains(table),
            "bob reads alice's {table} exactly when it is public"
        );
        assert!(
            !world.reads(anonymous(), table).contains(row),
            "an anonymous session reads no {table}"
        );
    }
}

/// Alice can publish commitments for her device and recovery root, and a
/// root's commitment in the root's own transaction. Bob can read them but
/// cannot publish one for Alice, reuse her subject IDs or file his own
/// subjects under her account. Nobody changes or deletes a commitment.
///
/// ```text
/// alice ──root + commitment (one commit)──► server ──read──► bob
/// ```
#[test]
fn commitments_require_the_sessions_own_subject() {
    use system_tables::*;
    let world = World::new();
    let device = world.device(alice());
    let root = world
        .insert(alice(), RECOVERY_ROOTS, recovery_root(alice(), device))
        .unwrap();
    let commitment = |who, kind, subject| {
        cells(&[
            ("accountId", account(who)),
            ("subjectKind", text(kind)),
            ("subjectId", id_of(subject)),
            ("mechanism", text("jazz.commit.slh-dsa-sha2-128s")),
            ("version", Value::I64(1)),
            ("commitment", Value::Bytes(vec![1; 32])),
            ("signature", bytes("s")),
        ])
    };
    for (kind, subject) in [("device", device), ("recovery-root", root)] {
        world
            .insert(bob(), COMMITMENTS, commitment(alice(), kind, subject))
            .expect_err("Bob cannot publish for Alice's account");
        world
            .insert(bob(), COMMITMENTS, commitment(bob(), kind, subject))
            .expect_err("Bob cannot commit to another account's subject");
        let row = world
            .insert(alice(), COMMITMENTS, commitment(alice(), kind, subject))
            .unwrap();
        assert!(world.reads(bob(), COMMITMENTS).contains(&row));
        assert!(!world.reads(anonymous(), COMMITMENTS).contains(&row));
    }
    world
        .insert(
            alice(),
            COMMITMENTS,
            commitment(alice(), "device", new_row()),
        )
        .expect_err("an unknown subject has no commitment");
    let bobs_device = world.device(bob());
    let bobs_root = world
        .insert(bob(), RECOVERY_ROOTS, recovery_root(bob(), bobs_device))
        .unwrap();
    for (kind, subject) in [("device", bobs_device), ("recovery-root", bobs_root)] {
        world
            .insert(bob(), COMMITMENTS, commitment(alice(), kind, subject))
            .expect_err("Bob cannot file his own subject under Alice's account");
    }

    let new_root = new_row();
    world
        .commit(
            alice(),
            &[
                (RECOVERY_ROOTS, new_root, recovery_root(alice(), device)),
                (
                    COMMITMENTS,
                    new_row(),
                    commitment(alice(), "recovery-root", new_root),
                ),
            ],
        )
        .expect("a root and its commitment are written together");

    let session = || WriteIdentity::session(alice(), Default::default());
    let row = world
        .insert(alice(), COMMITMENTS, commitment(alice(), "device", device))
        .unwrap();
    block_on(world.server.update(
        COMMITMENTS,
        row,
        BTreeMap::from([("commitment".to_owned(), Value::Bytes(vec![2; 32]))]),
        UpdateOptions {
            identity: session(),
            ..Default::default()
        },
    ))
    .expect_err("a commitment is never updated");
    block_on(world.server.delete(
        COMMITMENTS,
        row,
        DeleteOptions {
            identity: session(),
            ..Default::default()
        },
    ))
    .expect_err("a commitment is never deleted");
}

/// R5: the first identity is the account's own row id, made from the
/// account's own device request, at ledger version 1.
#[test]
fn a_first_identity_is_the_accounts_own() {
    use system_tables::ACCOUNT_IDENTITIES;
    let world = World::new();
    let device = world.device(alice());
    let bobs = world.device(bob());
    let own_id = RowUuid(alice().account_id().unwrap().0);
    world
        .commit(
            alice(),
            &[(
                ACCOUNT_IDENTITIES,
                new_row(),
                identity_row(device, 0, 1, fresh()),
            )],
        )
        .expect_err("a first identity under another row id");
    world
        .commit(
            alice(),
            &[(
                ACCOUNT_IDENTITIES,
                own_id,
                identity_row(bobs, 0, 1, fresh()),
            )],
        )
        .expect_err("a first identity from another account's device");
    world
        .commit(
            alice(),
            &[(
                ACCOUNT_IDENTITIES,
                own_id,
                identity_row(device, 0, 2, fresh()),
            )],
        )
        .expect_err("another ledger version");
    world
        .commit(
            alice(),
            &[(
                ACCOUNT_IDENTITIES,
                own_id,
                identity_row(device, 0, 1, fresh()),
            )],
        )
        .expect("the account's first identity");
}

/// R6: a root names the session's account and matches an identity the
/// same transaction inserts.
#[test]
fn a_root_comes_with_its_identity() {
    use system_tables::{ACCOUNT_IDENTITIES, ACCOUNT_ROOTS};
    let world = World::new();
    let device = world.device(alice());
    let own_id = RowUuid(alice().account_id().unwrap().0);
    let identity = identity_row(device, 0, 1, fresh());
    let epoch = identity["epochId"].clone();
    world
        .commit(
            alice(),
            &[
                (ACCOUNT_IDENTITIES, own_id, identity.clone()),
                (
                    ACCOUNT_ROOTS,
                    new_row(),
                    root_row(alice(), device, fresh(), "app"),
                ),
            ],
        )
        .expect_err("a root whose epoch matches no identity");
    world
        .commit(
            alice(),
            &[
                (ACCOUNT_IDENTITIES, own_id, identity.clone()),
                (
                    ACCOUNT_ROOTS,
                    new_row(),
                    root_row(bob(), device, epoch.clone(), "app"),
                ),
            ],
        )
        .expect_err("a root naming another account");
    world
        .commit(alice(), &[(ACCOUNT_IDENTITIES, own_id, identity)])
        .expect("the identity alone");
    world
        .commit(
            alice(),
            &[(
                ACCOUNT_ROOTS,
                new_row(),
                root_row(alice(), device, epoch, "app"),
            )],
        )
        .expect_err("its root in a later transaction");
}

/// R7: challenges, proofs, approvals and device deliveries reference the
/// account's own request or challenge.
#[test]
fn device_approval_records_reference_the_accounts_own() {
    use system_tables::*;
    let world = World::new();
    let device = world.device(alice());
    let bobs_device = world.device(bob());
    let bobs_challenge = world
        .insert(bob(), DEVICE_CHALLENGES, challenge(bobs_device))
        .unwrap();
    world
        .insert(alice(), DEVICE_CHALLENGES, challenge(bobs_device))
        .expect_err("a challenge to another account's device");
    let own = world
        .insert(alice(), DEVICE_CHALLENGES, challenge(device))
        .expect("a challenge to the account's own device");
    for (table, of) in [
        (DEVICE_PROOFS, proof as fn(RowUuid) -> Cells),
        (DEVICE_APPROVALS, |c| {
            approval(c, RowUuid(uuid::Uuid::nil()))
        }),
        (DEVICE_DELIVERIES, device_delivery),
    ] {
        world
            .insert(alice(), table, of(bobs_challenge))
            .expect_err(table);
        world
            .insert(alice(), table, of(own))
            .unwrap_or_else(|e| panic!("{table}: {e}"));
    }
}

/// R8: a public approval names the session's account, its own signer and
/// device requests, and no recovery root or one of its own.
#[test]
fn a_public_approval_names_the_accounts_own_records() {
    use system_tables::*;
    let world = World::new();
    let device = world.device(alice());
    let second = world.device(alice());
    let challenge_row = world
        .insert(alice(), DEVICE_CHALLENGES, challenge(second))
        .unwrap();
    let bobs_device = world.device(bob());
    let own_root = world
        .insert(alice(), RECOVERY_ROOTS, recovery_root(alice(), device))
        .unwrap();
    let bobs_root = world
        .insert(bob(), RECOVERY_ROOTS, recovery_root(bob(), bobs_device))
        .unwrap();
    let pair = |public: Cells| {
        let row = new_row();
        world.commit(
            alice(),
            &[
                (DEVICE_APPROVALS, row, approval(challenge_row, device)),
                (PUBLIC_DEVICE_APPROVALS, row, public),
            ],
        )
    };
    for (refused, public) in [
        (
            "another account",
            public_approval(bob(), second, device, None),
        ),
        (
            "another account's signer",
            public_approval(alice(), second, bobs_device, None),
        ),
        (
            "another account's device",
            public_approval(alice(), bobs_device, device, None),
        ),
        (
            "another account's recovery root",
            public_approval(alice(), second, device, Some(bobs_root)),
        ),
        (
            "no recovery root at all",
            public_approval(alice(), second, device, Some(new_row())),
        ),
    ] {
        pair(public).expect_err(refused);
    }
    pair(public_approval(alice(), second, device, None)).expect("without a recovery root");
    pair(public_approval(alice(), second, device, Some(own_root)))
        .expect("with the account's own recovery root");
}

/// R8: an account successor names the session's account and its own
/// signer, and a target that matches its action; its public half shares
/// its row id and transaction.
#[test]
fn an_account_successor_matches_its_action_and_its_public_half() {
    use system_tables::{ACCOUNT_SUCCESSORS, PUBLIC_ACCOUNT_SUCCESSORS};
    let world = World::new();
    let device = world.device(alice());
    let second = world.device(alice());
    let bobs_device = world.device(bob());
    let both = |private: Cells, public: Cells| {
        let row = new_row();
        world.commit(
            alice(),
            &[
                (ACCOUNT_SUCCESSORS, row, private),
                (PUBLIC_ACCOUNT_SUCCESSORS, row, public),
            ],
        )
    };
    let good =
        |public: bool| account_successor(alice(), device, "remove-device", Some(second), !public);
    type Successor<'a> = Box<dyn Fn(bool) -> Cells + 'a>;
    let bad: [(&str, Successor); 6] = [
        (
            "another account",
            Box::new(|p| account_successor(bob(), device, "remove-device", Some(second), !p)),
        ),
        (
            "another account's signer",
            Box::new(|p| {
                account_successor(alice(), bobs_device, "remove-device", Some(second), !p)
            }),
        ),
        (
            "another account's device removed",
            Box::new(|p| {
                account_successor(alice(), device, "remove-device", Some(bobs_device), !p)
            }),
        ),
        (
            "a recovery root retired with a device",
            Box::new(|p| {
                account_successor(alice(), device, "retire-recovery-root", Some(second), !p)
            }),
        ),
        (
            "an unknown action",
            Box::new(|p| account_successor(alice(), device, "rename", None, !p)),
        ),
        (
            "an unknown action removing a device",
            Box::new(|p| account_successor(alice(), device, "rename", Some(second), !p)),
        ),
    ];
    for (refused, row) in &bad {
        world
            .insert(alice(), ACCOUNT_SUCCESSORS, row(false))
            .expect_err(refused);
        both(good(false), row(true)).expect_err(refused);
    }
    both(good(false), good(true)).expect("a device removal, both halves");
    both(
        account_successor(alice(), device, "retire-recovery-root", None, true),
        account_successor(alice(), device, "retire-recovery-root", None, false),
    )
    .expect("a recovery root retired");
    world
        .insert(alice(), PUBLIC_ACCOUNT_SUCCESSORS, good(true))
        .expect_err("a public half alone");
    world
        .commit(
            alice(),
            &[
                (ACCOUNT_SUCCESSORS, new_row(), good(false)),
                (PUBLIC_ACCOUNT_SUCCESSORS, new_row(), good(true)),
            ],
        )
        .expect_err("a public half beside a private one of another id");
    let earlier = world
        .insert(alice(), ACCOUNT_SUCCESSORS, good(false))
        .expect("a private half alone");
    world
        .commit(alice(), &[(PUBLIC_ACCOUNT_SUCCESSORS, earlier, good(true))])
        .expect_err("its public half in a later transaction");
}

/// R8: a `rotate-keys` successor names no device, and is otherwise held to
/// the rules of the other actions.
#[test]
fn a_rotate_keys_successor_names_no_device() {
    use system_tables::{ACCOUNT_SUCCESSORS, PUBLIC_ACCOUNT_SUCCESSORS};
    let world = World::with_settings(&jazz::tools::public_schema::EncryptionSettings {
        system_policies: 2,
        ..Default::default()
    });
    let device = world.device(alice());
    let second = world.device(alice());
    let bobs_device = world.device(bob());
    let both = |private: Cells, public: Cells| {
        let row = new_row();
        world.commit(
            alice(),
            &[
                (ACCOUNT_SUCCESSORS, row, private),
                (PUBLIC_ACCOUNT_SUCCESSORS, row, public),
            ],
        )
    };
    let successor = |who, signer, removed, public: bool| {
        account_successor(who, signer, "rotate-keys", removed, !public)
    };
    both(
        successor(alice(), device, None, false),
        successor(alice(), device, None, true),
    )
    .expect("a key rotation");
    for (refused, who, signer, removed) in [
        ("naming a device", alice(), device, Some(second)),
        ("for another account", bob(), device, None),
        ("by another account's signer", alice(), bobs_device, None),
    ] {
        both(
            successor(who, signer, removed, false),
            successor(who, signer, removed, true),
        )
        .expect_err(refused);
    }
}

/// R8 under system policies 1, the first release's: a well-formed
/// `rotate-keys` successor is refused, as beta.9 and earlier refuse it.
/// Version 2 admits it ([`a_rotate_keys_successor_names_no_device`]).
#[test]
fn system_policies_1_refuse_a_rotate_keys_successor() {
    use system_tables::{ACCOUNT_SUCCESSORS, PUBLIC_ACCOUNT_SUCCESSORS};
    let world = World::new();
    let device = world.device(alice());
    let row = new_row();
    world
        .commit(
            alice(),
            &[
                (
                    ACCOUNT_SUCCESSORS,
                    row,
                    account_successor(alice(), device, "rotate-keys", None, true),
                ),
                (
                    PUBLIC_ACCOUNT_SUCCESSORS,
                    row,
                    account_successor(alice(), device, "rotate-keys", None, false),
                ),
            ],
        )
        .expect_err("version 1 allows no rotate-keys successor");
}

/// R8, R9, R11: removal requests, recovery roots and account keys name the
/// session's account and its own device or signer; a recovery delivery
/// names its own recovery root.
#[test]
fn removal_requests_recovery_and_account_keys_are_the_accounts_own() {
    use system_tables::*;
    let world = World::new();
    let device = world.device(alice());
    let bobs_device = world.device(bob());
    let bobs_root = world
        .insert(bob(), RECOVERY_ROOTS, recovery_root(bob(), bobs_device))
        .unwrap();
    for (table, refused, row) in [
        (
            DEVICE_REMOVAL_REQUESTS,
            "another account",
            removal_request(bob(), device),
        ),
        (
            DEVICE_REMOVAL_REQUESTS,
            "another account's device",
            removal_request(alice(), bobs_device),
        ),
        (
            RECOVERY_ROOTS,
            "another account",
            recovery_root(bob(), device),
        ),
        (
            RECOVERY_ROOTS,
            "another account's signer",
            recovery_root(alice(), bobs_device),
        ),
        (
            RECOVERY_DELIVERIES,
            "another account's recovery root",
            recovery_delivery(bobs_root),
        ),
        (ACCOUNT_KEYS, "another account", account_key(bob(), device)),
        (
            ACCOUNT_KEYS,
            "another account's signer",
            account_key(alice(), bobs_device),
        ),
    ] {
        world
            .insert(alice(), table, row)
            .expect_err(&format!("{table}: {refused}"));
    }
    world
        .insert(
            alice(),
            DEVICE_REMOVAL_REQUESTS,
            removal_request(alice(), device),
        )
        .unwrap();
    let root = world
        .insert(alice(), RECOVERY_ROOTS, recovery_root(alice(), device))
        .unwrap();
    world
        .insert(alice(), RECOVERY_DELIVERIES, recovery_delivery(root))
        .unwrap();
    world
        .insert(alice(), ACCOUNT_KEYS, account_key(alice(), device))
        .unwrap();
}

/// A member can leave and an updater can remove other members. Grouped
/// deletes use the transaction's pre-state to check every row, so an
/// updater can remove themselves and other members in the same transaction.
#[test]
fn members_leave_and_updaters_remove_members() {
    let world = World::new();
    let p = new_row();
    let own = new_row();
    world
        .commit(
            alice(),
            &[
                ("projects", p, project(alice())),
                (MEMBERS, own, world.member(p, alice())),
            ],
        )
        .unwrap();
    let add = |who: AuthorSubject| {
        let row = new_row();
        world
            .commit(alice(), &[(MEMBERS, row, world.member(p, who))])
            .unwrap();
        row
    };
    let (bobs, carols) = (add(bob()), add(carol()));
    world
        .delete(bob(), MEMBERS, carols)
        .expect_err("a member who may not update the project removes nobody else");
    world.delete(bob(), MEMBERS, bobs).expect("a member leaves");
    world
        .delete(alice(), MEMBERS, carols)
        .expect("the owner removes a member");
    assert_eq!(world.reads(alice(), MEMBERS), vec![own]);
}

/// R14: a space's successors and deliveries are read by its members only.
#[test]
fn members_read_successors_and_deliveries() {
    let world = World::new();
    let p = new_row();
    world
        .commit(
            alice(),
            &[
                ("projects", p, project(alice())),
                (MEMBERS, new_row(), world.member(p, alice())),
            ],
        )
        .unwrap();
    world
        .commit(alice(), &[(MEMBERS, new_row(), world.member(p, bob()))])
        .unwrap();
    let successor = world
        .insert(alice(), SPACE_SUCCESSORS, world.successor(p, alice()))
        .unwrap();
    let delivery = world
        .insert(alice(), SPACE_DELIVERIES, world.delivery(p, alice(), bob()))
        .unwrap();
    for (table, row) in [(SPACE_SUCCESSORS, successor), (SPACE_DELIVERIES, delivery)] {
        assert!(
            world.reads(bob(), table).contains(&row),
            "a member reads {table}"
        );
        assert!(
            !world.reads(carol(), table).contains(&row),
            "a non-member doesn't read {table}"
        );
    }
}

/// R15, R16: creating or rotating a space takes a member who may read and
/// update the space row. A board's owner reads and updates it without a
/// member row (its read rule doesn't come from members yet), so membership
/// is what admits it; a member who may not update it is refused.
#[test]
fn only_member_updaters_create_and_rotate_a_space() {
    let world = World::new();
    let boards = Value::Uuid(
        jazz::db::block_on(world.server.table_identity("boards"))
            .unwrap()
            .unwrap()
            .0,
    );
    let board = new_row();
    world
        .commit(alice(), &[("boards", board, project(alice()))])
        .unwrap();
    let on_board = |mut row: Cells| {
        row.insert("scopeId".to_owned(), boards.clone());
        row.insert("identifier".to_owned(), id_of(board));
        row
    };
    let root = |who| on_board(world.root(board, who));
    let successor = |who| on_board(world.successor(board, who));
    let member = |who| on_board(world.member(board, who));
    world
        .insert(alice(), SPACES, root(alice()))
        .expect_err("the owner is no member yet");
    world
        .insert(alice(), SPACE_SUCCESSORS, successor(alice()))
        .expect_err("nor may it rotate");
    world.insert(alice(), MEMBERS, member(alice())).unwrap();
    world.insert(alice(), MEMBERS, member(bob())).unwrap();
    world
        .insert(bob(), SPACES, root(bob()))
        .expect_err("a member who may not update the board");
    world
        .insert(bob(), SPACE_SUCCESSORS, successor(bob()))
        .expect_err("nor may it rotate");
    world
        .insert(alice(), SPACES, root(alice()))
        .expect("a member who updates the board creates its space");
    world
        .insert(alice(), SPACE_SUCCESSORS, successor(alice()))
        .expect("and rotates it");
}

/// An account bootstraps from its own client, not only from writes staged
/// at the authority: the checks beside the identity and root policies
/// read the uploaded rows through the stored view the authority checks
/// them in, so alice's first identity and root sync and are accepted.
///
/// ```text
/// alice's replica ──request, then identity + root (one commit)──► server ✓
/// ```
#[test]
fn an_account_bootstraps_from_its_own_client() {
    let world = World::new();
    let replica = world.replica(alice());
    let device = new_row();
    let request = world.device_request_cells();
    block_on(replica.insert(
        DEVICE_REQUESTS,
        request,
        InsertOptions {
            row_id: Some(device),
            ..Default::default()
        },
    ))
    .unwrap();
    world.visible(alice(), DEVICE_REQUESTS);
    let epoch = fresh();
    let id = OpenTransactionId::new();
    block_on(replica.begin_mergeable(id)).unwrap();
    let tx = replica.tx_ref(id);
    block_on(tx.insert(
        system_tables::ACCOUNT_IDENTITIES,
        identity_row(device, 0, 1, epoch.clone()),
        InsertOptions {
            row_id: Some(RowUuid(alice().account_id().unwrap().0)),
            ..Default::default()
        },
    ))
    .unwrap();
    block_on(tx.insert(
        system_tables::ACCOUNT_ROOTS,
        root_row(alice(), device, epoch, "app"),
        InsertOptions {
            row_id: Some(new_row()),
            ..Default::default()
        },
    ))
    .unwrap();
    block_on(replica.commit_mergeable_handle(id)).unwrap();
    world.visible(alice(), system_tables::ACCOUNT_ROOTS);
    let at_server = |table: &str| {
        let prepared = world.server.prepare_query(&Query::from(table)).unwrap();
        block_on(world.server.all(&prepared, ReadOpts::default()))
            .unwrap()
            .len()
    };
    assert_eq!(at_server(system_tables::ACCOUNT_IDENTITIES), 1);
    assert_eq!(at_server(system_tables::ACCOUNT_ROOTS), 1);
}

impl World {
    /// The cells of a device request, as `device` writes them.
    fn device_request_cells(&self) -> Cells {
        BTreeMap::from([
            ("publicKey".to_owned(), bytes("pk")),
            ("mechanism".to_owned(), Value::String("m".to_owned())),
            ("version".to_owned(), Value::I64(1)),
            ("signingPublicKey".to_owned(), bytes("spk")),
            ("signingMechanism".to_owned(), Value::String("s".to_owned())),
            ("signingVersion".to_owned(), Value::I64(1)),
            ("nonceCommitment".to_owned(), bytes("n")),
        ])
    }
}

/// Core recognises Jazz's system tables by the name the admitted versions
/// give them, whatever name a client's upload carries: an app that turns
/// encryption on in a later version stores them as `name~hash`, and an
/// uploaded identity or root still gets the account checks, and a member
/// still leaves over sync. Whether the server opened on the version with
/// the fragment or had it deployed while running, which leaves the first
/// schema its owner.
fn uploaded_records_are_checked(world: World) {
    world.uploading.set(true);
    let device = world.device(alice());
    world
        .identity(alice(), device, 0, "device-account")
        .expect_err("a root's kind names how its account was founded");
    world
        .identity(alice(), device, 0, "app")
        .expect("the right kind");
    world
        .identity(alice(), device, 2, "app")
        .expect_err("a reset follows the generation before it");
    world
        .identity(alice(), device, 1, "app")
        .expect("a reset of an app-founded account");
}

fn a_member_leaves_over_sync(world: World) {
    world.uploading.set(true);
    let p = new_row();
    world
        .commit(
            alice(),
            &[
                ("projects", p, project(alice())),
                (MEMBERS, new_row(), world.member(p, alice())),
            ],
        )
        .unwrap();
    let bobs = new_row();
    world
        .commit(alice(), &[(MEMBERS, bobs, world.member(p, bob()))])
        .unwrap();
    world.delete(bob(), MEMBERS, bobs).expect("a member leaves");
}

#[test]
fn uploaded_account_records_to_a_later_fragment_get_the_same_checks() {
    uploaded_records_are_checked(World::late_fragment());
}

#[test]
fn uploaded_account_records_after_a_deployed_fragment_get_the_same_checks() {
    uploaded_records_are_checked(World::late_fragment_deployed());
}

#[test]
fn a_member_leaves_over_sync_from_a_later_fragment() {
    a_member_leaves_over_sync(World::late_fragment());
}

#[test]
fn a_member_leaves_over_sync_after_a_deployed_fragment() {
    a_member_leaves_over_sync(World::late_fragment_deployed());
}

/// The account registry as a test sets it for an encrypting app: which
/// accounts the app's own namespace founded, and which another audience did.
struct Namespaces {
    own: Vec<jazz::account_registry::AccountId>,
    other: Vec<jazz::account_registry::AccountId>,
}

impl jazz::db::AccountRegistryView for Namespaces {
    fn founded_by_device_account<'a>(
        &'a self,
        _store: &'a jazz::storage::Storage,
        account: jazz::account_registry::AccountId,
    ) -> futures::future::LocalBoxFuture<'a, Result<Option<bool>, String>> {
        Box::pin(async move { Ok(Some(self.own.contains(&account))) })
    }

    fn founded_for_another_audience<'a>(
        &'a self,
        _store: &'a jazz::storage::Storage,
        account: jazz::account_registry::AccountId,
    ) -> futures::future::LocalBoxFuture<'a, Result<bool, String>> {
        Box::pin(async move { Ok(self.other.contains(&account)) })
    }
}

/// An encrypting app serves device accounts founded for its own app id
/// only (R5, R6): for an account founded for another audience, neither an
/// honest `device-account` root nor an `app` one is accepted. The app's own
/// device accounts and app-founded accounts still bootstrap.
#[test]
fn an_account_founded_for_another_audience_cannot_bootstrap() {
    let world = World::new();
    world
        .server
        .set_account_registry(std::rc::Rc::new(Namespaces {
            own: vec![bob().account_id().unwrap()],
            other: vec![alice().account_id().unwrap()],
        }));
    let device = world.device(alice());
    for kind in ["device-account", "app"] {
        world
            .identity(alice(), device, 0, kind)
            .expect_err("no root of either kind for an account of another audience");
    }
    let device = world.device(bob());
    world
        .identity(bob(), device, 0, "device-account")
        .expect("an account the app's own audience founded");
    let device = world.device(carol());
    world
        .identity(carol(), device, 0, "app")
        .expect("an app-founded account");
}

/// A lens that renames a system table, or changes its columns, is not
/// admitted by core either, whatever ships it: ordinary tables' lenses still
/// are, and a system table carried unchanged needs no entry.
#[test]
fn core_admits_no_lens_that_renames_a_system_table() {
    use jazz::protocol::{LensOp, MigrationLens, TableLens};
    let one_table = |name: &str| {
        common::compile_schema(
            &SchemaBuilder::new()
                .table(
                    TableSchemaBuilder::new(name)
                        .column("body", ColumnType::Text)
                        .policies(common::allow_all_policies()),
                )
                .build(),
        )
    };
    let (before, ordinary, system) = (
        one_table("old_members"),
        one_table("renamed_members"),
        one_table(MEMBERS),
    );
    let rename = |to: &JazzSchema, target: &str| {
        MigrationLens::new(
            before.version_id(),
            to.version_id(),
            vec![TableLens {
                source_table: "old_members".into(),
                target_table: target.into(),
                ops: Vec::<LensOp>::new(),
            }],
        )
        .unwrap()
    };
    let (to_ordinary, to_system) = (
        rename(&ordinary, "renamed_members"),
        rename(&system, MEMBERS),
    );
    let server = block_on(Db::open_history_complete(DbConfig::new(
        before.clone(),
        DbIdentity {
            node: NodeUuid::from_bytes([0xee; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap();
    block_on(server.admit_schema_with_lenses(ordinary, &[to_ordinary]))
        .expect("an ordinary rename is admitted");
    let error = block_on(server.admit_schema_with_lenses(system, &[to_system]))
        .expect_err("a rename to a system table's name");
    assert!(
        error.message.contains("carried between versions unchanged"),
        "{error:?}"
    );

    // A column op on a system table, and the same op on an ordinary table.
    let with_column = |table: &str, column: &str| {
        common::compile_schema(
            &SchemaBuilder::new()
                .table(
                    TableSchemaBuilder::new(table)
                        .column(column, ColumnType::Text)
                        .policies(common::allow_all_policies()),
                )
                .build(),
        )
    };
    for (table, admitted) in [("plain_table", true), (MEMBERS, false)] {
        let (first, second) = (with_column(table, "body"), with_column(table, "text"));
        let lens = MigrationLens::new(
            first.version_id(),
            second.version_id(),
            vec![TableLens {
                source_table: table.into(),
                target_table: table.into(),
                ops: vec![LensOp::RenameColumn {
                    from: "body".into(),
                    to: "text".into(),
                }],
            }],
        )
        .unwrap();
        let server = block_on(Db::open_history_complete(DbConfig::new(
            first,
            DbIdentity {
                node: NodeUuid::from_bytes([0xee; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        let result = block_on(server.admit_schema_with_lenses(second, &[lens]));
        match (admitted, result) {
            (true, result) => {
                result.expect("a column rename on an ordinary table is admitted");
            }
            (false, result) => {
                let error = result.expect_err("a column rename on a system table");
                assert!(
                    error.message.contains("carried between versions unchanged"),
                    "{error:?}"
                );
            }
        }
    }
}

/// A version history as a deployment: `versions` oldest first, each with
/// whether it declares encryption, and the operations of the lens from each
/// version to the next. The last version is the target.
fn deploy_history(
    versions: Vec<(Schema, bool)>,
    ops: Vec<Vec<jazz::tools::LensOp>>,
) -> Result<jazz::tools::deployment::PreparedDeployment, DeploymentError> {
    let lenses = ops
        .into_iter()
        .enumerate()
        .map(|(n, ops)| (n, n + 1, ops))
        .collect();
    deploy_graph(
        versions
            .into_iter()
            .map(|(schema, declares)| (schema, declares.then(entries)))
            .collect(),
        lenses,
    )
}

/// A version graph as a deployment: each version with its declarations (if
/// any), and lenses as (source, target, operations) by index. The last
/// version is the target.
fn deploy_graph(
    versions: Vec<(Schema, Option<BTreeMap<String, EncryptionEntry>>)>,
    lenses: Vec<(usize, usize, Vec<jazz::tools::LensOp>)>,
) -> Result<jazz::tools::deployment::PreparedDeployment, DeploymentError> {
    use jazz::tools::{Lens, LensTransform};
    let hashes: Vec<SchemaHash> = versions
        .iter()
        .map(|(schema, _)| SchemaHash::compute(schema))
        .collect();
    let declared = DeclaredEncryption {
        versions: versions
            .iter()
            .zip(&hashes)
            .filter_map(|((_, declared), hash)| Some((hash.to_string(), declared.clone()?)))
            .collect(),
        ..Default::default()
    };
    let migrations = lenses
        .into_iter()
        .map(|(from, to, ops)| {
            Lens::new(
                hashes[from],
                hashes[to],
                LensTransform {
                    ops,
                    draft_ops: Vec::new(),
                },
            )
        })
        .collect();
    prepare_encrypted_deployment(
        &DeploymentCatalogue::default(),
        DeploymentRequest {
            target_schema_hash: *hashes.last().unwrap(),
            schemas: hashes
                .iter()
                .copied()
                .zip(versions.into_iter().map(|(schema, _)| schema))
                .collect(),
            migrations,
            permissions: app_permissions(),
            allow_dropping_history: false,
        },
        &declared,
    )
    .map(|(prepared, _)| prepared)
}

/// The structural form of a schema, as a deployment carries it.
fn structural_of(mut schema: Schema) -> Schema {
    for table in schema.values_mut() {
        table.policies = TablePolicies::default();
    }
    schema
}

/// The lens operations that add, or remove, every system table of `schema`.
fn fragment_ops(schema: &Schema, add: bool) -> Vec<jazz::tools::LensOp> {
    schema
        .iter()
        .filter(|(name, _)| system_tables::is_system_table(name.as_str()))
        .map(|(name, table)| {
            if add {
                jazz::tools::LensOp::AddTable {
                    table: name.to_string(),
                    schema: table.clone(),
                }
            } else {
                jazz::tools::LensOp::RemoveTable {
                    table: name.to_string(),
                    schema: table.clone(),
                }
            }
        })
        .collect()
}

/// Once any version of an app carries the system tables, every later version
/// does: a history in which a version without them follows one with them is
/// refused (bringing them back would store them as new tables and strand the
/// system rows of the first), while a later version that keeps them and
/// declares no encryption, as an app that stops encrypting does, is accepted.
///
/// ```text
/// v1 fragment ─► v2 no fragment ─► v3 fragment    ✗ (v2 drops them)
/// v1 fragment ─► v2 fragment, declares nothing    ✓
/// ```
#[test]
fn a_later_version_carries_the_system_tables_its_predecessor_has() {
    let fragment = structural_of(with_e2ee_fragment(&app()));
    let mut with_notes = fragment.clone();
    with_notes.insert(
        TableName::from("notes"),
        TableSchemaBuilder::new("notes")
            .column("body", ColumnType::Text)
            .build(),
    );
    let without = structural_of(app());
    let add_notes = vec![jazz::tools::LensOp::AddTable {
        table: "notes".to_owned(),
        schema: with_notes[&TableName::from("notes")].clone(),
    }];

    let error = deploy_history(
        vec![
            (fragment.clone(), true),
            (without.clone(), false),
            (fragment.clone(), true),
        ],
        vec![
            fragment_ops(&fragment, false),
            fragment_ops(&fragment, true),
        ],
    )
    .expect_err("the system tables dropped, then brought back");
    assert!(
        matches!(error, DeploymentError::InvalidMigration { .. })
            && error.to_string().contains("every later version does"),
        "{error}"
    );
    deploy_history(
        vec![(fragment.clone(), true), (without, false)],
        vec![fragment_ops(&fragment, false)],
    )
    .expect_err("a later version without them");

    let prepared = deploy_history(
        vec![(fragment.clone(), true), (with_notes, false)],
        vec![add_notes],
    )
    .expect("a later version that keeps them and declares no encryption");
    // Its system tables get their derived policies, from the declarations
    // of the version it follows: its spaces are still there.
    let members = &prepared.active_schema().public_schema()[&TableName::from(MEMBERS)];
    assert!(
        members.policies.select.using.is_some(),
        "{:?}",
        members.policies
    );
}

/// An app deployer must supply ancestor declarations so the server can
/// derive policies for the system tables retained by the target.
#[test]
fn inherited_system_tables_need_ancestor_declarations() {
    let ancestor = structural_of(with_e2ee_fragment(&app()));
    let mut target = ancestor.clone();
    let notes = TableSchemaBuilder::new("notes")
        .column("body", ColumnType::Text)
        .build();
    target.insert(TableName::from("notes"), notes.clone());
    let ancestor_hash = SchemaHash::compute(&ancestor);
    let target_hash = SchemaHash::compute(&target);
    let Err(error) = prepare_encrypted_deployment(
        &DeploymentCatalogue {
            schemas: vec![ancestor, target],
            migrations: vec![jazz::tools::Lens::new(
                ancestor_hash,
                target_hash,
                jazz::tools::LensTransform {
                    ops: vec![jazz::tools::LensOp::AddTable {
                        table: "notes".to_owned(),
                        schema: notes,
                    }],
                    draft_ops: Vec::new(),
                },
            )],
            ..Default::default()
        },
        DeploymentRequest {
            target_schema_hash: target_hash,
            schemas: Vec::new(),
            migrations: Vec::new(),
            permissions: app_permissions(),
            allow_dropping_history: false,
        },
        &DeclaredEncryption::default(),
    ) else {
        panic!("the deploy supplied no declarations for the inherited system tables");
    };
    assert!(
        matches!(error, DeploymentError::InvalidSchema { .. })
            && error
                .to_string()
                .contains("send the ancestor's encryption declarations"),
        "{error}"
    );
}

/// An app whose later version declares no encryption keeps the system tables
/// under their own stored names, so the system rows written under the first
/// version stay readable.
#[test]
fn a_later_version_without_declarations_keeps_the_system_rows() {
    use jazz::protocol::MigrationLens;
    let world = World::new();
    let p = new_row();
    let member = new_row();
    world
        .commit(
            alice(),
            &[
                ("projects", p, project(alice())),
                (MEMBERS, member, world.member(p, alice())),
            ],
        )
        .unwrap();
    let before = world.server.stored_column_for_test(MEMBERS, "scopeId");
    let first = schema();
    let mut next = public_schema_with(&Default::default());
    next.insert(
        TableName::from("notes"),
        TableSchemaBuilder::new("notes")
            .column("body", ColumnType::Text)
            .policies(common::allow_all_policies())
            .build(),
    );
    let second = common::compile_schema(&next);
    let lens = MigrationLens::new(first.version_id(), second.version_id(), vec![]).unwrap();
    block_on(world.server.admit_schema_with_lenses(second, &[lens])).unwrap();
    assert_eq!(
        world.server.stored_column_for_test(MEMBERS, "scopeId"),
        before,
        "the system table keeps its stored name"
    );
    assert!(block_on(world.server.holds_row_for_test(MEMBERS, member)).unwrap());
    assert_eq!(world.reads(alice(), MEMBERS), vec![member]);
}

/// The admitted plain and encrypted versions and their declarations.
fn stored_two_version_catalogue() -> (Schema, Schema, DeploymentCatalogue, DeclaredEncryption) {
    use jazz::tools::{Lens, LensTransform};
    let plain = structural_of(app());
    let fragment = structural_of(with_e2ee_fragment(&app()));
    let (v0, v1) = (SchemaHash::compute(&plain), SchemaHash::compute(&fragment));
    let stored = DeploymentCatalogue {
        schemas: vec![plain.clone(), fragment.clone()],
        migrations: vec![Lens::new(
            v0,
            v1,
            LensTransform {
                ops: fragment_ops(&fragment, true),
                draft_ops: Vec::new(),
            },
        )],
        admitted_schema_hashes: vec![v0, v1],
    };
    let declared = DeclaredEncryption {
        versions: BTreeMap::from([(v1.to_string(), entries())]),
        ..Default::default()
    };
    (plain, fragment, stored, declared)
}

/// A version that keeps the system tables without declaring encryption takes
/// the declarations of the version it follows nearest. With two parents that
/// declare alike, they are the ones; declaring differently leaves no nearest,
/// and the deploy is refused.
///
/// ```text
///        ┌─► v1a (declares A) ─┐
/// v0 ────┤                      ├─► v2 (keeps the tables, declares nothing)
///        └─► v1b (declares B) ─┘     A = B ✓      A ≠ B ✗
/// ```
#[test]
fn a_version_with_two_parents_takes_their_declarations_only_if_they_agree() {
    use jazz::tools::LensOp;
    let table = |name: &str| {
        TableSchemaBuilder::new(name)
            .column("body", ColumnType::Text)
            .build()
    };
    let marker = |name: &str| LensOp::AddTable {
        table: name.to_owned(),
        schema: table(name),
    };
    let (plain, fragment, _, _) = stored_two_version_catalogue();
    let mut with_b = fragment.clone();
    with_b.insert(TableName::from("b_marker"), table("b_marker"));
    let mut with_both = with_b.clone();
    with_both.insert(TableName::from("a_marker"), table("a_marker"));

    let history = |b_declares: BTreeMap<String, EncryptionEntry>| {
        deploy_graph(
            vec![
                (plain.clone(), None),
                (fragment.clone(), Some(entries())),
                (with_b.clone(), Some(b_declares)),
                (with_both.clone(), None),
            ],
            vec![
                (0, 1, fragment_ops(&fragment, true)),
                (
                    0,
                    2,
                    [fragment_ops(&fragment, true), vec![marker("b_marker")]].concat(),
                ),
                (1, 3, vec![marker("b_marker"), marker("a_marker")]),
                (2, 3, vec![marker("a_marker")]),
            ],
        )
    };
    history(entries()).expect("two parents that declare alike");
    let mut other = entries();
    other.retain(|_, entry| !entry.columns.is_empty());
    assert_ne!(other, entries());
    let error = history(other).expect_err("two parents that declare differently");
    assert!(error.to_string().contains("declare differently"), "{error}");
}

/// The history check holds against the stored catalogue, not only the
/// submitted history: a new version without the system tables is refused
/// when a stored version has them, whatever lens it hangs on (here a sibling
/// of the stored encrypted version, off the plain first version) and whether
/// or not the deploy allows dropping history.
///
/// ```text
/// stored:  v0 plain ──► v1 fragment
/// deploy:  v0 plain ──► v2 plain + notes, target v2      ✗
/// ```
#[test]
fn a_new_version_without_the_system_tables_is_refused_against_the_stored_catalogue() {
    use jazz::tools::{Lens, LensOp, LensTransform};
    let (plain, _, stored, declared) = stored_two_version_catalogue();
    let mut sibling = plain.clone();
    sibling.insert(
        TableName::from("notes"),
        TableSchemaBuilder::new("notes")
            .column("body", ColumnType::Text)
            .build(),
    );
    let (v0, v2) = (SchemaHash::compute(&plain), SchemaHash::compute(&sibling));
    let lens = |from, to, ops| {
        Lens::new(
            from,
            to,
            LensTransform {
                ops,
                draft_ops: Vec::new(),
            },
        )
    };
    for allow_dropping_history in [false, true] {
        let error = prepare_encrypted_deployment(
            &stored,
            DeploymentRequest {
                target_schema_hash: v2,
                schemas: vec![(v2, sibling.clone())],
                migrations: vec![lens(
                    v0,
                    v2,
                    vec![LensOp::AddTable {
                        table: "notes".to_owned(),
                        schema: sibling[&TableName::from("notes")].clone(),
                    }],
                )],
                permissions: HashMap::new(),
                allow_dropping_history,
            },
            &declared,
        )
        .expect_err("a new version without the system tables beside a stored one that has them");
        assert!(
            error.to_string().contains("every later version does"),
            "{error}"
        );
    }
}

/// Once Alice has deployed a version with the system tables, she can
/// redeploy that stored version, but she cannot target the stored version
/// from before encryption, even when she allows dropping history.
#[test]
fn a_deploy_cannot_target_a_stored_version_from_before_encryption() {
    let (plain, fragment, stored, declared) = stored_two_version_catalogue();
    let (v0, v1) = (SchemaHash::compute(&plain), SchemaHash::compute(&fragment));
    let deploy = |target_schema_hash, allow_dropping_history| {
        prepare_encrypted_deployment(
            &stored,
            DeploymentRequest {
                target_schema_hash,
                schemas: Vec::new(),
                migrations: Vec::new(),
                permissions: app_permissions(),
                allow_dropping_history,
            },
            &declared,
        )
    };

    for allow_dropping_history in [false, true] {
        let error = deploy(v0, allow_dropping_history)
            .expect_err("the stored version from before encryption cannot be the target");
        assert!(
            matches!(&error, DeploymentError::InvalidSchema { schema, reason }
                if *schema == v0 && reason.contains("cannot roll back")),
            "{error}"
        );
        let (prepared, _) = deploy(v1, allow_dropping_history)
            .expect("a stored version with the system tables can be the target");
        assert_eq!(
            SchemaHash::compute(prepared.active_schema().public_schema()),
            v1
        );
    }
}

/// A lens the deploy brings does not make a new version an earlier one: a
/// version without the system tables that the deploy leads back to a stored
/// version that has them is still refused, with or without dropping
/// history. Only the stored lenses could say it came earlier, and they join
/// stored versions only.
///
/// ```text
/// stored:  v0 plain ──► v1 fragment
/// deploy:  v0 plain ──► v2 plain + notes ──► v1 fragment, target v2   ✗
/// ```
#[test]
fn a_lens_the_deploy_brings_does_not_exempt_a_new_version_without_the_system_tables() {
    use jazz::tools::{Lens, LensOp, LensTransform};
    let (plain, fragment, stored, declared) = stored_two_version_catalogue();
    let mut sibling = plain.clone();
    sibling.insert(
        TableName::from("notes"),
        TableSchemaBuilder::new("notes")
            .column("body", ColumnType::Text)
            .build(),
    );
    let notes = sibling[&TableName::from("notes")].clone();
    let (v0, v1, v2) = (
        SchemaHash::compute(&plain),
        SchemaHash::compute(&fragment),
        SchemaHash::compute(&sibling),
    );
    let lens = |from, to, ops| {
        Lens::new(
            from,
            to,
            LensTransform {
                ops,
                draft_ops: Vec::new(),
            },
        )
    };
    let mut back_to_v1 = vec![LensOp::RemoveTable {
        table: "notes".to_owned(),
        schema: notes.clone(),
    }];
    back_to_v1.extend(fragment_ops(&fragment, true));
    for allow_dropping_history in [false, true] {
        let error = prepare_encrypted_deployment(
            &stored,
            DeploymentRequest {
                target_schema_hash: v2,
                schemas: vec![(v2, sibling.clone())],
                migrations: vec![
                    lens(
                        v0,
                        v2,
                        vec![LensOp::AddTable {
                            table: "notes".to_owned(),
                            schema: notes.clone(),
                        }],
                    ),
                    lens(v2, v1, back_to_v1.clone()),
                ],
                permissions: HashMap::new(),
                allow_dropping_history,
            },
            &declared,
        )
        .expect_err("a deploy-supplied lens back to a stored version with the system tables");
        assert!(
            matches!(error, DeploymentError::InvalidSchema { schema, .. } if schema == v2)
                && error.to_string().contains("every later version does"),
            "{error}"
        );
    }
}

// ---------------------------------------------------------------------------
// Superseded deliveries (protocol R1): who may delete a space key delivery
// ---------------------------------------------------------------------------

fn dave() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xd0; 16])
}

fn mallory() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x3a; 16])
}

/// How a delete reaches the authority.
#[derive(Clone, Copy, Debug)]
enum Unit {
    /// A write alone, outside any transaction.
    Alone,
    /// A mergeable transaction handle.
    Mergeable,
    /// A serializable transaction handle.
    Serializable,
}

/// A space's key versions as tests build them: each version's epoch, by
/// version number.
struct Versions {
    project: RowUuid,
    epochs: Vec<Value>,
    /// Each member's member row.
    members: HashMap<AuthorSubject, RowUuid>,
}

impl Versions {
    fn epoch(&self, version: usize) -> Value {
        self.epochs[version].clone()
    }
}

impl World {
    /// A project `alice` owns and its space at version 0, with `members`
    /// (alice first) as members.
    fn space(&self, members: &[AuthorSubject]) -> Versions {
        let project = new_row();
        let root = self.root(project, alice());
        let epoch = root["epochId"].clone();
        let rows: HashMap<_, _> = members.iter().map(|who| (*who, new_row())).collect();
        self.commit(
            alice(),
            &[
                ("projects", project, self::project(alice())),
                (MEMBERS, rows[&alice()], self.member(project, alice())),
                (SPACES, new_row(), root),
            ],
        )
        .expect("alice opens the space");
        for who in &members[1..] {
            self.commit(alice(), &[(MEMBERS, rows[who], self.member(project, *who))])
                .expect("alice adds a member");
        }
        Versions {
            project,
            epochs: vec![epoch],
            members: rows,
        }
    }

    /// Alice rotates past the last version; the rotation's `history`
    /// wraps version `history` (the last version for an ordinary rotation,
    /// an older one for a recovery rotation).
    fn rotate(&self, space: &mut Versions, history: usize) -> RowUuid {
        let mut cells = self.successor(space.project, alice());
        let epoch = cells["epochId"].clone();
        cells.insert(
            "predecessor".to_owned(),
            space.epochs.last().unwrap().clone(),
        );
        cells.insert("historyEpochId".to_owned(), space.epoch(history));
        let row = self
            .insert(alice(), SPACE_SUCCESSORS, cells)
            .expect("alice rotates");
        space.epochs.push(epoch);
        row
    }

    /// `from` delivers `version` to `to`.
    fn deliver(
        &self,
        space: &Versions,
        version: usize,
        from: AuthorSubject,
        to: AuthorSubject,
    ) -> RowUuid {
        self.insert(
            from,
            SPACE_DELIVERIES,
            self.delivery_of(space, version, from, to),
        )
        .expect("a member delivers to a member")
    }

    fn delivery_of(
        &self,
        space: &Versions,
        version: usize,
        from: AuthorSubject,
        to: AuthorSubject,
    ) -> Cells {
        let mut cells = self.delivery(space.project, from, to);
        cells.insert("keyEpochId".to_owned(), space.epoch(version));
        cells
    }

    /// Delete `row` of `table` as `who`'s session, in `unit`. An upload
    /// world deletes on `who`'s replica, which first reads the space's
    /// deliveries.
    fn delete_in(
        &self,
        unit: Unit,
        who: AuthorSubject,
        table: &str,
        row: RowUuid,
    ) -> Result<(), String> {
        if self.uploading.get() {
            let replica = self.replica(who);
            let prepared = replica.prepare_query(&Query::from(table)).unwrap();
            let stream = block_on(replica.subscribe(&prepared, ReadOpts::default())).unwrap();
            self.streams.borrow_mut().push(stream);
            return self.delete(who, table, row);
        }
        let opts = DeleteOptions {
            identity: WriteIdentity::session(who, Default::default()),
            ..Default::default()
        };
        let id = OpenTransactionId::new();
        let committed = match unit {
            Unit::Alone => {
                return block_on(self.server.delete(table, row, opts))
                    .map(drop)
                    .map_err(|error| error.message);
            }
            Unit::Mergeable => {
                block_on(self.server.begin_mergeable(id)).unwrap();
                block_on(self.server.tx_ref(id).delete(table, row, opts))
                    .map(drop)
                    .and_then(|()| block_on(self.server.commit_mergeable_handle(id)).map(drop))
            }
            Unit::Serializable => {
                block_on(self.server.begin_serializable(id)).unwrap();
                block_on(self.server.tx_ref(id).delete(table, row, opts))
                    .map(drop)
                    .and_then(|()| block_on(self.server.commit_serializable_handle(id)).map(drop))
            }
        };
        committed.map_err(|error| {
            let _ = self.server.abandon_transaction_handle(id);
            error.message
        })
    }
}

/// Nobody deletes a recipient's current delivery: not another member, not
/// the space's updater, not the recipient itself, and not while the
/// recipient lags behind a rotation. Once the recipient holds the next
/// version, any member deletes the older delivery, and a non-member still
/// can't. A delivery is never updated or restored.
///
/// ```text
/// v0 ──ordinary──► v1
/// bob: v0, then v1          alice: wrote v1        carol: v0 only (lagging)
/// mallory ──delete bob's v0──► ✗ (not a member)
/// carol   ──delete bob's v0──► ✓ (bob holds v1)
/// bob     ──delete carol's v0► ✗ (carol holds nothing later)
/// ```
fn only_superseded_deliveries_are_deleted(world: World, unit: Unit) {
    let mut space = world.space(&[alice(), bob(), carol()]);
    let [alices, bobs, carols] =
        [alice(), bob(), carol()].map(|who| world.deliver(&space, 0, alice(), who));
    for (who, row, what) in [
        (carol(), bobs, "another member's current delivery"),
        (
            alice(),
            bobs,
            "a member's current delivery, by the space's updater",
        ),
        (bob(), bobs, "the recipient's own current delivery"),
        (bob(), alices, "the updater's current delivery"),
    ] {
        world
            .delete_in(unit, who, SPACE_DELIVERIES, row)
            .expect_err(what);
    }

    world.rotate(&mut space, 0);
    world
        .delete_in(unit, alice(), SPACE_DELIVERIES, bobs)
        .expect_err("bob lags: he holds only version 0 until version 1 is delivered");
    let bobs_next = world.deliver(&space, 1, alice(), bob());
    world
        .delete_in(unit, mallory(), SPACE_DELIVERIES, bobs)
        .expect_err("a non-member deletes nothing");
    world
        .delete_in(unit, carol(), SPACE_DELIVERIES, bobs)
        .expect("bob holds version 1, which the ordinary rotation's history opens to version 0");
    world
        .delete_in(unit, bob(), SPACE_DELIVERIES, alices)
        .expect("alice wrote version 1: her envelope is in the rotation");
    world
        .delete_in(unit, bob(), SPACE_DELIVERIES, carols)
        .expect_err("carol holds no later version");
    world
        .delete_in(unit, carol(), SPACE_DELIVERIES, bobs_next)
        .expect_err("bob's version 1 delivery is current");
    assert!(world.holds(SPACE_DELIVERIES, carols) && !world.holds(SPACE_DELIVERIES, bobs));

    // The deployed world's server names the table only in its bundle.
    if world.bundle.is_some() {
        return;
    }
    let update = block_on(world.server.update(
        SPACE_DELIVERIES,
        bobs_next,
        BTreeMap::from([("envelope".to_owned(), bytes("x"))]),
        UpdateOptions {
            identity: WriteIdentity::session(alice(), Default::default()),
            ..Default::default()
        },
    ))
    .expect_err("a delivery is never updated");
    assert!(update.message.contains("never updated"), "{update:?}");
    let restore = block_on(world.server.restore(
        SPACE_DELIVERIES,
        bobs,
        None,
        RestoreOptions::default(),
    ))
    .expect_err("a deleted delivery stays deleted");
    assert!(restore.message.contains("never restored"), "{restore:?}");
}

/// Under system policies version 1, the first release's, nobody deletes a
/// delivery, even one its recipient has superseded: the derived DELETE
/// rule is `false` and core refuses before any policy. Bob holds version 1,
/// so version 2 would let carol delete his version 0 delivery.
///
/// ```text
/// v0 ──ordinary──► v1        bob: v0, v1
/// carol ──delete bob's v0──► ✗ never deleted (policies 1)
/// ```
///
/// The same through a deployed bundle is in the client's mixed-version
/// test, where a first-release session's delete is refused.
#[test]
fn superseded_deliveries_are_kept_under_the_first_policies() {
    let world = World::new();
    let mut space = world.space(&[alice(), bob(), carol()]);
    let bobs = world.deliver(&space, 0, alice(), bob());
    world.rotate(&mut space, 0);
    world.deliver(&space, 1, alice(), bob());
    for who in [carol(), alice(), bob()] {
        let error = world
            .delete_in(Unit::Alone, who, SPACE_DELIVERIES, bobs)
            .expect_err("policies 1 keep every delivery");
        assert!(error.contains("never deleted"), "{error}");
    }
    world.pump();
    assert!(world.holds(SPACE_DELIVERIES, bobs));
}

/// A recipient who left the space has only a deleted member row: its
/// older delivery goes once a later version exists, though nobody
/// delivered that version to it. Core's check reads live rows only, so a
/// deleted member row is no membership.
///
/// ```text
/// v0: bob, carol; bob removed; v0 ──ordinary──► v1 (not delivered to bob)
/// carol ──delete bob's v0──► ✓ (bob is no member)
/// ```
#[test]
fn a_former_members_older_delivery_is_deleted() {
    let world = World::with_settings(&compacting());
    let mut space = world.space(&[alice(), bob(), carol()]);
    let bobs = world.deliver(&space, 0, alice(), bob());
    world
        .delete_in(Unit::Alone, alice(), MEMBERS, space.members[&bob()])
        .expect("alice removes bob");
    world.rotate(&mut space, 0);
    world
        .delete_in(Unit::Alone, carol(), SPACE_DELIVERIES, bobs)
        .expect("bob left: his version 0 delivery is superseded");
    assert!(!world.holds(SPACE_DELIVERIES, bobs));
}

#[test]
fn only_superseded_deliveries_are_deleted_alone() {
    only_superseded_deliveries_are_deleted(World::with_settings(&compacting()), Unit::Alone);
}

#[test]
fn only_superseded_deliveries_are_deleted_in_a_mergeable_transaction() {
    only_superseded_deliveries_are_deleted(World::with_settings(&compacting()), Unit::Mergeable);
}

#[test]
fn only_superseded_deliveries_are_deleted_in_a_serializable_transaction() {
    only_superseded_deliveries_are_deleted(World::with_settings(&compacting()), Unit::Serializable);
}

#[test]
fn only_superseded_deliveries_are_deleted_over_sync_from_a_later_fragment() {
    let world = World::late_fragment_with(&late_compacting());
    world.uploading.set(true);
    only_superseded_deliveries_are_deleted(world, Unit::Alone);
}

#[test]
fn only_superseded_deliveries_are_deleted_over_sync_after_a_deployed_fragment() {
    only_superseded_deliveries_are_deleted(
        World::late_fragment_deployed_with(&late_compacting()),
        Unit::Alone,
    );
}

/// A later version counts only through ordinary rotations: a recovery
/// rotation's `history` wraps an older version, so it ends the run. The
/// version a recovery rotation follows keeps its deliveries, a removed
/// member's included, and a removed member's current delivery stays; a
/// removed member's older delivery goes. Another space's rotations and
/// deliveries count for nothing.
///
/// ```text
/// v0 ──ordinary──► v1 ──recovery (history: v0)──► v2
/// bob:   v0, v2       → v0 kept (v2 is reached only across the recovery)
/// alice: v1, v2       → v1 kept (a recovery rotation follows it)
/// dave (removed): v0, v1 → v0 goes, v1 kept
/// carol (removed): v2 → kept (current)
/// ```
#[test]
fn a_later_version_counts_only_through_ordinary_rotations() {
    let world = World::with_settings(&compacting());
    let mut space = world.space(&[alice(), bob(), carol(), dave()]);
    let bobs = world.deliver(&space, 0, alice(), bob());
    let daves = world.deliver(&space, 0, alice(), dave());
    world.rotate(&mut space, 0);
    let alices_v1 = world.deliver(&space, 1, alice(), alice());
    let daves_v1 = world.deliver(&space, 1, alice(), dave());
    world.rotate(&mut space, 0);
    world.deliver(&space, 2, alice(), bob());
    world.deliver(&space, 2, alice(), alice());
    let carols = world.deliver(&space, 2, alice(), carol());

    // Another space whose rotation names this space's version 0, and a
    // delivery to bob of its version.
    let mut other = world.space(&[alice(), bob()]);
    other.epochs[0] = space.epoch(0);
    world.rotate(&mut other, 0);
    world.deliver(&other, 1, alice(), bob());

    world
        .delete(carol(), SPACE_DELIVERIES, bobs)
        .expect_err("bob's version 2 reaches version 0 only across a recovery rotation");
    world
        .delete(bob(), SPACE_DELIVERIES, alices_v1)
        .expect_err("a recovery rotation follows version 1");

    for who in [dave(), carol()] {
        world
            .delete(alice(), MEMBERS, space.members[&who])
            .expect("alice removes a member");
    }
    world
        .delete(bob(), SPACE_DELIVERIES, carols)
        .expect_err("a removed member's current delivery stays");
    world
        .delete(bob(), SPACE_DELIVERIES, daves_v1)
        .expect_err("a removed member's delivery of a version a recovery rotation follows stays");
    world
        .delete(bob(), SPACE_DELIVERIES, daves)
        .expect("a removed member's delivery of an ordinarily superseded version goes");
}

/// The delivery that shows a recipient holds a later version, and the
/// rotation that supersedes a version, count only once committed: a
/// delete in the same transaction as either is refused.
///
/// ```text
/// alice ──{rotate to v1, deliver v1 to bob, delete bob's v0}──► ✗
/// alice ──{deliver v1 to bob, delete bob's v0}────────────────► ✗
/// alice ──{delete bob's v0}───────────────────────────────────► ✓
/// ```
#[test]
fn a_delete_counts_only_what_was_committed_before_it() {
    let world = World::with_settings(&compacting());
    let mut space = world.space(&[alice(), bob()]);
    let bobs = world.deliver(&space, 0, alice(), bob());
    let in_one_unit = |inserts: &[(&str, RowUuid, Cells)]| -> Result<(), String> {
        let id = OpenTransactionId::new();
        block_on(world.server.begin_mergeable(id)).unwrap();
        let tx = world.server.tx_ref(id);
        let staged = inserts
            .iter()
            .try_for_each(|(table, row, cells)| {
                block_on(tx.insert(
                    table,
                    cells.clone(),
                    InsertOptions {
                        row_id: Some(*row),
                        identity: WriteIdentity::session(alice(), Default::default()),
                        ..Default::default()
                    },
                ))
                .map(drop)
            })
            .and_then(|()| {
                block_on(tx.delete(
                    SPACE_DELIVERIES,
                    bobs,
                    DeleteOptions {
                        identity: WriteIdentity::session(alice(), Default::default()),
                        ..Default::default()
                    },
                ))
                .map(drop)
            })
            .and_then(|()| block_on(world.server.commit_mergeable_handle(id)).map(drop));
        staged.map_err(|error| {
            let _ = world.server.abandon_transaction_handle(id);
            error.message
        })
    };

    let mut rotation = world.successor(space.project, alice());
    rotation.insert("predecessor".to_owned(), space.epoch(0));
    rotation.insert("historyEpochId".to_owned(), space.epoch(0));
    let next = rotation["epochId"].clone();
    let mut delivery = world.delivery(space.project, alice(), bob());
    delivery.insert("keyEpochId".to_owned(), next.clone());
    in_one_unit(&[
        (SPACE_SUCCESSORS, new_row(), rotation.clone()),
        (SPACE_DELIVERIES, new_row(), delivery.clone()),
    ])
    .expect_err("the rotation is in the delete's own transaction");
    assert!(world.holds(SPACE_DELIVERIES, bobs));

    world
        .insert(alice(), SPACE_SUCCESSORS, rotation)
        .expect("alice rotates");
    space.epochs.push(next);
    in_one_unit(&[(SPACE_DELIVERIES, new_row(), delivery)])
        .expect_err("bob's version 1 delivery is in the delete's own transaction");
    assert!(world.holds(SPACE_DELIVERIES, bobs));

    world.deliver(&space, 1, alice(), bob());
    world
        .delete(alice(), SPACE_DELIVERIES, bobs)
        .expect("once committed, bob's version 1 supersedes his version 0");
}

/// Versions are never stranded: when a newer delivery of a recipient goes
/// first, its older ones still go, through the run of ordinary rotations
/// to the version the recipient holds.
///
/// ```text
/// v0 ──► v1 ──► … ──► v6        bob: v0 … v6
/// delete bob's v5 ✓ (v6), then v0 … v4 ✓ (each reaches v6), v6 ✗ (current)
/// ```
#[test]
fn older_deliveries_go_after_newer_ones() {
    let world = World::with_settings(&compacting());
    let mut space = world.space(&[alice(), bob()]);
    let mut bobs = vec![world.deliver(&space, 0, alice(), bob())];
    for version in 1..=6 {
        world.rotate(&mut space, version - 1);
        bobs.push(world.deliver(&space, version, alice(), bob()));
    }
    for version in [5, 0, 1, 2, 3, 4] {
        world
            .delete(alice(), SPACE_DELIVERIES, bobs[version])
            .unwrap_or_else(|error| panic!("bob's version {version}: {error}"));
    }
    world
        .delete(alice(), SPACE_DELIVERIES, bobs[6])
        .expect_err("bob's version 6 is current");
}

/// The recipient check costs what it walks: the policy-check work of a
/// delete is the same in a small space as in one with 1,000 versions and
/// 100,000 deliveries, and grows with the versions between the deleted
/// delivery and the recipient's next one, not with the rows stored.
///
/// White-box: it counts SQLite steps of the check statements, as only a
/// store's own counters show whether a check reads by index.
#[test]
fn the_recipient_check_costs_the_versions_it_walks() {
    use jazz::db::take_check_vm_steps_for_test as steps;
    const VERSIONS: usize = 1_000;
    const RECIPIENTS: usize = 100;
    let world = World::with_settings(&compacting());
    // A version-by-version space of bob's, built by the system (which no
    // policy binds) to keep the test fast.
    let build = |versions: usize, recipients: usize| -> (Versions, Vec<RowUuid>) {
        let mut space = world.space(&[alice(), bob()]);
        let mut writes: Vec<(&str, RowUuid, Cells)> = Vec::new();
        let mut bobs = Vec::new();
        for version in 0..versions {
            if version > 0 {
                let mut cells = world.successor(space.project, alice());
                cells.insert("predecessor".to_owned(), space.epoch(version - 1));
                cells.insert("historyEpochId".to_owned(), space.epoch(version - 1));
                space.epochs.push(cells["epochId"].clone());
                writes.push((SPACE_SUCCESSORS, new_row(), cells));
            }
            let row = new_row();
            bobs.push(row);
            writes.push((
                SPACE_DELIVERIES,
                row,
                world.delivery_of(&space, version, alice(), bob()),
            ));
            for _ in 1..recipients {
                let other = AuthorSubject::for_test_bytes(*uuid::Uuid::new_v4().as_bytes());
                writes.push((
                    SPACE_DELIVERIES,
                    new_row(),
                    world.delivery_of(&space, version, alice(), other),
                ));
            }
        }
        for chunk in writes.chunks(5_000) {
            commit_on(&world.server, WriteIdentity::Database, chunk).unwrap();
        }
        (space, bobs)
    };
    let cost = |row: RowUuid| {
        steps();
        world.delete(alice(), SPACE_DELIVERIES, row).unwrap();
        steps()
    };

    let (_, small) = build(2, 1);
    let alone = cost(small[0]);
    let (_, large) = build(VERSIONS, RECIPIENTS);
    let next = cost(large[0]);
    assert!(
        next <= alone * 2,
        "the next version: {next} steps among {VERSIONS} versions, {alone} alone"
    );

    // Bob's deliveries of versions 2 to 10 go, then 101 to 199: deleting
    // his version 1 delivery walks 10 versions, his version 100 one 100.
    for row in large[2..=10].iter().chain(&large[101..=199]) {
        world.delete(alice(), SPACE_DELIVERIES, *row).unwrap();
    }
    let (ten, hundred) = (cost(large[1]), cost(large[100]));
    assert!(
        ten < hundred && hundred < ten * 20,
        "walking 10 versions takes {ten} steps, 100 takes {hundred}"
    );
}
