//! An app's backend upgrades while some of its users still run its first
//! version. Alice's client is on the first release's system tables and
//! system policies; Bob's is on the newest of both: the test fixture's
//! tables (a later table and a later optional `label` column on member
//! rows) and system policies version 2, which lets a member delete a key
//! delivery its recipient has superseded (delivery compaction). One server
//! serves both bundles, each session pinned to its own.
//!
//! ```text
//! alice (tables 1, policies 1) ──bundle A──┐
//!                                          ├── one store
//! bob   (tables N, policies 2) ──bundle B──┘
//!
//! alice's room: alice ──key──► bob; both read and write
//! bob's room (member rows labelled): bob ──key──► alice; both read and write
//! bob rotates his room: his client deletes alice's old delivery; she reads on
//! alice rotates hers: her client compacts nothing, compact() is unsupported,
//!   and her own delete of the old delivery is refused (policies 1)
//! bob compacts alice's room: his session's policies 2 allow it; both read on
//! ```

mod common;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use common::*;
use jazz::catalogue::{BundleId, CatalogueLens, CataloguePut, Permissions, bundle_id};
use jazz::db::{Db, DbConfig, DbIdentity, SubscriberId, SyncMessage, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::deployment::artifact::json::{self, Json};
use jazz::tools::deployment::artifact::system_tables::{
    COMPACTION_SYSTEM_POLICIES, MEMBERS, SPACE_DELIVERIES, test_fixture_system_tables_version,
};
use jazz::tools::deployment::artifact::{
    LoadedApp, declared_history_version, load, load_app, load_client_encrypted,
};
use jazz::tools::deployment::{
    DeploymentCatalogue, prepare_catalogue_change, prepare_encrypted_deployment,
};
use jazz::tools::{SchemaHash, TablePolicies};
use jazz_e2ee::OsRandom;
use jazz_e2ee::registry::Registry;
use jazz_e2ee_client::host::bridge::JsStore;
use jazz_e2ee_client::host::runtime::{Built, Encryption};
use jazz_e2ee_client::{
    AccountStatus, ClientConfig, ClientError, Compaction, E2eeClient, MemoryStore, Report,
    SpaceKeyState, SpaceWatch,
};

const APP: &str = r#"{
  "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
  "tables": {
    "notes": {
      "columns": { "roomId": "uuid", "body": "bytes" },
      "relations": { "room": { "rel": "rooms", "column": "roomId" } },
      "encryption": { "space": "roomId", "scope": "rooms", "columns": { "body": "string" } }
    },
    "rooms": { "columns": { "name": "string" } }
  }
}
"#;

const MEMBER: &str = "exists __e2ee_members(scopeId = table_id('rooms'), identifier = this.roomId, accountId = session.user)";

fn permissions() -> String {
    serde_json::json!({
        "$schema": "https://jazz.tools/schemas/jazz.permissions.v1.json",
        "tables": {
            "notes": { "read": MEMBER, "insert": MEMBER, "update": "false", "delete": "false" },
            "rooms": {
                "read": MEMBER.replace("this.roomId", "this.id"),
                "insert": "true",
                "update": "$createdBy.account = session.user",
                "delete": "false"
            }
        }
    })
    .to_string()
}

/// The app after its backend moved to the newest system tables and system
/// policies: the first version kept in its history, migrated by Jazz's own
/// steps.
fn later_app() -> String {
    let first = load_app(APP.as_bytes()).unwrap();
    let entries = first
        .encryption()
        .entries(&first.current_hash().to_string())
        .unwrap();
    let history = declared_history_version(first.current_schema(), entries).unwrap();
    let Json::Object(mut fields) = json::parse(APP.as_bytes()).unwrap() else {
        unreachable!()
    };
    fields.extend([
        (
            "systemTablesVersion".into(),
            Json::Number(test_fixture_system_tables_version().to_string()),
        ),
        ("history".into(), Json::object(vec![("first", history)])),
        (
            "migrations".into(),
            json::parse(br#"[{ "from": "first" }]"#).unwrap(),
        ),
        (
            "encryption".into(),
            json::parse(
                format!(r#"{{ "systemPolicies": {COMPACTION_SYSTEM_POLICIES} }}"#).as_bytes(),
            )
            .unwrap(),
        ),
    ]);
    json::print(&Json::Object(fields))
}

/// Publish `app` to `server` through the deploy pipeline the server runs,
/// returning its bundle, which is the one the loader computed.
fn deploy(server: &Db, app: &LoadedApp) -> BundleId {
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

/// One user's device: its runtime, and its database on its own app file,
/// linked to the server pinned to that file's bundle.
struct Device {
    who: AuthorSubject,
    client: Rc<E2eeClient>,
    db: Rc<Db>,
    link: Option<jazz::db::Upstream>,
    session: SubscriberId,
}

fn device(server: &Db, who: AuthorSubject, app: &str, bundle: BundleId, node: u8) -> Device {
    let (schema, migrations, declarations) =
        load_client_encrypted(app.as_bytes(), app_id(), ENVIRONMENT).unwrap();
    let client = block_on(E2eeClient::open(ClientConfig {
        store: Rc::new(MemoryStore::new()),
        declarations: declarations.unwrap(),
        account_id: account_id(who),
        registry: Registry::builtin(),
        random: Box::new(OsRandom),
        device_account: None,
    }))
    .unwrap();
    let config = DbConfig::new(
        JazzSchema::new(&schema).unwrap(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author: who,
        },
    )
    .with_migrations(migrations.schemas, migrations.lenses)
    .with_e2ee(client.hooks());
    let db = block_on(Db::open(config)).unwrap();
    let features = jazz::wire::FEATURE_NONE;
    let (link, session, _) = link_pinned_with(&db, server, who, bundle, None, features, None);
    pump(server, &db);
    assert!(block_on(client.prepare(&db)).unwrap());
    let status = drive(server, &[&db], client.ensure_account(&db)).unwrap();
    assert_eq!(status, AccountStatus::Active);
    Device {
        who,
        client: Rc::new(client),
        db: Rc::new(db),
        link: Some(link),
        session,
    }
}

impl Device {
    fn account(&self) -> Value {
        Value::Uuid(self.who.account_id().unwrap().0)
    }

    fn address(&self, room: uuid::Uuid) -> jazz::e2ee::SpaceAddress {
        let scope = block_on(self.db.table_identity("rooms"))
            .unwrap()
            .unwrap()
            .0;
        jazz::e2ee::SpaceAddress {
            scope_id: scope.to_string(),
            identifier: room.to_string(),
        }
    }

    /// A room with its creator as a member, inserted together: only a
    /// member reads the room, so its creator joins in the same transaction.
    fn new_room(&self, server: &Db, label: Option<&str>) -> uuid::Uuid {
        let room = RowUuid(uuid::Uuid::now_v7());
        let id = jazz::tools::OpenTransactionId::new();
        block_on(self.db.begin_mergeable(id)).unwrap();
        block_on(self.db.tx_ref(id).insert(
            "rooms",
            BTreeMap::from([("name".to_owned(), text("room"))]),
            jazz::db::InsertOptions {
                row_id: Some(room),
                ..Default::default()
            },
        ))
        .unwrap();
        block_on(self.db.tx_ref(id).insert(
            MEMBERS,
            self.member(room.0, self.account(), label),
            Default::default(),
        ))
        .unwrap();
        block_on(self.db.commit_mergeable_handle(id)).unwrap();
        pump(server, &self.db);
        room.0
    }

    /// A member row of `room`, with a `label` when this device's schema
    /// has the later column.
    fn member(
        &self,
        room: uuid::Uuid,
        account: Value,
        label: Option<&str>,
    ) -> BTreeMap<String, Value> {
        let scope = block_on(self.db.table_identity("rooms"))
            .unwrap()
            .unwrap()
            .0;
        let mut cells = BTreeMap::from([
            ("scopeId".to_owned(), Value::Uuid(scope)),
            ("identifier".to_owned(), Value::Uuid(room)),
            ("accountId".to_owned(), account),
        ]);
        if let Some(label) = label {
            cells.insert("label".to_owned(), text(label));
        }
        cells
    }

    fn add_member(&self, server: &Db, room: uuid::Uuid, account: Value, label: Option<&str>) {
        let cells = self.member(room, account, label);
        block_on(self.db.insert(MEMBERS, cells, Default::default())).unwrap();
        pump(server, &self.db);
        assert_eq!(self.db.take_upstream_rejections().len(), 0);
    }

    fn write(&self, server: &Db, room: uuid::Uuid, body: &str) {
        let cells = BTreeMap::from([
            ("roomId".to_owned(), Value::Uuid(room)),
            ("body".to_owned(), text(body)),
        ]);
        drive(
            server,
            &[&self.db],
            host_write(&self.client, &self.db, async || {
                self.db
                    .insert("notes", cells.clone(), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(server, &self.db);
    }

    /// The bodies of `room`'s notes this device reads, sorted.
    fn read(&self, server: &Db, room: uuid::Uuid) -> Vec<Value> {
        let query = Query::from("notes").filter(eq(col("roomId"), lit(Value::Uuid(room))));
        let stream = block_on(
            self.db
                .subscribe(&self.db.prepare_query(&query).unwrap(), Default::default()),
        )
        .unwrap();
        pump(server, &self.db);
        let rows = drive(
            server,
            &[&self.db],
            host_read(&self.client, &self.db, async || {
                let prepared = self.db.prepare_query(&query)?;
                self.db.all(&prepared, local()).await
            }),
        )
        .unwrap();
        drop(stream);
        let mut bodies: Vec<Value> = rows.iter().map(|row| row.cell("body").unwrap()).collect();
        bodies.sort_by_key(|body| format!("{body:?}"));
        bodies
    }

    /// Delivers `room`'s key to its other members, returning how many.
    fn deliver(&self, server: &Db, others: &[&Device], room: uuid::Uuid) -> usize {
        let mut dbs: Vec<&Db> = vec![&self.db];
        dbs.extend(others.iter().map(|device| &*device.db));
        drive(
            server,
            &dbs,
            deliver_for(&self.client, &self.db, &self.address(room)),
        )
        .unwrap()
    }

    /// Rotates `room` to a new version, returning how many deliveries the
    /// rotation wrote.
    fn rotate(&self, server: &Db, room: uuid::Uuid) -> usize {
        drive(
            server,
            &[&self.db],
            self.client.rotate(&self.db, &self.address(room)),
        )
        .unwrap()
    }

    /// The spaces this device watches, synced once.
    fn watch(&self, server: &Db) -> SpaceWatch {
        let mut watch = block_on(self.client.watch_spaces(&self.db)).unwrap();
        self.sync(server, &mut watch);
        watch
    }

    /// A sync of the watched spaces: the runtime's background work, which
    /// after a rotation runs the author's step with no space in use.
    fn sync(&self, server: &Db, watch: &mut SpaceWatch) {
        drive(
            server,
            &[&self.db],
            self.client.sync_spaces(&self.db, watch),
        )
        .unwrap();
    }

    fn compact(&self, server: &Db, room: uuid::Uuid) -> Result<Compaction, ClientError> {
        drive(
            server,
            &[&self.db],
            self.client.compact(&self.db, &self.address(room)),
        )
    }

    fn acquire(&self, server: &Db, room: uuid::Uuid) -> SpaceKeyState {
        drive(
            server,
            &[&self.db],
            self.client.acquire(&self.db, &self.address(room)),
        )
        .unwrap()
    }

    /// The deliveries `from` sent `to` in `room`, one per version, as this
    /// device's replica holds them after a read from the server covers them.
    fn deliveries(
        &self,
        server: &Db,
        room: uuid::Uuid,
        from: &Device,
        to: &Device,
    ) -> BTreeSet<RowUuid> {
        let query = Query::from(SPACE_DELIVERIES)
            .filter(eq(col("identifier"), lit(Value::Uuid(room))))
            .filter(eq(col("senderAccountId"), lit(from.account())))
            .filter(eq(col("recipientAccountId"), lit(to.account())));
        let stream = block_on(
            self.db
                .subscribe(&self.db.prepare_query(&query).unwrap(), Default::default()),
        )
        .unwrap();
        pump(server, &self.db);
        drop(stream);
        all(&self.db, query)
            .unwrap()
            .iter()
            .map(|row| row.row_uuid())
            .collect()
    }
}

fn deliveries_on(server: &Db, room: uuid::Uuid, from: &Device, to: &Device) -> usize {
    all(
        server,
        Query::from(SPACE_DELIVERIES)
            .filter(eq(col("identifier"), lit(Value::Uuid(room))))
            .filter(eq(col("senderAccountId"), lit(from.account())))
            .filter(eq(col("recipientAccountId"), lit(to.account()))),
    )
    .unwrap()
    .len()
}

/// Alice on the first version and Bob on the newest share a room each way;
/// Bob's labelled member rows and later table leave Alice's client
/// working. Delivery compaction runs only where system policies version 2
/// govern: Bob's rotation compacts and Alice's replica drops the deleted
/// delivery cleanly; Alice's client never compacts and her delete is
/// refused; Bob, a member of Alice's room, compacts it under his own
/// session's policies, and both keep reading.
#[test]
fn first_release_and_newest_clients_share_spaces() {
    let first_file = APP.to_owned();
    let later_file = later_app();
    let first = load(first_file.as_bytes(), permissions().as_bytes()).unwrap();
    let later = load(later_file.as_bytes(), permissions().as_bytes()).unwrap();
    assert_ne!(first.current_hash(), later.current_hash());

    let server = block_on(Db::open(DbConfig::new(
        JazzSchema::new(&first.deployment_request(false).schemas[0].1).unwrap(),
        identity(0),
    )))
    .unwrap();
    block_on(server.set_authority()).unwrap();
    let a = deploy(&server, &first);
    let b = deploy(&server, &later);

    let alice = device(&server, account(0xa1), &first_file, a, 1);
    let bob = device(&server, account(0xb0), &later_file, b, 2);
    let fixture = test_fixture_system_tables_version();
    assert_eq!(alice.client.system_tables_version(), Some(1));
    assert_eq!(bob.client.system_tables_version(), Some(fixture));
    // Bob's client has the later table; Alice's never reads it.
    assert_eq!(block_on(bob.client.test_events(&bob.db)).unwrap(), 0);
    assert!(matches!(
        block_on(alice.client.test_events(&alice.db)),
        Err(ClientError::Unsupported(_))
    ));

    // Alice's room: she delivers its key to Bob, and both read both notes.
    let hers = alice.new_room(&server, None);
    alice.write(&server, hers, "from alice");
    alice.add_member(&server, hers, bob.account(), None);
    assert_eq!(alice.deliver(&server, &[&bob], hers), 1);
    assert_eq!(bob.acquire(&server, hers), SpaceKeyState::Held);
    bob.write(&server, hers, "from bob");
    let both = vec![text("from alice"), text("from bob")];
    assert_eq!(bob.read(&server, hers), both);
    assert_eq!(alice.read(&server, hers), both);

    // Bob's room, its member rows labelled with Bob's later column.
    let his = bob.new_room(&server, Some("owner"));
    bob.write(&server, his, "from bob");
    bob.add_member(&server, his, alice.account(), Some("guest"));
    assert_eq!(bob.deliver(&server, &[&alice], his), 1);
    assert_eq!(alice.acquire(&server, his), SpaceKeyState::Held);
    alice.write(&server, his, "from alice");
    assert_eq!(alice.read(&server, his), both);
    assert_eq!(bob.read(&server, his), both);

    // Bob rotates his room. His client, on policies 2, deletes the
    // delivery of the version he replaced once his pass has nothing left
    // to deliver: Alice's replica drops it, and she opens the new version
    // and keeps reading and writing.
    let old = alice.deliveries(&server, his, &bob, &alice);
    assert_eq!(old.len(), 1);
    assert_eq!(bob.rotate(&server, his), 1);
    assert_eq!(deliveries_on(&server, his, &bob, &alice), 2);
    assert_eq!(bob.deliver(&server, &[&alice], his), 0);
    assert_eq!(deliveries_on(&server, his, &bob, &alice), 1);
    let new = alice.deliveries(&server, his, &bob, &alice);
    assert_eq!(new.len(), 1);
    assert!(new.is_disjoint(&old), "alice's replica dropped the old one");
    assert_eq!(alice.acquire(&server, his), SpaceKeyState::Held);
    alice.write(&server, his, "after bob's rotation");
    let three = vec![
        text("after bob's rotation"),
        text("from alice"),
        text("from bob"),
    ];
    assert_eq!(alice.read(&server, his), three);
    assert_eq!(bob.read(&server, his), three);

    // Alice rotates her room. Her client, on policies 1, compacts nothing
    // after the rotation or her pass and reports nothing; `compact` says
    // it is unsupported and touches nothing.
    let reports = observe_reports(&alice.client);
    let old = alice.deliveries(&server, hers, &alice, &bob);
    assert_eq!(old.len(), 1);
    let mut watch = alice.watch(&server);
    assert_eq!(alice.rotate(&server, hers), 1);
    for _ in 0..2 {
        alice.sync(&server, &mut watch);
    }
    assert_eq!(alice.deliver(&server, &[&bob], hers), 0);
    assert_eq!(deliveries_on(&server, hers, &alice, &bob), 2);
    let error = alice.compact(&server, hers).unwrap_err();
    assert!(
        matches!(&error, ClientError::Unsupported(message)
            if message.contains("systemPolicies 2") && message.contains("migrations create")),
        "{error:?}"
    );
    assert_eq!(deliveries_on(&server, hers, &alice, &bob), 2);
    assert!(
        !reports
            .borrow()
            .iter()
            .any(|report| matches!(report, Report::CompactionFailed { .. })),
        "{:?}",
        reports.borrow()
    );

    // Alice deletes the superseded delivery herself: the first policies
    // never allow it, and the server keeps it.
    let sent = *old.first().unwrap();
    block_on(alice.db.delete(SPACE_DELIVERIES, sent, Default::default())).unwrap();
    pump(&server, &alice.db);
    assert_eq!(deliveries_on(&server, hers, &alice, &bob), 2);
    let refused = alice.db.take_upstream_rejections();
    assert!(
        refused
            .iter()
            .any(|rejection| rejection.error.message.contains("never deleted")),
        "{:?}",
        refused
            .iter()
            .map(|rejection| &rejection.error.message)
            .collect::<Vec<_>>()
    );

    // Bob, a member of Alice's room, compacts it: his session's policies 2
    // allow the delete, and both keep reading.
    assert_eq!(bob.acquire(&server, hers), SpaceKeyState::Held);
    assert_eq!(
        bob.compact(&server, hers).unwrap(),
        Compaction {
            deleted: 1,
            complete: true,
            skipped: Default::default(),
        }
    );
    assert_eq!(deliveries_on(&server, hers, &alice, &bob), 1);
    pump(&server, &alice.db);
    assert_eq!(bob.read(&server, hers), both);
    assert_eq!(alice.read(&server, hers), both);
}

/// The app's permissions, with `update` for its notes and `delete` for its
/// rooms, published to `server`.
fn deploy_rules(server: &Db, update: &str, delete: &str) -> BundleId {
    let mut file: serde_json::Value = serde_json::from_str(&permissions()).unwrap();
    file["tables"]["notes"]["update"] = update.into();
    file["tables"]["rooms"]["delete"] = delete.into();
    let app = load(APP.as_bytes(), file.to_string().as_bytes()).unwrap();
    deploy(server, &app)
}

/// What a server that names no permissions sends.
fn unnamed(mut message: SyncMessage) -> SyncMessage {
    if let SyncMessage::Welcome { context, .. } = &mut message {
        *context = None;
    }
    message
}

impl Device {
    /// The connection ends and comes back pinned to `bundle`, the app open
    /// all the while.
    fn reconnect(
        &mut self,
        server: &Db,
        bundle: BundleId,
        claims: Option<BTreeMap<String, Value>>,
    ) {
        self.client.set_online(false);
        self.relink(server, bundle, claims, true);
        pump(server, &self.db);
        self.client.set_online(true);
    }

    /// A new connection in place of this device's, whose server names its
    /// permissions if `named`, and the frames it carries: nothing arrived
    /// on it yet.
    fn relink(
        &mut self,
        server: &Db,
        bundle: BundleId,
        claims: Option<BTreeMap<String, Value>>,
        named: bool,
    ) -> Rc<RefCell<Vec<u8>>> {
        drop(self.link.take());
        server.disconnect_subscriber(self.session);
        let features = jazz::wire::FEATURE_TYPED_ERROR_REASON;
        let (link, session, wire) = link_pinned_with(
            &self.db,
            server,
            self.who,
            bundle,
            claims,
            features,
            (!named).then_some(unnamed as Rewrite),
        );
        (self.link, self.session) = (Some(link), session);
        wire
    }

    /// One pass over the spaces with keys to deliver or rows to repair:
    /// whether the server refused a repair in it.
    fn refused_in_a_pass(&self, server: &Db) -> bool {
        let pass = drive(server, &[&self.db], self.client.deliver_keys(&self.db)).unwrap();
        pump(server, &self.db);
        pass.iter().any(|(_, result)| match result {
            Ok(_) => false,
            Err(ClientError::Database(error)) => {
                assert_eq!(error.reason, Some(jazz::db::Reason::AuthorizationDenied));
                true
            }
            Err(error) => panic!("{error:?}"),
        })
    }
}

/// Alice's room, where bob wrote first: the server refused his first note
/// with the room's root, and stored his second, which only he reads. He
/// holds the room's real key and has tried no repair yet. The bundle he is
/// pinned to lets nobody update a note.
fn stuck_note() -> (Db, Device, Device, uuid::Uuid, BundleId) {
    stuck_notes(1)
}

/// [`stuck_note`] with `count` notes that only bob reads.
fn stuck_notes(count: usize) -> (Db, Device, Device, uuid::Uuid, BundleId) {
    let app = load(APP.as_bytes(), permissions().as_bytes()).unwrap();
    let schema = JazzSchema::new(&app.deployment_request(false).schemas[0].1).unwrap();
    let server = block_on(Db::open(DbConfig::new(schema, identity(0)))).unwrap();
    block_on(server.set_authority()).unwrap();
    let bundle = deploy(&server, &app);
    let alice = device(&server, account(0xa1), APP, bundle, 1);
    let mut bob = device(&server, account(0xb0), APP, bundle, 2);
    bob.reconnect(&server, bundle, None);
    let room = alice.new_room(&server, None);
    alice.add_member(&server, room, bob.account(), None);
    assert_eq!(bob.read(&server, room), vec![]);
    bob.client.set_online(false);
    for body in std::iter::once("refused").chain(std::iter::repeat_n("stuck", count)) {
        let cells = BTreeMap::from([
            ("roomId".to_owned(), Value::Uuid(room)),
            ("body".to_owned(), text(body)),
        ]);
        block_on(host_write(&bob.client, &bob.db, async || {
            bob.db
                .insert("notes", cells.clone(), Default::default())
                .await
        }))
        .unwrap();
    }
    bob.client.set_online(true);
    pump(&server, &bob.db);
    assert_eq!(all(&server, Query::from("notes")).unwrap().len(), count);
    alice.write(&server, room, "from alice");
    assert_eq!(alice.deliver(&server, &[&bob], room), 1);
    pump(&server, &bob.db);
    assert_eq!(bob.acquire(&server, room), SpaceKeyState::Held);
    (server, alice, bob, room, bundle)
}

/// Contract: an app that stays open tries a refused repair again once when
/// its connection comes back under permissions it was not refused under.
///
/// ```text
/// alice ──root, delivery──► bob's repair ✗ refused
/// bob reconnects: the same permissions      ─► nothing tried
///                 others that still refuse  ─► tried once
///                 either of them again      ─► nothing tried
///                 ones that allow it        ─► repaired, alice reads it
/// ```
#[test]
fn an_open_app_repairs_its_rows_once_new_permissions_allow_it() {
    use jazz_e2ee_client::RepairState::{Refused, Repaired};
    let (server, alice, mut bob, room, first) = stuck_note();
    let reports = observe_reports(&bob.client);
    let told = || -> Vec<jazz_e2ee_client::RepairState> {
        let reports = reports.borrow();
        let repair = |report: &Report| match report {
            Report::RowUnreadableToOthers { repair, .. } => Some(*repair),
            _ => None,
        };
        reports.iter().filter_map(repair).collect()
    };
    assert!(bob.refused_in_a_pass(&server));
    assert!(!bob.refused_in_a_pass(&server));
    bob.reconnect(&server, first, None);
    assert!(!bob.refused_in_a_pass(&server), "the same permissions");

    let creator = "$createdBy.account = session.user";
    let second = deploy_rules(&server, "false", creator);
    bob.reconnect(&server, second, None);
    assert!(bob.refused_in_a_pass(&server), "new permissions: one try");
    assert!(!bob.refused_in_a_pass(&server), "and only one");
    for bundle in [first, second, first, second] {
        bob.reconnect(&server, bundle, None);
        assert!(!bob.refused_in_a_pass(&server), "refused under both");
    }
    assert_eq!(alice.read(&server, room), vec![text("from alice")]);
    assert_eq!(told(), [Refused], "told once");

    let third = deploy_rules(&server, creator, creator);
    bob.reconnect(&server, third, None);
    assert!(!bob.refused_in_a_pass(&server));
    let both = vec![text("from alice"), text("stuck")];
    assert_eq!(alice.read(&server, room), both);
    assert_eq!(bob.read(&server, room), both);
    assert_eq!(told(), [Refused, Repaired], "and that it no longer holds");
}

/// Contract: a connection whose permissions or claims are other ones each
/// time it comes back cannot keep a refused repair going: after eight
/// refusals the passes try again only ten minutes after the last. Nor do
/// such claims use the tries up: permissions that allow the repair are
/// found then. An explicit call never waits.
#[test]
fn changing_claims_neither_loop_a_refused_repair_nor_end_it() {
    let (server, alice, mut bob, room, bundle) = stuck_note();
    bob.client.advance_settle_clock(Duration::ZERO);
    let claims = |turn: usize| {
        let turn = text(&turn.to_string());
        Some(BTreeMap::from([("turn".to_owned(), turn)]))
    };
    let refused = |bob: &mut Device, turns: std::ops::Range<usize>| {
        turns
            .filter(|turn| {
                bob.reconnect(&server, bundle, claims(*turn));
                bob.refused_in_a_pass(&server)
            })
            .count()
    };
    assert_eq!(refused(&mut bob, 0..12), 8);
    let address = bob.address(room);
    let explicit = bob.client.repair_space(&bob.db, &address);
    assert!(drive(&server, &[&bob.db], explicit).is_err());

    let minute = Duration::from_secs(60);
    bob.client.advance_settle_clock(9 * minute);
    assert_eq!(refused(&mut bob, 12..14), 0);
    bob.client.advance_settle_clock(minute);
    // The first pass after a wait may only check the room's key again.
    assert_eq!(refused(&mut bob, 14..18), 1, "one more after ten minutes");

    let creator = "$createdBy.account = session.user";
    let allowed = deploy_rules(&server, creator, creator);
    bob.reconnect(&server, allowed, claims(18));
    assert!(!bob.refused_in_a_pass(&server));
    assert_eq!(alice.read(&server, room).len(), 1, "it waits");
    bob.client.advance_settle_clock(10 * minute);
    for _ in 0..2 {
        assert!(!bob.refused_in_a_pass(&server));
    }
    assert_eq!(alice.read(&server, room).len(), 2);
}

/// Contract: a repair refused under known permissions is not tried again
/// over a connection whose server names none: it could be the same ones.
#[test]
fn a_refused_repair_waits_while_the_permissions_are_unknown() {
    let (server, _alice, mut bob, _room, bundle) = stuck_note();
    assert!(bob.refused_in_a_pass(&server));
    bob.client.set_online(false);
    bob.relink(&server, bundle, None, false);
    pump(&server, &bob.db);
    assert_eq!(bob.db.upstream_context(), None);
    bob.client.set_online(true);
    assert!(!bob.refused_in_a_pass(&server));
}

/// Contract: a refusal that the client takes in after the permissions
/// changed counts for the ones the attempt began under, however far the
/// attempt was: the next pass repairs the row.
#[test]
fn a_refusal_taken_in_after_new_permissions_counts_for_the_old_ones() {
    let creator = "$createdBy.account = session.user";
    let mut late = 0;
    for steps in 0..12 {
        let (server, alice, mut bob, room, _) = stuck_note();
        let allowed = deploy_rules(&server, creator, creator);
        let (client, db) = (Rc::clone(&bob.client), Rc::clone(&bob.db));
        let mut pass = Box::pin(client.deliver_keys(&db));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut poll = || pass.as_mut().poll(&mut cx);
        let mut ended = None;
        for _ in 0..steps {
            if let std::task::Poll::Ready(done) = poll() {
                ended = Some(done);
                break;
            }
            pump(&server, &db);
        }
        if ended.is_some() {
            break;
        }
        // The client was never told that it was offline in between.
        bob.relink(&server, allowed, None, true);
        pump(&server, &db);
        let done = drive(&server, &[&db], std::future::poll_fn(|_| poll())).unwrap();
        late += usize::from(done.iter().any(|(_, result)| result.is_err()));
        assert!(!bob.refused_in_a_pass(&server));
        assert_eq!(alice.read(&server, room).len(), 2, "after {steps} steps");
    }
    assert!(late > 0, "no attempt was refused after the change");
}

/// An app that runs with a device and has a room open. Like the real hosts
/// it ticks and drives only when frames arrive or its runtime asks.
struct OpenApp {
    runtime: Rc<Encryption>,
    device: Device,
    asked: Rc<Cell<bool>>,
    wire: Rc<RefCell<Vec<u8>>>,
}

impl OpenApp {
    fn new(device: Device, room: uuid::Uuid) -> Self {
        // Time passes only where the test says so.
        device.client.advance_settle_clock(Duration::ZERO);
        let store = Rc::new(JsStore::default());
        let asked = Rc::new(Cell::new(true));
        let ask = Rc::clone(&asked);
        store.set_wake(Box::new(move || ask.set(true)));
        let built = Built {
            spaces: serde_json::json!({}),
            client: Rc::clone(&device.client),
            reports: Rc::default(),
        };
        let runtime = Encryption::new(built, store, Rc::clone(&device.db));
        runtime.use_space(true, "rooms".to_owned(), room.to_string());
        Self {
            runtime,
            device,
            asked,
            wire: Rc::default(),
        }
    }

    /// The connection comes back pinned to `bundle`: what follows (see
    /// [`OpenApp::rest`]).
    fn reconnect(&mut self, server: &Db, bundle: BundleId) -> Vec<&'static str> {
        self.runtime.set_online(false);
        self.wire = self.device.relink(server, bundle, None, true);
        self.runtime.set_online(true);
        self.device.client.take_work_for_test();
        self.rest(server)
    }

    /// Everything still to do happens, the waits of retries included: the
    /// passes and background steps the runtime ran.
    fn rest(&self, server: &Db) -> Vec<&'static str> {
        for _ in 0..4 {
            self.settle(server);
            let wait = Duration::from_secs(10);
            self.device.client.advance_settle_clock(wait);
            self.asked.set(true);
        }
        let work = self.device.client.take_work_for_test();
        work.into_iter().map(|(kind, _)| kind).collect()
    }

    fn settle(&self, server: &Db) {
        let mut seen = 0;
        for _ in 0..500 {
            block_on(server.tick()).unwrap();
            let arrived = self.wire.borrow().len() > seen;
            if !self.asked.replace(false) && !arrived {
                // Or in a background step that a test holds.
                let stage = self.runtime.state()["stage"].clone();
                assert!(stage == "idle" || stage == "background pass", "{stage}");
                return;
            }
            block_on(self.device.db.tick()).unwrap();
            seen = self.wire.borrow().len();
            self.runtime.drive();
        }
        panic!("it never rests: {}", self.runtime.state());
    }
}

/// Contract: the same for a room the app has open, whose key watch covers
/// it, with the app's own runtime doing the work. A reconnect with no
/// refused repair to try again adds no pass over the room.
///
/// ```text
/// bob's app, the room open: repair ✗ refused
/// reconnects: the same permissions      ─► no work for the room
///             others that still refuse  ─► one try; again: no work
///             ones that allow it        ─► repaired, alice reads it
///             the same again            ─► no work for the room
/// ```
#[test]
fn a_running_app_repairs_an_open_room_once_new_permissions_allow_it() {
    use jazz_e2ee_client::RepairState::{Refused, Repaired};
    let (server, alice, bob, room, first) = stuck_note();
    let mut app = OpenApp::new(bob, room);
    let reports = observe_reports(&app.device.client);
    let refusals = || {
        let reports = reports.borrow();
        let failed = |report: &&Report| matches!(report, Report::DeliveryFailed { .. });
        reports.iter().filter(failed).count()
    };
    let told = || -> Vec<jazz_e2ee_client::RepairState> {
        let reports = reports.borrow();
        let repair = |report: &Report| match report {
            Report::RowUnreadableToOthers { repair, .. } => Some(*repair),
            _ => None,
        };
        reports.iter().filter_map(repair).collect()
    };
    app.reconnect(&server, first);
    assert_eq!(told(), [Refused], "refused at the start");
    let before = refusals();
    let none: [&str; 0] = [];
    assert_eq!(app.reconnect(&server, first), none);

    let creator = "$createdBy.account = session.user";
    let second = deploy_rules(&server, "false", creator);
    assert!(app.reconnect(&server, second).contains(&"background"));
    assert_eq!(refusals(), before + 1, "new permissions: one try");
    for bundle in [second, first, second] {
        assert_eq!(app.reconnect(&server, bundle), none);
    }
    assert_eq!(refusals(), before + 1);
    assert_eq!(alice.read(&server, room), vec![text("from alice")]);

    // After a pause the client checks the room's key first.
    let hour = Duration::from_secs(3_600);
    app.device.client.advance_settle_clock(hour);
    let third = deploy_rules(&server, creator, creator);
    // The row cannot be repaired yet: that is no try, and it stays due.
    app.device.client.hold_repair_of_for_test(Some("notes"));
    assert!(app.reconnect(&server, third).contains(&"background"));
    assert_eq!(told(), [Refused]);
    app.device.client.hold_repair_of_for_test(None);
    app.rest(&server);
    assert_eq!(refusals(), before + 1);
    assert_eq!(told(), [Refused, Repaired]);
    let both = vec![text("from alice"), text("stuck")];
    assert_eq!(alice.read(&server, room), both);
    for bundle in [third, first] {
        assert_eq!(app.reconnect(&server, bundle), none, "nothing to repair");
    }
    app.runtime.stop();
}

/// Contract: a retry that was queued under new permissions, but did not run
/// before the connection came back under the old ones, is queued again when
/// the new ones return.
#[test]
fn a_retry_missed_under_new_permissions_comes_when_they_return() {
    let creator = "$createdBy.account = session.user";
    let (server, alice, bob, room, first) = stuck_note();
    let mut app = OpenApp::new(bob, room);
    app.reconnect(&server, first);
    let allowed = deploy_rules(&server, creator, creator);
    app.device.client.hold_background_steps_for_test(true);
    assert!(app.reconnect(&server, allowed).contains(&"background"));
    app.device.client.hold_background_steps_for_test(false);
    app.reconnect(&server, first);
    assert_eq!(alice.read(&server, room).len(), 1);
    app.reconnect(&server, allowed);
    assert_eq!(alice.read(&server, room).len(), 2);
    app.runtime.stop();
}

/// Contract: a repair cut short after some refusals goes on under other
/// permissions with every row at once, those refused under the first ones
/// too.
#[test]
fn rows_refused_under_other_permissions_are_tried_again() {
    let creator = "$createdBy.account = session.user";
    for begun in 1..8 {
        let (server, alice, bob, room, _) = stuck_notes(4);
        let allowed = deploy_rules(&server, creator, creator);
        let mut app = OpenApp::new(bob, room);
        let turn = || {
            block_on(server.tick()).unwrap();
            block_on(app.device.db.tick()).unwrap();
            app.runtime.drive();
        };
        // Four notes, two, two, then each: refused one after the other.
        let (mut turns, mut repairs) = (0, 0);
        app.device.client.take_work_for_test();
        while repairs < begun {
            turn();
            let work = app.device.client.take_work_for_test();
            repairs += work.iter().filter(|(kind, _)| *kind == "repair").count();
            turns += 1;
            assert!(turns < 500, "{repairs} repairs begin");
        }
        let work = app.reconnect(&server, allowed);
        let again = work.iter().filter(|kind| **kind == "repair").count();
        assert_eq!(again, 1, "after {begun}: {work:?}");
        assert_eq!(alice.read(&server, room).len(), 1 + 4, "after {begun}");
        app.runtime.stop();
    }
}

/// Contract: a runtime whose repair was cut short rests while the server has
/// not named the connection's permissions, or names none.
#[test]
fn a_cut_repair_lets_the_runtime_rest_until_the_permissions_are_known() {
    for named in [true, false] {
        let (server, alice, bob, room, bundle) = stuck_note();
        let creator = "$createdBy.account = session.user";
        let allowed = deploy_rules(&server, creator, creator);
        let mut app = OpenApp::new(bob, room);
        app.device.client.hold_repair_of_for_test(Some("notes"));
        app.reconnect(&server, bundle);
        app.runtime.set_online(false);
        app.wire = app.device.relink(&server, allowed, None, named);
        app.runtime.set_online(true);
        // No frame of the new connection arrives yet.
        let mut turns = 0;
        while app.asked.replace(false) {
            block_on(app.device.db.tick()).unwrap();
            app.runtime.drive();
            turns += 1;
            assert!(turns < 100, "it never rests: {}", app.runtime.state());
        }
        app.settle(&server);
        app.device.client.hold_repair_of_for_test(None);
        for _ in 0..4 {
            app.rest(&server);
        }
        if named {
            assert_eq!(alice.read(&server, room).len(), 2);
        }
        app.runtime.stop();
    }
}
