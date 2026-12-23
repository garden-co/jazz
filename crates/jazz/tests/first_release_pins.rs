//! The first release's E2EE system tables and the policies Jazz derives for
//! them are frozen: shipped clients and backends compute the same schema
//! hash, bundle id and deploy body as the server only while they stay the
//! same. A change belongs in a later version, which leaves these pins as
//! they are.
//!
//! The app in `fixtures/first_release/` is a copy of the encrypted BandChat
//! example's two generated files. It records no system tables version, so it
//! stays on the first release's. The other fixtures are what the loader and
//! `derive_e2ee_policies` gave for it at that release.
//!
//! The app in `fixtures/two_space_tables/` has two space tables, so the pins
//! also cover rules that name every space table, and their order.
//!
//! Version 2 of the system policies (`encryption.systemPolicies: 2`) is
//! released too, and frozen the same way: its pins are in
//! `fixtures/system_policies_2/` and the two-space-table app's
//! `derived_rules_v2.json`.
//!
//! These pins compare against stored hashes and bytes, not behaviour seen
//! through a client, because those exact values are the contract. Core's own
//! write guards are in neither, so the last tests pin what they refuse.

use std::collections::BTreeMap;

use jazz::db::{
    AccountRegistryView, Db, DbConfig, DbIdentity, DeleteOptions, InsertOptions, RestoreOptions,
    UpdateOptions, WriteIdentity, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::records::Value;
use jazz::tools::deployment::artifact::{
    LoadedApp, load,
    system_tables::{
        ACCOUNT_IDENTITIES, ACCOUNT_ROOTS, DEVICE_REQUESTS, MEMBERS, SPACE_DELIVERIES,
        derive_e2ee_policies, is_system_table, with_e2ee_fragment,
    },
};
use jazz::tools::public_schema::EncryptionSettings;
use jazz::tools::{ColumnType, OpenTransactionId, Schema, SchemaHash};

use crate::common;

const APP: &[u8] = include_bytes!("fixtures/first_release/jazz.app.json");
const PERMISSIONS: &[u8] = include_bytes!("fixtures/first_release/jazz.permissions.json");
const DERIVED_RULES: &str = include_str!("fixtures/first_release/derived_rules.json");
const DEPLOY_BODY: &str = include_str!("fixtures/first_release/deploy_body.bytes");
const TWO_SPACES_APP: &str = include_str!("fixtures/two_space_tables/jazz.app.json");
const TWO_SPACES_PERMISSIONS: &[u8] =
    include_bytes!("fixtures/two_space_tables/jazz.permissions.json");
const TWO_SPACES_DERIVED_RULES: &str =
    include_str!("fixtures/two_space_tables/derived_rules_v1.json");
const V2_DERIVED_RULES: &str = include_str!("fixtures/system_policies_2/derived_rules.json");
const V2_DEPLOY_BODY: &str = include_str!("fixtures/system_policies_2/deploy_body.bytes");
const V2_TWO_SPACES_DERIVED_RULES: &str =
    include_str!("fixtures/two_space_tables/derived_rules_v2.json");

const CHANGED: &str = "The first release's E2EE system tables or their derived rules were changed. \
    They are frozen: add a later version instead, and do not update this pin.";

const V2_CHANGED: &str = "Version 2 of the E2EE system policies, or the rules Jazz derives \
    under it, was changed. A released version is frozen: add a later version instead, and do \
    not update this pin.";

fn app() -> LoadedApp {
    load(APP, PERMISSIONS)
        .unwrap_or_else(|error| panic!("{CHANGED} The app no longer loads: {error}"))
}

/// `app` with `encryption` set to `settings`, its tables left exactly as
/// written.
fn with_settings(app: &str, settings: serde_json::Value) -> String {
    app.replacen(
        r#""tables""#,
        &format!(r#""encryption": {settings}, "tables""#),
        1,
    )
}

/// The app with two space tables, under system policies `version`.
fn two_spaces_app(version: u32, changed: &str) -> LoadedApp {
    let app = with_settings(
        TWO_SPACES_APP,
        serde_json::json!({ "systemPolicies": version }),
    );
    load(app.as_bytes(), TWO_SPACES_PERMISSIONS)
        .unwrap_or_else(|error| panic!("{changed} The app no longer loads: {error}"))
}

/// The first-release app under system policies version 2.
fn version_2_app() -> LoadedApp {
    let app = with_settings(
        std::str::from_utf8(APP).unwrap(),
        serde_json::json!({ "systemPolicies": 2 }),
    );
    load(app.as_bytes(), PERMISSIONS)
        .unwrap_or_else(|error| panic!("{V2_CHANGED} The app no longer loads: {error}"))
}

/// The rules Jazz derives for `app`'s system tables under system policies
/// `version`, whether or not it allows account resets.
fn derived_rules(app: &LoadedApp, version: u32, changed: &str) -> serde_json::Value {
    let entries = app
        .encryption()
        .entries(&app.current_hash().to_string())
        .expect("the app declares encryption");
    let rules = |allow_account_reset| {
        let settings = EncryptionSettings {
            allow_account_reset,
            system_policies: version,
            ..Default::default()
        };
        derive_e2ee_policies(app.current_schema(), entries, &settings)
            .unwrap_or_else(|error| panic!("{changed} {error}"))
    };
    serde_json::json!({
        "default": rules(false),
        "allowAccountReset": rules(true),
    })
}

/// `derived` is the pinned JSON, table by table.
fn assert_rules_pinned(derived: &serde_json::Value, pinned: &str, changed: &str, app: &str) {
    let pinned: serde_json::Value = serde_json::from_str(pinned).unwrap();
    for (settings, tables) in pinned.as_object().unwrap() {
        for (table, policies) in tables.as_object().unwrap() {
            assert_eq!(
                &derived[settings][table], policies,
                "{changed} App {app}, table {table}, settings {settings}."
            );
        }
    }
    assert!(
        *derived == pinned,
        "{changed} App {app}: a table gained rules."
    );
}

fn assert_body_pinned(app: &LoadedApp, pinned: &str, changed: &str) {
    let body = serde_json::to_string(&app.deployment_body(false)).unwrap();
    assert!(
        body == pinned,
        "{changed} The deploy body differs from byte {}.",
        body.bytes()
            .zip(pinned.bytes())
            .take_while(|(a, b)| a == b)
            .count()
    );
}

/// Alice's first-release app gets the same system tables, columns and
/// indexes from every later Jazz.
#[test]
fn the_first_release_system_tables_are_frozen() {
    assert_eq!(
        SchemaHash::compute(&with_e2ee_fragment(&Schema::new())).to_hex(),
        "a7dce973ed418b758e864ad4528e8f1543d879ab7670ee3d1be66c96c61d9f9a",
        "{CHANGED}"
    );
}

/// Alice's first-release app gets the same system table policies, whether or
/// not it allows account resets; so does Bob's app, whose rules name two
/// space tables, in the same order.
#[test]
fn the_first_release_derived_rules_are_frozen() {
    assert_rules_pinned(
        &derived_rules(&app(), 1, CHANGED),
        DERIVED_RULES,
        CHANGED,
        "first_release",
    );
    assert_rules_pinned(
        &derived_rules(&two_spaces_app(1, CHANGED), 1, CHANGED),
        TWO_SPACES_DERIVED_RULES,
        CHANGED,
        "two_space_tables",
    );
}

/// Alice's backend and the server agree on the same permissions bundle after
/// either is upgraded; so do Bob's, whose app has two space tables.
#[test]
fn a_first_release_app_keeps_its_bundle_id() {
    assert_eq!(
        app().bundle().to_hex(),
        "cbd27adcec30c24dc684de011a348cd4e4e603b4267173ac94fc60cff6f85261",
        "{CHANGED}"
    );
    assert_eq!(
        two_spaces_app(1, CHANGED).bundle().to_hex(),
        "4abf7a1fa6cfc9c970815be44dcc27a8c014f0b27095e82eabd620be55b11e05",
        "{CHANGED} App two_space_tables."
    );
}

/// Alice's backend publishes the same bytes at startup after a Jazz upgrade.
#[test]
fn a_first_release_app_keeps_its_deploy_body() {
    assert_body_pinned(&app(), DEPLOY_BODY, CHANGED);
}

/// Alice's app on system policies version 2 gets the same system table
/// policies from every later Jazz, whether or not it allows account
/// resets; so does Bob's, with two space tables.
#[test]
fn version_2_derived_rules_are_frozen() {
    assert_rules_pinned(
        &derived_rules(&version_2_app(), 2, V2_CHANGED),
        V2_DERIVED_RULES,
        V2_CHANGED,
        "first_release",
    );
    assert_rules_pinned(
        &derived_rules(&two_spaces_app(2, V2_CHANGED), 2, V2_CHANGED),
        V2_TWO_SPACES_DERIVED_RULES,
        V2_CHANGED,
        "two_space_tables",
    );
}

/// Alice's and Bob's backends on version 2 and the server agree on the same
/// permissions bundle after either is upgraded.
#[test]
fn a_version_2_app_keeps_its_bundle_id() {
    assert_eq!(
        version_2_app().bundle().to_hex(),
        "c4a23f961d7794ce89f681ec6673d3f9562ae590c7a8dac39a2662f2e817018e",
        "{V2_CHANGED}"
    );
    assert_eq!(
        two_spaces_app(2, V2_CHANGED).bundle().to_hex(),
        "a0339cfb5b2acc282a36dfb7766f878ff0ecf9d0e7392d1cf5e5360b8b51a506",
        "{V2_CHANGED} App two_space_tables."
    );
}

/// Alice's backend on version 2 publishes the same bytes at startup after a
/// Jazz upgrade.
#[test]
fn a_version_2_app_keeps_its_deploy_body() {
    assert_body_pinned(&version_2_app(), V2_DEPLOY_BODY, V2_CHANGED);
}

const GUARD_CHANGED: &str = "A write guard the first release relies on for its E2EE system tables \
    was changed. Version 1 is frozen: add a later version instead, and do not update this pin.";

type Cells = BTreeMap<String, Value>;

fn open(schema: &Schema) -> Db {
    block_on(Db::open_history_complete(DbConfig::new(
        common::compile_schema(schema),
        DbIdentity {
            node: NodeUuid::from_bytes([1; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap()
}

fn new_row() -> RowUuid {
    RowUuid(uuid::Uuid::new_v4())
}

/// Nobody changes or removes a row of Alice's first-release app's system
/// tables, key deliveries included: not even the system, which no policy
/// binds, so core alone refuses. Member rows can be deleted (that is how a
/// member leaves), but not updated or written back.
#[test]
fn first_release_system_rows_stay_immutable() {
    let app = app();
    let db = open(app.current_schema());
    let tables: Vec<_> = app
        .current_schema()
        .iter()
        .filter(|(name, _)| is_system_table(name.as_str()))
        .collect();
    assert!(
        tables
            .iter()
            .any(|(name, _)| name.as_str() == SPACE_DELIVERIES),
        "{GUARD_CHANGED}"
    );
    for (name, table) in tables {
        let name = name.as_str();
        let cells: Cells = table
            .columns
            .columns
            .iter()
            .filter(|column| !column.nullable)
            .map(|column| {
                let value = match column.column_type {
                    ColumnType::Uuid => Value::Uuid(uuid::Uuid::new_v4()),
                    ColumnType::Text => Value::String("x".to_owned()),
                    ColumnType::Bytea => Value::Bytes(vec![1]),
                    ColumnType::BigInt => Value::I64(1),
                    ref other => panic!("{GUARD_CHANGED} {name} has a {other:?} column"),
                };
                (column.name_str().to_owned(), value)
            })
            .collect();
        let row = new_row();
        block_on(db.insert(
            name,
            cells.clone(),
            InsertOptions {
                row_id: Some(row),
                ..Default::default()
            },
        ))
        .unwrap();

        let error = block_on(db.update(name, row, cells.clone(), UpdateOptions::default()))
            .err()
            .unwrap_or_else(|| panic!("{GUARD_CHANGED} A row of {name} was updated."));
        assert!(
            error.message.contains("never updated"),
            "{GUARD_CHANGED} {name}: {error:?}"
        );
        let deleted = block_on(db.delete(name, row, DeleteOptions::default()));
        if name != MEMBERS {
            let error = deleted
                .err()
                .unwrap_or_else(|| panic!("{GUARD_CHANGED} A row of {name} was deleted."));
            assert!(
                error.message.contains("never deleted"),
                "{GUARD_CHANGED} {name}: {error:?}"
            );
            continue;
        }
        deleted.unwrap_or_else(|error| {
            panic!("{GUARD_CHANGED} A member row could not be deleted: {error:?}")
        });
        for content in [Some(cells), None] {
            let error = block_on(db.restore(name, row, content, RestoreOptions::default()))
                .err()
                .unwrap_or_else(|| panic!("{GUARD_CHANGED} A member row was restored."));
            assert!(
                error.message.contains("never restored"),
                "{GUARD_CHANGED} {name}: {error:?}"
            );
        }
    }
}

/// The account registry: the accounts a device-account identity founded, and
/// those founded for another app's audience.
struct Registry {
    device_founded: Vec<jazz::account_registry::AccountId>,
    other_audience: Vec<jazz::account_registry::AccountId>,
}

impl AccountRegistryView for Registry {
    fn founded_by_device_account<'a>(
        &'a self,
        _store: &'a jazz::storage::Storage,
        account: jazz::account_registry::AccountId,
    ) -> futures::future::LocalBoxFuture<'a, Result<Option<bool>, String>> {
        Box::pin(async move { Ok(Some(self.device_founded.contains(&account))) })
    }

    fn founded_for_another_audience<'a>(
        &'a self,
        _store: &'a jazz::storage::Storage,
        account: jazz::account_registry::AccountId,
    ) -> futures::future::LocalBoxFuture<'a, Result<bool, String>> {
        Box::pin(async move { Ok(self.other_audience.contains(&account)) })
    }
}

/// Commit `writes` as one unit in `who`'s session.
fn commit_as(
    db: &Db,
    who: AuthorSubject,
    writes: Vec<(&str, RowUuid, Cells)>,
) -> Result<(), String> {
    let id = OpenTransactionId::new();
    block_on(db.begin_mergeable(id)).unwrap();
    for (table, row, cells) in writes {
        let staged = block_on(db.tx_ref(id).insert(
            table,
            cells,
            InsertOptions {
                row_id: Some(row),
                identity: WriteIdentity::session(who, Default::default()),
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
}

fn cells<const N: usize>(pairs: [(&str, Value); N]) -> Cells {
    pairs
        .into_iter()
        .map(|(column, value)| (column.to_owned(), value))
        .collect()
}

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn blob() -> Value {
    Value::Bytes(vec![1])
}

/// Insert `who`'s device request, returning the device id.
fn device(db: &Db, who: AuthorSubject) -> RowUuid {
    let device = new_row();
    let request = cells([
        ("publicKey", blob()),
        ("mechanism", text("m")),
        ("version", Value::I64(1)),
        ("signingPublicKey", blob()),
        ("signingMechanism", text("s")),
        ("signingVersion", Value::I64(1)),
        ("nonceCommitment", blob()),
    ]);
    commit_as(db, who, vec![(DEVICE_REQUESTS, device, request)]).expect("a device request");
    device
}

/// Insert `who`'s account identity of `generation` and its root of `kind`.
fn identity(
    db: &Db,
    who: AuthorSubject,
    device: RowUuid,
    generation: i64,
    kind: &str,
) -> Result<(), String> {
    let account = who.account_id().unwrap().0;
    let epoch = Value::Uuid(uuid::Uuid::new_v4());
    let row = if generation == 0 {
        RowUuid(account)
    } else {
        new_row()
    };
    let identity = cells([
        ("ledgerVersion", Value::I64(1)),
        ("generation", Value::I64(generation)),
        ("deviceId", Value::Uuid(device.0)),
        ("epochId", epoch.clone()),
        ("envelope", blob()),
        ("verification", blob()),
    ]);
    let root = cells([
        ("ledgerVersion", Value::I64(1)),
        ("generation", Value::I64(generation)),
        ("accountId", Value::Uuid(account)),
        ("deviceId", Value::Uuid(device.0)),
        ("epochId", epoch),
        ("kind", text(kind)),
    ]);
    commit_as(
        db,
        who,
        vec![
            (ACCOUNT_IDENTITIES, row, identity),
            (ACCOUNT_ROOTS, new_row(), root),
        ],
    )
}

/// What core checks of account records beside their policies: Alice's root
/// names how her account was founded and her reset follows the generation
/// before it; Bob, whose account a device-account identity founded, never
/// resets; Carol, whose account was founded for another app, gets no records.
/// The app allows resets here, so the policies alone would admit every
/// refused write.
///
/// ```text
/// alice ── gen 0 "device-account" ✗, "app" ✓; gen 2 ✗; gen 1 ✓
/// bob   ── gen 0 "app" ✗, "device-account" ✓; gen 1 ✗
/// carol ── gen 0 ✗
/// ```
#[test]
fn first_release_account_records_keep_cores_checks() {
    let app = app();
    let entries = app
        .encryption()
        .entries(&app.current_hash().to_string())
        .unwrap();
    let settings = EncryptionSettings {
        allow_account_reset: true,
        ..Default::default()
    };
    let mut schema = app.current_schema().clone();
    let system = derive_e2ee_policies(&schema, entries, &settings).unwrap();
    for (table, policies) in app.permissions().clone().into_iter().chain(system) {
        schema.get_mut(&table).unwrap().policies = policies;
    }
    let db = open(&schema);
    let [alice, bob, carol] =
        [0xa1, 0xb0, 0xc0].map(|byte| AuthorSubject::for_test_bytes([byte; 16]));
    db.set_account_registry(std::rc::Rc::new(Registry {
        device_founded: vec![bob.account_id().unwrap()],
        other_audience: vec![carol.account_id().unwrap()],
    }));
    let admitted = |result: Result<(), String>, what: &str| {
        result.unwrap_or_else(|error| panic!("{GUARD_CHANGED} Refused {what}: {error}"));
    };
    let refused = |result: Result<(), String>, what: &str| {
        assert!(result.is_err(), "{GUARD_CHANGED} Admitted {what}.");
    };

    let phone = device(&db, alice);
    refused(
        identity(&db, alice, phone, 0, "device-account"),
        "a root naming the wrong founder",
    );
    admitted(identity(&db, alice, phone, 0, "app"), "a first identity");
    refused(
        identity(&db, alice, phone, 2, "app"),
        "a reset that skips a generation",
    );
    admitted(identity(&db, alice, phone, 1, "app"), "a reset");

    let phone = device(&db, bob);
    refused(
        identity(&db, bob, phone, 0, "app"),
        "a root hiding a device-account founder",
    );
    admitted(
        identity(&db, bob, phone, 0, "device-account"),
        "a device-founded account's first identity",
    );
    refused(
        identity(&db, bob, phone, 1, "device-account"),
        "a reset of a device-founded account",
    );

    let phone = device(&db, carol);
    refused(
        identity(&db, carol, phone, 0, "app"),
        "an account founded for another audience",
    );
}
