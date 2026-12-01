//! The version of the policies Jazz derives for its system tables
//! (`encryption.systemPolicies` in `jazz.app.json`). A first-release app
//! omits it and keeps that release's bundle; a later version changes the
//! bundle and not the schema hash, so both bundles stay live on one store;
//! a version this build does not know is refused, never derived as another.
//!
//! ```text
//! app (no systemPolicies) ── bundle cbd27a… (the first release's)
//! app (systemPolicies: 1) ── bundle cbd27a… , same deploy body
//! app (systemPolicies: 2) ── same schema hash, bundle B; A and B both pin
//! app (systemPolicies: 9) ── "upgrade the loader" / "upgrade the server"
//! ```
//!
//! Version 2 lets a member delete a key delivery its recipient has
//! superseded (delivery compaction). Core refuses that delete under
//! version 1, before any policy.

use std::collections::BTreeMap;

use jazz::catalogue::{BundleId, CataloguePut, Permissions, bundle_id};
use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, FileOptions, InsertOptions, WriteIdentity, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::records::Value;
use jazz::tools::deployment::artifact::system_tables::{
    COMPACTION_SYSTEM_POLICIES, MEMBERS, SPACE_DELIVERIES, SPACE_SUCCESSORS, derive_e2ee_policies,
};
use jazz::tools::deployment::artifact::{LoadedApp, load, load_backend};
use jazz::tools::deployment::{
    DeploymentCatalogue, prepare_catalogue_change, prepare_encrypted_deployment,
};
use jazz::tools::public_schema::{EncryptionSettings, TablePolicies};
use jazz::tools::{Schema, SchemaHash};

use crate::common;

#[path = "common/duplex_transport.rs"]
mod duplex_transport;

const APP: &str = include_str!("fixtures/first_release/jazz.app.json");
const PERMISSIONS: &[u8] = include_bytes!("fixtures/first_release/jazz.permissions.json");
const DEPLOY_BODY: &str = include_str!("fixtures/first_release/deploy_body.bytes");
const FIRST_RELEASE_BUNDLE: &str =
    "cbd27adcec30c24dc684de011a348cd4e4e603b4267173ac94fc60cff6f85261";

/// The first-release app with `encryption` set to `settings`, its tables
/// left exactly as written.
fn app_file(settings: serde_json::Value) -> String {
    APP.replacen(
        r#""tables""#,
        &format!(r#""encryption": {settings}, "tables""#),
        1,
    )
}

fn app_at(settings: serde_json::Value) -> Result<LoadedApp, String> {
    load(app_file(settings).as_bytes(), PERMISSIONS).map_err(|error| error.to_string())
}

/// Alice's app names the first version, or none: its backend computes the
/// first release's bundle and publishes the same bytes either way.
#[test]
fn the_first_system_policies_version_keeps_the_first_release_bundle() {
    for settings in [
        serde_json::json!({}),
        serde_json::json!({ "systemPolicies": 1 }),
    ] {
        let app = app_at(settings.clone()).unwrap();
        assert_eq!(app.bundle().to_hex(), FIRST_RELEASE_BUNDLE, "{settings}");
        let body = serde_json::to_string(&app.deployment_body(false)).unwrap();
        assert!(body == DEPLOY_BODY, "{settings}: the deploy body changed");
    }
}

/// Alice's app moves to a later version: the same schema hash, another
/// bundle. Settings the file does not state are written out unchanged.
#[test]
fn a_later_system_policies_version_changes_the_bundle_not_the_schema() {
    let first = app_at(serde_json::json!({})).unwrap();
    let later =
        app_at(serde_json::json!({ "systemPolicies": COMPACTION_SYSTEM_POLICIES })).unwrap();
    assert_eq!(first.current_hash(), later.current_hash());
    assert_ne!(first.bundle(), later.bundle());
    let body = later.deployment_body(false);
    assert_eq!(
        body["encryption"]["settings"]["systemPolicies"],
        COMPACTION_SYSTEM_POLICIES
    );
    assert!(
        first.deployment_body(false)["encryption"]["settings"]
            .get("systemPolicies")
            .is_none()
    );
}

fn config(schema: &Schema) -> DbConfig {
    DbConfig::new(
        common::compile_schema(schema),
        DbIdentity {
            node: NodeUuid::from_bytes([0; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )
}

/// Publish `app` to `server` through the deploy pipeline the server runs,
/// returning its bundle.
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
        bundles: vec![(hash, permissions.clone(), 1)],
        ..Default::default()
    };
    let change = prepare_catalogue_change(&prepared, &rows, put).unwrap();
    block_on(server.apply_catalogue(change)).unwrap();
    bundle_id(&hash, &permissions).unwrap()
}

fn pin(server: &Db, bundle: BundleId) -> Result<(), String> {
    let (_client, server_side) = duplex_transport::duplex();
    block_on(server.accept_pinned_subscriber(
        server_side,
        AuthorSubject::for_test_bytes([0x55; 16]),
        None,
        Some(bundle),
    ))
    .map(|_| ())
    .map_err(|e| e.to_string())
}

/// Bob's server runs Alice's backend at the first version while a canary
/// runs the later one: both bundles are the ones the loaders computed, and
/// sessions pin to either.
#[test]
fn both_system_policies_versions_stay_live_on_one_store() {
    let first = app_at(serde_json::json!({})).unwrap();
    let later =
        app_at(serde_json::json!({ "systemPolicies": COMPACTION_SYSTEM_POLICIES })).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let server = block_on(Db::open_at(
        config(&first.deployment_request(false).schemas[0].1),
        &dir.path().join("core.sqlite"),
        FileOptions::default(),
    ))
    .unwrap();
    block_on(server.set_authority()).unwrap();
    let a = deploy(&server, &first);
    let b = deploy(&server, &later);
    assert_eq!(a, first.bundle());
    assert_eq!(b, later.bundle());
    assert_eq!(pin(&server, a), Ok(()));
    assert_eq!(pin(&server, b), Ok(()));
}

/// The app's relations as its generated bindings embed them.
fn relations() -> serde_json::Value {
    let app: serde_json::Value = serde_json::from_str(APP).unwrap();
    let relations = app["tables"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(table, fields)| {
            let relations = fields["relations"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(name, relation)| {
                    let bound = match relation.get("rel") {
                        Some(one) => {
                            serde_json::json!({ "one": one, "column": relation["column"] })
                        }
                        None => serde_json::json!({
                            "many": relation["reverse"],
                            "relation": relation["relation"],
                        }),
                    };
                    (name.clone(), bound)
                })
                .collect::<serde_json::Map<_, _>>();
            (table.clone(), serde_json::Value::Object(relations))
        })
        .collect::<serde_json::Map<_, _>>();
    serde_json::Value::Object(relations)
}

/// A version newer than this Jazz knows is unsupported, not invalid: the
/// loaders and the deploy refuse it with their own typed refusal, which
/// callers tell from a malformed file by its kind, not its prose. Each says
/// what to upgrade: a backend that loads its generated bindings is told to
/// upgrade the loader, not the server. A value that is no version is
/// refused as invalid.
#[test]
fn an_unknown_system_policies_version_is_refused_as_unsupported() {
    use jazz::tools::deployment::DeploymentError;
    use jazz::tools::deployment::artifact::ArtifactErrorKind;
    let newest = jazz::tools::deployment::artifact::system_tables::latest_system_policies();
    let unknown = newest + 1;
    let error = load(
        app_file(serde_json::json!({ "systemPolicies": unknown })).as_bytes(),
        PERMISSIONS,
    )
    .unwrap_err();
    assert_eq!(
        error.kind(),
        ArtifactErrorKind::UnsupportedSystemPolicies,
        "{error}"
    );
    for value in [
        serde_json::json!(0),
        serde_json::json!(-1),
        serde_json::json!(1.5),
        serde_json::json!("2"),
    ] {
        let error = load(
            app_file(serde_json::json!({ "systemPolicies": value })).as_bytes(),
            PERMISSIONS,
        )
        .unwrap_err();
        assert_eq!(error.kind(), ArtifactErrorKind::Refused, "{value}: {error}");
    }

    let app = app_at(serde_json::json!({})).unwrap();
    let body = app.deployment_body(false);
    let mut declared = body["encryption"].clone();
    declared["settings"]["systemPolicies"] = unknown.into();
    let bindings = serde_json::json!({
        "schema": {
            "current": app.current_hash().to_string(),
            "schemas": body["schemas"],
            "migrations": body["migrations"],
            "encryption": declared,
        },
        "relations": relations(),
    })
    .to_string();
    let mut supported = serde_json::from_str::<serde_json::Value>(&bindings).unwrap();
    supported["schema"]["encryption"] = body["encryption"].clone();
    load_backend(supported.to_string().as_bytes(), PERMISSIONS)
        .unwrap_or_else(|error| panic!("the bindings load at a known version: {error}"));
    let error = load_backend(bindings.as_bytes(), PERMISSIONS).unwrap_err();
    assert_eq!(
        error.kind(),
        ArtifactErrorKind::UnsupportedSystemPolicies,
        "{error}"
    );
    assert!(error.to_string().contains("upgrade the loader"), "{error}");
    let entries = app
        .encryption()
        .entries(&app.current_hash().to_string())
        .unwrap();
    let settings = EncryptionSettings {
        system_policies: unknown,
        ..Default::default()
    };
    let error = derive_e2ee_policies(app.current_schema(), entries, &settings).unwrap_err();
    assert!(
        error.contains("upgrade Jazz") && !error.contains("server"),
        "{error}"
    );

    let mut encryption = app.encryption().clone();
    encryption.settings.system_policies = unknown;
    let error = prepare_encrypted_deployment(
        &DeploymentCatalogue::default(),
        app.deployment_request(false),
        &encryption,
    )
    .unwrap_err();
    assert!(
        matches!(
            error,
            DeploymentError::UnsupportedSystemPolicies { version, newest: n }
                if version == unknown && n == newest
        ),
        "{error:?}"
    );
}

/// System policies apply to Jazz's system tables, which only an app with
/// encrypted tables has. On a plaintext app a version newer than this Jazz
/// is refused as unsupported, as on any app, and any other version than
/// the first is refused as invalid, by the deploy and the loader alike.
#[test]
fn a_plaintext_app_takes_no_system_policies_version() {
    use jazz::tools::deployment::DeploymentError;
    use jazz::tools::deployment::artifact::ArtifactErrorKind;
    const PLAIN: &str = r#"{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
        "tables": { "notes": { "columns": { "title": "string" } } } }"#;
    const OPEN: &[u8] = br#"{ "$schema": "https://jazz.tools/schemas/jazz.permissions.v1.json",
        "tables": { "notes": { "read": "true" } } }"#;
    let plain = load(PLAIN.as_bytes(), OPEN).unwrap();
    let newest = jazz::tools::deployment::artifact::system_tables::latest_system_policies();
    let deploy = |version: u32| {
        let mut encryption = plain.encryption().clone();
        encryption.settings.system_policies = version;
        prepare_encrypted_deployment(
            &DeploymentCatalogue::default(),
            plain.deployment_request(false),
            &encryption,
        )
    };
    assert!(matches!(
        deploy(17),
        Err(DeploymentError::UnsupportedSystemPolicies { version: 17, newest: n }) if n == newest
    ));
    assert!(matches!(
        deploy(COMPACTION_SYSTEM_POLICIES),
        Err(DeploymentError::InvalidSchema { .. })
    ));
    assert!(deploy(1).is_ok());

    let with = |settings: &str| {
        PLAIN.replacen(
            r#""tables""#,
            &format!(r#""encryption": {settings}, "tables""#),
            1,
        )
    };
    let kind = |settings: &str| {
        load(with(settings).as_bytes(), OPEN)
            .map(|_| ())
            .map_err(|e| e.kind())
    };
    assert_eq!(
        kind(r#"{ "systemPolicies": 17 }"#),
        Err(ArtifactErrorKind::UnsupportedSystemPolicies)
    );
    assert_eq!(
        kind(&format!(
            r#"{{ "systemPolicies": {COMPACTION_SYSTEM_POLICIES} }}"#
        )),
        Err(ArtifactErrorKind::Refused)
    );
    assert_eq!(kind(r#"{ "systemPolicies": 1 }"#), Ok(()));
}

/// A declarations map that names the plaintext app's own schema with no
/// entries declares no encryption, as an absent one does: the deploy
/// still refuses version 2 for the app, and still takes version 1.
#[test]
fn an_empty_declaration_does_not_make_a_plaintext_app_encrypted() {
    use jazz::tools::deployment::DeploymentError;
    const PLAIN: &str = r#"{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
        "tables": { "notes": { "columns": { "title": "string" } } } }"#;
    const OPEN: &[u8] = br#"{ "$schema": "https://jazz.tools/schemas/jazz.permissions.v1.json",
        "tables": { "notes": { "read": "true" } } }"#;
    let plain = load(PLAIN.as_bytes(), OPEN).unwrap();
    let deploy = |version: u32| {
        let request = plain.deployment_request(false);
        let mut encryption = plain.encryption().clone();
        encryption.settings.system_policies = version;
        encryption
            .versions
            .insert(request.target_schema_hash.to_string(), BTreeMap::new());
        prepare_encrypted_deployment(&DeploymentCatalogue::default(), request, &encryption)
    };
    let refused = deploy(COMPACTION_SYSTEM_POLICIES);
    assert!(
        matches!(
            &refused,
            Err(DeploymentError::InvalidSchema { reason, .. })
                if reason.contains("without encrypted tables")
        ),
        "{refused:?}"
    );
    assert!(deploy(1).is_ok());
}

/// The settings decoders refuse a key they do not know, so a release before
/// a new setting refuses it rather than deploying without it: this
/// release's refuses a later one's, as the first release's refuses
/// `systemPolicies`.
#[test]
fn a_setting_the_decoders_do_not_know_is_refused() {
    let error = serde_json::from_value::<EncryptionSettings>(serde_json::json!({
        "systemPolicies": 1,
        "laterSetting": true,
    }))
    .unwrap_err();
    assert!(
        error.to_string().contains("unknown field `laterSetting`"),
        "{error}"
    );
    let error = app_at(serde_json::json!({ "laterSetting": true })).unwrap_err();
    assert!(error.contains("laterSetting"), "{error}");

    /// The first release's settings decoder.
    #[derive(Debug, serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    #[allow(dead_code)]
    struct FirstRelease {
        #[serde(default)]
        allow_account_reset: bool,
        #[serde(default)]
        mechanisms: Option<serde_json::Value>,
    }
    let body = app_at(serde_json::json!({ "systemPolicies": COMPACTION_SYSTEM_POLICIES }))
        .unwrap()
        .deployment_body(false);
    let error =
        serde_json::from_value::<FirstRelease>(body["encryption"]["settings"].clone()).unwrap_err();
    assert!(
        error.to_string().contains("unknown field `systemPolicies`"),
        "{error}"
    );
}

type Cells = BTreeMap<String, Value>;

/// The app's schema with the system policies of `version` attached.
fn policed(app: &LoadedApp, version: u32) -> Schema {
    let entries = app
        .encryption()
        .entries(&app.current_hash().to_string())
        .unwrap();
    let settings = EncryptionSettings {
        system_policies: version,
        ..Default::default()
    };
    let mut schema = app.current_schema().clone();
    let system = derive_e2ee_policies(&schema, entries, &settings).unwrap();
    for (table, policies) in app.permissions().clone().into_iter().chain(system) {
        schema.get_mut(&table).unwrap().policies = policies;
    }
    schema
}

fn insert(db: &Db, table: &str, cells: Cells) -> RowUuid {
    block_on(db.insert(table, cells, InsertOptions::default()))
        .unwrap()
        .row_uuid()
}

fn delete(db: &Db, table: &str, row: RowUuid, who: AuthorSubject) -> Result<(), String> {
    block_on(db.delete(
        table,
        row,
        DeleteOptions {
            identity: WriteIdentity::Session(who),
            ..Default::default()
        },
    ))
    .map(drop)
    .map_err(|error| error.message)
}

/// Alice and Bob are members of a space at version k0; Alice rotated it to
/// k1 (an ordinary rotation) and sent Bob both versions. Under the first
/// version nobody deletes a delivery: core refuses before any policy. Under
/// version 2 any member deletes Bob's superseded k0 delivery, and nobody
/// deletes his current k1 one.
///
/// ```text
///                    bob's k0 (superseded)     bob's k1 (current)
/// version 1          ✗ never deleted           ✗ never deleted
/// version 2          ✓ by bob or alice         ✗ not allowed
/// ```
#[test]
fn key_deliveries_are_deleted_only_under_a_version_that_allows_it() {
    let app = app_at(serde_json::json!({})).unwrap();
    let [alice, bob] = [0xa1, 0xb0].map(|byte| AuthorSubject::for_test_bytes([byte; 16]));
    let id = |who: AuthorSubject| Value::Uuid(who.account_id().unwrap().0);
    for version in [1, COMPACTION_SYSTEM_POLICIES] {
        let db = block_on(Db::open_history_complete(config(&policed(&app, version)))).unwrap();
        let (scope, space) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
        let at = |mut cells: Cells| {
            cells.insert("scopeId".to_owned(), Value::Uuid(scope));
            cells.insert("identifier".to_owned(), Value::Uuid(space));
            cells
        };
        for who in [alice, bob] {
            insert(
                &db,
                MEMBERS,
                at(Cells::from([("accountId".to_owned(), id(who))])),
            );
        }
        let [k0, k1] = [(); 2].map(|()| Value::Uuid(uuid::Uuid::new_v4()));
        let random = || Value::Uuid(uuid::Uuid::new_v4());
        insert(
            &db,
            SPACE_SUCCESSORS,
            at(Cells::from([
                ("predecessor".to_owned(), k0.clone()),
                ("historyEpochId".to_owned(), k0.clone()),
                ("epochId".to_owned(), k1.clone()),
                ("authorAccountId".to_owned(), id(alice)),
                ("authorDeviceId".to_owned(), random()),
                ("authorEpochId".to_owned(), random()),
                ("verification".to_owned(), Value::Bytes(vec![1])),
                ("history".to_owned(), Value::Bytes(vec![1])),
                ("accountEnvelope".to_owned(), Value::Bytes(vec![1])),
                ("signature".to_owned(), Value::Bytes(vec![1])),
            ])),
        );
        let [old, current] = [k0, k1].map(|epoch| {
            insert(
                &db,
                SPACE_DELIVERIES,
                at(Cells::from([
                    ("keyEpochId".to_owned(), epoch),
                    ("senderAccountId".to_owned(), id(alice)),
                    ("recipientAccountId".to_owned(), id(bob)),
                    ("recipientAccountEpochId".to_owned(), random()),
                    ("envelope".to_owned(), Value::Bytes(vec![1])),
                ])),
            )
        });
        if version == 1 {
            for (row, who) in [(old, alice), (old, bob), (current, alice), (current, bob)] {
                let error = delete(&db, SPACE_DELIVERIES, row, who).unwrap_err();
                assert!(error.contains("never deleted"), "{error}");
            }
        } else {
            for who in [alice, bob] {
                let error = delete(&db, SPACE_DELIVERIES, current, who).unwrap_err();
                assert!(!error.contains("never deleted"), "{error}");
            }
            delete(&db, SPACE_DELIVERIES, old, bob).unwrap();
        }
    }
}
