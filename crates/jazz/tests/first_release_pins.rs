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
//! These tests compare against stored hashes and bytes, not behaviour seen
//! through a client, because those exact values are the contract.

use jazz::tools::deployment::artifact::{
    LoadedApp, load,
    system_tables::{derive_e2ee_policies, with_e2ee_fragment},
};
use jazz::tools::public_schema::EncryptionSettings;
use jazz::tools::{Schema, SchemaHash};

const APP: &[u8] = include_bytes!("fixtures/first_release/jazz.app.json");
const PERMISSIONS: &[u8] = include_bytes!("fixtures/first_release/jazz.permissions.json");
const DERIVED_RULES: &str = include_str!("fixtures/first_release/derived_rules.json");
const DEPLOY_BODY: &str = include_str!("fixtures/first_release/deploy_body.bytes");

const CHANGED: &str = "The first release's E2EE system tables or their derived rules were changed. \
    They are frozen: add a later version instead, and do not update this pin.";

fn app() -> LoadedApp {
    load(APP, PERMISSIONS)
        .unwrap_or_else(|error| panic!("{CHANGED} The app no longer loads: {error}"))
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
/// not it allows account resets.
#[test]
fn the_first_release_derived_rules_are_frozen() {
    let app = app();
    let entries = app
        .encryption()
        .entries(&app.current_hash().to_string())
        .expect("the app declares encryption");
    let rules = |allow_account_reset| {
        let settings = EncryptionSettings {
            allow_account_reset,
            ..Default::default()
        };
        derive_e2ee_policies(app.current_schema(), entries, &settings)
            .unwrap_or_else(|error| panic!("{CHANGED} {error}"))
    };
    let derived = serde_json::json!({
        "default": rules(false),
        "allowAccountReset": rules(true),
    });
    let pinned: serde_json::Value = serde_json::from_str(DERIVED_RULES).unwrap();
    for (settings, tables) in pinned.as_object().unwrap() {
        for (table, policies) in tables.as_object().unwrap() {
            assert_eq!(
                &derived[settings][table], policies,
                "{CHANGED} Table {table}, settings {settings}."
            );
        }
    }
    assert!(derived == pinned, "{CHANGED} A table gained rules.");
}

/// Alice's backend and the server agree on the same permissions bundle after
/// either is upgraded.
#[test]
fn a_first_release_app_keeps_its_bundle_id() {
    assert_eq!(
        app().bundle().to_hex(),
        "cbd27adcec30c24dc684de011a348cd4e4e603b4267173ac94fc60cff6f85261",
        "{CHANGED}"
    );
}

/// Alice's backend publishes the same bytes at startup after a Jazz upgrade.
#[test]
fn a_first_release_app_keeps_its_deploy_body() {
    let body = serde_json::to_string(&app().deployment_body(false)).unwrap();
    assert!(
        body == DEPLOY_BODY,
        "{CHANGED} The deploy body differs from byte {}.",
        body.bytes()
            .zip(DEPLOY_BODY.bytes())
            .take_while(|(a, b)| a == b)
            .count()
    );
}
