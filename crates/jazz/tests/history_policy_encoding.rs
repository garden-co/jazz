//! The stored form of a table's history rule (`readHistory`, SPEC 7.6):
//! `TablePolicies.history` and the `SelfRead` / `AtVersion` policy nodes,
//! an additive extension of the permissions bundle encoding
//! `jazz-bundle-v1`. A table without a history rule keeps its bytes and
//! its bundle ID; a declared rule is pinned byte for byte, with the
//! SHA-256 of its canonical form.

use std::collections::BTreeMap;

use jazz::catalogue::{Permissions, bundle_id, canonical_json};
use jazz::tools::{HistoryPolicy, PolicyExpr, SchemaHash, TableName, TablePolicies};

fn sha256_hex(bytes: &[u8]) -> String {
    jazz_types::sha256::hash(bytes)
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn todos(history: HistoryPolicy) -> Permissions {
    BTreeMap::from([(
        TableName::from("todos"),
        TablePolicies::new()
            .with_select(PolicyExpr::eq_session("owner", vec!["user".into()]))
            .with_insert(PolicyExpr::True)
            .with_history(history),
    )])
}

/// The bundle of `a_bundle_without_address_nodes_keeps_its_id`: an omitted
/// history rule leaves it as it was.
#[test]
fn a_bundle_without_a_history_rule_keeps_its_id() {
    let id = bundle_id(
        &SchemaHash::from_bytes([7; 32]),
        &todos(HistoryPolicy::Omitted),
    )
    .unwrap();
    assert_eq!(
        id.to_hex(),
        "6b4e0d78391af9b552f8799503b6eb2e9b822cf81072233edd2c23635e2e5d29"
    );
}

/// Each history rule's canonical form, and the length and SHA-256 of the
/// canonical bundle definition holding it; each gives the bundle a new ID.
#[test]
fn the_canonical_bundle_form_of_each_history_rule_is_pinned() {
    let omitted = bundle_id(
        &SchemaHash::from_bytes([7; 32]),
        &todos(HistoryPolicy::Omitted),
    )
    .unwrap();
    for (history, canonical, length, digest) in [
        (
            HistoryPolicy::None,
            r#""None""#,
            290,
            "029940e38c580bf2ee5b1039aa472eb3b6986322f2963fead3b1e51fa819de4e",
        ),
        (
            HistoryPolicy::All,
            r#""All""#,
            289,
            "090000e973bf0424d3283f454c6f5c217634dfff59a571d1c77463356501b9ee",
        ),
        (
            HistoryPolicy::Rule(PolicyExpr::SelfRead),
            r#"{"Rule":{"type":"SelfRead"}}"#,
            312,
            "101dc0d9967c4e43e0eb93cf267d0a4b6729082aa5667eb89bc6a0daf8830752",
        ),
        (
            HistoryPolicy::Rule(HistoryPolicy::current_and_historical_access()),
            r#"{"Rule":{"exprs":[{"type":"SelfRead"},{"expr":{"type":"SelfRead"},"type":"AtVersion"}],"type":"And"}}"#,
            385,
            "10c5943dfd7488d1d25367009aafef403648cd659104e0110f970fe2bde3485d",
        ),
    ] {
        let stored = canonical_json(&history).unwrap();
        assert_eq!(stored, canonical);
        let permissions = todos(history);
        let id = bundle_id(&SchemaHash::from_bytes([7; 32]), &permissions).unwrap();
        assert_ne!(id, omitted, "{canonical}");
        let bundle = canonical_json(&permissions).unwrap();
        assert!(
            bundle.contains(&format!(r#""history":{canonical}"#)),
            "{bundle}"
        );
        assert_eq!(bundle.len(), length, "{canonical}");
        assert_eq!(sha256_hex(bundle.as_bytes()), digest, "{canonical}");
    }
}
