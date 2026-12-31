//! jazz-ffi v2: a float crosses the JSON interface without changing.

#[allow(dead_code)]
#[path = "../../jazz-app/tests/relay/mod.rs"]
mod relay;

use std::sync::Arc;

use jazz_app_support::{AppFiles, AppId, Backend, Config, Jazz};
use jazz_ffi::{JazzHandle, generate_device_key};
use serde_json::{Value, json};

/// Floats that serde_json's own parser reads as their neighbour. In
/// ascending order, as the shortest text that names each.
const RANKS: [&str; 3] = [
    "7.972877146661437e-10",
    "9.798104955800101e-10",
    "0.43295284981322557",
];

const APP: &str = r#"{ "format": 1, "tables": { "tasks": { "columns": {
    "rank": "float",
    "ranks": { "array": "float" },
    "meta": { "json": true },
    "preset": { "json": true, "default": { "rank": 7.972877146661437e-10 } }
} } } }"#;

fn open() -> Arc<JazzHandle> {
    JazzHandle::open(json!({ "app": APP, "storage": "memory" }).to_string()).unwrap()
}

// Rows are written, read and compared as text: a parser in the test could
// hide a change.
fn task(rank: &str) -> String {
    format!(r#"{{"rank":{rank},"ranks":[{rank},1],"meta":{{"a \"b\"":[{rank},null]}}}}"#)
}

fn assert_holds(row: &str, rank: &str) {
    for part in [
        format!(r#""rank":{rank},"#),
        format!(r#""ranks":[{rank},1.0]"#),
        format!(r#""meta":{{"a \"b\"":[{rank},null]}}"#),
    ] {
        assert!(row.contains(&part), "no {part} in {row}");
    }
}

fn id(row: &str) -> String {
    let row: Value = serde_json::from_str(row).unwrap();
    row["id"].as_str().unwrap().to_owned()
}

/// A float a host reads back is the one it wrote, in a float column, a list
/// and a JSON column, inserted or updated.
#[test]
fn a_float_reads_back_exactly() {
    let jazz = open();
    let row = jazz.insert("tasks".into(), task("0.5")).unwrap();
    for rank in RANKS {
        assert_holds(&jazz.insert("tasks".into(), task(rank)).unwrap(), rank);
        jazz.update("tasks".into(), id(&row), task(rank)).unwrap();
        let read = jazz
            .one(json!({ "table": "tasks", "where": [{ "column": "id", "op": "eq", "value": id(&row) }] }).to_string())
            .unwrap()
            .unwrap();
        assert_holds(&read, rank);
    }
}

/// Filtering by a float a host read finds its row, and paging past the row
/// moves on.
#[test]
fn a_float_filters_and_pages_exactly() {
    let jazz = open();
    let ids = RANKS.map(|rank| id(&jazz.insert("tasks".into(), task(rank)).unwrap()));
    let ids_of = |page: &str| -> Vec<String> {
        let rows: Vec<Value> = serde_json::from_str(page).unwrap();
        rows.iter().map(|row| id(&row.to_string())).collect()
    };
    for (rank, id) in RANKS.iter().zip(&ids) {
        for filter in [
            format!(r#""op":"eq","value":{rank}"#),
            format!(r#""op":"in","value":[{rank}]"#),
        ] {
            let query = format!(r#"{{"table":"tasks","where":[{{"column":"rank",{filter}}}]}}"#);
            assert_eq!(
                ids_of(&jazz.all(query).unwrap()),
                std::slice::from_ref(id),
                "{filter}"
            );
        }
    }

    let mut seen = Vec::new();
    let mut cursor = String::new();
    // One page more than there are rows, so that a repeated page shows.
    for _ in 0..=RANKS.len() {
        let page = jazz
            .all(format!(
                r#"{{"table":"tasks","orderBy":[{{"column":"rank"}}],"limit":1{cursor}}}"#
            ))
            .unwrap();
        seen.extend(ids_of(&page));
        let row = page
            .strip_prefix('[')
            .and_then(|page| page.strip_suffix(']'));
        match row {
            Some(row) if !row.is_empty() => cursor = format!(r#","cursor":{row}"#),
            _ => break,
        }
    }
    assert_eq!(seen, ids);
}

/// A JSON column's default holds the float its schema names.
#[test]
fn a_json_default_keeps_its_float() {
    let row = open().insert("tasks".into(), task("0.5")).unwrap();
    let preset = format!(r#""preset":{{"rank":{}}}"#, RANKS[0]);
    assert!(row.contains(&preset), "no {preset} in {row}");
}

/// A policy compares with the float it is written with: of two floats next to
/// each other, alice reads the row that holds the policy's and not the other.
///
/// ```
/// backend ──publishes "rank = 0.43295284981322557"──► core
/// alice ──inserts both rows, reads──► app endpoint (relay) ──► core
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_compares_with_the_float_it_names() {
    const WRITTEN: &str = "0.43295284981322557";
    const NEIGHBOUR: &str = "0.4329528498132256";
    let permissions = json!({ "format": 1, "tables": { "tasks": {
        "read": format!("rank = {WRITTEN}"), "insert": "true",
    } } });

    let app_id = AppId::random();
    let server = jazz_server::JazzServer::builder()
        .with_app_id(app_id)
        .start()
        .await
        .unwrap();
    let files = AppFiles::new(APP.as_bytes().to_vec(), None)
        .with_permissions(permissions.to_string().into_bytes());
    let backend = Jazz::open(
        files,
        Config::new(app_id)
            .server(server.base_url())
            .backend(Backend::new(
                server.backend_secret(),
                server.admin_secret(),
                "floats",
            )),
    )
    .await
    .unwrap();
    let relay = relay::start(
        &server.base_url(),
        app_id,
        server.backend_secret(),
        server.admin_secret(),
        backend.bundle().unwrap(),
    )
    .await;
    let alice = json!({
        "app": APP, "appId": app_id.to_string(), "serverUrl": relay.endpoint, "contract": 2,
        "auth": { "deviceKey": generate_device_key().unwrap() },
    });

    let rows = tokio::task::spawn_blocking(move || {
        let alice = JazzHandle::open(alice.to_string()).unwrap();
        for rank in [WRITTEN, NEIGHBOUR] {
            alice.insert("tasks".into(), task(rank)).unwrap();
        }
        alice.wait_for_sync("global".into()).unwrap();
        alice
            .all_at(json!({ "table": "tasks" }).to_string(), "remote".into())
            .unwrap()
    })
    .await
    .unwrap();
    assert_holds(&rows, WRITTEN);
    assert!(!rows.contains(NEIGHBOUR), "{rows}");
}
