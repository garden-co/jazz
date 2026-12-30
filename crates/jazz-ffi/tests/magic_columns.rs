//! jazz-ffi v2: reading magic columns (`$createdAt`, `$createdBy`, …)
//! through `select`, as TS's `select("$createdAt", …)`.

mod common;

use common::*;
use jazz_ffi::{JazzError, JazzHandle};
use serde_json::json;

#[test]
fn select_reads_when_and_by_whom_a_row_was_written() {
    let jazz = JazzHandle::open(json!({ "app": KITCHEN_APP }).to_string()).unwrap();
    let before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    jazz.insert(
        "things".into(),
        json!({ "label": "a", "count": 1, "flag": true, "tags": [] }).to_string(),
    )
    .unwrap();
    let read = |select: serde_json::Value| {
        parse(
            &jazz
                .one(json!({ "table": "things", "select": select }).to_string())
                .unwrap()
                .unwrap(),
        )
    };
    let row = read(json!([
        "label",
        "$createdAt",
        "$updatedAt",
        "$createdBy",
        "$updatedBy"
    ]));
    assert_eq!(row["label"], "a");
    assert!(row.get("count").is_none());
    let created = row["$createdAt"].as_u64().expect("$createdAt in ms");
    assert!(created + 5_000 >= before, "{row}");
    assert!(row["$updatedAt"].as_u64().unwrap() >= created);
    let author = &row["$createdBy"];
    assert!(author["account"].is_string(), "{row}");
    assert_eq!(row["$updatedBy"], *author);

    // `*` with magic columns: every column and those.
    let row = read(json!(["*", "$createdAt"]));
    assert_eq!(row["count"], 1);
    assert!(row["$createdAt"].is_u64());
    // Without asking, rows carry none.
    let row = read(json!(["*"]));
    assert!(row.get("$createdAt").is_none());

    // Ordered by when they were created.
    jazz.insert(
        "things".into(),
        json!({ "label": "b", "count": 2, "flag": true, "tags": [] }).to_string(),
    )
    .unwrap();
    let rows: Vec<serde_json::Value> = serde_json::from_str(
        &jazz
            .all(
                json!({ "table": "things", "orderBy": [{ "column": "$createdAt", "direction": "desc" }],
                        "select": ["label", "$createdAt"] })
                .to_string(),
            )
            .unwrap(),
    )
    .unwrap();
    let labels: Vec<_> = rows.iter().map(|r| r["label"].clone()).collect();
    assert_eq!(labels, [json!("b"), json!("a")]);

    match jazz.all(json!({ "table": "things", "select": ["$canRead"] }).to_string()) {
        Err(JazzError::Refused { reason }) => {
            assert!(reason.contains("selecting $canRead"), "{reason}")
        }
        other => panic!("expected Refused, got {other:?}"),
    }
}
