//! jazz-ffi `where`: `startsWith`/`endsWith`, and OR groups, read the way
//! TS's `where` reads them (`jazz::query::where_condition`).

mod common;

use common::*;
use jazz_ffi::{JazzError, JazzHandle};
use serde_json::{Value, json};

fn titles_where(jazz: &JazzHandle, show: &str, conditions: Value) -> Vec<String> {
    let mut conditions = conditions.as_array().unwrap().clone();
    conditions.push(json!({ "column": "showId", "op": "eq", "value": show }));
    let mut titles = titles(&parse(
        &jazz
            .all(json!({ "table": "tasks", "where": conditions }).to_string())
            .unwrap(),
    ));
    titles.sort();
    titles
}

/// A local StagePlan client filters its tasks by title prefix and suffix,
/// and by an OR group next to an ordinary condition; a malformed group is
/// refused rather than dropped.
#[test]
fn affix_conditions_and_or_groups_filter_rows() {
    let jazz = JazzHandle::open(client_config()).unwrap();
    let show = parse(&jazz.insert("shows".into(), show(nil_uuid())).unwrap())["id"]
        .as_str()
        .unwrap()
        .to_owned();
    for (title, rank) in [("Rig lights", 1.0), ("Rig sound", 2.0), ("Open doors", 3.0)] {
        jazz.insert("tasks".into(), task(&show, title, rank))
            .unwrap();
    }

    assert_eq!(
        titles_where(
            &jazz,
            &show,
            json!([{ "column": "title", "op": "startsWith", "value": "Rig" }])
        ),
        ["Rig lights", "Rig sound"]
    );
    assert_eq!(
        titles_where(
            &jazz,
            &show,
            json!([{ "column": "title", "op": "endsWith", "value": "doors" }])
        ),
        ["Open doors"]
    );
    // Byte-wise: case matters.
    assert!(
        titles_where(
            &jazz,
            &show,
            json!([{ "column": "title", "op": "startsWith", "value": "rig" }])
        )
        .is_empty()
    );

    let either = json!([
        { "column": "rank", "op": "gt", "value": 1.0 },
        { "or": [
            [{ "column": "title", "op": "endsWith", "value": "lights" }],
            [{ "column": "title", "op": "startsWith", "value": "Open" },
             { "column": "rank", "op": "eq", "value": 3.0 }],
        ] },
    ]);
    assert_eq!(titles_where(&jazz, &show, either), ["Open doors"]);
    assert!(titles_where(&jazz, &show, json!([{ "or": [] }])).is_empty());

    for malformed in [
        json!([{ "or": [[]], "column": "title" }]),
        json!([{ "or": [{ "column": "title", "op": "eq", "value": "Rig" }] }]),
    ] {
        let query = json!({ "table": "tasks", "where": malformed });
        assert!(
            matches!(jazz.all(query.to_string()), Err(JazzError::Refused { reason }) if reason.contains("\"or\" group")),
            "{query}"
        );
    }
}
