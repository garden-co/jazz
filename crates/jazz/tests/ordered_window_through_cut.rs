//! A windowed read through a cut (a snapshot, or a replica's settled view
//! while newer foreign rows are cached) reads the current rows visible at
//! the cut together with the history images of rows changed since. Its
//! window is served by merging the two in order: the current rows come
//! straight off an index that matches the order, and the read stops once
//! the window is full, instead of reading, policy-checking and sorting
//! every matching row first.
//!
//! ```text
//! entries(account, $createdAt) index ──ordered──┐
//!                                               ├─ MERGE ─ LIMIT n ─► alice
//! history images of rows changed since the cut ─┘
//! ```

use crate::common;

use std::collections::BTreeMap;
use std::time::Duration;

use jazz::db::{
    Db, DbConfig, DbIdentity, InsertOptions, ReadOpts, UpdateOptions, block_on,
    take_vm_steps_for_test,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{ReadViewSourceSpec, ReadViewSpec, SnapshotRef};
use jazz::query::{OrderDirection, Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder};

use common::{allow_all_policies, compile_schema, exists, outer_eq};

/// Entries of the one account the reads filter on: enough that reading
/// them all costs far more than a window of them.
const ENTRIES: u16 = 1_200;
const WINDOW: usize = 10;

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn subject(author: AuthorSubject) -> String {
    author.principal_parts().1
}

/// `entries` are readable by the members of their team; alice is in team
/// `red` only, so the policy filters out every other entry of the account.
fn db() -> Db {
    let member_of_team = exists(
        "members",
        vec![
            outer_eq("team", "team"),
            PolicyExpr::eq_session("member", vec!["identity".into(), "subject".into()]),
        ],
    );
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("members")
                .column("team", ColumnType::Text)
                .column("member", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("entries")
                .column("account", ColumnType::Text)
                .column("team", ColumnType::Text)
                .column("body", ColumnType::Text)
                .composite_index(["account", "$createdAt"])
                .policies(
                    TablePolicies::new()
                        .with_select(member_of_team)
                        .with_insert(PolicyExpr::True)
                        .with_update(Some(PolicyExpr::True), PolicyExpr::True),
                ),
        )
        .build();
    let db = block_on(Db::open_history_complete(DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([0xee; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap();
    block_on(db.insert(
        "members",
        BTreeMap::from([
            ("team".to_owned(), Value::String("red".into())),
            ("member".to_owned(), Value::String(subject(alice()))),
        ]),
        InsertOptions::default(),
    ))
    .unwrap();
    db
}

fn entry_id(n: u16) -> RowUuid {
    let mut id = [7; 16];
    id[..2].copy_from_slice(&n.to_be_bytes());
    RowUuid::from_bytes(id)
}

fn insert_entry(db: &Db, n: u16, account: &str) {
    let team = if n.is_multiple_of(2) { "red" } else { "blue" };
    block_on(db.insert(
        "entries",
        BTreeMap::from([
            ("account".to_owned(), Value::String(account.into())),
            ("team".to_owned(), Value::String(team.into())),
            ("body".to_owned(), Value::String(format!("entry {n}"))),
        ]),
        InsertOptions {
            row_id: Some(entry_id(n)),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn at(snapshot: &SnapshotRef) -> ReadOpts {
    ReadOpts {
        read_view: ReadViewSpec {
            source: ReadViewSourceSpec::Snapshot {
                snapshot: snapshot.clone(),
            },
            include_deleted: false,
        },
        ..ReadOpts::default()
    }
}

fn newest_of(account: &str) -> Query {
    Query::from("entries")
        .filter(eq(col("account"), lit(Value::String(account.into()))))
        .select(["body"])
        .order_by("$createdAt", OrderDirection::Desc)
}

/// Alice's rows of `query` at `snapshot`: (row, body).
fn read(db: &Db, query: &Query, snapshot: &SnapshotRef) -> Vec<(RowUuid, String)> {
    let prepared = db.prepare_query(query).unwrap();
    block_on(db.all_for_identity(&prepared, at(snapshot), alice()))
        .unwrap()
        .iter()
        .map(|row| {
            let body = match row.cells().find(|(name, _)| *name == "body") {
                Some((_, Some(Value::String(body)))) => body.clone(),
                other => panic!("unexpected body {other:?}"),
            };
            (row.row_uuid(), body)
        })
        .collect()
}

/// Alice reads her account's newest entries at a snapshot, after some of
/// them changed and new ones arrived. The window holds the same rows, with
/// the bodies they had at the snapshot, as the head of the whole ordered
/// result; entries the policy hides take no place in it. SQLite reads the
/// current rows in the index's order (no sort on that side of the merge),
/// and the windowed read costs a small fraction of reading every entry.
#[test]
fn a_window_read_through_a_cut_merges_index_ordered_rows_and_stops_early() {
    let db = db();
    for n in 0..ENTRIES {
        insert_entry(&db, n, "acct-1");
        // Another account's entries: the index skips them.
        insert_entry(&db, ENTRIES + n, "acct-2");
    }
    let snapshot = block_on(db.capture_snapshot()).unwrap();
    // After the snapshot: the newest red entries change (their snapshot
    // image comes from history) and newer ones arrive (not in the cut).
    for n in [ENTRIES - 2, ENTRIES - 4, ENTRIES - 40] {
        block_on(db.update(
            "entries",
            entry_id(n),
            BTreeMap::from([("body".to_owned(), Value::String("changed".into()))]),
            UpdateOptions::default(),
        ))
        .unwrap();
    }
    for n in 0..20 {
        insert_entry(&db, 3 * ENTRIES + n, "acct-1");
    }

    take_vm_steps_for_test();
    let everything = read(&db, &newest_of("acct-1"), &snapshot);
    let everything_steps = take_vm_steps_for_test();
    assert_eq!(everything.len(), usize::from(ENTRIES) / 2);
    assert!(everything.iter().all(|(_, body)| body != "changed"));

    db.set_slow_query_threshold(Some(Duration::ZERO));
    let window = read(&db, &newest_of("acct-1").limit(WINDOW), &snapshot);
    let window_steps = take_vm_steps_for_test();
    assert_eq!(window, everything[..WINDOW]);

    let page = read(&db, &newest_of("acct-1").limit(WINDOW).offset(3), &snapshot);
    assert_eq!(page, everything[3..3 + WINDOW]);

    assert!(
        window_steps * 10 < everything_steps,
        "a window of {WINDOW} took {window_steps} steps, every entry {everything_steps}"
    );

    let (shapes, _) = db.take_slow_queries();
    let windowed = shapes
        .iter()
        .find(|shape| shape.rows == WINDOW as u64 && shape.table == "entries")
        .unwrap_or_else(|| panic!("{shapes:#?}"));
    let plan = common::unhashed(&windowed.plan);
    assert!(plan.contains("MERGE (UNION ALL)"), "{plan}");
    let current = plan
        .split_once("\nLEFT\n")
        .and_then(|(_, rest)| rest.split_once("\nRIGHT\n"))
        .map(|(left, _)| left)
        .unwrap_or_else(|| panic!("{plan}"));
    assert!(current.contains("__ix(account,$createdAt)"), "{plan}");
    assert!(!current.contains("TEMP B-TREE"), "{plan}");
}
