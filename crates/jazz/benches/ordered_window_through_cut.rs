//! A windowed, ordered read through a cut: "an account's newest entries",
//! `where account = ? order by $createdAt desc limit n`, served by an
//! `(account, $createdAt)` index, under a read policy that checks each row
//! against two other tables (its topic exists, and the reader is a member
//! of its team). The read is at a snapshot, so it goes through
//! the cut that merges current rows with the history of rows changed
//! since, as a replica's settled read does while newer foreign rows are
//! cached. Reports the median read time per window, with some of the
//! account's rows changed after the cut and with none.
//!
//! A local phase, not an end-to-end claim.
//!
//! `RUNS=30 cargo bench -p jazz-core --bench ordered_window_through_cut`

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use jazz::db::{Db, DbConfig, DbIdentity, InsertOptions, ReadOpts, UpdateOptions, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{ReadViewSourceSpec, ReadViewSpec, SnapshotRef};
use jazz::query::{OrderDirection, Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder};

#[path = "../tests/common/mod.rs"]
mod common;

use common::{allow_all_policies, compile_schema, exists, outer_eq};

/// Rows in all, and the one account's share of them.
const ROWS: u32 = 72_000;
const ACCOUNTS: u32 = 18;
const TOPICS: u32 = 200;

fn reader() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn id(kind: u8, n: u32) -> RowUuid {
    let mut id = [kind; 16];
    id[..4].copy_from_slice(&n.to_be_bytes());
    RowUuid::from_bytes(id)
}

fn text(value: impl Into<String>) -> Value {
    Value::String(value.into())
}

/// `entries(account, topic, team, body)`, each readable when its topic
/// exists and the reader is a member of its team.
fn db() -> Db {
    let team_member = exists(
        "members",
        vec![
            outer_eq("team", "team"),
            PolicyExpr::eq_session("member", vec!["identity".into(), "subject".into()]),
        ],
    );
    let readable = PolicyExpr::and(vec![
        exists("topics", vec![outer_eq("id", "topic")]),
        team_member,
    ]);
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("members")
                .column("team", ColumnType::Text)
                .column("member", ColumnType::Text)
                .index_only(["team"])
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("topics")
                .column("team", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            TableSchemaBuilder::new("entries")
                .column("account", ColumnType::Text)
                .fk_column("topic", "topics")
                .column("team", ColumnType::Text)
                .column("body", ColumnType::Text)
                .composite_index(["account", "$createdAt"])
                .policies(
                    TablePolicies::new()
                        .with_select(readable)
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
    let insert = |table: &str, row: RowUuid, cells: Vec<(&str, Value)>| {
        let cells = cells
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value))
            .collect::<BTreeMap<_, _>>();
        block_on(db.insert(
            table,
            cells,
            InsertOptions {
                row_id: Some(row),
                ..Default::default()
            },
        ))
        .unwrap();
    };
    let subject = reader().principal_parts().1;
    for team in 0..4 {
        insert(
            "members",
            id(1, team),
            vec![
                ("team", text(format!("team {team}"))),
                ("member", text(subject.clone())),
            ],
        );
    }
    for topic in 0..TOPICS {
        insert(
            "topics",
            id(2, topic),
            vec![("team", text(format!("team {}", topic % 5)))],
        );
    }
    for n in 0..ROWS {
        insert(
            "entries",
            id(3, n),
            vec![
                ("account", text(format!("account {}", n % ACCOUNTS))),
                ("topic", Value::Uuid(id(2, n % TOPICS).0)),
                ("team", text(format!("team {}", n % TOPICS % 5))),
                ("body", text(format!("entry {n}"))),
            ],
        );
    }
    db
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

fn median(db: &Db, query: &Query, snapshot: &SnapshotRef, runs: usize) -> (Duration, usize) {
    let prepared = db.prepare_query(query).unwrap();
    let mut times = Vec::with_capacity(runs);
    let mut rows = 0;
    for _ in 0..runs {
        let started = Instant::now();
        rows = block_on(db.all_for_identity(&prepared, at(snapshot), reader()))
            .unwrap()
            .len();
        times.push(started.elapsed());
    }
    times.sort();
    (times[runs / 2], rows)
}

fn main() {
    let runs: usize = std::env::var("RUNS")
        .ok()
        .and_then(|runs| runs.parse().ok())
        .unwrap_or(30);
    let db = db();
    let newest = |limit: usize| {
        Query::from("entries")
            .filter(eq(col("account"), lit(text("account 0"))))
            .select(["topic"])
            .order_by("$createdAt", OrderDirection::Desc)
            .limit(limit)
    };
    let report = |label: &str, snapshot: &SnapshotRef| {
        for limit in [150, 3000] {
            let (time, rows) = median(&db, &newest(limit), snapshot, runs);
            println!(
                "{label}, limit {limit}: {rows} rows, median {:.2} ms",
                time.as_secs_f64() * 1000.0
            );
        }
    };
    let unchanged = block_on(db.capture_snapshot()).unwrap();
    report("nothing changed since the cut", &unchanged);
    // Some of the account's newest rows change after the next cut, and
    // other accounts keep writing.
    let changed = block_on(db.capture_snapshot()).unwrap();
    for n in (ROWS - 2_000..ROWS).step_by(50) {
        block_on(db.update(
            "entries",
            id(3, n),
            BTreeMap::from([("body".to_owned(), text("changed"))]),
            UpdateOptions::default(),
        ))
        .unwrap();
    }
    report("40 rows changed since the cut", &changed);
}
