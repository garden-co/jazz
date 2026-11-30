//! Pinned-policy differential: a plain read's root read policy compiled
//! with its filter's pins (`compile::Ctx::pinned_term`) against the same
//! read compiled without them. Visible rows, their cells and their order
//! must be identical, for one-shot reads and for live results maintained
//! through random writes.
//!
//! | Shape                                                  | Covered by            |
//! |--------------------------------------------------------|-----------------------|
//! | correlated EXISTS through a pinned column              | `items_member`        |
//! | EXISTS under OR with a plain comparison                | `items_public`        |
//! | NOT over a pinned column's comparison (NOT EXISTS is  | `items_not_banned`    |
//! |   not a supported policy yet)                          |                       |
//! | Inherits through a same-table reference (closure)      | `items_inherit`       |
//! | self-referencing EXISTS: inner `this` has the pin's    | `items_self`,         |
//! |   column name                                          | `memberships`         |
//! | literal comparison on a pinned column, OR-ed           | `items_rank`          |
//! | pins: org (uuid, NULL too), rank (bigint), id, and two | `random_query`        |
//! |   conflicting pins of one column (org or rank)         |                       |
//! | filters that must not pin: OR, NOT, `!=`, and `label`  | `random_query`        |
//! |   equality (text is large-capable, never pinned)       |                       |
//! | ordered, limited and offset windows                    | `random_query`        |
//! | non-members, members, banned members                   | every reader          |
//! | live results through membership, pinned-column,       | `live`                |
//! |   rank, label and parent changes, and deletes          |                       |
//!
//! Not covered here (pins do not apply there, see `compile_shape`): union
//! arms, history reads. Inputs: `JAZZ_SEED` (one seed, default a fixed
//! list) and `JAZZ_PINNED_STEPS` (rounds per seed, default 60).

mod common;

use std::collections::BTreeMap;

use jazz::db::{
    CurrentRow, Db, DbConfig, DbIdentity, InsertOptions, PreparedQuery, ReadOpts, ReadTier,
    SubscriptionEvent, SubscriptionStream, UpdateOptions, block_on, set_hoist_pinned_policies,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{OrderDirection, Query, any_of, col, eq, lit, ne, not};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, Operation, PolicyExpr, SchemaBuilder, TableSchemaBuilder};

use common::{
    allow_all_policies, compile_schema, exists, outer_eq, read_and_allow_all_writes, session_eq,
};

const USERS: usize = 5;
const ORGS: usize = 3;
const ME: [&str; 2] = ["identity", "subject"];
const ITEMS: [&str; 6] = [
    "items_member",
    "items_public",
    "items_not_banned",
    "items_inherit",
    "items_self",
    "items_rank",
];

fn user(n: usize) -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x40 + n as u8; 16])
}

fn subject(n: usize) -> Value {
    Value::String(user(n).principal_parts().1)
}

fn org_id(n: usize) -> RowUuid {
    RowUuid::from_bytes([0x10 + n as u8; 16])
}

fn row(kind: u8, n: usize) -> RowUuid {
    let mut bytes = [kind; 16];
    bytes[8..].copy_from_slice(&(n as u64).to_be_bytes());
    RowUuid::from_bytes(bytes)
}

fn member_of_org() -> PolicyExpr {
    exists(
        "memberships",
        vec![outer_eq("org", "org"), session_eq("member", &ME)],
    )
}

fn item_table(name: &str, read: PolicyExpr) -> TableSchemaBuilder {
    TableSchemaBuilder::new(name)
        .nullable_fk_column("org", "orgs")
        .nullable_fk_column("parent", name)
        .column("rank", ColumnType::BigInt)
        .column("label", ColumnType::Text)
        .composite_index(["org", "rank"])
        .policies(read_and_allow_all_writes(read))
}

fn schema() -> JazzSchema {
    let public = || PolicyExpr::eq_literal("label", jazz::tools::Value::Text("public".into()));
    let mut builder = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("orgs")
                .column("name", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .table(
            // Members see their orgs' memberships: an EXISTS over its own
            // table, whose inner row has the pinned column's name.
            TableSchemaBuilder::new("memberships")
                .nullable_fk_column("org", "orgs")
                .column("member", ColumnType::Text)
                .column("role", ColumnType::Text)
                .policies(read_and_allow_all_writes(member_of_org())),
        );
    let policies = [
        member_of_org(),
        PolicyExpr::or(vec![member_of_org(), public()]),
        PolicyExpr::and(vec![
            member_of_org(),
            PolicyExpr::not(PolicyExpr::eq_literal(
                "rank",
                jazz::tools::Value::BigInt(3),
            )),
        ]),
        PolicyExpr::or(vec![
            PolicyExpr::inherits(Operation::Select, "parent"),
            PolicyExpr::and(vec![member_of_org(), public()]),
        ]),
        PolicyExpr::or(vec![
            public(),
            exists(
                "items_self",
                vec![outer_eq("id", "parent"), outer_eq("org", "org"), public()],
            ),
            member_of_org(),
        ]),
        PolicyExpr::or(vec![
            PolicyExpr::and(vec![
                PolicyExpr::eq_literal("rank", jazz::tools::Value::BigInt(2)),
                member_of_org(),
            ]),
            PolicyExpr::and(vec![public(), member_of_org()]),
        ]),
    ];
    for (name, policy) in ITEMS.iter().zip(policies) {
        builder = builder.table(item_table(name, policy));
    }
    compile_schema(&builder.build())
}

struct Rng(u64);

impl Rng {
    fn next(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 33) as usize) % n
    }
}

type Rows = Vec<(RowUuid, Vec<(String, Option<Value>)>)>;

fn snapshot(rows: &[CurrentRow]) -> Rows {
    rows.iter()
        .map(|r| {
            (
                r.row_uuid(),
                r.cells()
                    .map(|(name, value)| (name.to_owned(), value.cloned()))
                    .collect(),
            )
        })
        .collect()
}

fn local() -> ReadOpts {
    ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    }
}

/// A read as `reader`, with or without pins.
fn read(db: &Db, query: &PreparedQuery, reader: usize, pinned: bool) -> Result<Rows, String> {
    set_hoist_pinned_policies(pinned);
    let result = block_on(db.all_for_identity(query, local(), user(reader)));
    set_hoist_pinned_policies(true);
    result
        .map(|rows| snapshot(&rows))
        .map_err(|e| format!("{e:?}"))
}

struct World {
    db: Db,
    items: BTreeMap<&'static str, Vec<RowUuid>>,
    memberships: Vec<RowUuid>,
    next: usize,
}

fn cells(pairs: Vec<(&str, Value)>) -> BTreeMap<String, Value> {
    pairs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect()
}

fn maybe_org(rng: &mut Rng) -> Value {
    match rng.next(ORGS + 1) {
        n if n == ORGS => Value::Nullable(None),
        n => Value::Nullable(Some(Box::new(Value::Uuid(org_id(n).0)))),
    }
}

const LABELS: [&str; 3] = ["public", "private", "draft"];
const ROLES: [&str; 3] = ["admin", "viewer", "banned"];

impl World {
    fn open() -> Self {
        let db = block_on(Db::open_history_complete(DbConfig::new(
            schema(),
            DbIdentity {
                node: NodeUuid::from_bytes([1; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        for o in 0..ORGS {
            block_on(db.insert(
                "orgs",
                cells(vec![("name", Value::String(format!("o{o}")))]),
                InsertOptions {
                    row_id: Some(org_id(o)),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
        World {
            db,
            items: ITEMS.iter().map(|t| (*t, Vec::new())).collect(),
            memberships: Vec::new(),
            next: 0,
        }
    }

    /// One random write (as the system: policies only shape reads here).
    fn write(&mut self, rng: &mut Rng) {
        let db = &self.db;
        let table = ITEMS[rng.next(ITEMS.len())];
        let ids = self.items[table].clone();
        match rng.next(10) {
            0..=3 => {
                self.next += 1;
                let id = row(
                    0x30 + ITEMS.iter().position(|t| *t == table).unwrap() as u8,
                    self.next,
                );
                let parent = if ids.is_empty() || rng.next(2) == 0 {
                    Value::Nullable(None)
                } else {
                    Value::Nullable(Some(Box::new(Value::Uuid(ids[rng.next(ids.len())].0))))
                };
                block_on(db.insert(
                    table,
                    cells(vec![
                        ("org", maybe_org(rng)),
                        ("parent", parent),
                        ("rank", Value::I64(rng.next(4) as i64)),
                        ("label", Value::String(LABELS[rng.next(3)].into())),
                    ]),
                    InsertOptions {
                        row_id: Some(id),
                        ..Default::default()
                    },
                ))
                .unwrap();
                self.items.get_mut(table).unwrap().push(id);
            }
            4 | 5 if !ids.is_empty() => {
                let id = ids[rng.next(ids.len())];
                let change = match rng.next(3) {
                    0 => ("org", maybe_org(rng)),
                    1 => ("rank", Value::I64(rng.next(4) as i64)),
                    _ => ("label", Value::String(LABELS[rng.next(3)].into())),
                };
                block_on(db.update(table, id, cells(vec![change]), UpdateOptions::default()))
                    .unwrap();
            }
            6 if !ids.is_empty() => {
                let i = rng.next(ids.len());
                let id = self.items.get_mut(table).unwrap().remove(i);
                block_on(db.delete(table, id, Default::default())).unwrap();
            }
            7 | 8 => {
                self.next += 1;
                let id = row(0x20, self.next);
                block_on(db.insert(
                    "memberships",
                    cells(vec![
                        ("org", maybe_org(rng)),
                        ("member", subject(rng.next(USERS))),
                        ("role", Value::String(ROLES[rng.next(3)].into())),
                    ]),
                    InsertOptions {
                        row_id: Some(id),
                        ..Default::default()
                    },
                ))
                .unwrap();
                self.memberships.push(id);
            }
            _ if !self.memberships.is_empty() => {
                let i = rng.next(self.memberships.len());
                if rng.next(2) == 0 {
                    let id = self.memberships.remove(i);
                    block_on(db.delete("memberships", id, Default::default())).unwrap();
                } else {
                    let id = self.memberships[i];
                    let role = Value::String(ROLES[rng.next(3)].into());
                    block_on(db.update(
                        "memberships",
                        id,
                        cells(vec![("role", role)]),
                        UpdateOptions::default(),
                    ))
                    .unwrap();
                }
            }
            _ => {}
        }
    }

    /// A random query over one table, with zero or more pins.
    fn random_query(&self, rng: &mut Rng) -> Query {
        let all: Vec<&str> = ITEMS.iter().copied().chain(["memberships"]).collect();
        let table = all[rng.next(all.len())];
        let mut query = Query::from(table);
        let org = |rng: &mut Rng| match rng.next(ORGS + 1) {
            n if n == ORGS => Value::Nullable(None),
            n => Value::Uuid(org_id(n).0),
        };
        // Filters that must not pin: under OR or NOT, or not an equality.
        match rng.next(8) {
            0 => {
                query = query.filter(any_of([
                    eq(col("org"), lit(org(rng))),
                    eq(col("org"), lit(org(rng))),
                ]))
            }
            1 => query = query.filter(not(eq(col("org"), lit(org(rng))))),
            2 => query = query.filter(ne(col("org"), lit(org(rng)))),
            _ => {}
        }
        if rng.next(4) != 0 {
            query = query.filter(eq(col("org"), lit(org(rng))));
            // Sometimes a second, maybe conflicting, pin of the same column.
            if rng.next(6) == 0 {
                query = query.filter(eq(col("org"), lit(org(rng))));
            }
        }
        if table != "memberships" {
            if rng.next(4) == 0 {
                query = query.filter(eq(col("rank"), lit(Value::I64(rng.next(4) as i64))));
                // Sometimes a second, maybe conflicting, pin of rank.
                if rng.next(4) == 0 {
                    query = query.filter(eq(col("rank"), lit(Value::I64(rng.next(4) as i64))));
                }
            }
            if rng.next(6) == 0 {
                query = query.filter(not(eq(col("rank"), lit(Value::I64(rng.next(4) as i64)))));
            }
            // Text equality: compared as a large-capable cell, never a pin.
            if rng.next(5) == 0 {
                query = query.filter(eq(
                    col("label"),
                    lit(Value::String(LABELS[rng.next(3)].into())),
                ));
            }
            if rng.next(8) == 0 {
                let ids = &self.items[table];
                if !ids.is_empty() {
                    query =
                        query.filter(eq(col("id"), lit(Value::Uuid(ids[rng.next(ids.len())].0))));
                }
            }
            match rng.next(4) {
                0 => {}
                1 => query = query.order_by("rank", OrderDirection::Desc),
                2 => {
                    query = query
                        .order_by("rank", OrderDirection::Asc)
                        .order_by("id", OrderDirection::Desc)
                }
                _ => query = query.order_by("label", OrderDirection::Asc),
            }
        } else if rng.next(2) == 0 {
            query = query.order_by("role", OrderDirection::Desc);
        }
        if rng.next(2) == 0 {
            query = query.limit(1 + rng.next(5));
            if rng.next(2) == 0 {
                query = query.offset(rng.next(4));
            }
        }
        query
    }
}

/// One live result, maintained with pins.
struct Live {
    query: PreparedQuery,
    reader: usize,
    stream: SubscriptionStream,
    rows: Rows,
}

impl Live {
    fn apply(&mut self) {
        while let Some(event) = self.stream.try_next_event() {
            let SubscriptionEvent::Delta {
                reset,
                added,
                updated,
                removed,
                ..
            } = event
            else {
                panic!("unexpected event {event:?}");
            };
            if reset {
                self.rows.clear();
            }
            let moved: std::collections::BTreeSet<RowUuid> = removed
                .iter()
                .map(|gone| gone.row_uuid)
                .chain(updated.iter().map(|row| row.row_uuid()))
                .collect();
            self.rows.retain(|(id, _)| !moved.contains(id));
            let mut placed: Vec<_> = added.iter().chain(updated.iter()).collect();
            placed.sort_by_key(|row| row.index);
            for row in placed {
                self.rows.insert(
                    row.index,
                    (
                        row.row_uuid(),
                        row.cells()
                            .map(|(name, value)| (name.to_owned(), value.cloned()))
                            .collect(),
                    ),
                );
            }
        }
    }
}

fn run_seed(seed: u64, steps: usize) {
    let mut rng = Rng(seed);
    let mut world = World::open();
    for _ in 0..40 {
        world.write(&mut rng);
    }
    let mut live = Vec::new();
    for reader in 0..USERS {
        for _ in 0..6 {
            let query = world
                .db
                .prepare_query(&world.random_query(&mut rng))
                .unwrap();
            let stream = block_on(
                world
                    .db
                    .subscribe_for_identity(&query, local(), user(reader)),
            )
            .unwrap();
            live.push(Live {
                query,
                reader,
                stream,
                rows: Vec::new(),
            });
        }
    }
    let mut compared = 0;
    for step in 0..steps {
        for _ in 0..3 {
            world.write(&mut rng);
        }
        block_on(world.db.tick()).unwrap();
        // One-shot: pinned against unpinned, for random queries and readers.
        for _ in 0..8 {
            let query = world.random_query(&mut rng);
            let prepared = world.db.prepare_query(&query).unwrap();
            let reader = rng.next(USERS);
            let unpinned = read(&world.db, &prepared, reader, false);
            let pinned = read(&world.db, &prepared, reader, true);
            assert_eq!(
                pinned, unpinned,
                "seed {seed} step {step}: {query:?} as reader {reader}"
            );
            compared += 1;
        }
        // Live: each maintained (pinned) result against an unpinned read.
        for result in &mut live {
            result.apply();
            let truth = read(&world.db, &result.query, result.reader, false).unwrap();
            assert_eq!(
                result.rows,
                truth,
                "seed {seed} step {step}: live {:?} as reader {}",
                result.query.query(),
                result.reader
            );
        }
    }
    assert!(compared > 0);
}

#[test]
fn pinned_policy_matches_unpinned() {
    let steps = std::env::var("JAZZ_PINNED_STEPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(60);
    let seeds: Vec<u64> = match std::env::var("JAZZ_SEED") {
        Ok(seed) => vec![seed.parse().unwrap()],
        Err(_) => vec![1, 7, 11, 42],
    };
    for seed in seeds {
        run_seed(seed, steps);
    }
}

/// The pin is in force where it should be: the membership check of an
/// org-filtered read runs once per statement (an uncorrelated subquery),
/// and is per row again without the pin.
#[test]
fn org_filter_pins_the_membership_check() {
    let world = World::open();
    let query = world
        .db
        .prepare_query(
            &Query::from("items_member")
                .filter(eq(col("org"), lit(Value::Uuid(org_id(0).0))))
                .order_by("rank", OrderDirection::Desc)
                .limit(3),
        )
        .unwrap();
    let (sql, plan) = block_on(world.db.explain_query_plan(&query, Some(user(0)))).unwrap();
    assert!(!plan.contains("CORRELATED"), "{sql}\n{plan}");
    assert!(plan.contains("SCALAR SUBQUERY"), "{sql}\n{plan}");
    set_hoist_pinned_policies(false);
    let (sql, plan) = block_on(world.db.explain_query_plan(&query, Some(user(0)))).unwrap();
    set_hoist_pinned_policies(true);
    assert!(plan.contains("CORRELATED SCALAR SUBQUERY"), "{sql}\n{plan}");
}

/// A function's argument is never a pin, and a pin never reaches a nested
/// policy's own row: the self-referencing EXISTS still reads its inner
/// row's `org`, only the outer reference reads the literal.
#[test]
fn pins_reach_only_the_root_row() {
    let world = World::open();
    let query = world
        .db
        .prepare_query(
            &Query::from("items_self").filter(eq(col("org"), lit(Value::Uuid(org_id(1).0)))),
        )
        .unwrap();
    let (sql, _) = block_on(world.db.explain_query_plan(&query, Some(user(0)))).unwrap();
    // No policy term reads the root row's `org`: each reads the literal. Its unpinned `parent` is still the
    // row's, and each inner row still compares its own `org`.
    assert!(!sql.contains("IS t.\"org"), "{sql}");
    assert!(sql.contains("IS t.\"parent"), "{sql}");
    assert_eq!(sql.matches("e1.\"org").count(), 1, "{sql}");
    assert_eq!(sql.matches("e2.\"org").count(), 1, "{sql}");
}
