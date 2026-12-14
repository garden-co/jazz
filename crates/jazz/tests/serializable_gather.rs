//! Serializable gathers that walk through a row the transaction staged: a
//! staged row can link the gather to an existing row that the snapshot's
//! answer never listed (nothing led to it at the snapshot). The read
//! inside the transaction still reaches that row, as it would on the
//! authority with the staged write applied, from a direct client and from
//! a tab through its worker.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use crate::common::duplex_transport;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use duplex_transport::duplex;
use jazz::db::{Db, DbConfig, DbIdentity, RemoteLinkHint, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Gather, Operand, Query, col, eq, lit, param};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};
use jazz::tx::DurabilityTier;

use common::{allow_all_policies, compile_schema};

const MAX_TURNS: usize = 200;
const WORKER: u8 = 0x70;
const DIRECT: u8 = 0x60;

fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("teams")
                    .column("name", ColumnType::Text)
                    .nullable_fk_column("parent_id", "teams")
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("links")
                    .fk_column("from_team", "teams")
                    .fk_column("to_team", "teams")
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("audit")
                    .column("note", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn author(node: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([node; 16])
}

fn open(node: u8, author: AuthorSubject) -> Db {
    block_on(Db::open(DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )))
    .unwrap()
}

fn team_id(n: u8) -> RowUuid {
    RowUuid::from_bytes([0x7e, n, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1])
}

fn team_cells(name: &str, parent: Option<RowUuid>) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("name".to_owned(), Value::String(name.to_owned())),
        (
            "parent_id".to_owned(),
            parent.map_or(Value::Nullable(None), |p| Value::Uuid(p.0)),
        ),
    ])
}

/// Teams named `seed`, and all their ancestors.
fn with_ancestors(seed: Operand) -> Query {
    Query::from("teams").filter(eq(col("name"), seed)).gather(
        Gather::from("teams")
            .where_current("id")
            .hop_to("parent_id")
            .max_depth(10),
    )
}

/// Teams named `seed`, and all their descendants.
fn with_descendants(seed: Operand) -> Query {
    Query::from("teams").filter(eq(col("name"), seed)).gather(
        Gather::from("teams")
            .where_current("parent_id")
            .hop_to("id")
            .max_depth(10),
    )
}

/// Teams named `seed`, and every team they reach through `links`.
fn linked_from(seed: Operand) -> Query {
    Query::from("teams").filter(eq(col("name"), seed)).gather(
        Gather::from("links")
            .where_current("from_team")
            .hop_to("to_team")
            .max_depth(10),
    )
}

/// How a read names its seed team: in the query text, or as a parameter
/// bound when it is prepared.
#[derive(Clone, Copy)]
enum Seed {
    Literal,
    Bound,
}

/// `query` of the teams named `name`, prepared on `db` as `seed` says.
fn prepare(
    db: &Db,
    query: fn(Operand) -> Query,
    name: &str,
    seed: Seed,
) -> jazz::db::PreparedQuery {
    match seed {
        Seed::Literal => db.prepare_query(&query(lit(name))),
        Seed::Bound => db.prepare_query_bound(
            &query(param("name")),
            BTreeMap::from([("name".to_owned(), Value::String(name.to_owned()))]),
        ),
    }
    .unwrap()
}

fn names(rows: &[jazz::db::CurrentRow]) -> Vec<String> {
    let mut names: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.cells().find_map(|(name, value)| match (name, value) {
                ("name", Some(Value::String(s))) => Some(s.clone()),
                _ => None,
            })
        })
        .collect();
    names.sort();
    names
}

/// The authority, one worker with a tab (connected as its worker's
/// identity), and a client connected to the authority directly.
struct Net {
    core: Db,
    worker: Db,
    tab: Db,
    direct: Db,
}

impl Net {
    fn new() -> Self {
        let core = open(0xc0, AuthorSubject::SYSTEM);
        let worker = open(WORKER, author(WORKER));
        block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
        let (client_side, server_side) = duplex();
        block_on(worker.connect_upstream(client_side));
        core.accept_subscriber(server_side, author(WORKER)).unwrap();
        let direct = open(DIRECT, author(DIRECT));
        let (client_side, server_side) = duplex();
        block_on(direct.connect_upstream(client_side));
        core.accept_subscriber(server_side, author(DIRECT)).unwrap();
        let tab = open(WORKER + 1, author(WORKER));
        block_on(tab.set_non_durable_client());
        block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
        let (client_side, server_side) = duplex();
        block_on(tab.connect_upstream(client_side));
        worker
            .accept_subscriber(server_side, author(WORKER))
            .unwrap();
        Net {
            core,
            worker,
            tab,
            direct,
        }
    }

    fn pump(&self) {
        block_on(self.tab.tick()).unwrap();
        block_on(self.worker.tick()).unwrap();
        block_on(self.direct.tick()).unwrap();
        block_on(self.core.tick()).unwrap();
        block_on(self.direct.tick()).unwrap();
        block_on(self.worker.tick()).unwrap();
        block_on(self.tab.tick()).unwrap();
    }

    fn drive<T>(&self, future: impl Future<Output = T>) -> T {
        let mut future = pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        for _ in 0..MAX_TURNS {
            if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
                return output;
            }
            self.pump();
        }
        panic!("operation did not complete within {MAX_TURNS} turns");
    }

    /// An existing team at the authority, settled before any snapshot.
    fn seed_team(&self, n: u8, name: &str, parent: Option<u8>) {
        block_on(self.core.insert(
            "teams",
            team_cells(name, parent.map(team_id)),
            jazz::db::InsertOptions {
                row_id: Some(team_id(n)),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
        self.pump();
    }

    /// An existing link at the authority, from team `from` to team `to`.
    fn seed_link(&self, from: u8, to: u8) {
        block_on(self.core.insert(
            "links",
            BTreeMap::from([
                ("from_team".to_owned(), Value::Uuid(team_id(from).0)),
                ("to_team".to_owned(), Value::Uuid(team_id(to).0)),
            ]),
            jazz::db::InsertOptions {
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
        self.pump();
    }

    fn rename_team(&self, n: u8, name: &str) {
        block_on(self.core.update(
            "teams",
            team_id(n),
            BTreeMap::from([("name".to_owned(), Value::String(name.to_owned()))]),
            Default::default(),
        ))
        .unwrap();
        self.pump();
    }

    /// Begin a serializable transaction on `db` whose snapshot is pinned
    /// by an unrelated read.
    fn begin_pinned(&self, db: &Db) -> OpenTransactionId {
        let open = OpenTransactionId::new();
        block_on(db.begin_serializable(open)).unwrap();
        let audit = db.prepare_query(&Query::from("audit")).unwrap();
        self.drive(db.tx_ref(open).all_prepared(&audit)).unwrap();
        open
    }

    /// In a transaction on `db`, stage team `leaf` under the existing team
    /// `parent`, then read `leaf` with its ancestors.
    fn stage_leaf_and_read(
        &self,
        db: &Db,
        open: OpenTransactionId,
        parent: u8,
        seed: Seed,
    ) -> Vec<String> {
        self.drive(db.tx_ref(open).insert(
            "teams",
            team_cells("leaf", Some(team_id(parent))),
            jazz::db::InsertOptions {
                row_id: Some(team_id(0x10)),
                ..Default::default()
            },
        ))
        .unwrap();
        let query = prepare(db, with_ancestors, "leaf", seed);
        names(&self.drive(db.tx_ref(open).all_prepared(&query)).unwrap())
    }

    /// In a transaction on `db`, move the existing team `child` under the
    /// existing team `parent`, then read `parent`'s team `top` with its
    /// descendants.
    fn stage_move_and_read(
        &self,
        db: &Db,
        open: OpenTransactionId,
        child: u8,
        parent: u8,
    ) -> Vec<String> {
        // An update needs the row it changes: read it first.
        let row = db
            .prepare_query(&Query::from("teams").filter(eq(col("id"), lit(team_id(child).0))))
            .unwrap();
        self.drive(db.tx_ref(open).all_prepared(&row)).unwrap();
        self.drive(db.tx_ref(open).update(
            "teams",
            team_id(child),
            BTreeMap::from([("parent_id".to_owned(), Value::Uuid(team_id(parent).0))]),
            Default::default(),
        ))
        .unwrap();
        let query = prepare(db, with_descendants, "top", Seed::Literal);
        names(&self.drive(db.tx_ref(open).all_prepared(&query)).unwrap())
    }

    /// In a transaction on `db`, rename the existing team `n` to `leaf`,
    /// then read `leaf` with the teams it links to.
    fn stage_rename_and_read(
        &self,
        db: &Db,
        open: OpenTransactionId,
        n: u8,
        seed: Seed,
    ) -> Vec<String> {
        let row = db
            .prepare_query(&Query::from("teams").filter(eq(col("id"), lit(team_id(n).0))))
            .unwrap();
        self.drive(db.tx_ref(open).all_prepared(&row)).unwrap();
        self.drive(db.tx_ref(open).update(
            "teams",
            team_id(n),
            BTreeMap::from([("name".to_owned(), Value::String("leaf".to_owned()))]),
            Default::default(),
        ))
        .unwrap();
        let query = prepare(db, linked_from, "leaf", seed);
        names(&self.drive(db.tx_ref(open).all_prepared(&query)).unwrap())
    }

    fn finish(&self, db: &Db, open: OpenTransactionId) -> Result<(), jazz::db::Error> {
        let receipt = self.drive(db.commit_serializable_handle(open))?;
        self.drive(db.wait_for_transaction(receipt.0, DurabilityTier::Global))
            .map(drop)
    }
}

/// alice stages `leaf` under the existing team `x` and reads `leaf` with
/// its ancestors: at the snapshot no `leaf` led to `x`, so the answer
/// never listed `x` or its parent `root`, and alice's replica holds
/// neither, yet the walk through the staged row reaches both.
///
/// ```
/// core: root ◄── x ─────── snapshot ─────────────────────────────────────
/// alice:          begin ── stage leaf→x ── read leaf+ancestors ⇒ {leaf, x, root}
/// ```
fn reads_an_unlisted_ancestor_through_a_staged_row(alice: impl Fn(&Net) -> &Db, seed: Seed) {
    let net = Net::new();
    net.seed_team(2, "root", None);
    net.seed_team(1, "x", Some(2));
    let alice = alice(&net);
    let open = net.begin_pinned(alice);
    assert_eq!(
        net.stage_leaf_and_read(alice, open, 1, seed),
        ["leaf", "root", "x"]
    );
    net.finish(alice, open).expect("nothing changed x");
}

#[test]
fn a_clients_gather_reaches_an_unlisted_row_through_a_staged_row() {
    reads_an_unlisted_ancestor_through_a_staged_row(|net| &net.direct, Seed::Literal);
}

#[test]
fn a_tabs_gather_reaches_an_unlisted_row_through_a_staged_row() {
    reads_an_unlisted_ancestor_through_a_staged_row(|net| &net.tab, Seed::Literal);
}

/// The row reached through the staged row is part of the read: bob renames
/// `x` after alice read it, so alice's commit would rest on a version she
/// did not read, and conflicts.
///
/// ```
/// alice: begin ── stage leaf→x ── read ⇒ {leaf, x} ─────────── commit ✗
/// bob:                                            rename x ──►
/// ```
fn a_change_to_the_reached_row_conflicts(alice: impl Fn(&Net) -> &Db) {
    let net = Net::new();
    net.seed_team(1, "x", None);
    let alice = alice(&net);
    let open = net.begin_pinned(alice);
    assert_eq!(
        net.stage_leaf_and_read(alice, open, 1, Seed::Literal),
        ["leaf", "x"]
    );
    net.rename_team(1, "x2");
    assert_conflict(net.finish(alice, open));
}

#[track_caller]
fn assert_conflict(result: Result<(), jazz::db::Error>) {
    let error = result.expect_err("the commit rests on a version it did not read");
    common::assert_serialization_conflict(&error);
}

#[test]
fn a_clients_commit_conflicts_when_the_reached_row_changes() {
    a_change_to_the_reached_row_conflicts(|net| &net.direct);
}

#[test]
fn a_tabs_commit_conflicts_when_the_reached_row_changes() {
    a_change_to_the_reached_row_conflicts(|net| &net.tab);
}

/// alice moves the existing team `y` under the existing team `top` and
/// reads `top` with its descendants: at the snapshot `y` was not below
/// `top`, so the answer listed neither `y` nor its child `z`, yet the walk
/// through the staged move reaches both, and a change to `z` conflicts.
///
/// ```
/// core:  top    y ◄── z ── snapshot ──────────────────────────────────────────
/// alice:        begin ── stage y→top ── read top+descendants ⇒ {top, y, z} ── commit ✗
/// bob:                                                          rename z ──►
/// ```
fn reads_unlisted_descendants_through_a_staged_move(alice: impl Fn(&Net) -> &Db) {
    let net = Net::new();
    net.seed_team(1, "top", None);
    net.seed_team(2, "y", None);
    net.seed_team(3, "z", Some(2));
    let alice = alice(&net);
    let open = net.begin_pinned(alice);
    assert_eq!(
        net.stage_move_and_read(alice, open, 2, 1),
        ["top", "y", "z"]
    );
    net.rename_team(3, "z2");
    assert_conflict(net.finish(alice, open));
}

#[test]
fn a_clients_descendants_gather_reaches_unlisted_rows_through_a_staged_move() {
    reads_unlisted_descendants_through_a_staged_move(|net| &net.direct);
}

#[test]
fn a_tabs_descendants_gather_reaches_unlisted_rows_through_a_staged_move() {
    reads_unlisted_descendants_through_a_staged_move(|net| &net.tab);
}

/// alice renames the existing team `a` to `leaf`, making it a seed, and
/// reads `leaf` with the teams it links to: at the snapshot no `leaf`
/// existed, so the answer listed nothing, yet the walk from the staged seed
/// reaches `b` through the existing link, and a change to `b` conflicts.
///
/// ```
/// core:  a ──link──► b ── snapshot ──────────────────────────────────────────
/// alice:      begin ── stage a=leaf ── read leaf+linked ⇒ {b, leaf} ── commit ✗
/// bob:                                                   rename b ──►
/// ```
fn reads_through_a_staged_seed(alice: impl Fn(&Net) -> &Db, seed: Seed) {
    let net = Net::new();
    net.seed_team(1, "a", None);
    net.seed_team(2, "b", None);
    net.seed_link(1, 2);
    let alice = alice(&net);
    let open = net.begin_pinned(alice);
    assert_eq!(
        net.stage_rename_and_read(alice, open, 1, seed),
        ["b", "leaf"]
    );
    net.rename_team(2, "b2");
    assert_conflict(net.finish(alice, open));
}

#[test]
fn a_clients_gather_reaches_unlisted_rows_from_a_staged_seed() {
    reads_through_a_staged_seed(|net| &net.direct, Seed::Literal);
}

#[test]
fn a_tabs_gather_reaches_unlisted_rows_from_a_staged_seed() {
    reads_through_a_staged_seed(|net| &net.tab, Seed::Literal);
}

/// The same reads with the seed's name a bound parameter: the reads the
/// transaction derives from them keep its binding.
#[test]
fn a_clients_bound_gather_reaches_an_unlisted_row_through_a_staged_row() {
    reads_an_unlisted_ancestor_through_a_staged_row(|net| &net.direct, Seed::Bound);
}

#[test]
fn a_tabs_bound_gather_reaches_an_unlisted_row_through_a_staged_row() {
    reads_an_unlisted_ancestor_through_a_staged_row(|net| &net.tab, Seed::Bound);
}

#[test]
fn a_clients_bound_gather_reaches_unlisted_rows_from_a_staged_seed() {
    reads_through_a_staged_seed(|net| &net.direct, Seed::Bound);
}

#[test]
fn a_tabs_bound_gather_reaches_unlisted_rows_from_a_staged_seed() {
    reads_through_a_staged_seed(|net| &net.tab, Seed::Bound);
}
