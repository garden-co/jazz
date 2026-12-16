//! Junction traversals (`join_via`): a root row matches when some
//! joined row does, at every nested level, and a joined row counts only
//! when the reader may read it. Synced, the server ships each level's
//! correlated rows with the result.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use crate::common::duplex_transport;

use std::collections::BTreeMap;

use duplex_transport::duplex;
use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, ExactWriteTarget, InsertOptions, ReadOpts, ReadTier,
    WriteTarget, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase, ReadViewSpec};
use jazz::query::{JoinCorrelation, Query, col, eq, lit, ne};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};

use common::{
    allow_all_policies, compile_schema, exists, outer_eq, read_and_allow_all_writes, session_eq,
};
use jazz::tools::PolicyExpr;

const ME: [&str; 2] = ["identity", "subject"];

fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("orgs")
                    .column("name", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("teams")
                    .fk_column("org_id", "orgs")
                    .column("kind", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("memberships")
                    .fk_column("team_id", "teams")
                    .column("member", ColumnType::Text)
                    .column("kind", ColumnType::Text)
                    .policies(read_and_allow_all_writes(session_eq("member", &ME))),
            )
            .build(),
    )
}

fn user(n: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x50 + n; 16])
}

fn open(node: u8, author: AuthorSubject) -> Db {
    let config = DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    );
    if node == 0 {
        block_on(Db::open_history_complete(config))
    } else {
        block_on(Db::open(config))
    }
    .unwrap()
}

fn id(kind: u8, n: u8) -> RowUuid {
    RowUuid::from_bytes([kind, n, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1])
}

fn seed(db: &Db, table: &str, row: RowUuid, pairs: &[(&str, Value)]) {
    let cells = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect::<BTreeMap<_, _>>();
    jazz::db::block_on(db.insert(
        table,
        cells,
        jazz::db::InsertOptions {
            row_id: Some(row),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn text(s: &str) -> Value {
    Value::String(s.to_owned())
}

fn member(n: u8) -> Value {
    Value::String(user(n).principal_parts().1)
}

/// Orgs 1 and 2, one team each; user 1 is in team 1, user 2 in team 2.
fn server() -> Db {
    let db = open(0, AuthorSubject::SYSTEM);
    for n in 1..=2 {
        seed(
            &db,
            "orgs",
            id(1, n),
            &[("name", text(&format!("org {n}")))],
        );
        seed(
            &db,
            "teams",
            id(2, n),
            &[("org_id", Value::Uuid(id(1, n).0)), ("kind", text("eng"))],
        );
        seed(
            &db,
            "memberships",
            id(3, n),
            &[
                ("team_id", Value::Uuid(id(2, n).0)),
                ("member", member(n)),
                ("kind", text("eng")),
            ],
        );
    }
    db
}

fn ids(db: &Db, query: &Query, tier: ReadTier) -> Vec<RowUuid> {
    let prepared = db.prepare_query(query).unwrap();
    let opts = ReadOpts {
        tier,
        ..ReadOpts::default()
    };
    let mut ids: Vec<RowUuid> = block_on(db.all(&prepared, opts))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect();
    ids.sort();
    ids
}

/// The rows of `table` the client's replica holds, deleted ones included.
fn held_with_deleted(db: &Db, table: &str) -> Vec<RowUuid> {
    let prepared = db.prepare_query(&Query::from(table)).unwrap();
    let mut ids: Vec<RowUuid> = block_on(db.all(
        &prepared,
        ReadOpts {
            tier: ReadTier::LocalOnly,
            read_view: ReadViewSpec {
                include_deleted: true,
                ..Default::default()
            },
            ..ReadOpts::default()
        },
    ))
    .unwrap()
    .iter()
    .map(|row| row.row_uuid())
    .collect();
    ids.sort();
    ids
}

fn orgs_with_members() -> Query {
    let membership = Query::from("teams")
        .join_via("memberships", "team_id", [])
        .joins
        .remove(0);
    Query::from("orgs").join_via_with_nested_joins("teams", "org_id", [], [membership])
}

fn pump(server: &Db, client: &Db) {
    for _ in 0..4 {
        block_on(client.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    block_on(client.tick()).unwrap();
}

fn connect(server: &Db, author: AuthorSubject) -> Db {
    let client = open(author.principal_parts().1.len() as u8 % 200 + 1, author);
    let (client_side, server_side) = duplex();
    let _ = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, author).unwrap();
    client
}

#[test]
fn nested_joins_match_at_every_level() {
    let db = server();
    assert_eq!(
        ids(&db, &orgs_with_members(), ReadTier::LocalOnly),
        [id(1, 1), id(1, 2)]
    );
    // A team without members does not carry its org.
    seed(&db, "orgs", id(1, 3), &[("name", text("org 3"))]);
    seed(
        &db,
        "teams",
        id(2, 3),
        &[("org_id", Value::Uuid(id(1, 3).0)), ("kind", text("eng"))],
    );
    assert_eq!(
        ids(&db, &orgs_with_members(), ReadTier::LocalOnly),
        [id(1, 1), id(1, 2)]
    );
}

#[test]
fn correlated_join_filters_compare_with_the_source_row() {
    let db = server();
    // Membership kinds that match their team's kind.
    seed(
        &db,
        "memberships",
        id(3, 9),
        &[
            ("team_id", Value::Uuid(id(2, 2).0)),
            ("member", member(1)),
            ("kind", text("ops")),
        ],
    );
    block_on(db.update(
        "memberships",
        id(3, 2),
        BTreeMap::from([("kind".to_owned(), text("ops"))]),
        Default::default(),
    ))
    .unwrap();
    let query = Query::from("teams").join_via_column_with_correlations(
        "memberships",
        "team_id",
        "id",
        [JoinCorrelation {
            join_column: "kind".to_owned(),
            source_column: "kind".to_owned(),
        }],
        [],
    );
    assert_eq!(ids(&db, &query, ReadTier::LocalOnly), [id(2, 1)]);
}

#[test]
fn a_synced_join_counts_only_readable_joined_rows() {
    let server = server();
    // User 2 is in team 1 too: hidden from user 1.
    seed(
        &server,
        "memberships",
        id(3, 4),
        &[
            ("team_id", Value::Uuid(id(2, 1).0)),
            ("member", member(2)),
            ("kind", text("eng")),
        ],
    );
    let client = connect(&server, user(1));
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
    assert_eq!(ids(&client, &query, ReadTier::Remote), [id(1, 1)]);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1)],
        "only her own membership reaches her replica"
    );

    // She leaves team 1: user 2's hidden membership must not keep org 1.
    block_on(server.delete("memberships", id(3, 1), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), []);

    // She joins team 2: its org arrives with the membership.
    seed(
        &server,
        "memberships",
        id(3, 5),
        &[
            ("team_id", Value::Uuid(id(2, 2).0)),
            ("member", member(1)),
            ("kind", text("eng")),
        ],
    );
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 2)]);
}

/// Team 3 of org 1, with user 1's membership, on `server`.
fn team_three(server: &Db) {
    seed(
        server,
        "teams",
        id(2, 3),
        &[("org_id", Value::Uuid(id(1, 1).0)), ("kind", text("eng"))],
    );
    seed(
        server,
        "memberships",
        id(3, 6),
        &[
            ("team_id", Value::Uuid(id(2, 3).0)),
            ("member", member(1)),
            ("kind", text("eng")),
        ],
    );
}

/// A team added under an org the client already holds brings its own
/// support: a membership added under it later reaches the client, so the
/// org stays when the team that first brought it is deleted.
#[test]
fn a_synced_join_follows_the_support_of_a_new_row() {
    let server = server();
    let client = connect(&server, user(1));
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);

    seed(
        &server,
        "teams",
        id(2, 3),
        &[("org_id", Value::Uuid(id(1, 1).0)), ("kind", text("eng"))],
    );
    pump(&server, &client);
    seed(
        &server,
        "memberships",
        id(3, 6),
        &[
            ("team_id", Value::Uuid(id(2, 3).0)),
            ("member", member(1)),
            ("kind", text("eng")),
        ],
    );
    pump(&server, &client);
    block_on(server.delete("teams", id(2, 1), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&server, &query, ReadTier::LocalOnly),
        [id(1, 1), id(1, 2)]
    );
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
    assert_eq!(ids(&client, &query, ReadTier::Remote), [id(1, 1)]);
}

/// The same when the new team arrives with its membership in one tick:
/// the membership already exists when the team's support is followed.
#[test]
fn a_synced_join_ships_the_support_a_new_row_arrives_with() {
    let server = server();
    let client = connect(&server, user(1));
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    team_three(&server);
    // User 2's membership of team 3 is hidden from user 1.
    seed(
        &server,
        "memberships",
        id(3, 7),
        &[
            ("team_id", Value::Uuid(id(2, 3).0)),
            ("member", member(2)),
            ("kind", text("eng")),
        ],
    );
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1), id(3, 6)],
        "the new team's support ships as the reader may read it"
    );
    block_on(server.delete("teams", id(2, 1), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
}

/// A team deleted before the opening and restored later supports its org
/// again: the org stays when the team that brought it is deleted.
#[test]
fn a_synced_join_follows_the_support_of_a_restored_row() {
    let server = server();
    team_three(&server);
    block_on(server.delete("teams", id(2, 3), Default::default())).unwrap();
    let client = connect(&server, user(1));
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);

    block_on(server.restore("teams", id(2, 3), None, Default::default())).unwrap();
    pump(&server, &client);
    block_on(server.delete("teams", id(2, 1), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&server, &query, ReadTier::LocalOnly),
        [id(1, 1), id(1, 2)]
    );
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
    assert_eq!(ids(&client, &query, ReadTier::Remote), [id(1, 1)]);
}

/// The schema above with read rules for orgs and teams, and a team owner.
fn policy_schema(orgs: PolicyExpr, teams: PolicyExpr) -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("orgs")
                    .column("name", ColumnType::Text)
                    .policies(read_and_allow_all_writes(orgs)),
            )
            .table(
                TableSchemaBuilder::new("teams")
                    .fk_column("org_id", "orgs")
                    .column("kind", ColumnType::Text)
                    .nullable_column("owner", ColumnType::Text)
                    .policies(read_and_allow_all_writes(teams)),
            )
            .table(
                TableSchemaBuilder::new("memberships")
                    .fk_column("team_id", "teams")
                    .column("member", ColumnType::Text)
                    .column("kind", ColumnType::Text)
                    .policies(read_and_allow_all_writes(session_eq("member", &ME))),
            )
            .build(),
    )
}

/// A server and user 1's client over `schema`: org 1 with team 1, user 1's
/// membership of it, and `owner` owning the team.
fn policy_pair(schema: JazzSchema, owner: u8) -> (Db, Db) {
    let open = |node: u8, author: AuthorSubject| {
        let config = DbConfig::new(
            schema.clone(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        );
        if node == 0 {
            block_on(Db::open_history_complete(config))
        } else {
            block_on(Db::open(config))
        }
        .unwrap()
    };
    let server = open(0, AuthorSubject::SYSTEM);
    seed(&server, "orgs", id(1, 1), &[("name", text("org 1"))]);
    seed(
        &server,
        "teams",
        id(2, 1),
        &[
            ("org_id", Value::Uuid(id(1, 1).0)),
            ("kind", text("eng")),
            ("owner", member(owner)),
        ],
    );
    seed(
        &server,
        "memberships",
        id(3, 1),
        &[
            ("team_id", Value::Uuid(id(2, 1).0)),
            ("member", member(1)),
            ("kind", text("eng")),
        ],
    );
    let client = open(1, user(1));
    let (client_side, server_side) = duplex();
    let _ = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, user(1)).unwrap();
    (server, client)
}

/// A team that joins a held org while the reader may not read it, and
/// becomes readable later, brings its support then: the org stays when the
/// team that first brought it is deleted.
#[test]
fn a_synced_join_follows_the_support_of_a_row_once_it_is_readable() {
    let (server, client) =
        policy_pair(policy_schema(PolicyExpr::True, session_eq("owner", &ME)), 1);
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);

    // Team 3 joins org 1 owned by user 2, with user 1's membership.
    seed(
        &server,
        "teams",
        id(2, 3),
        &[
            ("org_id", Value::Uuid(id(1, 1).0)),
            ("kind", text("eng")),
            ("owner", member(2)),
        ],
    );
    seed(
        &server,
        "memberships",
        id(3, 6),
        &[
            ("team_id", Value::Uuid(id(2, 3).0)),
            ("member", member(1)),
            ("kind", text("eng")),
        ],
    );
    pump(&server, &client);
    // User 1 takes team 3 over: it becomes readable to her.
    block_on(server.update(
        "teams",
        id(2, 3),
        BTreeMap::from([("owner".to_owned(), member(1))]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &client);
    block_on(server.delete("teams", id(2, 1), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&server, &query, ReadTier::LocalOnly), [id(1, 1)]);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
}

/// Two reads of orgs in one session, through the orgs' read rule (a team
/// she is a member of): a team that joins org 1 has its support followed
/// for each, so either may end and the other keeps the org.
#[test]
fn a_synced_policy_read_follows_a_new_row_for_each_subscription() {
    for ended in 0..2 {
        let (server, client) = policy_pair(
            policy_schema(
                exists("teams", vec![outer_eq("org_id", "id")]),
                exists(
                    "memberships",
                    vec![outer_eq("team_id", "id"), session_eq("member", &ME)],
                ),
            ),
            1,
        );
        let reads = [
            Query::from("orgs"),
            Query::from("orgs").filter(ne(col("name"), lit("none"))),
        ];
        let mut streams: Vec<_> = reads
            .iter()
            .map(|query| {
                let prepared = client.prepare_query(query).unwrap();
                Some(block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap())
            })
            .collect();
        pump(&server, &client);
        let kept = &reads[1 - ended];
        assert_eq!(ids(&client, kept, ReadTier::LocalOnly), [id(1, 1)]);

        // Her membership of team 3 first, then team 3 joins org 1.
        seed(
            &server,
            "memberships",
            id(3, 6),
            &[
                ("team_id", Value::Uuid(id(2, 3).0)),
                ("member", member(1)),
                ("kind", text("eng")),
            ],
        );
        pump(&server, &client);
        seed(
            &server,
            "teams",
            id(2, 3),
            &[("org_id", Value::Uuid(id(1, 1).0)), ("kind", text("eng"))],
        );
        pump(&server, &client);
        streams[ended] = None;
        pump(&server, &client);
        block_on(server.delete("teams", id(2, 1), Default::default())).unwrap();
        pump(&server, &client);
        assert_eq!(ids(&server, kept, ReadTier::LocalOnly), [id(1, 1)]);
        assert_eq!(
            ids(&client, kept, ReadTier::LocalOnly),
            [id(1, 1)],
            "read {} ended",
            ended + 1
        );
        assert_eq!(
            ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
            [id(3, 1), id(3, 6)],
            "read {} ended: the membership that keeps org 1 readable",
            ended + 1
        );
        drop(streams);
    }
}

/// A deleted team supports no org, so the server's walk stops at it: its
/// tombstone ships (one row, in case the client holds the team), but the
/// memberships reached only through it do not.
#[test]
fn a_synced_join_does_not_walk_past_a_deleted_row() {
    let server = server();
    // Team 3 of org 1, with user 1's membership, deleted before she reads.
    seed(
        &server,
        "teams",
        id(2, 3),
        &[("org_id", Value::Uuid(id(1, 1).0)), ("kind", text("eng"))],
    );
    seed(
        &server,
        "memberships",
        id(3, 6),
        &[
            ("team_id", Value::Uuid(id(2, 3).0)),
            ("member", member(1)),
            ("kind", text("eng")),
        ],
    );
    block_on(server.delete("teams", id(2, 3), Default::default())).unwrap();
    let client = connect(&server, user(1));
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1)],
        "the membership under the deleted team is not shipped"
    );
    assert_eq!(
        ids(&client, &Query::from("teams"), ReadTier::LocalOnly),
        [id(2, 1)]
    );
    assert_eq!(
        held_with_deleted(&client, "teams"),
        [id(2, 1), id(2, 3)],
        "the deleted team arrives as a tombstone"
    );
}

/// A membership of team 3 for user 1, on `server`.
fn late_membership(server: &Db, row: RowUuid) {
    seed(
        server,
        "memberships",
        row,
        &[
            ("team_id", Value::Uuid(id(2, 3).0)),
            ("member", member(1)),
            ("kind", text("eng")),
        ],
    );
}

/// A team deleted after the opening supports no org, as one deleted before
/// it does: the server stops following what only the team reached, so a
/// membership added under it later does not reach the client. The
/// membership the client got before the delete stays.
///
/// ```
/// alice ──subscribe──► server ──org 1, team 3, membership 6──► alice
/// server: delete team 3 ──tombstone──► alice
/// server: insert membership 8 of team 3 ──✗── alice
/// ```
#[test]
fn a_synced_join_stops_following_a_row_deleted_after_the_opening() {
    let server = server();
    team_three(&server);
    let client = connect(&server, user(1));
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1), id(3, 6)]
    );

    block_on(server.delete("teams", id(2, 3), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        held_with_deleted(&client, "teams"),
        [id(2, 1), id(2, 3)],
        "the deleted team's tombstone ships"
    );
    late_membership(&server, id(3, 8));
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1), id(3, 6)],
        "a membership added under the deleted team is not shipped"
    );
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
}

/// The same when the membership is added in the tick that deletes the
/// team: the delete is judged before the rows written with it.
#[test]
fn a_synced_join_stops_following_a_row_deleted_with_a_new_child() {
    let server = server();
    team_three(&server);
    let client = connect(&server, user(1));
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);

    late_membership(&server, id(3, 8));
    block_on(server.delete("teams", id(2, 3), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1), id(3, 6)],
        "a membership added with the delete is not shipped"
    );
    assert_eq!(held_with_deleted(&client, "teams"), [id(2, 1), id(2, 3)]);
}

/// The org, team and membership schema with each table branched by
/// `branch_id`.
fn branched_schema() -> JazzSchema {
    let branched = |name: &str| {
        TableSchemaBuilder::new(name)
            .column("branch_id", ColumnType::Uuid)
            .branch_by("branch_id")
    };
    compile_schema(
        &SchemaBuilder::new()
            .table(
                branched("orgs")
                    .column("name", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                branched("teams")
                    .fk_column("org_id", "orgs")
                    .policies(allow_all_policies()),
            )
            .table(
                branched("memberships")
                    .fk_column("team_id", "teams")
                    .column("member", ColumnType::Text)
                    .policies(read_and_allow_all_writes(session_eq("member", &ME))),
            )
            .build(),
    )
}

fn branch(byte: u8) -> BranchSelector {
    BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([byte; 16])))])
}

/// Insert `row` into `table` on branch `on`.
fn seed_on(db: &Db, table: &str, row: RowUuid, pairs: &[(&str, Value)], on: &BranchSelector) {
    let cells = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect::<BTreeMap<_, _>>();
    block_on(db.insert(
        table,
        cells,
        InsertOptions {
            row_id: Some(row),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            target: ExactWriteTarget::Branch(on.clone()),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// A team deleted on a draft branch is still alive on main: alice, reading
/// main, keeps getting the memberships added under it there. A delete lets
/// go of a row's support only once no copy of it is alive.
///
/// ```
/// alice ──subscribe on main──► server ──org 1, teams 1 and 3──► alice
/// server: delete team 3 on draft (base main)
/// server: insert membership 8 of team 3 on main ──► alice
/// ```
#[test]
fn a_synced_join_keeps_following_a_row_deleted_on_another_branch() {
    let (main, draft) = (branch(0xe1), branch(0xe2));
    let schema = branched_schema();
    let open_on = |node: u8, author: AuthorSubject| {
        let config = DbConfig::new(
            schema.clone(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        );
        if node == 0 {
            block_on(Db::open_history_complete(config))
        } else {
            block_on(Db::open(config))
        }
        .unwrap()
    };
    let server = open_on(0, AuthorSubject::SYSTEM);
    seed_on(&server, "orgs", id(1, 1), &[("name", text("org 1"))], &main);
    for n in [1, 3] {
        seed_on(
            &server,
            "teams",
            id(2, n),
            &[("org_id", Value::Uuid(id(1, 1).0))],
            &main,
        );
        seed_on(
            &server,
            "memberships",
            id(3, n),
            &[("team_id", Value::Uuid(id(2, n).0)), ("member", member(1))],
            &main,
        );
    }
    let client = open_on(1, user(1));
    let (client_side, server_side) = duplex();
    let _ = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, user(1)).unwrap();
    let view = ReadOpts::default().branch_view(main.clone(), None);
    let memberships = client.prepare_query(&Query::from("memberships")).unwrap();
    let held = |client: &Db| -> Vec<RowUuid> {
        let mut ids: Vec<RowUuid> = block_on(client.all(
            &memberships,
            ReadOpts {
                tier: ReadTier::LocalOnly,
                ..view.clone()
            },
        ))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect();
        ids.sort();
        ids
    };
    let prepared = client.prepare_query(&orgs_with_members()).unwrap();
    let _stream = block_on(client.subscribe(&prepared, view.clone())).unwrap();
    pump(&server, &client);
    assert_eq!(held(&client), [id(3, 1), id(3, 3)]);

    block_on(server.delete(
        "teams",
        id(2, 3),
        DeleteOptions {
            target: WriteTarget::BranchView {
                head: draft,
                base: Some(BranchViewBase::Current(main.clone())),
            },
            ..Default::default()
        },
    ))
    .unwrap();
    pump(&server, &client);
    seed_on(
        &server,
        "memberships",
        id(3, 8),
        &[("team_id", Value::Uuid(id(2, 3).0)), ("member", member(1))],
        &main,
    );
    pump(&server, &client);
    assert_eq!(
        held(&client),
        [id(3, 1), id(3, 3), id(3, 8)],
        "team 3 is alive on main: its new membership ships"
    );
}

/// A team deleted after the opening and then restored supports its org
/// again: the server follows its support anew, so the membership added
/// while it was deleted arrives, and the org stays when the team that
/// first brought it is deleted.
#[test]
fn a_synced_join_follows_a_row_restored_after_a_live_delete() {
    let server = server();
    team_three(&server);
    let client = connect(&server, user(1));
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    block_on(server.delete("teams", id(2, 3), Default::default())).unwrap();
    pump(&server, &client);
    late_membership(&server, id(3, 8));
    pump(&server, &client);

    block_on(server.restore("teams", id(2, 3), None, Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1), id(3, 6), id(3, 8)],
        "the restored team's support ships"
    );
    late_membership(&server, id(3, 9));
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1), id(3, 6), id(3, 8), id(3, 9)],
        "a membership added under the restored team ships"
    );
    block_on(server.delete("teams", id(2, 1), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
    assert_eq!(ids(&client, &query, ReadTier::Remote), [id(1, 1)]);
}

/// Orgs whose teams have a lead (a person, reached by id) with a skill
/// user 1 may read: each person's skills hold their `member`.
fn leads_schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("orgs")
                    .column("name", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("people")
                    .column("name", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("teams")
                    .fk_column("org_id", "orgs")
                    .fk_column("lead_id", "people")
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("skills")
                    .fk_column("person_id", "people")
                    .column("member", ColumnType::Text)
                    .policies(read_and_allow_all_writes(session_eq("member", &ME))),
            )
            .build(),
    )
}

/// Orgs through team -> lead (by id) -> skill.
fn orgs_with_skilled_leads() -> Query {
    let skills = Query::from("people")
        .join_via("skills", "person_id", [])
        .joins
        .remove(0);
    let mut lead = Query::from("teams")
        .join_via_row_id("people", "lead_id", [])
        .joins
        .remove(0);
    lead.nested_joins.push(skills);
    Query::from("orgs").join_via_with_nested_joins("teams", "org_id", [], [lead])
}

/// A server with org 1, teams 1 and 3 led by persons 1 and 3, each with a
/// skill of user 1, and user 1's client of it.
fn leads_pair() -> (Db, Db) {
    let schema = leads_schema();
    let open_on = |node: u8, author: AuthorSubject| {
        let config = DbConfig::new(
            schema.clone(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        );
        if node == 0 {
            block_on(Db::open_history_complete(config))
        } else {
            block_on(Db::open(config))
        }
        .unwrap()
    };
    let server = open_on(0, AuthorSubject::SYSTEM);
    seed(&server, "orgs", id(1, 1), &[("name", text("org 1"))]);
    for n in [1, 3] {
        seed(&server, "people", id(4, n), &[("name", text("lead"))]);
        seed(
            &server,
            "teams",
            id(2, n),
            &[
                ("org_id", Value::Uuid(id(1, 1).0)),
                ("lead_id", Value::Uuid(id(4, n).0)),
            ],
        );
        seed(
            &server,
            "skills",
            id(5, n),
            &[
                ("person_id", Value::Uuid(id(4, n).0)),
                ("member", member(1)),
            ],
        );
    }
    let client = open_on(1, user(1));
    let (client_side, server_side) = duplex();
    let _ = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, user(1)).unwrap();
    (server, client)
}

/// A lead reached by id, deleted before the opening and restored later,
/// has its support followed then, as a row joining a correlation does: its
/// skill and one added after the restore reach the client.
///
/// ```
/// server: delete person 3
/// alice ──subscribe──► server ──org 1, person 3's tombstone──► alice
/// server: restore person 3 ──person 3, skill 3──► alice
/// server: insert skill 8 of person 3 ──► alice
/// ```
#[test]
fn a_synced_join_follows_a_row_by_id_restored_after_the_opening() {
    let (server, client) = leads_pair();
    block_on(server.delete("people", id(4, 3), Default::default())).unwrap();
    let prepared = client.prepare_query(&orgs_with_skilled_leads()).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("skills"), ReadTier::LocalOnly),
        [id(5, 1)]
    );

    block_on(server.restore("people", id(4, 3), None, Default::default())).unwrap();
    pump(&server, &client);
    seed(
        &server,
        "skills",
        id(5, 8),
        &[
            ("person_id", Value::Uuid(id(4, 3).0)),
            ("member", member(1)),
        ],
    );
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("skills"), ReadTier::LocalOnly),
        [id(5, 1), id(5, 3), id(5, 8)],
        "the restored lead's skills ship"
    );
}

/// The same when the lead is deleted after the opening: the delete lets go
/// of its support, and the restore follows it again through its id watch.
#[test]
fn a_synced_join_follows_a_row_by_id_restored_after_a_live_delete() {
    let (server, client) = leads_pair();
    let prepared = client.prepare_query(&orgs_with_skilled_leads()).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("skills"), ReadTier::LocalOnly),
        [id(5, 1), id(5, 3)]
    );

    block_on(server.delete("people", id(4, 3), Default::default())).unwrap();
    pump(&server, &client);
    block_on(server.restore("people", id(4, 3), None, Default::default())).unwrap();
    pump(&server, &client);
    seed(
        &server,
        "skills",
        id(5, 8),
        &[
            ("person_id", Value::Uuid(id(4, 3).0)),
            ("member", member(1)),
        ],
    );
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("skills"), ReadTier::LocalOnly),
        [id(5, 1), id(5, 3), id(5, 8)],
        "a skill of the restored lead ships"
    );
}

/// A lead whose team is deleted after the opening stays alive but is reached
/// through nothing the read follows: a write to it does not bring its
/// support back, so a skill added afterwards does not ship. Restoring
/// the team reaches the lead again, and its support follows.
///
/// ```
/// alice ──subscribe──► server ──org 1, teams 1 and 3, persons, skills──► alice
/// server: delete team 3 ──tombstone──► alice
/// server: rename person 3 ──► alice (she holds it)
/// server: insert skill 8 of person 3 ──✗── alice
/// server: restore team 3 ──skill 8──► alice
/// ```
#[test]
fn a_synced_join_does_not_follow_a_row_by_id_whose_parent_was_deleted() {
    let (server, client) = leads_pair();
    let prepared = client.prepare_query(&orgs_with_skilled_leads()).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("skills"), ReadTier::LocalOnly),
        [id(5, 1), id(5, 3)]
    );

    block_on(server.delete("teams", id(2, 3), Default::default())).unwrap();
    pump(&server, &client);
    block_on(server.update(
        "people",
        id(4, 3),
        BTreeMap::from([("name".to_owned(), text("renamed"))]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &client);
    seed(
        &server,
        "skills",
        id(5, 8),
        &[
            ("person_id", Value::Uuid(id(4, 3).0)),
            ("member", member(1)),
        ],
    );
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("skills"), ReadTier::LocalOnly),
        [id(5, 1), id(5, 3)],
        "a skill of the orphaned lead is not shipped"
    );

    // Team 3 restored reaches its lead again: the lead's support follows.
    block_on(server.restore("teams", id(2, 3), None, Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("skills"), ReadTier::LocalOnly),
        [id(5, 1), id(5, 3), id(5, 8)],
        "the lead's skills ship once its team is restored"
    );
}

/// A team deleted after its membership reached the client takes its org
/// out of the result when no live path to the org remains.
#[test]
fn a_synced_join_drops_a_root_whose_only_path_is_deleted_later() {
    let server = server();
    let client = connect(&server, user(1));
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1)]
    );

    block_on(server.delete("teams", id(2, 1), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), []);
    assert_eq!(ids(&client, &query, ReadTier::Remote), []);
    assert_eq!(
        ids(&client, &Query::from("teams"), ReadTier::LocalOnly),
        [],
        "the tombstone of a team the client held ships"
    );
}

/// An include of a deleted row sends its tombstone, whether or not the
/// client held the row: a tombstone is one row, and the client may hold a
/// copy it no longer watches.
#[test]
fn a_synced_include_of_a_deleted_row_sends_its_tombstone() {
    let server = server();
    block_on(server.delete("orgs", id(1, 1), Default::default())).unwrap();
    let client = connect(&server, user(1));
    let query = Query::from("teams").include("org_id");
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("teams"), ReadTier::LocalOnly),
        [id(2, 1), id(2, 2)]
    );
    assert_eq!(held_with_deleted(&client, "orgs"), [id(1, 1), id(1, 2)]);
    assert_eq!(
        ids(&client, &Query::from("orgs"), ReadTier::LocalOnly),
        [id(1, 2)]
    );

    // Org 2, which the client holds, is deleted: its tombstone ships too.
    block_on(server.delete("orgs", id(1, 2), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(held_with_deleted(&client, "orgs"), [id(1, 1), id(1, 2)]);
    assert_eq!(ids(&client, &Query::from("orgs"), ReadTier::LocalOnly), []);
}

/// A row the client keeps from a subscription it ended is no longer
/// watched, but the client still holds it: when the row is deleted, the
/// next walk that reaches it ships its tombstone.
#[test]
fn a_synced_join_deletes_a_row_kept_from_an_ended_subscription() {
    let server = server();
    // Org 1 stays in the result through team 3 after team 1 is deleted.
    seed(
        &server,
        "teams",
        id(2, 3),
        &[("org_id", Value::Uuid(id(1, 1).0)), ("kind", text("eng"))],
    );
    seed(
        &server,
        "memberships",
        id(3, 6),
        &[
            ("team_id", Value::Uuid(id(2, 3).0)),
            ("member", member(1)),
            ("kind", text("eng")),
        ],
    );
    let client = connect(&server, user(1));
    let teams = client.prepare_query(&Query::from("teams")).unwrap();
    let stream = block_on(client.subscribe(&teams, ReadOpts::default())).unwrap();
    pump(&server, &client);
    drop(stream);
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("teams"), ReadTier::LocalOnly),
        [id(2, 1), id(2, 2), id(2, 3)]
    );

    block_on(server.delete("teams", id(2, 1), Default::default())).unwrap();
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
    assert!(
        !ids(&client, &Query::from("teams"), ReadTier::LocalOnly).contains(&id(2, 1)),
        "the client's kept copy of team 1 is deleted"
    );
}

#[test]
fn a_synced_uncorrelated_join_is_refused() {
    let server = server();
    let client = connect(&server, user(1));
    let mut query = Query::from("orgs").join_via("teams", "org_id", [eq(col("kind"), lit("eng"))]);
    query.joins[0].target = jazz::query::JoinTarget::Uncorrelated;
    query.joins[0].on_column = String::new();
    let error = match client.prepare_query(&query) {
        Err(error) => error,
        Ok(prepared) => match block_on(client.subscribe(&prepared, ReadOpts::default())) {
            Err(error) => error,
            Ok(_) => panic!("an uncorrelated join must not sync silently"),
        },
    };
    assert!(
        error.message.contains("not supported yet"),
        "{}",
        error.message
    );
}

#[test]
fn a_joined_row_the_reader_cannot_read_does_not_match() {
    let db = server();
    let prepared = db.prepare_query(&orgs_with_members()).unwrap();
    for (n, org) in [(1, id(1, 1)), (2, id(1, 2))] {
        let rows = block_on(db.all_for_identity(&prepared, ReadOpts::default(), user(n))).unwrap();
        assert_eq!(
            rows.iter().map(|row| row.row_uuid()).collect::<Vec<_>>(),
            [org],
            "the other org is reachable only through the other user's membership"
        );
    }
}

/// Bundles hold their parts in an array of references.
fn bundles_schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("parts")
                    .column("label", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("bundles")
                    .column(
                        "items",
                        ColumnType::Array {
                            element: Box::new(ColumnType::Uuid),
                        },
                    )
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn open_bundles(node: u8) -> Db {
    let config = DbConfig::new(
        bundles_schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author: AuthorSubject::SYSTEM,
        },
    );
    if node == 0 {
        block_on(Db::open_history_complete(config))
    } else {
        block_on(Db::open(config))
    }
    .unwrap()
}

fn bundles() -> Db {
    let db = open_bundles(0);
    for (n, label) in [(1, "A"), (2, "B"), (3, "C")] {
        seed(&db, "parts", id(4, n), &[("label", text(label))]);
    }
    let holding =
        |parts: &[u8]| Value::Array(parts.iter().map(|&n| Value::Uuid(id(4, n).0)).collect());
    seed(&db, "bundles", id(5, 1), &[("items", holding(&[2, 1]))]);
    seed(&db, "bundles", id(5, 2), &[("items", holding(&[3]))]);
    db
}

fn parts_of_bundle_one() -> Query {
    Query::from("parts").join_via(
        "bundles",
        "items",
        [eq(col("id"), lit(Value::Uuid(id(5, 1).0)))],
    )
}

#[test]
fn a_join_through_an_array_of_references_matches_the_rows_it_holds() {
    let db = bundles();
    // Parts some bundle holds (a reverse hop): the parts of bundle 1.
    assert_eq!(
        ids(&db, &parts_of_bundle_one(), ReadTier::LocalOnly),
        [id(4, 1), id(4, 2)]
    );
    // Bundles holding a part (a forward hop through the array).
    let bundles = Query::from("bundles").join_via_column(
        "parts",
        "id",
        "items",
        [eq(col("label"), lit("C"))],
    );
    assert_eq!(ids(&db, &bundles, ReadTier::LocalOnly), [id(5, 2)]);
}

#[test]
fn a_synced_join_through_an_array_ships_the_rows_holding_the_result() {
    let server = bundles();
    let client = open_bundles(9);
    let (client_side, server_side) = duplex();
    let _ = block_on(client.connect_upstream(client_side));
    server
        .accept_subscriber(server_side, AuthorSubject::SYSTEM)
        .unwrap();
    let prepared = client.prepare_query(&parts_of_bundle_one()).unwrap();
    let subscription = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    drop(subscription);
    // The replica holds the bundle the join goes through, so it answers
    // the read itself.
    assert_eq!(
        ids(&client, &parts_of_bundle_one(), ReadTier::LocalOnly),
        [id(4, 1), id(4, 2)]
    );
}

/// Which table a `team_access` grant of the reader guards (see
/// [`grant_schema`]).
#[derive(Clone, Copy)]
enum Guarded {
    /// A team is readable through a grant of it.
    Teams,
    /// A membership is readable through a grant of its team (and teams
    /// are readable to all).
    Memberships,
}

/// Orgs, teams and memberships as above, where `guarded` is readable only
/// through a `team_access` row granting the reader the team.
fn grant_schema(guarded: Guarded) -> JazzSchema {
    let granted = |column: &str| {
        exists(
            "team_access",
            vec![outer_eq("team_id", column), session_eq("member", &ME)],
        )
    };
    let (teams, memberships) = match guarded {
        Guarded::Teams => (granted("id"), session_eq("member", &ME)),
        Guarded::Memberships => (PolicyExpr::True, granted("team_id")),
    };
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("orgs")
                    .column("name", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("teams")
                    .fk_column("org_id", "orgs")
                    .column("kind", ColumnType::Text)
                    .policies(read_and_allow_all_writes(teams)),
            )
            .table(
                TableSchemaBuilder::new("team_access")
                    .fk_column("team_id", "teams")
                    .column("member", ColumnType::Text)
                    .policies(read_and_allow_all_writes(session_eq("member", &ME))),
            )
            .table(
                TableSchemaBuilder::new("memberships")
                    .fk_column("team_id", "teams")
                    .column("member", ColumnType::Text)
                    .column("kind", ColumnType::Text)
                    .policies(read_and_allow_all_writes(memberships)),
            )
            .build(),
    )
}

/// User 1's grant `grant` of team `team`, on `server`.
fn grant(server: &Db, grant: RowUuid, team: RowUuid) {
    seed(
        server,
        "team_access",
        grant,
        &[("team_id", Value::Uuid(team.0)), ("member", member(1))],
    );
}

/// A server over [`grant_schema`] with org 1, team 1 granted to user 1
/// and her membership of it, and user 1's client of it.
fn grant_pair(guarded: Guarded) -> (Db, Db) {
    grant_pair_as(guarded, user(1))
}

/// [`grant_pair`] with a client the server serves as `author`.
fn grant_pair_as(guarded: Guarded, author: AuthorSubject) -> (Db, Db) {
    let open = |node: u8, author: AuthorSubject| {
        let config = DbConfig::new(
            grant_schema(guarded),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        );
        if node == 0 {
            block_on(Db::open_history_complete(config))
        } else {
            block_on(Db::open(config))
        }
        .unwrap()
    };
    let server = open(0, AuthorSubject::SYSTEM);
    seed(&server, "orgs", id(1, 1), &[("name", text("org 1"))]);
    seed(
        &server,
        "teams",
        id(2, 1),
        &[("org_id", Value::Uuid(id(1, 1).0)), ("kind", text("eng"))],
    );
    grant(&server, id(5, 1), id(2, 1));
    seed(
        &server,
        "memberships",
        id(3, 1),
        &[
            ("team_id", Value::Uuid(id(2, 1).0)),
            ("member", member(1)),
            ("kind", text("eng")),
        ],
    );
    let client = open(1, author);
    let (client_side, server_side) = duplex();
    let _ = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, author).unwrap();
    (server, client)
}

/// Team 3 of org 1 with user 1's membership, joined unreadable (no grant
/// of team 3), before or after her opening; then granted, with no write
/// to team 3 or the membership: both reach her, so org 1 stays in her
/// result when team 1 is deleted.
fn granted_after_joining(before_opening: bool) {
    let (server, client) = grant_pair(Guarded::Teams);
    if before_opening {
        team_three(&server);
    }
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    if !before_opening {
        team_three(&server);
        pump(&server, &client);
    }
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1)],
        "nothing of team 3 she may not read yet"
    );

    grant(&server, id(5, 3), id(2, 3));
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("teams"), ReadTier::LocalOnly),
        [id(2, 1), id(2, 3)]
    );
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1), id(3, 6)],
        "the granted rows' support ships with them"
    );
    block_on(server.delete("teams", id(2, 1), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
}

/// A team held unreadable from the opening, granted later, brings its
/// support with it.
///
/// ```
/// server: team 3 + alice's membership of it (no grant)
/// alice ──subscribe──► server ──org 1, team 1, membership 1──► alice
/// admin ──grant team 3──► server ──team 3, membership 6──► alice
/// ```
#[test]
fn a_synced_join_follows_the_support_of_a_row_granted_after_the_opening() {
    granted_after_joining(true);
}

/// A team that joins a held org while unreadable reaches the reader, with
/// its support, once she is granted it.
///
/// ```
/// alice ──subscribe──► server
/// server: team 3 joins org 1 + alice's membership (no grant): nothing ships
/// admin ──grant team 3──► server ──team 3, membership 6──► alice
/// ```
#[test]
fn a_synced_join_ships_a_row_that_joined_unreadable_once_granted() {
    granted_after_joining(false);
}

/// The same one level down: a membership (no support of its own) added
/// under a held team while unreadable reaches the reader once her grant
/// makes it readable.
///
/// ```
/// server: team 3 of org 1 (readable to all)
/// alice ──subscribe──► server ──org 1, teams 1 and 3──► alice
/// server: membership 6 of team 3 (no grant): nothing ships
/// admin ──grant team 3──► server ──membership 6──► alice
/// ```
#[test]
fn a_synced_join_ships_a_supporting_row_that_joined_unreadable_once_granted() {
    let (server, client) = grant_pair(Guarded::Memberships);
    seed(
        &server,
        "teams",
        id(2, 3),
        &[("org_id", Value::Uuid(id(1, 1).0)), ("kind", text("eng"))],
    );
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    seed(
        &server,
        "memberships",
        id(3, 6),
        &[
            ("team_id", Value::Uuid(id(2, 3).0)),
            ("member", member(1)),
            ("kind", text("eng")),
        ],
    );
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1)],
        "nothing she may not read yet"
    );

    grant(&server, id(5, 3), id(2, 3));
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1), id(3, 6)]
    );
    block_on(server.delete("teams", id(2, 1), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
}

/// A team that joined unreadable and was deleted is no longer rechecked:
/// a grant of it later ships nothing, not even its tombstone (the client
/// never held the team).
///
/// ```
/// alice ──subscribe──► server
/// server: team 3 joins org 1 (no grant), then is deleted: nothing ships
/// admin ──grant team 3──► server: nothing ships
/// ```
#[test]
fn a_synced_join_forgets_an_unreadable_row_once_it_is_deleted() {
    let (server, client) = grant_pair(Guarded::Teams);
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    team_three(&server);
    pump(&server, &client);
    block_on(server.delete("teams", id(2, 3), Default::default())).unwrap();
    pump(&server, &client);
    grant(&server, id(5, 3), id(2, 3));
    pump(&server, &client);
    assert_eq!(held_with_deleted(&client, "teams"), [id(2, 1)]);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
}

/// A team granted to user 1 that joins a held org after her opening, then
/// has its grant deleted, with no write to the team: it leaves her
/// replica, as one held from the opening does, and org 1 leaves her result
/// once team 1 is deleted.
///
/// ```
/// alice ──subscribe──► server
/// server: team 3 (granted) joins org 1 ──team 3, membership 6──► alice
/// admin ──revoke team 3──► server ──team 3 evicted──► alice
/// ```
#[test]
fn a_synced_join_evicts_a_row_that_joined_readable_once_revoked() {
    let (server, client) = grant_pair(Guarded::Teams);
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    grant(&server, id(5, 3), id(2, 3));
    team_three(&server);
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("teams"), ReadTier::LocalOnly),
        [id(2, 1), id(2, 3)]
    );

    block_on(server.delete("team_access", id(5, 3), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("teams"), ReadTier::LocalOnly),
        [id(2, 1)],
        "team 3 leaves her replica"
    );
    block_on(server.delete("teams", id(2, 1), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&client, &query, ReadTier::LocalOnly),
        Vec::<RowUuid>::new()
    );
}

/// The same one level down: a membership readable through a grant of its
/// team, added under a held team after her opening, leaves her replica
/// once the grant is deleted.
#[test]
fn a_synced_join_evicts_a_supporting_row_that_joined_readable_once_revoked() {
    let (server, client) = grant_pair(Guarded::Memberships);
    seed(
        &server,
        "teams",
        id(2, 3),
        &[("org_id", Value::Uuid(id(1, 1).0)), ("kind", text("eng"))],
    );
    grant(&server, id(5, 3), id(2, 3));
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    seed(
        &server,
        "memberships",
        id(3, 6),
        &[
            ("team_id", Value::Uuid(id(2, 3).0)),
            ("member", member(1)),
            ("kind", text("eng")),
        ],
    );
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1), id(3, 6)]
    );

    block_on(server.delete("team_access", id(5, 3), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1)],
        "membership 6 leaves her replica"
    );
}

/// A team user 1 adds herself to a held org without a grant, so she may
/// write it but not read it, then is granted: its support reaches her as
/// a server-written team's does, so org 1 stays when team 1 is deleted.
///
/// ```
/// alice ──insert team 3 (no grant)──► server
/// server: membership 6 of team 3
/// admin ──grant team 3──► server ──team 3, membership 6──► alice
/// ```
#[test]
fn a_synced_join_follows_the_support_of_its_own_write_once_granted() {
    let (server, client) = grant_pair(Guarded::Teams);
    let query = orgs_with_members();
    let prepared = client.prepare_query(&query).unwrap();
    let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    block_on(client.insert(
        "teams",
        BTreeMap::from([
            ("org_id".to_owned(), Value::Uuid(id(1, 1).0)),
            ("kind".to_owned(), text("eng")),
        ]),
        jazz::db::InsertOptions {
            row_id: Some(id(2, 3)),
            ..Default::default()
        },
    ))
    .unwrap();
    pump(&server, &client);
    seed(
        &server,
        "memberships",
        id(3, 6),
        &[
            ("team_id", Value::Uuid(id(2, 3).0)),
            ("member", member(1)),
            ("kind", text("eng")),
        ],
    );
    pump(&server, &client);

    grant(&server, id(5, 3), id(2, 3));
    pump(&server, &client);
    assert_eq!(
        ids(&client, &Query::from("memberships"), ReadTier::LocalOnly),
        [id(3, 1), id(3, 6)],
        "her team's support reaches her once granted"
    );
    block_on(server.delete("teams", id(2, 1), Default::default())).unwrap();
    pump(&server, &client);
    assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
}

/// A trusted link (a server-to-server session, which reads every row) has
/// no access to lose: the server keeps no supporting row for it, from the
/// opening or from rows that join later, while a reader's session keeps
/// those it may lose. (`supporting_rows_kept_for_test` is a white-box
/// count: what a trusted session keeps is not visible to its client, and
/// keeping it would grow with every joined row until the read ends.)
#[test]
fn a_synced_join_keeps_no_supporting_row_for_a_trusted_link() {
    for (trusted, author) in [(true, AuthorSubject::SYSTEM), (false, user(1))] {
        let (server, client) = grant_pair_as(Guarded::Teams, author);
        let query = orgs_with_members();
        let prepared = client.prepare_query(&query).unwrap();
        let _stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
        pump(&server, &client);
        grant(&server, id(5, 3), id(2, 3));
        team_three(&server);
        pump(&server, &client);
        assert_eq!(ids(&client, &query, ReadTier::LocalOnly), [id(1, 1)]);
        let kept = server.supporting_rows_kept_for_test();
        if trusted {
            assert_eq!(kept, 0, "a trusted link keeps nothing");
        } else {
            assert!(kept > 0, "a reader's session keeps what she may lose");
        }
    }
}
