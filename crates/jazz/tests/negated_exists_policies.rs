//! A read policy can negate an `exists`: a row is readable unless some
//! other row exists. Here a status row is readable by everyone unless its
//! author has an opt-out row; its author always reads it. The opt-out rows
//! are readable only by their own author.
//!
//! The replica must follow the server: an opt-out appearing revokes the
//! status row, its removal grants it back, and the opt-out row itself never
//! reaches a reader who can't read it.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::collections::BTreeMap;

use common::duplex_transport::duplex;
use common::{
    allow_all_policies, compile_schema, exists, outer_eq, read_and_allow_all_writes, session_eq,
};
use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, InsertOptions, ReadOpts, ReadTier, WriteIdentity,
    block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, OpenTransactionId, PolicyExpr, SchemaBuilder, TableSchemaBuilder};

const ME: [&str; 2] = ["identity", "subject"];

fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("statuses")
                    .column("owner", ColumnType::Text)
                    .column("place", ColumnType::Text)
                    .policies(read_and_allow_all_writes(PolicyExpr::or(vec![
                        session_eq("owner", &ME),
                        PolicyExpr::not(exists("opt_outs", vec![outer_eq("owner", "owner")])),
                    ]))),
            )
            .table(
                TableSchemaBuilder::new("opt_outs")
                    .column("owner", ColumnType::Text)
                    .policies(read_and_allow_all_writes(session_eq("owner", &ME))),
            )
            .table(
                // Pings point at statuses, which a read includes.
                TableSchemaBuilder::new("pings")
                    .fk_column("status", "statuses")
                    .policies(allow_all_policies()),
            )
            .table(
                // A note is readable with a grant and without a block.
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(read_and_allow_all_writes(PolicyExpr::and(vec![
                        exists(
                            "grants",
                            vec![outer_eq("note", "id"), session_eq("user", &ME)],
                        ),
                        PolicyExpr::not(exists(
                            "blocks",
                            vec![outer_eq("note", "id"), session_eq("user", &ME)],
                        )),
                    ]))),
            )
            .table(
                TableSchemaBuilder::new("grants")
                    .fk_column("note", "notes")
                    .column("user", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("blocks")
                    .fk_column("note", "notes")
                    .column("user", ColumnType::Text)
                    .policies(read_and_allow_all_writes(PolicyExpr::False)),
            )
            .table(
                // Only an author without a ban may post.
                TableSchemaBuilder::new("posts")
                    .column("author", ColumnType::Text)
                    .policies(allow_all_policies().with_insert(PolicyExpr::and(vec![
                        session_eq("author", &ME),
                        PolicyExpr::not(exists("bans", vec![outer_eq("user", "author")])),
                    ]))),
            )
            .table(
                TableSchemaBuilder::new("bans")
                    .column("user", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn user(n: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x50 + n; 16])
}

fn subject(author: AuthorSubject) -> Value {
    Value::String(author.principal_parts().1)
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

fn cells(pairs: &[(&str, Value)]) -> BTreeMap<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect()
}

fn seed(server: &Db, table: &str, row: RowUuid, values: BTreeMap<String, Value>) {
    block_on(server.insert(
        table,
        values,
        InsertOptions {
            row_id: Some(row),
            identity: WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn local(db: &Db, table: &str) -> Vec<RowUuid> {
    let prepared = db.prepare_query(&Query::from(table)).unwrap();
    let opts = ReadOpts {
        tier: ReadTier::LocalOnly,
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

fn pump(server: &Db, clients: &[&Db]) {
    for _ in 0..4 {
        for client in clients {
            block_on(client.tick()).unwrap();
        }
        block_on(server.tick()).unwrap();
    }
    for client in clients {
        block_on(client.tick()).unwrap();
    }
}

fn connect(server: &Db, node: u8, author: AuthorSubject) -> (Db, impl Sized) {
    let client = open(node, author);
    let (client_side, server_side) = duplex();
    let upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, author).unwrap();
    (client, upstream)
}

/// `alice` and `carol` each have a status; `bob` subscribes to statuses.
/// Alice opting out takes her status off bob's replica, though the status
/// row itself never changes; opting back in brings it back. Alice keeps
/// reading her own throughout, and bob never receives her opt-out row.
///
/// ```
/// alice ──insert opt-out──► server ──revoke status──► bob
///                              └──────(opt-out row)──✗── bob
/// ```
#[test]
fn an_opt_out_row_appearing_revokes_the_status_and_its_removal_restores_it() {
    let (alice, bob, carol) = (user(1), user(2), user(3));
    let server = open(0, AuthorSubject::SYSTEM);
    for (n, who) in [(1, alice), (3, carol)] {
        seed(
            &server,
            "statuses",
            id(1, n),
            cells(&[
                ("owner", subject(who)),
                ("place", Value::String("t".into())),
            ]),
        );
    }
    // Carol has opted out from the start.
    seed(
        &server,
        "opt_outs",
        id(2, 3),
        cells(&[("owner", subject(carol))]),
    );

    let (bob_db, _bob_link) = connect(&server, 1, bob);
    let (alice_db, _alice_link) = connect(&server, 2, alice);
    let mut streams = Vec::new();
    for db in [&bob_db, &alice_db] {
        let prepared = db.prepare_query(&Query::from("statuses")).unwrap();
        streams.push(block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap());
        let prepared = db.prepare_query(&Query::from("opt_outs")).unwrap();
        streams.push(block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap());
    }
    let clients = [&bob_db, &alice_db];
    pump(&server, &clients);
    assert_eq!(local(&bob_db, "statuses"), [id(1, 1)], "carol opted out");
    assert_eq!(local(&bob_db, "opt_outs"), Vec::<RowUuid>::new());

    // Alice opts out.
    seed(
        &server,
        "opt_outs",
        id(2, 1),
        cells(&[("owner", subject(alice))]),
    );
    pump(&server, &clients);
    assert_eq!(
        local(&bob_db, "statuses"),
        Vec::<RowUuid>::new(),
        "an opt-out appearing revokes the unchanged status"
    );
    assert_eq!(
        local(&bob_db, "opt_outs"),
        Vec::<RowUuid>::new(),
        "bob never receives an opt-out row"
    );
    assert_eq!(
        local(&alice_db, "statuses"),
        [id(1, 1)],
        "alice reads her own"
    );
    assert_eq!(local(&alice_db, "opt_outs"), [id(2, 1)]);

    // Alice opts back in.
    block_on(server.delete("opt_outs", id(2, 1), Default::default())).unwrap();
    pump(&server, &clients);
    assert_eq!(
        local(&bob_db, "statuses"),
        [id(1, 1)],
        "removing the opt-out restores the status"
    );

    // An unrelated opt-out (someone without a status) changes nothing.
    seed(
        &server,
        "opt_outs",
        id(2, 9),
        cells(&[("owner", subject(user(9)))]),
    );
    pump(&server, &clients);
    assert_eq!(local(&bob_db, "statuses"), [id(1, 1)]);
}

fn subscribe(db: &Db, query: Query) -> impl Sized {
    let prepared = db.prepare_query(&query).unwrap();
    block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap()
}

/// The same, with alice writing and deleting her opt-out from her own
/// device: the write goes through the server and revokes the status on
/// bob's replica.
///
/// ```
/// alice ──insert opt-out──► server ──revoke status──► bob
/// ```
#[test]
fn an_opt_out_written_by_its_owner_revokes_the_status_for_others() {
    let (alice, bob) = (user(1), user(2));
    let server = open(0, AuthorSubject::SYSTEM);
    seed(
        &server,
        "statuses",
        id(1, 1),
        cells(&[
            ("owner", subject(alice)),
            ("place", Value::String("t".into())),
        ]),
    );
    let (bob_db, _bob_link) = connect(&server, 1, bob);
    let (alice_db, _alice_link) = connect(&server, 2, alice);
    let _bob_statuses = subscribe(&bob_db, Query::from("statuses"));
    let _alice_opt_outs = subscribe(&alice_db, Query::from("opt_outs"));
    let clients = [&bob_db, &alice_db];
    pump(&server, &clients);
    assert_eq!(local(&bob_db, "statuses"), [id(1, 1)]);

    block_on(alice_db.insert(
        "opt_outs",
        cells(&[("owner", subject(alice))]),
        InsertOptions {
            row_id: Some(id(2, 1)),
            ..Default::default()
        },
    ))
    .unwrap();
    pump(&server, &clients);
    assert_eq!(local(&bob_db, "statuses"), Vec::<RowUuid>::new());
    assert_eq!(local(&bob_db, "opt_outs"), Vec::<RowUuid>::new());

    block_on(alice_db.delete("opt_outs", id(2, 1), Default::default())).unwrap();
    pump(&server, &clients);
    assert_eq!(local(&bob_db, "statuses"), [id(1, 1)]);
}

/// A status reached through an include follows the opt-out too: bob's
/// pings stay, the status they include leaves his replica, and no opt-out
/// row ships with them as support.
#[test]
fn an_included_status_leaves_the_replica_when_its_owner_opts_out() {
    let (alice, bob) = (user(1), user(2));
    let server = open(0, AuthorSubject::SYSTEM);
    seed(
        &server,
        "statuses",
        id(1, 1),
        cells(&[
            ("owner", subject(alice)),
            ("place", Value::String("t".into())),
        ]),
    );
    seed(
        &server,
        "pings",
        id(3, 1),
        cells(&[("status", Value::Uuid(id(1, 1).0))]),
    );
    let (bob_db, _bob_link) = connect(&server, 1, bob);
    let _pings = subscribe(&bob_db, Query::from("pings").include("status"));
    pump(&server, &[&bob_db]);
    assert_eq!(local(&bob_db, "statuses"), [id(1, 1)]);

    seed(
        &server,
        "opt_outs",
        id(2, 1),
        cells(&[("owner", subject(alice))]),
    );
    pump(&server, &[&bob_db]);
    assert_eq!(local(&bob_db, "pings"), [id(3, 1)], "the ping stays");
    assert_eq!(
        local(&bob_db, "statuses"),
        Vec::<RowUuid>::new(),
        "the included status leaves"
    );
    assert_eq!(local(&bob_db, "opt_outs"), Vec::<RowUuid>::new());

    block_on(server.delete("opt_outs", id(2, 1), Default::default())).unwrap();
    pump(&server, &[&bob_db]);
    assert_eq!(local(&bob_db, "statuses"), [id(1, 1)]);
}

/// `allOf(exists …, not exists …)`: bob reads a note while he has a grant
/// and no block. Each of the four changes reaches his replica, and the
/// blocks (readable by nobody) never do.
#[test]
fn a_grant_and_a_negated_block_compose_with_all_of() {
    let bob = user(2);
    let server = open(0, AuthorSubject::SYSTEM);
    let note = id(4, 1);
    seed(
        &server,
        "notes",
        note,
        cells(&[("title", Value::String("n".into()))]),
    );
    let (bob_db, _bob_link) = connect(&server, 1, bob);
    let _notes = subscribe(&bob_db, Query::from("notes"));
    pump(&server, &[&bob_db]);
    assert_eq!(
        local(&bob_db, "notes"),
        Vec::<RowUuid>::new(),
        "no grant yet"
    );

    let mine = |kind: u8| {
        (
            id(kind, 1),
            cells(&[("note", Value::Uuid(note.0)), ("user", subject(bob))]),
        )
    };
    let (grant, grant_cells) = mine(5);
    let (block, block_cells) = mine(6);
    seed(&server, "grants", grant, grant_cells.clone());
    pump(&server, &[&bob_db]);
    assert_eq!(local(&bob_db, "notes"), [note], "granted, not blocked");

    seed(&server, "blocks", block, block_cells);
    pump(&server, &[&bob_db]);
    assert_eq!(local(&bob_db, "notes"), Vec::<RowUuid>::new(), "blocked");
    assert_eq!(local(&bob_db, "blocks"), Vec::<RowUuid>::new());

    block_on(server.delete("blocks", block, Default::default())).unwrap();
    pump(&server, &[&bob_db]);
    assert_eq!(local(&bob_db, "notes"), [note], "unblocked");

    block_on(server.delete("grants", grant, Default::default())).unwrap();
    pump(&server, &[&bob_db]);
    assert_eq!(local(&bob_db, "notes"), Vec::<RowUuid>::new(), "grant gone");
}

fn as_session(author: AuthorSubject) -> InsertOptions {
    InsertOptions {
        identity: WriteIdentity::session(author, Default::default()),
        ..Default::default()
    }
}

/// A write policy with `not exists`: mallory, who is banned, can't post;
/// carol can. A transaction that posts and bans its author in one unit is
/// refused: the ban is in the state the transaction leaves behind.
#[test]
fn a_negated_exists_in_an_insert_policy_refuses_banned_authors() {
    let (carol, mallory) = (user(3), user(4));
    let server = open(0, AuthorSubject::SYSTEM);
    seed(
        &server,
        "bans",
        id(7, 4),
        cells(&[("user", subject(mallory))]),
    );
    let post = |who: AuthorSubject| cells(&[("author", subject(who))]);

    let error = block_on(server.insert("posts", post(mallory), as_session(mallory)))
        .expect_err("mallory is banned");
    assert!(
        error.message.contains("INSERT policy denied"),
        "{}",
        error.message
    );
    block_on(server.insert("posts", post(carol), as_session(carol))).expect("carol may post");

    // Post first, then ban herself, in one unit under her own session:
    // each write passes on committed state, and only the post-state pass
    // (which a `not exists` keeps, as it isn't monotone) sees the ban.
    let open = OpenTransactionId::new();
    block_on(server.begin_mergeable(open)).unwrap();
    block_on(
        server
            .tx_ref(open)
            .insert("posts", post(carol), as_session(carol)),
    )
    .unwrap();
    block_on(server.tx_ref(open).insert(
        "bans",
        cells(&[("user", subject(carol))]),
        as_session(carol),
    ))
    .unwrap();
    let error = block_on(server.commit_mergeable_handle(open))
        .expect_err("carol is banned in the state the unit leaves behind");
    assert!(
        error
            .message
            .contains("on the state the whole transaction leaves behind"),
        "{}",
        error.message
    );

    // Lifting mallory's ban in the same unit as her post doesn't let it
    // through: a transaction's checks take its inserts as evidence, not its
    // deletes, so the post still sees the committed ban. Refusing is the
    // safe side; she posts once the lifted ban has committed.
    let open = OpenTransactionId::new();
    block_on(server.begin_mergeable(open)).unwrap();
    block_on(server.tx_ref(open).delete(
        "bans",
        id(7, 4),
        DeleteOptions {
            identity: WriteIdentity::Database,
            ..Default::default()
        },
    ))
    .unwrap();
    block_on(
        server
            .tx_ref(open)
            .insert("posts", post(mallory), as_session(mallory)),
    )
    .expect_err("the committed ban still stands");
    block_on(server.commit_mergeable_handle(open)).unwrap();
    block_on(server.insert("posts", post(mallory), as_session(mallory))).expect("her ban is gone");
}

/// A negated `exists` gets the refusals a plain one gets: naming an unknown
/// table fails when the schema compiles.
#[test]
fn a_negated_exists_of_an_unknown_table_is_refused() {
    let error = JazzSchema::new(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("statuses")
                    .column("owner", ColumnType::Text)
                    .policies(read_and_allow_all_writes(PolicyExpr::not(exists(
                        "nowhere",
                        vec![outer_eq("owner", "owner")],
                    )))),
            )
            .build(),
    )
    .expect_err("no such table");
    assert!(format!("{error:?}").contains("nowhere"), "{error:?}");
}

/// A negated `exists` naming a column its table doesn't have is refused
/// when the schema compiles, as the same plain `exists` is, in a read or
/// a write rule, alone, combined, or negated twice.
#[test]
fn a_negated_exists_of_an_unknown_column_is_refused() {
    let misspelled = || exists("opt_outs", vec![outer_eq("ownr", "owner")]);
    let compile = |read: PolicyExpr, insert: PolicyExpr| {
        JazzSchema::new(
            &SchemaBuilder::new()
                .table(
                    TableSchemaBuilder::new("statuses")
                        .column("owner", ColumnType::Text)
                        .policies(read_and_allow_all_writes(read).with_insert(insert)),
                )
                .table(
                    TableSchemaBuilder::new("opt_outs")
                        .column("owner", ColumnType::Text)
                        .policies(allow_all_policies()),
                )
                .build(),
        )
    };
    for (read, insert) in [
        (misspelled(), PolicyExpr::True),
        (PolicyExpr::not(misspelled()), PolicyExpr::True),
        (
            PolicyExpr::or(vec![
                session_eq("owner", &ME),
                PolicyExpr::not(PolicyExpr::and(vec![misspelled()])),
            ]),
            PolicyExpr::True,
        ),
        (
            PolicyExpr::not(PolicyExpr::not(misspelled())),
            PolicyExpr::True,
        ),
        (PolicyExpr::True, PolicyExpr::not(misspelled())),
    ] {
        let error =
            compile(read.clone(), insert.clone()).expect_err("no column `ownr` in opt_outs");
        assert!(
            format!("{error:?}").contains("ownr"),
            "{read:?} / {insert:?}: {error:?}"
        );
    }
    compile(
        PolicyExpr::not(exists("opt_outs", vec![outer_eq("owner", "owner")])),
        PolicyExpr::True,
    )
    .expect("the spelled column compiles");
}
