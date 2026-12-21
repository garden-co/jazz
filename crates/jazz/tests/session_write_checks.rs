//! Session write checks: WITH CHECK compares the new row with
//! the other rows as they were before the write, and a trusted link's
//! session write is staged on the replica and checked as that session, with
//! the claims the link vouches for, at the authority. Before any policy,
//! the authority refuses every write by an anonymous identity and a write
//! timestamped too far ahead of its clock.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use crate::common::duplex_transport;

use std::collections::BTreeMap;

use duplex_transport::duplex;
use jazz::db::WriteIdentity;
use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, InsertOptions, ReadOpts, ReadTier, UpdateOptions,
    UpsertOptions, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnType, OpenTransactionId, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder,
};
use jazz::tx::DurabilityTier;

use common::{allow_all_policies, compile_schema, exists, outer_eq, session_eq};

const SUB: [&str; 2] = ["claims", "sub"];

fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("admins")
                    .column("user_id", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::True)),
            )
            .table(
                TableSchemaBuilder::new("chats")
                    .column("name", ColumnType::Text)
                    .column("is_public", ColumnType::Boolean)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::True)
                            // Only the name may change: the new row keeps
                            // the old row's visibility.
                            .with_update(
                                Some(PolicyExpr::True),
                                exists(
                                    "chats",
                                    vec![outer_eq("id", "id"), outer_eq("is_public", "is_public")],
                                ),
                            ),
                    ),
            )
            .table(
                TableSchemaBuilder::new("notes")
                    .column("data", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(exists("admins", vec![session_eq("user_id", &SUB)]))
                            .with_update(Some(PolicyExpr::True), PolicyExpr::True),
                    ),
            )
            .table(
                // Read policy decided by the row alone.
                TableSchemaBuilder::new("owned")
                    .column("owner", ColumnType::Text)
                    .column("data", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(session_eq("owner", &SUB))
                            .with_update(Some(PolicyExpr::True), PolicyExpr::True),
                    ),
            )
            .table(
                TableSchemaBuilder::new("protected")
                    .column("data", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::True)
                            .with_update(
                                Some(exists("admins", vec![session_eq("user_id", &SUB)])),
                                PolicyExpr::True,
                            ),
                    ),
            )
            .table(
                TableSchemaBuilder::new("board")
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                // Only reads are declared: every write is denied.
                TableSchemaBuilder::new("drafts")
                    .column("body", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::True)),
            )
            .build(),
    )
}

fn open(node: u8) -> Db {
    let config = DbConfig::new(
        schema(),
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

/// A user whose `claims.sub` is `sub`, as `db` knows them.
fn user(db: &Db, n: u8, sub: &str) -> AuthorSubject {
    let author = AuthorSubject::for_test_bytes([0x60 + n; 16]);
    jazz::db::block_on(db.set_identity_claims(
        author,
        BTreeMap::from([(jazz::query::provider_claim_key("sub"), text(sub))]),
    ));
    author
}

fn as_session(db: &Db, author: AuthorSubject) -> UpdateOptions {
    UpdateOptions {
        identity: db.session_as_bound(author),
        ..Default::default()
    }
}

fn cell(db: &Db, table: &str, column: &str) -> Value {
    let prepared = db.prepare_query(&Query::from(table)).unwrap();
    let opts = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    };
    let rows = block_on(db.all(&prepared, opts)).unwrap();
    rows[0]
        .cells()
        .find_map(|(name, value)| (name == column).then(|| value.cloned()).flatten())
        .unwrap()
}

#[test]
fn with_check_compares_the_new_row_with_the_old_one() {
    let db = open(0);
    seed(
        &db,
        "chats",
        id(1, 1),
        &[("name", text("general")), ("is_public", Value::Bool(false))],
    );
    let alice = user(&db, 1, "alice");
    block_on(db.update(
        "chats",
        id(1, 1),
        BTreeMap::from([("name".to_owned(), text("project"))]),
        as_session(&db, alice),
    ))
    .expect("the name may change");
    let error = block_on(db.update(
        "chats",
        id(1, 1),
        BTreeMap::from([("is_public".to_owned(), Value::Bool(true))]),
        as_session(&db, alice),
    ))
    .expect_err("visibility may not change");
    assert!(error.message.contains("WITH CHECK"), "{}", error.message);
}

/// The same check inside one transaction: "the old row" is the row as the
/// transaction left it (its staged version), as `updateTo`'s `old` columns
/// compile to `exists chats(id = this.id, col = this.col)`.
#[test]
fn with_check_compares_with_the_row_as_the_transaction_left_it() {
    let db = open(0);
    seed(
        &db,
        "chats",
        id(1, 2),
        &[("name", text("general")), ("is_public", Value::Bool(false))],
    );
    let alice = user(&db, 1, "alice");
    let open = OpenTransactionId::new();
    block_on(db.begin_mergeable(open)).unwrap();
    block_on(db.tx_ref(open).update(
        "chats",
        id(1, 2),
        BTreeMap::from([("name".to_owned(), text("project"))]),
        as_session(&db, alice),
    ))
    .expect("the name may change");
    block_on(db.tx_ref(open).update(
        "chats",
        id(1, 2),
        BTreeMap::from([("name".to_owned(), text("launch"))]),
        as_session(&db, alice),
    ))
    .expect("the staged row keeps its visibility, so the name may change again");
    let error = block_on(db.tx_ref(open).update(
        "chats",
        id(1, 2),
        BTreeMap::from([("is_public".to_owned(), Value::Bool(true))]),
        as_session(&db, alice),
    ))
    .expect_err("visibility may not change, staged or not");
    assert!(error.message.contains("WITH CHECK"), "{}", error.message);
    block_on(db.commit_mergeable_handle(open)).expect("the allowed writes commit");
    assert_eq!(cell(&db, "chats", "name"), text("launch"));
    assert_eq!(cell(&db, "chats", "is_public"), Value::Bool(false));
}

/// A policy set is closed: an operation without a declared policy denies
/// every session write of that kind, while the database itself may write.
#[test]
fn an_operation_without_a_policy_denies_session_writes() {
    let db = open(0);
    seed(&db, "drafts", id(4, 1), &[("body", text("first"))]);
    let alice = user(&db, 1, "alice");
    let session = db.session_as_bound(alice);
    let insert = block_on(db.insert(
        "drafts",
        BTreeMap::from([("body".to_owned(), text("second"))]),
        InsertOptions {
            identity: session.clone(),
            ..Default::default()
        },
    ))
    .expect_err("no insert policy");
    assert!(insert.is_authorization_denied(), "{}", insert.message);
    let update = block_on(db.update(
        "drafts",
        id(4, 1),
        BTreeMap::from([("body".to_owned(), text("edited"))]),
        as_session(&db, alice),
    ))
    .expect_err("no update policy");
    assert!(update.is_authorization_denied(), "{}", update.message);
    let delete = block_on(db.delete(
        "drafts",
        id(4, 1),
        DeleteOptions {
            identity: session,
            ..Default::default()
        },
    ))
    .expect_err("no delete policy");
    assert!(delete.is_authorization_denied(), "{}", delete.message);
    assert_eq!(cell(&db, "drafts", "body"), text("first"));

    block_on(db.update(
        "drafts",
        id(4, 1),
        BTreeMap::from([("body".to_owned(), text("edited"))]),
        UpdateOptions::default(),
    ))
    .expect("the database writes without a policy");
    assert_eq!(cell(&db, "drafts", "body"), text("edited"));
}

/// SPEC 7, INV-RLS-15: an anonymous identity is read-only. Its inserts,
/// updates and deletes are denied before policies run, even where every
/// policy allows them.
#[test]
fn an_anonymous_session_cannot_write_where_policies_allow_it() {
    let db = open(0);
    seed(&db, "board", id(5, 1), &[("body", text("first"))]);
    let anonymous = AuthorSubject::reserved(AuthorSubject::ANONYMOUS_ISSUER, "visitor").unwrap();
    let session = db.session_as_bound(anonymous);
    let insert = block_on(db.insert(
        "board",
        BTreeMap::from([("body".to_owned(), text("second"))]),
        InsertOptions {
            identity: session.clone(),
            ..Default::default()
        },
    ))
    .expect_err("anonymous insert");
    assert!(insert.is_authorization_denied(), "{}", insert.message);
    let update = block_on(db.update(
        "board",
        id(5, 1),
        BTreeMap::from([("body".to_owned(), text("edited"))]),
        as_session(&db, anonymous),
    ))
    .expect_err("anonymous update");
    assert!(update.is_authorization_denied(), "{}", update.message);
    let delete = block_on(db.delete(
        "board",
        id(5, 1),
        DeleteOptions {
            identity: session,
            ..Default::default()
        },
    ))
    .expect_err("anonymous delete");
    assert!(delete.is_authorization_denied(), "{}", delete.message);
    assert_eq!(cell(&db, "board", "body"), text("first"));

    let alice = user(&db, 1, "alice");
    block_on(db.update(
        "board",
        id(5, 1),
        BTreeMap::from([("body".to_owned(), text("edited"))]),
        as_session(&db, alice),
    ))
    .expect("the policy allows a signed-in session");
    assert_eq!(cell(&db, "board", "body"), text("edited"));
}

/// SPEC 3, INV-TX-7: a session's explicit write timestamp only stamps
/// provenance, and the authority refuses one more than the skew tolerance
/// ahead of its own clock rather than stamp history in the future.
#[test]
fn a_session_write_timestamped_too_far_ahead_is_rejected() {
    let db = open(0);
    seed(&db, "board", id(5, 1), &[("body", text("first"))]);
    let alice = user(&db, 1, "alice");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let at = |ms: u64| UpdateOptions {
        updated_at_ms: Some(ms),
        ..as_session(&db, alice)
    };
    let ahead = now + jazz::db::SKEW_TOLERANCE_MS as u64 + 60_000;
    let refused = block_on(db.update(
        "board",
        id(5, 1),
        BTreeMap::from([("body".to_owned(), text("future"))]),
        at(ahead),
    ))
    .expect_err("too far ahead");
    assert_eq!(
        refused.reason,
        Some(jazz::db::Reason::ClientClockTooFarAhead),
        "{}",
        refused.message
    );
    assert!(
        refused
            .message
            .starts_with(jazz::db::CLIENT_CLOCK_TOO_FAR_AHEAD),
        "{}",
        refused.message
    );
    assert_eq!(cell(&db, "board", "body"), text("first"));

    block_on(db.update(
        "board",
        id(5, 1),
        BTreeMap::from([("body".to_owned(), text("backfilled"))]),
        at(now - 3_600_000),
    ))
    .expect("an earlier timestamp is a backfill");
    block_on(db.update(
        "board",
        id(5, 1),
        BTreeMap::from([("body".to_owned(), text("slightly ahead"))]),
        at(now + 5_000),
    ))
    .expect("within the tolerance");
    assert_eq!(cell(&db, "board", "body"), text("slightly ahead"));
}

#[test]
fn a_trusted_links_session_write_is_checked_as_that_session_at_the_authority() {
    let server = open(0);
    seed(&server, "admins", id(2, 1), &[("user_id", text("alice"))]);
    seed(&server, "protected", id(3, 1), &[("data", text("initial"))]);
    let backend = open(1);
    let (client_side, server_side) = duplex();
    let _upstream = block_on(backend.connect_upstream(client_side));
    server
        .accept_subscriber(server_side, AuthorSubject::SYSTEM)
        .unwrap();
    let pump = || {
        for _ in 0..4 {
            block_on(backend.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        block_on(backend.tick()).unwrap();
    };
    let prepared = backend.prepare_query(&Query::from("protected")).unwrap();
    let _stream = block_on(backend.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump();

    // Bob is no admin: the replica stages his write, the authority refuses it.
    let bob = user(&backend, 2, "bob");
    block_on(backend.update(
        "protected",
        id(3, 1),
        BTreeMap::from([("data".to_owned(), text("bob"))]),
        as_session(&backend, bob),
    ))
    .expect("the replica stages the session write");
    pump();
    assert_eq!(cell(&server, "protected", "data"), text("initial"));
    assert_eq!(cell(&backend, "protected", "data"), text("initial"));

    let alice = user(&backend, 1, "alice");
    block_on(backend.update(
        "protected",
        id(3, 1),
        BTreeMap::from([("data".to_owned(), text("alice"))]),
        as_session(&backend, alice),
    ))
    .unwrap();
    pump();
    assert_eq!(cell(&server, "protected", "data"), text("alice"));
}

/// Read-for-write under a read policy that reads other rows: the replica
/// may lack the rows that grant access (here it never loaded `admins`, as a
/// fresh backend process has loaded nothing), so it stages the update or
/// upsert and leaves the decision to the authority. An admin's update goes
/// through; a session the authority finds may not read the row is refused
/// there, and the replica reverts.
#[test]
fn a_replica_leaves_a_relational_read_for_write_to_the_authority() {
    let server = open(0);
    seed(&server, "admins", id(2, 1), &[("user_id", text("alice"))]);
    seed(&server, "notes", id(4, 1), &[("data", text("initial"))]);
    let backend = open(1);
    let (client_side, server_side) = duplex();
    let _upstream = block_on(backend.connect_upstream(client_side));
    server
        .accept_subscriber(server_side, AuthorSubject::SYSTEM)
        .unwrap();
    let pump = || {
        for _ in 0..4 {
            block_on(backend.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        block_on(backend.tick()).unwrap();
    };
    let prepared = backend.prepare_query(&Query::from("notes")).unwrap();
    let _stream = block_on(backend.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump();
    assert_eq!(cell(&backend, "notes", "data"), text("initial"));

    let alice = user(&backend, 1, "alice");
    user(&server, 1, "alice");
    block_on(backend.update(
        "notes",
        id(4, 1),
        BTreeMap::from([("data".to_owned(), text("alice"))]),
        as_session(&backend, alice),
    ))
    .expect("the replica stages an update it cannot decide");
    pump();
    assert_eq!(cell(&server, "notes", "data"), text("alice"));
    assert_eq!(cell(&backend, "notes", "data"), text("alice"));

    let bob = user(&backend, 2, "bob");
    user(&server, 2, "bob");
    let update = block_on(backend.update(
        "notes",
        id(4, 1),
        BTreeMap::from([("data".to_owned(), text("bob"))]),
        as_session(&backend, bob),
    ))
    .expect("the replica stages the session update");
    // Until the authority answers, the replica shows the staged value, as it
    // does for any write it cannot decide.
    assert_eq!(cell(&backend, "notes", "data"), text("bob"));
    pump();
    let refusal =
        block_on(backend.wait_for_transaction(update.mergeable_tx_id(), DurabilityTier::Global))
            .expect_err("the authority refuses the update, and its wait says so");
    assert!(
        format!("{refusal:?}").contains("read policy denied UPDATE"),
        "{refusal:?}"
    );
    assert_eq!(cell(&server, "notes", "data"), text("alice"));
    assert_eq!(cell(&backend, "notes", "data"), text("alice"));

    let upsert = block_on(backend.upsert(
        "notes",
        id(4, 1),
        BTreeMap::from([("data".to_owned(), text("bob"))]),
        UpsertOptions {
            identity: backend.session_as_bound(bob),
            ..Default::default()
        },
    ))
    .expect("the replica stages the session upsert");
    pump();
    block_on(backend.wait_for_transaction(upsert.mergeable_tx_id(), DurabilityTier::Global))
        .expect_err("the authority refuses the upsert, and its wait says so");
    assert_eq!(cell(&server, "notes", "data"), text("alice"));
    assert_eq!(cell(&backend, "notes", "data"), text("alice"));
}

/// Read-for-write under a read policy the row alone decides: the replica
/// holds everything the policy reads, yet it still evaluates no policy for
/// a session's write. It stages Bob's update of Alice's row, the authority
/// refuses it, and the replica reverts.
#[test]
fn a_replica_leaves_a_row_local_read_for_write_to_the_authority() {
    let server = open(0);
    seed(
        &server,
        "owned",
        id(7, 1),
        &[("owner", text("alice")), ("data", text("initial"))],
    );
    let backend = open(1);
    let (client_side, server_side) = duplex();
    let _upstream = block_on(backend.connect_upstream(client_side));
    server
        .accept_subscriber(server_side, AuthorSubject::SYSTEM)
        .unwrap();
    let pump = || {
        for _ in 0..4 {
            block_on(backend.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        block_on(backend.tick()).unwrap();
    };
    let prepared = backend.prepare_query(&Query::from("owned")).unwrap();
    let _stream = block_on(backend.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump();
    assert_eq!(cell(&backend, "owned", "data"), text("initial"));

    let bob = user(&backend, 2, "bob");
    user(&server, 2, "bob");
    let update = block_on(backend.update(
        "owned",
        id(7, 1),
        BTreeMap::from([("data".to_owned(), text("bob"))]),
        as_session(&backend, bob),
    ))
    .expect("the replica stages the session update");
    assert_eq!(cell(&backend, "owned", "data"), text("bob"));
    pump();
    let refusal =
        block_on(backend.wait_for_transaction(update.mergeable_tx_id(), DurabilityTier::Global))
            .expect_err("the authority refuses the update, and its wait says so");
    assert!(refusal.is_authorization_denied(), "{refusal:?}");
    assert!(
        format!("{refusal:?}").contains("read policy denied UPDATE"),
        "{refusal:?}"
    );
    assert_eq!(cell(&server, "owned", "data"), text("initial"));
    assert_eq!(cell(&backend, "owned", "data"), text("initial"));

    let alice = user(&backend, 1, "alice");
    user(&server, 1, "alice");
    block_on(backend.update(
        "owned",
        id(7, 1),
        BTreeMap::from([("data".to_owned(), text("alice"))]),
        as_session(&backend, alice),
    ))
    .expect("the replica stages the owner's update");
    pump();
    assert_eq!(cell(&server, "owned", "data"), text("alice"));
}

/// A session link cannot vouch for the sessions its runtime writes as: the
/// authority checks those writes as the link's own identity, whatever
/// session they name. Bob's link fails as Bob even writing as Alice, an
/// admin; Alice's link passes as Alice even writing as Bob.
#[test]
fn a_session_links_session_write_is_checked_as_the_link() {
    let server = open(0);
    seed(&server, "admins", id(2, 1), &[("user_id", text("alice"))]);
    seed(&server, "protected", id(3, 1), &[("data", text("initial"))]);
    let link_as = |n: u8, sub: &str| {
        let author = user(&server, n, sub);
        let client = open(n);
        let (client_side, server_side) = duplex();
        let upstream = block_on(client.connect_upstream(client_side));
        server
            .accept_subscriber_with_claims(
                server_side,
                author,
                Some(BTreeMap::from([(
                    jazz::query::provider_claim_key("sub"),
                    text(sub),
                )])),
            )
            .unwrap();
        let prepared = client.prepare_query(&Query::from("protected")).unwrap();
        let stream = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
        (client, (upstream, stream))
    };
    let pump = |client: &Db| {
        for _ in 0..4 {
            block_on(client.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        block_on(client.tick()).unwrap();
    };

    let (bob_client, _bob_link) = link_as(2, "bob");
    pump(&bob_client);
    let alice_on_bobs = user(&bob_client, 1, "alice");
    block_on(bob_client.update(
        "protected",
        id(3, 1),
        BTreeMap::from([("data".to_owned(), text("bob as alice"))]),
        as_session(&bob_client, alice_on_bobs),
    ))
    .expect("the replica stages the session write");
    pump(&bob_client);
    assert_eq!(cell(&server, "protected", "data"), text("initial"));

    let (alice_client, _alice_link) = link_as(1, "alice");
    pump(&alice_client);
    let bob_on_alices = user(&alice_client, 2, "bob");
    block_on(alice_client.update(
        "protected",
        id(3, 1),
        BTreeMap::from([("data".to_owned(), text("alice as bob"))]),
        as_session(&alice_client, bob_on_alices),
    ))
    .unwrap();
    pump(&alice_client);
    assert_eq!(cell(&server, "protected", "data"), text("alice as bob"));
}

/// A session's write doesn't reveal whether a row it may not read exists:
/// an update or a delete of a hidden row and of a missing one are refused
/// alike, as policy denials.
#[test]
fn a_write_to_a_hidden_row_reads_as_one_to_a_missing_row() {
    let db = open(0);
    seed(&db, "notes", id(4, 1), &[("data", text("secret"))]);
    let bob = user(&db, 2, "bob");
    let update = |row| {
        block_on(db.update(
            "notes",
            row,
            BTreeMap::from([("data".to_owned(), text("bob"))]),
            as_session(&db, bob),
        ))
        .expect_err("bob may not read notes")
    };
    let (hidden, missing) = (update(id(4, 1)), update(id(4, 9)));
    assert!(hidden.is_authorization_denied(), "{}", hidden.message);
    assert_eq!(hidden.message, missing.message);
    assert_eq!(hidden.reason, missing.reason);

    let delete = |row| {
        block_on(db.delete(
            "notes",
            row,
            DeleteOptions {
                identity: db.session_as_bound(bob),
                ..Default::default()
            },
        ))
        .expect_err("notes declares no delete policy")
    };
    let (hidden, missing) = (delete(id(4, 1)), delete(id(4, 9)));
    assert!(hidden.is_authorization_denied(), "{}", hidden.message);
    assert_eq!(hidden.message, missing.message);
    assert!(!hidden.message.contains("RowUuid"), "{}", hidden.message);

    // A hidden row's tombstone reveals no more than the live row did.
    seed(&db, "notes", id(4, 2), &[("data", text("gone"))]);
    block_on(db.delete("notes", id(4, 2), DeleteOptions::default())).expect("trusted delete");
    let (deleted, missing) = (update(id(4, 2)), update(id(4, 9)));
    assert_eq!(deleted.message, missing.message);
    assert_eq!(deleted.reason, missing.reason);
    let (deleted, missing) = (delete(id(4, 2)), delete(id(4, 9)));
    assert_eq!(deleted.message, missing.message);
    assert_eq!(deleted.reason, missing.reason);
}
