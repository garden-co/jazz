//! One account, `alice`, with sessions whose `orgId` claims differ (`a`,
//! `b`, `c`): each session's writes are checked with the claims they carry
//! (`WriteIdentity::session`), whatever claims are bound to the account
//! (`Db::set_identity_claims`) meanwhile. Hosts that bind one set of claims
//! per account take the bound ones when the write is made
//! (`Db::session_as_bound`).

use std::collections::BTreeMap;

use jazz::db::{
    Db, DbConfig, DbIdentity, InsertOptions, LargeValueUpdateSplice, UpdateOptions, WriteIdentity,
    block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnType, OpenTransactionId, SchemaBuilder, TablePolicies, TableSchemaBuilder,
};

use crate::common::{compile_schema, session_eq};

const ORG: [&str; 2] = ["claims", "orgId"];

fn schema() -> JazzSchema {
    let own = || session_eq("org", &ORG);
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("projects")
                    .column("org", ColumnType::Text)
                    .column("name", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(own())
                            .with_insert(own())
                            .with_update(Some(own()), own())
                            .with_delete(own()),
                    ),
            )
            .build(),
    )
}

fn open() -> Db {
    block_on(Db::open_history_complete(DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([0; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap()
}

fn text(s: &str) -> Value {
    Value::String(s.to_owned())
}

fn org_claims(org: Option<Option<&str>>) -> BTreeMap<String, Value> {
    match org {
        None => BTreeMap::new(),
        Some(org) => BTreeMap::from([(
            jazz::query::provider_claim_key("orgId"),
            match org {
                Some(org) => text(org),
                None => Value::Nullable(None),
            },
        )]),
    }
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x61; 16])
}

/// Another session of alice's (or this one) was admitted with `org`: the
/// account's bound claims become its.
fn bind(db: &Db, org: &str) {
    block_on(db.set_identity_claims(alice(), org_claims(Some(Some(org)))));
}

fn own(org: &str) -> WriteIdentity {
    WriteIdentity::session(alice(), org_claims(Some(Some(org))))
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([0x70, n, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1])
}

fn project(org: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("org".to_owned(), text(org)),
        ("name".to_owned(), text(&format!("{org} project"))),
    ])
}

fn seed(db: &Db, n: u8, org: &str) {
    block_on(db.insert(
        "projects",
        project(org),
        InsertOptions {
            row_id: Some(row(n)),
            identity: WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn insert(db: &Db, n: u8, org: &str, identity: WriteIdentity) -> Result<(), String> {
    block_on(db.insert(
        "projects",
        project(org),
        InsertOptions {
            row_id: Some(row(n)),
            identity,
            ..Default::default()
        },
    ))
    .map(drop)
    .map_err(|error| error.message)
}

/// A transaction of session `org_a` (bound claims `a` at its start) stages
/// an insert for org `b`; another session of the account (claims `b`) is
/// admitted before the commit. Whatever the stage-time answer, the commit
/// must not accept a row of an organisation the writing session is not in.
/// `identity` is what the transaction's writes carry.
fn interleaved_commit(
    identity: impl Fn(&Db) -> WriteIdentity,
    target: &str,
) -> (Result<(), String>, Result<(), String>) {
    let db = open();
    bind(&db, "a");
    let identity = identity(&db);
    let tx = OpenTransactionId::new();
    block_on(db.begin_mergeable(tx)).unwrap();
    let staged = block_on(db.tx_ref(tx).insert(
        "projects",
        project(target),
        InsertOptions {
            row_id: Some(row(1)),
            identity,
            ..Default::default()
        },
    ))
    .map(drop)
    .map_err(|error| error.message);
    // Session b of the same account opens (or a host rebinds for its write).
    bind(&db, "b");
    let committed = if staged.is_ok() {
        block_on(db.commit_mergeable_handle(tx))
            .map(drop)
            .map_err(|error| error.message)
    } else {
        let _ = db.abandon_transaction_handle(tx);
        Err("not staged".to_owned())
    };
    (staged, committed)
}

/// The claims bound when the transaction's write was made (as the binding
/// host takes them): a session bound before the commit doesn't change them.
#[test]
fn a_bound_claims_tx_keeps_them_past_a_rebind() {
    let (staged, committed) = interleaved_commit(|db| db.session_as_bound(alice()), "b");
    assert!(
        committed.is_err(),
        "session a's transaction committed a row of org b because session b \
         was bound before the commit (staged={staged:?})"
    );
}

/// The same with the write's own claims: refused whatever is bound.
#[test]
fn session_with_claims_tx_is_checked_under_its_own_claims() {
    let (staged, committed) = interleaved_commit(|_| own("a"), "b");
    assert!(committed.is_err(), "staged={staged:?}");
}

/// Standalone writes name their own claims, whatever is bound.
#[test]
fn standalone_writes_use_their_own_claims_whatever_is_bound() {
    let db = open();
    bind(&db, "b");
    insert(&db, 1, "b", own("a")).expect_err("session a may not write org b's row");
    insert(&db, 2, "a", own("a")).expect("session a writes its own org's row");
    bind(&db, "a");
    insert(&db, 3, "a", own("b")).expect_err("session b may not write org a's row");
    insert(&db, 4, "b", own("b")).expect("session b writes its own org's row");
}

/// Kept check plans keep two claims sets per key: three alternating
/// sessions of one account (a, b, c, a, b, c...) always get their own.
#[test]
fn kept_plans_alternating_three_sessions() {
    let db = open();
    let orgs = ["a", "b", "c"];
    let mut n = 0u8;
    for round in 0..4 {
        for (i, writer) in orgs.iter().enumerate() {
            // Rebind to a different session than the writer each time.
            bind(&db, orgs[(i + 1 + round) % 3]);
            for target in orgs {
                n += 1;
                let result = insert(&db, n, target, own(writer));
                assert_eq!(
                    result.is_ok(),
                    *writer == target,
                    "round {round}: session {writer} inserting for {target}: {result:?}"
                );
            }
        }
    }
}

/// An absent claim, a null claim and a bound-but-empty set: none may write
/// a row whose org is null, in any order (no kept plan for one answers
/// for another).
#[test]
fn absent_and_null_claims_do_not_share_a_plan() {
    for order in [[0usize, 1, 2], [2, 1, 0], [1, 0, 2]] {
        let db = open();
        let mut n = 0u8;
        for which in order {
            let identity = match which {
                0 => WriteIdentity::session(alice(), org_claims(None)),
                1 => WriteIdentity::session(alice(), org_claims(Some(None))),
                _ => db.session_as_bound(alice()),
            };
            n += 1;
            let result = block_on(db.insert(
                "projects",
                BTreeMap::from([
                    ("org".to_owned(), Value::Nullable(None)),
                    ("name".to_owned(), text("x")),
                ]),
                InsertOptions {
                    row_id: Some(row(n)),
                    identity,
                    ..Default::default()
                },
            ));
            assert!(
                result.is_err(),
                "order {order:?}, case {which}: a null org row was written"
            );
            n += 1;
            let result = insert(
                &db,
                n,
                "a",
                match which {
                    0 => WriteIdentity::session(alice(), org_claims(None)),
                    1 => WriteIdentity::session(alice(), org_claims(Some(None))),
                    _ => db.session_as_bound(alice()),
                },
            );
            assert!(
                result.is_err(),
                "order {order:?}, case {which}: org a written without orgId a"
            );
        }
    }
}

/// A large-value edit (splice) reads the current cell, and is checked, as
/// the writing session: session b may not splice org a's row though a is
/// bound, and session a may, though b is.
#[test]
fn splice_reads_and_checks_under_the_writers_claims() {
    let db = open();
    seed(&db, 1, "a");
    let splice = || LargeValueUpdateSplice {
        at: 0,
        delete: 0,
        insert: b"x".to_vec(),
    };
    bind(&db, "a");
    let refused = block_on(db.splice_value(
        "projects",
        row(1),
        "name",
        splice(),
        UpdateOptions {
            identity: own("b"),
            ..Default::default()
        },
    ));
    assert!(
        refused.is_err(),
        "session b spliced org a's row while a was bound"
    );
    bind(&db, "b");
    block_on(db.splice_value(
        "projects",
        row(1),
        "name",
        splice(),
        UpdateOptions {
            identity: own("a"),
            ..Default::default()
        },
    ))
    .expect("session a splices its org's row while b is bound");
}

/// One `TxRef` transaction whose ops name different sessions' claims (the
/// Rust API lets each staged op carry its own identity): session a inserts
/// its row, then session b updates that same row. A batch commits and goes
/// up as one session, so staging refuses b's write.
#[test]
fn one_batch_refuses_a_second_sessions_write() {
    let db = open();
    bind(&db, "a");
    let tx = OpenTransactionId::new();
    block_on(db.begin_mergeable(tx)).unwrap();
    block_on(db.tx_ref(tx).insert(
        "projects",
        project("a"),
        InsertOptions {
            row_id: Some(row(1)),
            identity: own("a"),
            ..Default::default()
        },
    ))
    .expect("session a stages its own row");
    let staged = block_on(db.tx_ref(tx).update(
        "projects",
        row(1),
        BTreeMap::from([("name".to_owned(), text("renamed by b"))]),
        UpdateOptions {
            identity: own("b"),
            ..Default::default()
        },
    ))
    .map(drop)
    .map_err(|error| error.message);
    let error = staged.expect_err("a batch staged as session a refuses session b's write");
    assert!(error.contains("one session"), "{error}");
    block_on(db.commit_mergeable_handle(tx)).expect("session a's own row still commits");
}

/// Session a stages its own org's row; session b is bound before the
/// commit. The commit is session a's: it must go through (a commit-time
/// recheck under the account's now-bound claims would refuse it).
#[test]
fn own_row_commits_after_another_session_rebinds() {
    let (_, committed) = interleaved_commit(|_| own("a"), "a");
    committed.expect("session a's own row commits");
}

/// The same with the claims bound when the write was made (the napi/wasm
/// trusted-serving host binds claims before each staged write, not before
/// the commit).
#[test]
fn session_own_row_commit_after_rebind() {
    let (_, committed) = interleaved_commit(|db| db.session_as_bound(alice()), "a");
    committed.expect("session a's own row commits");
}

/// A streaming insert by session a (claims a bound when it began, as the
/// napi/wasm host does in `streamingMutation`), while session b of the same
/// account writes before it finishes (the host binds b for that write).
/// The insert is checked only at finish, with the claims its identity
/// carries.
fn streamed_insert(identity: impl Fn(&Db) -> WriteIdentity, target: &str) -> Result<(), String> {
    let db = open();
    bind(&db, "a");
    let identity = identity(&db);
    let mut cells = BTreeMap::from([("org".to_owned(), text(target))]);
    let mut upload = block_on(db.begin_streaming_value_upload_for(
        jazz::db::StreamingMutationKind::Insert,
        "projects",
        row(1),
        &mut cells,
        "name",
        &jazz::db::WriteTarget::Root,
    ))
    .map_err(|error| error.message)?;
    block_on(db.push_streaming_value_upload(&mut upload, b"streamed name")).unwrap();
    // Session b's request arrives while a's body streams.
    bind(&db, "b");
    insert(&db, 9, "b", db.session_as_bound(alice())).expect("session b writes its own row");
    block_on(db.finish_streaming_value_upload(
        upload,
        jazz::db::StreamingMutationKind::Insert,
        "projects",
        row(1),
        cells,
        "name",
        identity,
        None,
        None,
        None,
    ))
    .map(drop)
    .map_err(|error| error.message)
}

/// Session a (org a), with the claims bound when it began, may not stream
/// a row of org b in though b's are bound at finish.
#[test]
fn a_streamed_insert_keeps_the_claims_bound_when_it_began() {
    let result = streamed_insert(|db| db.session_as_bound(alice()), "b");
    assert!(result.is_err(), "session a streamed a row into org b");
}

/// The same with the write's own claims: refused.
#[test]
fn streamed_insert_with_own_claims_is_refused() {
    let result = streamed_insert(|_| own("a"), "b");
    assert!(result.is_err(), "session a streamed a row into org b");
}

/// A whole `projects` row as the binding codec carries it.
fn binding_row(org: &str) -> Vec<u8> {
    use jazz::records::{OwnedRecord, RecordDescriptor, ValueType};
    let descriptor =
        RecordDescriptor::new([("org", ValueType::String), ("name", ValueType::String)]);
    jazz::binding_codec::encode_named_cells(&OwnedRecord::new(
        descriptor.create(&[text(org), text("named")]).unwrap(),
        descriptor,
    ))
    .unwrap()
}

/// `projects` cells as the binding codec carries them.
fn binding_cells(org: &str) -> Vec<u8> {
    use jazz::records::{OwnedRecord, RecordDescriptor, ValueType};
    let descriptor = RecordDescriptor::new([("org", ValueType::String)]);
    jazz::binding_codec::encode_named_cells(&OwnedRecord::new(
        descriptor.create(&[text(org)]).unwrap(),
        descriptor,
    ))
    .unwrap()
}

/// The same through the binding host, driven as the JavaScript
/// trusted-serving host drives it (`native-runtime-adapter.ts`
/// `streamingMutation`): bind session a's claims, begin with alice as
/// author, stream; session b's write binds b's claims; finish. The finish is
/// checked with a's claims, so session a's org-b row is refused.
#[test]
fn a_binding_host_streamed_insert_keeps_the_claims_it_began_with() {
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([0xee; 16]),
        author: AuthorSubject::SYSTEM,
    };
    let db = block_on(Db::open_history_complete(DbConfig::new(schema(), identity))).unwrap();
    let binding = block_on(jazz::binding_host::Binding::new(db, identity, true)).unwrap();
    let alice = alice().canonical().to_owned();
    let author = alice.as_bytes();
    block_on(binding.set_identity_claims(author, serde_json::json!({ "orgId": "a" }))).unwrap();
    let mut streaming = binding
        .begin_streaming_mutation(
            "projects".to_owned(),
            &[0x71; 16],
            &binding_cells("b"),
            "name".to_owned(),
            None,
            Some(author),
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
    streaming.push(b"streamed name").unwrap();
    // Session b's write arrives mid-stream; the host binds its claims.
    block_on(binding.set_identity_claims(author, serde_json::json!({ "orgId": "b" }))).unwrap();
    let finished = streaming.finish();
    assert!(
        finished.is_err(),
        "session a's streamed insert into org b was accepted"
    );
}

/// A transaction through the binding host, driven as the JavaScript
/// trusted-serving host does: session a's claims bound at begin and before
/// each stage, session b's write binding b's before session a commits. The
/// commit is session a's and must keep a's claims.
#[test]
fn binding_host_transaction_keeps_the_claims_it_began_with() {
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([0xee; 16]),
        author: AuthorSubject::SYSTEM,
    };
    let db = block_on(Db::open_history_complete(DbConfig::new(schema(), identity))).unwrap();
    let binding = block_on(jazz::binding_host::Binding::new(db, identity, true)).unwrap();
    let alice = alice().canonical().to_owned();
    let author = alice.as_bytes();
    let as_a = || {
        block_on(binding.set_identity_claims(author, serde_json::json!({ "orgId": "a" }))).unwrap()
    };
    let as_b = || {
        block_on(binding.set_identity_claims(author, serde_json::json!({ "orgId": "b" }))).unwrap()
    };
    let options = serde_json::Value::Null;
    // Session a stages its own row; session b binds before a commits.
    as_a();
    let own = OpenTransactionId::new().to_string();
    binding
        .begin_transaction(&own, "mergeable", Some(author), None)
        .unwrap();
    as_a();
    binding
        .insert_in_transaction(&own, "projects", &binding_row("a"), &options)
        .unwrap();
    as_b();
    let committed = binding
        .commit_transaction(&own, None)
        .map(|write| write.rejected.map(|r| format!("{r:?}")));
    assert!(
        matches!(committed, Ok(None)),
        "session a's own row was refused at commit"
    );
    // Session a begins, session b binds before a stages org b's row.
    as_a();
    let other = OpenTransactionId::new().to_string();
    binding
        .begin_transaction(&other, "mergeable", Some(author), None)
        .unwrap();
    as_b();
    let staged = binding.insert_in_transaction(&other, "projects", &binding_row("b"), &options);
    let committed = staged.and_then(|_| {
        binding
            .commit_transaction(&other, None)
            .map(|write| write.rejected.map(|r| format!("{r:?}")))
    });
    assert!(
        !matches!(committed, Ok(None)),
        "session a's transaction wrote org b's row"
    );
}

/// A client on a session link (the authority admitted it as alice with
/// orgId a) names claims of its own on a write: orgId b. Its replica does
/// not check (the authority does); the upload carries the named claims.
/// The authority must check the link's admitted claims, not the wire's.
#[test]
fn session_link_cannot_vouch_for_claims_of_its_own() {
    use jazz::db::{ReadOpts, ReadTier};
    use jazz::query::Query;
    let server = open();
    let client = block_on(Db::open(DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([0xa1; 16]),
            author: alice(),
        },
    )))
    .unwrap();
    let (client_side, server_side) = crate::common::duplex_transport::duplex();
    let _upstream = block_on(client.connect_upstream(client_side));
    block_on(server.accept_subscriber_with_claims(
        server_side,
        alice(),
        Some(org_claims(Some(Some("a")))),
    ))
    .unwrap();
    let pump = || {
        for _ in 0..8 {
            block_on(client.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
    };
    pump();
    let _ = insert(&client, 1, "b", own("b"));
    let _ = insert(&client, 2, "b", WriteIdentity::Database);
    let _ = insert(&client, 3, "a", own("a"));
    pump();
    let prepared = server.prepare_query(&Query::from("projects")).unwrap();
    let rows = block_on(server.all(
        &prepared,
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..ReadOpts::default()
        },
    ))
    .unwrap();
    let orgs: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.cells()
                .find_map(|(name, value)| (name == "org").then(|| format!("{value:?}")))
        })
        .collect();
    assert!(
        orgs.iter().all(|org| !org.contains("\"b\"")),
        "the authority accepted an org-b row from a link admitted with orgId a: {orgs:?}"
    );
    assert!(
        orgs.iter().any(|org| org.contains("\"a\"")),
        "the honest write landed: {orgs:?}"
    );
}

/// A trusted backend replica (it links to the authority as SYSTEM, so the
/// authority checks the claims each upload vouches for) serves two sessions
/// of alice's: a's write names orgId a while b's claims are bound on the
/// replica. The upload must vouch for a's claims, not the bound ones.
#[test]
fn trusted_backend_upload_vouches_for_the_writes_own_claims() {
    use jazz::db::{ReadOpts, ReadTier};
    use jazz::query::Query;
    let server = open();
    let backend = block_on(Db::open(DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([0xb1; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap();
    let (client_side, server_side) = crate::common::duplex_transport::duplex();
    let _upstream = block_on(backend.connect_upstream(client_side));
    block_on(server.accept_subscriber(server_side, AuthorSubject::SYSTEM)).unwrap();
    let pump = || {
        for _ in 0..8 {
            block_on(backend.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
    };
    pump();
    bind(&backend, "b");
    // Session a, standalone: org b's row (must be refused), org a's (allowed).
    let _ = insert(&backend, 1, "b", own("a"));
    let _ = insert(&backend, 2, "a", own("a"));
    pump();
    let prepared = server.prepare_query(&Query::from("projects")).unwrap();
    let rows = block_on(server.all(
        &prepared,
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..ReadOpts::default()
        },
    ))
    .unwrap();
    let orgs: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.cells()
                .find_map(|(name, value)| (name == "org").then(|| format!("{value:?}")))
        })
        .collect();
    assert!(
        orgs.iter().all(|org| !org.contains("\"b\"")),
        "session a's org-b row was accepted under the replica's bound claims: {orgs:?}"
    );
    assert!(
        orgs.iter().any(|org| org.contains("\"a\"")),
        "session a's own row was refused: {orgs:?}"
    );
}
