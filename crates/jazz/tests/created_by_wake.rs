//! A live query on a table whose read policy is `$createdBy.account =
//! session.user` (or `$createdBy = session.user`) watches only the rows its
//! account creates: a write wakes
//! the subscriptions of the account that created the row (by any of its
//! login identities), and no other. A row's creator never changes, so a
//! row by another account can never enter the result.

use std::collections::BTreeMap;

use jazz::account_registry::AccountId;
use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, InsertOptions, ReadOpts, ReadTier, UpdateOptions,
    WriteIdentity, block_on, duplex,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{CmpOp, ColumnType, PolicyExpr, SchemaBuilder, TableSchemaBuilder};

use crate::common::{compile_schema, read_and_allow_all_writes, session_eq};
use crate::fanout_correlation::{Live, check, check_with, open, subscribe};

/// The two creator policy forms: the account, and the whole creator
/// record compared with `session.user` (by account).
const FORMS: [&str; 2] = ["$createdBy.account", "$createdBy"];

fn schema(form: &str) -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("body", ColumnType::Text)
                    .policies(read_and_allow_all_writes(session_eq(form, &["user"]))),
            )
            .build(),
    )
}

/// Login `subject` of account `account`.
fn login(subject: &str, account: u128) -> AuthorSubject {
    AuthorSubject::authenticated("urn:jazz:test", subject)
        .unwrap()
        .with_account(AccountId(uuid::Uuid::from_u128(account)))
}

fn row(n: usize) -> RowUuid {
    RowUuid::from_bytes((0x6000_0000_0000u128 + n as u128).to_be_bytes())
}

fn body(text: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("body".to_owned(), Value::String(text.to_owned()))])
}

fn insert(db: &Db, n: usize, who: &AuthorSubject) {
    block_on(db.insert(
        "notes",
        body(&format!("n{n}")),
        InsertOptions {
            row_id: Some(row(n)),
            identity: WriteIdentity::session(*who, Default::default()),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn rows(live: &Live) -> Vec<RowUuid> {
    live.rows.iter().map(|(id, _)| *id).collect()
}

/// Groups woken by the writes since the last call.
fn woken(db: &Db, last: &mut u64) -> u64 {
    let now = db.fanout_stats().woken;
    std::mem::replace(last, now).abs_diff(now)
}

/// alice (two logins), bob and carol each hold a live query on `notes`.
/// carol has written nothing when she subscribes, so has no author code
/// yet. Each write wakes only the writer's account's subscription, and
/// every maintained result equals a fresh read.
///
/// ```
/// alice@1 ──insert──► notes ──wake──► alice's live query only
/// alice@2 ──insert──►       ──wake──► alice's live query only
/// carol   ──insert──►       ──wake──► carol's live query only
/// mallory ──insert──►       ──(no wake)
/// ```
#[test]
fn a_write_wakes_only_its_creators_live_queries() {
    for form in FORMS {
        a_write_wakes_only_its_creators_live_queries_under(form);
    }
}

fn a_write_wakes_only_its_creators_live_queries_under(form: &str) {
    let alice1 = login("alice-1", 0xa);
    let alice2 = login("alice-2", 0xa);
    let bob = login("bob", 0xb);
    let carol = login("carol", 0xc);
    let mallory = login("mallory", 0xd);
    let db = open(schema(form), 1);
    insert(&db, 0, &bob);

    let mut lives = vec![
        subscribe(&db, "alice", Query::from("notes"), Some(alice1)),
        subscribe(&db, "bob", Query::from("notes"), Some(bob)),
        subscribe(&db, "carol", Query::from("notes"), Some(carol)),
    ];
    check(&db, &mut lives, "subscribing");
    let mut last = db.fanout_stats().woken;

    insert(&db, 1, &alice1);
    check(&db, &mut lives, "alice's first login inserts");
    assert_eq!(rows(&lives[0]), [row(1)]);
    assert_eq!(woken(&db, &mut last), 1);

    insert(&db, 2, &alice2);
    check(&db, &mut lives, "alice's second login inserts");
    assert_eq!(rows(&lives[0]), [row(1), row(2)]);
    assert_eq!(woken(&db, &mut last), 1);

    insert(&db, 3, &carol);
    check(&db, &mut lives, "carol's first write");
    assert_eq!(rows(&lives[2]), [row(3)]);
    assert_eq!(woken(&db, &mut last), 1);

    insert(&db, 4, &mallory);
    check(&db, &mut lives, "a stranger inserts");
    assert_eq!(woken(&db, &mut last), 0);

    block_on(db.update(
        "notes",
        row(2),
        body("edited"),
        UpdateOptions {
            identity: WriteIdentity::session(alice1, Default::default()),
            ..Default::default()
        },
    ))
    .unwrap();
    check(&db, &mut lives, "alice edits");
    assert_eq!(woken(&db, &mut last), 1);

    block_on(db.delete(
        "notes",
        row(1),
        DeleteOptions {
            identity: WriteIdentity::session(alice2, Default::default()),
            ..Default::default()
        },
    ))
    .unwrap();
    check(&db, &mut lives, "alice deletes");
    assert_eq!(rows(&lives[0]), [row(2)]);
    assert_eq!(rows(&lives[1]), [row(0)]);
    assert_eq!(woken(&db, &mut last), 1);
}

/// When a changed row's creator account cannot be read (its lookup fails,
/// or the read of the row itself does), the write wakes every live query
/// keyed by a creator of the table, and so still reaches its creator's: an
/// unknown account is never taken as no account.
#[test]
fn a_write_whose_creator_cannot_be_read_wakes_every_creator_key() {
    for form in FORMS {
        for fail in [
            jazz::db::fail_creator_lookups_for_test,
            jazz::db::fail_row_images_for_test,
        ] {
            a_write_whose_creator_cannot_be_read_wakes_every_creator_key_under(form, fail);
        }
    }
}

/// `fail` makes the account lookup fail, or the read of the row itself.
fn a_write_whose_creator_cannot_be_read_wakes_every_creator_key_under(form: &str, fail: fn(bool)) {
    let alice = login("alice", 0xa);
    let bob = login("bob", 0xb);
    let db = open(schema(form), 1);
    let mut lives = vec![
        subscribe(&db, "alice", Query::from("notes"), Some(alice)),
        subscribe(&db, "bob", Query::from("notes"), Some(bob)),
    ];
    check(&db, &mut lives, "subscribing");
    let mut last = db.fanout_stats().woken;

    fail(true);
    insert(&db, 1, &alice);
    fail(false);
    check(&db, &mut lives, "alice inserts, her account unread");
    assert_eq!(rows(&lives[0]), [row(1)]);
    assert!(rows(&lives[1]).is_empty());
    assert_eq!(woken(&db, &mut last), 2);
}

/// Only a creator check against `session.user` compares by account. A read
/// policy comparing the creator record with a claim (`$createdBy =
/// session.claims.owner`) compares the record's text, so its live query is
/// not keyed by account: a write by the session's own login still reaches
/// it, as a fresh read does.
#[test]
fn a_creator_record_checked_against_a_claim_still_wakes_its_live_query() {
    let alice = login("alice", 0xa);
    let bob = login("bob", 0xb);
    let db = open(
        compile_schema(
            &SchemaBuilder::new()
                .table(
                    TableSchemaBuilder::new("notes")
                        .column("body", ColumnType::Text)
                        .policies(read_and_allow_all_writes(session_eq(
                            "$createdBy",
                            &["claims", "owner"],
                        ))),
                )
                .build(),
        ),
        1,
    );
    // The record's text, as the policy compares it: the account in hex,
    // then the login.
    let record = format!(
        r#"["{}",["urn:jazz:test","alice"]]"#,
        uuid::Uuid::from_u128(0xa).simple()
    );
    block_on(db.set_identity_claims(
        alice,
        BTreeMap::from([("\0claims:owner".to_owned(), Value::String(record))]),
    ));
    insert(&db, 0, &bob);
    let mut lives = vec![subscribe(&db, "alice", Query::from("notes"), Some(alice))];
    check(&db, &mut lives, "subscribing");

    insert(&db, 1, &alice);
    check(&db, &mut lives, "alice inserts");
    assert_eq!(rows(&lives[0]), [row(1)]);
}

/// What one insert by a stranger costs while `watchers` accounts each
/// hold a live query on the table: the same with 10 or 1,000 of them.
#[test]
fn a_strangers_insert_costs_the_same_however_many_accounts_watch() {
    for form in FORMS {
        strangers_insert_cost_under(form);
    }
}

fn strangers_insert_cost_under(form: &str) {
    let steps: Vec<u64> = [10, 1_000]
        .into_iter()
        .map(|watchers| {
            let db = open(schema(form), 1);
            let mut lives: Vec<Live> = (0..watchers)
                .map(|n| {
                    let who = login(&format!("watcher-{n}"), 0x1000 + n as u128);
                    insert(&db, n, &who);
                    subscribe(&db, &format!("w{n}"), Query::from("notes"), Some(who))
                })
                .collect();
            for live in &mut lives {
                crate::fanout_correlation::apply(live);
            }
            let mut last = db.fanout_stats().woken;
            jazz::db::take_vm_steps_for_test();
            insert(&db, 5_000, &login("mallory", 0xd));
            let steps = jazz::db::take_vm_steps_for_test();
            assert_eq!(woken(&db, &mut last), 0);
            steps
        })
        .collect();
    assert_eq!(steps[0], steps[1]);
}

/// alice's replica inserts a note; its upstream takes that connection as
/// bob, whom the insert policy refuses, so the authority rejects it and the
/// replica drops the row. alice's live query on the replica, keyed by her
/// account, loses the row: the dropped version still names its creator.
///
/// ```
/// alice's replica ──insert (pending)──► alice's live query: [note]
///                 ──upload as bob─────► authority ──✗ rejected
///                 ◄──drop the row───── alice's live query: []
/// ```
#[test]
fn a_rejected_insert_leaves_its_creators_live_query() {
    let alice = login("alice", 0xa);
    let bob = login("bob", 0xb);
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("body", ColumnType::Text)
                    .policies(
                        read_and_allow_all_writes(session_eq("$createdBy.account", &["user"]))
                            .with_insert(PolicyExpr::SessionCmp {
                                path: vec!["identity".to_owned(), "subject".to_owned()],
                                op: CmpOp::Eq,
                                value: jazz::tools::Value::Text("alice".to_owned()),
                            }),
                    ),
            )
            .build(),
    );
    let server = open(schema.clone(), 1);
    let replica = block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([2; 16]),
            author: alice,
        },
    )))
    .unwrap();
    let (client_side, server_side) = duplex();
    let _upstream = block_on(replica.connect_upstream(client_side));
    block_on(server.accept_subscriber(server_side, bob)).unwrap();
    let local = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    };
    let mut lives = vec![crate::fanout_correlation::subscribe_with(
        &replica,
        "alice",
        Query::from("notes"),
        Some(alice),
        local.clone(),
    )];
    let write = block_on(replica.insert(
        "notes",
        body("mine"),
        InsertOptions {
            row_id: Some(row(1)),
            ..Default::default()
        },
    ))
    .unwrap();
    check_with(&replica, &mut lives, "alice inserts", local.clone());
    assert_eq!(rows(&lives[0]), [row(1)]);
    for _ in 0..8 {
        block_on(replica.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    block_on(replica.tick()).unwrap();
    let verdict = block_on(
        replica.wait_for_transaction(write.mergeable_tx_id(), jazz::tx::DurabilityTier::Global),
    );
    assert!(verdict.is_err(), "the authority must reject the insert");
    check_with(&replica, &mut lives, "the authority rejects it", local);
    assert!(rows(&lives[0]).is_empty());
}

/// Not a check: prints what one insert by a stranger costs into a table of
/// 1,001 rows while 0, 100 or 1,000 accounts hold a live query on it, for
/// the record. Run with `--ignored --nocapture`.
#[test]
#[ignore = "#1787: measurement only, not a check; run with --ignored --nocapture"]
fn measure_strangers_insert_cost() {
    for watchers in [0usize, 100, 1_000] {
        let db = open(schema(FORMS[0]), 1);
        let logins: Vec<AuthorSubject> = (0..1_000)
            .map(|n| login(&format!("writer-{n}"), 0x1000 + n as u128))
            .collect();
        for (n, who) in logins.iter().enumerate() {
            insert(&db, n, who);
        }
        let mut lives: Vec<Live> = logins[..watchers]
            .iter()
            .enumerate()
            .map(|(n, who)| subscribe(&db, &format!("w{n}"), Query::from("notes"), Some(*who)))
            .collect();
        for live in &mut lives {
            crate::fanout_correlation::apply(live);
        }
        let mut last = db.fanout_stats().woken;
        jazz::db::take_vm_steps_for_test();
        insert(&db, 5_000, &login("mallory", 0xd));
        let steps = jazz::db::take_vm_steps_for_test();
        println!(
            "WAKE watchers={watchers} table_rows=1001 vm_steps={steps} woken={}",
            woken(&db, &mut last)
        );
    }
}

/// bob's replica inserts a note and syncs it up; the authority applies the
/// upload. On the authority, alice, bob and carol each hold a live query on
/// `notes`: the applied row wakes bob's alone, keyed by the account of the
/// creator the upload carries, and every maintained result equals a fresh
/// read.
///
/// ```
/// bob's replica ──insert──► upload as bob ──► authority applies it
///                                              ──wake──► bob's live query only
/// ```
#[test]
fn a_synced_write_wakes_only_its_creators_live_queries_on_the_authority() {
    for form in FORMS {
        a_synced_write_wakes_only_its_creators_live_queries_under(form);
    }
}

fn a_synced_write_wakes_only_its_creators_live_queries_under(form: &str) {
    let alice = login("alice", 0xa);
    let bob = login("bob", 0xb);
    let carol = login("carol", 0xc);
    let server = open(schema(form), 1);
    insert(&server, 0, &alice);
    let replica = block_on(Db::open(DbConfig::new(
        schema(form),
        DbIdentity {
            node: NodeUuid::from_bytes([2; 16]),
            author: bob,
        },
    )))
    .unwrap();
    let (client_side, server_side) = duplex();
    let _upstream = block_on(replica.connect_upstream(client_side));
    block_on(server.accept_subscriber(server_side, bob)).unwrap();

    let mut lives = vec![
        subscribe(&server, "alice", Query::from("notes"), Some(alice)),
        subscribe(&server, "bob", Query::from("notes"), Some(bob)),
        subscribe(&server, "carol", Query::from("notes"), Some(carol)),
    ];
    check(&server, &mut lives, "subscribing");
    assert_eq!(rows(&lives[0]), [row(0)]);
    let mut last = server.fanout_stats().woken;

    let write = block_on(replica.insert(
        "notes",
        body("bob's"),
        InsertOptions {
            row_id: Some(row(1)),
            ..Default::default()
        },
    ))
    .unwrap();
    for _ in 0..8 {
        block_on(replica.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    block_on(replica.tick()).unwrap();
    block_on(
        replica.wait_for_transaction(write.mergeable_tx_id(), jazz::tx::DurabilityTier::Global),
    )
    .expect("the authority must apply bob's insert");

    check(&server, &mut lives, "the authority applies bob's insert");
    assert_eq!(rows(&lives[0]), [row(0)], "{form}: alice");
    assert_eq!(rows(&lives[1]), [row(1)], "{form}: bob");
    assert!(rows(&lives[2]).is_empty(), "{form}: carol");
    assert_eq!(woken(&server, &mut last), 1, "{form}: only bob's is woken");
}
