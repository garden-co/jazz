//! One account with two sessions open at once, under a read policy on the
//! session. The host binds each session's claims to its login as it opens
//! (`Db::set_identity_claims`, as jazz-server does), so the bound claims are
//! those of the session opened last. Each session reads all its own rows, in
//! a live query and in every other read of the same query.

use std::collections::BTreeMap;

use jazz::account_registry::AccountId;
use jazz::db::{
    Db, DbConfig, DbIdentity, InsertOptions, ReadOpts, ReadTier, SerializedReadResult, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TableSchemaBuilder};

use crate::common::duplex_transport::duplex;
use crate::common::{compile_schema, read_and_allow_all_writes, session_eq};

fn open(node: u8, author: AuthorSubject, read: PolicyExpr) -> Db {
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("users")
                .column("name", ColumnType::Text)
                .policies(read_and_allow_all_writes(read)),
        )
        .build();
    block_on(Db::open(DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )))
    .unwrap()
}

/// An authority whose users are read by sessions whose `path` is their name.
fn authority(path: &[&str]) -> Db {
    let server = open(0, AuthorSubject::SYSTEM, session_eq("name", path));
    block_on(server.set_authority()).unwrap();
    server
}

fn login(subject: &str) -> AuthorSubject {
    AuthorSubject::authenticated("https://issuer.test", subject)
        .unwrap()
        .with_account(AccountId(uuid::Uuid::from_bytes([9; 16])))
}

fn team(name: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([(
        jazz::query::provider_claim_key("team"),
        Value::String(name.to_owned()),
    )])
}

/// A session of `who` with `claims`, admitted as jazz-server admits it.
fn session(
    server: &Db,
    node: u8,
    who: AuthorSubject,
    claims: BTreeMap<String, Value>,
) -> (Db, jazz::db::Upstream) {
    let db = open(node, who, PolicyExpr::True);
    block_on(server.set_identity_claims(who, claims.clone()));
    let (client_side, server_side) = duplex();
    let upstream = block_on(db.connect_upstream(client_side));
    block_on(server.accept_subscriber_with_claims(server_side, who, Some(claims))).unwrap();
    pump(server, &[&db]);
    (db, upstream)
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

fn drive<T>(server: &Db, clients: &[&Db], future: impl std::future::Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..64 {
        if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        pump(server, clients);
    }
    panic!("operation did not complete");
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn insert(db: &Db, n: u8, name: &str) {
    block_on(db.insert(
        "users",
        BTreeMap::from([("name".to_owned(), Value::String(name.to_owned()))]),
        InsertOptions {
            row_id: Some(row(n)),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// Every user, by a one-shot `Remote` read.
fn read_once(server: &Db, db: &Db) -> Vec<RowUuid> {
    let query = postcard::to_allocvec(&Query::from("users")).unwrap();
    let read = db.all_serialized_query(
        &query,
        ReadOpts::for_read_tier(ReadTier::Remote),
        None,
        None,
        None,
    );
    let SerializedReadResult::Rows(rows) = drive(server, &[db], read).unwrap() else {
        panic!("a read of one table answers rows");
    };
    let mut rows: Vec<_> = rows.iter().map(|row| row.row_uuid()).collect();
    rows.sort();
    rows
}

/// Every user, by a new transaction's first read, which fixes its snapshot.
fn read_first(server: &Db, db: &Db) -> Vec<RowUuid> {
    in_transaction(server, db, false)
}

/// Every user, read at a transaction's snapshot an earlier read fixed.
fn read_snapshot(server: &Db, db: &Db) -> Vec<RowUuid> {
    in_transaction(server, db, true)
}

fn in_transaction(server: &Db, db: &Db, pinned: bool) -> Vec<RowUuid> {
    use jazz::query::{col, eq, lit};
    let open = jazz::tools::OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    if pinned {
        let nobody =
            Query::from("users").filter(eq(col("name"), lit(Value::String("nobody".into()))));
        let nobody = db.prepare_query(&nobody).unwrap();
        drive(server, &[db], db.tx_ref(open).all_prepared(&nobody)).unwrap();
    }
    let every = db.prepare_query(&Query::from("users")).unwrap();
    let rows = drive(server, &[db], db.tx_ref(open).all_prepared(&every)).unwrap();
    db.abandon_transaction_handle(open).unwrap();
    let mut rows: Vec<_> = rows.iter().map(|row| row.row_uuid()).collect();
    rows.sort();
    rows
}

/// Every user the replica holds.
fn held(_: &Db, db: &Db) -> Vec<RowUuid> {
    let every = db.prepare_query(&Query::from("users")).unwrap();
    let opts = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    };
    let mut rows: Vec<_> = block_on(db.all(&every, opts))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect();
    rows.sort();
    rows
}

type Read = fn(&Db, &Db) -> Vec<RowUuid>;

const READS: [(&str, Read); 4] = [
    ("held", held),
    ("one-shot", read_once),
    ("transaction's first", read_first),
    ("snapshot", read_snapshot),
];

/// A session's login, claims and the name of the users it writes.
type Of<'a> = (&'a str, BTreeMap<String, Value>, &'a str);

/// `first` holds a live query of every user while it and `second` (opened
/// after it) take turns writing, `first` rows 1 to 4 and `second` rows 11 to
/// 14. A read of `first` then returns `expected`. Each read has its own
/// stores: reading another query over the same rows would fetch them.
fn reads_after_both_write(path: &[&str], first: Of<'_>, second: Of<'_>, expected: &[u8]) {
    let expected: Vec<_> = expected.iter().copied().map(row).collect();
    for (name, read) in READS {
        let server = authority(path);
        let (one, _one_up) = session(&server, 1, login(first.0), first.1.clone());
        let (two, _two_up) = session(&server, 2, login(second.0), second.1.clone());
        let every = one.prepare_query(&Query::from("users")).unwrap();
        let _live = block_on(one.subscribe(&every, ReadOpts::default())).unwrap();
        pump(&server, &[&one, &two]);
        for n in 1..=4 {
            insert(&two, 10 + n, second.2);
            pump(&server, &[&one, &two]);
            insert(&one, n, first.2);
            pump(&server, &[&one, &two]);
        }
        assert_eq!(read(&server, &one), expected, "{name}");
    }
}

/// ```text
/// alice {team: work} live on every user ─┐ take turns writing a user
/// alice {team: home} opened after it ────┘ of their own team
/// ──► the work session reads its 4 users, live and in every other read
/// ```
#[test]
fn a_session_reads_its_own_rows_while_another_has_other_claims() {
    reads_after_both_write(
        &["claims", "team"],
        ("alice", team("work"), "work"),
        ("alice", team("home"), "home"),
        &[1, 2, 3, 4],
    );
}

/// Without claims, two logins of one account each read by their own login.
#[test]
fn a_login_reads_its_own_rows_while_a_linked_one_writes() {
    reads_after_both_write(
        &["identity", "subject"],
        ("alice-1", BTreeMap::new(), "alice-1"),
        ("alice-2", BTreeMap::new(), "alice-2"),
        &[1, 2, 3, 4],
    );
}

/// Without claims, two sessions of one login read each other's rows too.
#[test]
fn two_sessions_of_one_login_read_both_ones_rows() {
    reads_after_both_write(
        &["identity", "subject"],
        ("alice", BTreeMap::new(), "alice"),
        ("alice", BTreeMap::new(), "alice"),
        &[1, 2, 3, 4, 11, 12, 13, 14],
    );
}
