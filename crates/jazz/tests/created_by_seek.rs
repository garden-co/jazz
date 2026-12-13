//! A creator-account check (`$createdBy.account = <account>`, in a read
//! policy, through the `$createdBy` record, or in a query filter) matches
//! exactly the rows the account wrote, under any of its login identities,
//! and nothing for a session without an account.

use std::collections::{BTreeMap, BTreeSet};

use jazz::account_registry::{AccountId, SYSTEM_ACCOUNT_ID};
use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, InsertOptions, ReadOpts, WriteIdentity, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, any_of, col, eq, lit, ne, not};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TableSchemaBuilder};

use crate::common::{compile_schema, read_and_allow_all_writes, session_eq};
use crate::fanout_correlation::{apply, open, subscribe};

const SYSTEM_ACCOUNT: uuid::Uuid = SYSTEM_ACCOUNT_ID.0;

/// A writer or reader: its identity and the account rows it writes are
/// attributed to (`None` for a session with no account).
struct Person {
    who: AuthorSubject,
    account: Option<uuid::Uuid>,
}

fn person(subject: &str, account: Option<u128>) -> Person {
    let who = AuthorSubject::authenticated("urn:jazz:test", subject).unwrap();
    match account {
        Some(n) => {
            let account = uuid::Uuid::from_u128(n);
            Person {
                who: who.with_account(AccountId(account)),
                account: Some(account),
            }
        }
        None => Person { who, account: None },
    }
}

fn own() -> PolicyExpr {
    session_eq("$createdBy.account", &["user"])
}

/// The tables, one per policy shape around the creator check.
fn policies() -> Vec<(&'static str, PolicyExpr)> {
    let public = PolicyExpr::eq_literal("body", jazz::tools::Value::Text("public".to_owned()));
    vec![
        ("own", own()),
        ("record", session_eq("$createdBy", &["user"])),
        ("not_own", PolicyExpr::not(own())),
        ("own_or_public", PolicyExpr::or(vec![own(), public])),
        (
            "ne_own",
            PolicyExpr::Cmp {
                column: "$createdBy.account".to_owned(),
                op: jazz::tools::CmpOp::Ne,
                value: jazz::tools::PolicyValue::SessionRef(vec!["user".to_owned()]),
            },
        ),
        (
            "not_record",
            PolicyExpr::Cmp {
                column: "$createdBy".to_owned(),
                op: jazz::tools::CmpOp::Ne,
                value: jazz::tools::PolicyValue::SessionRef(vec!["user".to_owned()]),
            },
        ),
    ]
}

fn schema() -> JazzSchema {
    let mut builder = SchemaBuilder::new();
    for (name, policy) in policies() {
        builder = builder.table(
            TableSchemaBuilder::new(name)
                .column("body", ColumnType::Text)
                .policies(read_and_allow_all_writes(policy)),
        );
    }
    compile_schema(&builder.build())
}

fn row(n: usize) -> RowUuid {
    RowUuid::from_bytes((0x7000_0000_0000u128 + n as u128).to_be_bytes())
}

fn ids(rows: &[jazz::db::CurrentRow]) -> BTreeSet<RowUuid> {
    rows.iter().map(|row| row.row_uuid()).collect()
}

/// alice writes under two identities of one account; bob under one; carol
/// has an account and wrote nothing (no author code); dana has no account
/// (her rows are attributed to the system account, as the system's are).
///
/// ```
/// alice@1 ─┐
/// alice@2 ─┼─insert─► table ◄─read── each person, per policy
/// bob     ─┤                  ◄─filter─ each account (as the system)
/// dana    ─┤
/// system  ─┘
/// ```
#[test]
fn creator_account_checks_match_exactly_the_rows_each_account_wrote() {
    let alice1 = person("alice-1", Some(0xa));
    let alice2 = person("alice-2", Some(0xa));
    let bob = person("bob", Some(0xb));
    let carol = person("carol", Some(0xc));
    let dana = person("dana", None);
    let system = Person {
        who: AuthorSubject::SYSTEM,
        account: None,
    };
    let writers = [&alice1, &alice2, &bob, &dana, &system];
    let readers = [&alice1, &alice2, &bob, &carol, &dana];

    let store = open(schema(), 1);
    let db: &Db = &store;
    // Each table holds the same mix: (row, the account it is attributed
    // to, whether its body is "public").
    let mut written = Vec::new();
    for n in 0..40 {
        let writer = writers[(n * 7 + 3) % writers.len()];
        let public = n % 3 == 0;
        let body = if public { "public" } else { "private" };
        for (table, _) in policies() {
            block_on(db.insert(
                table,
                BTreeMap::from([("body".to_owned(), Value::String(body.to_owned()))]),
                InsertOptions {
                    row_id: Some(row(n)),
                    identity: WriteIdentity::Attribution(writer.who),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
        written.push((row(n), writer.account.unwrap_or(SYSTEM_ACCOUNT), public));
    }
    let wrote = |account: Option<uuid::Uuid>| -> BTreeSet<RowUuid> {
        written
            .iter()
            .filter(|(_, by, _)| Some(*by) == account)
            .map(|(row, _, _)| *row)
            .collect()
    };
    let every: BTreeSet<RowUuid> = written.iter().map(|(row, _, _)| *row).collect();
    let public: BTreeSet<RowUuid> = written
        .iter()
        .filter(|(_, _, public)| *public)
        .map(|(row, _, _)| *row)
        .collect();
    assert!(!wrote(Some(uuid::Uuid::from_u128(0xa))).is_empty());
    assert!(!wrote(Some(SYSTEM_ACCOUNT)).is_empty());

    for reader in readers {
        // A session with no account matches no creator.
        let own = if reader.account.is_some() {
            wrote(reader.account)
        } else {
            BTreeSet::new()
        };
        // `!=` against a session value the session lacks is false, as any
        // comparison with a missing value is.
        let ne_own = if reader.account.is_some() {
            &every - &own
        } else {
            BTreeSet::new()
        };
        let expected = [
            ("own", own.clone()),
            ("ne_own", ne_own),
            ("record", own.clone()),
            ("not_own", &every - &own),
            ("own_or_public", &own | &public),
            ("not_record", &every - &own),
        ];
        for (table, rows) in expected {
            let prepared = db.prepare_query(&Query::from(table)).unwrap();
            let read =
                block_on(db.all_for_identity(&prepared, ReadOpts::default(), reader.who)).unwrap();
            assert_eq!(ids(&read), rows, "{table} read by {:?}", reader.who);
            // A subscription starts from the same rows.
            let mut live = subscribe(db, table, Query::from(table), Some(reader.who));
            apply(&mut live);
            let seen: BTreeSet<RowUuid> = live.rows.iter().map(|(row, _)| *row).collect();
            assert_eq!(seen, rows, "{table} subscribed by {:?}", reader.who);
        }
    }

    // Query filters by account, read as the system: carol's account has no
    // code, and the system account owns dana's and the system's rows.
    let accounts = [0xa, 0xb, 0xc]
        .map(|n| Some(uuid::Uuid::from_u128(n)))
        .into_iter()
        .chain([Some(SYSTEM_ACCOUNT)]);
    for account in accounts {
        let by = |account: uuid::Uuid| eq(col("$createdBy.account"), lit(Value::Uuid(account)));
        let account_id = account.unwrap();
        let filters = [
            (by(account_id), wrote(account)),
            (not(by(account_id)), &every - &wrote(account)),
            (
                ne(col("$createdBy.account"), lit(Value::Uuid(account_id))),
                &every - &wrote(account),
            ),
            (
                any_of([
                    by(account_id),
                    eq(col("body"), lit(Value::String("public".to_owned()))),
                ]),
                &wrote(account) | &public,
            ),
        ];
        for (filter, rows) in filters {
            let prepared = db
                .prepare_query(&Query::from("own").filter(filter.clone()))
                .unwrap();
            let read = block_on(db.all(&prepared, ReadOpts::default())).unwrap();
            assert_eq!(ids(&read), rows, "{filter:?}");
        }
    }
}

/// A row whose stored creator code is NULL (no write here stores one, but a
/// file can hold one) is no account's: a creator check is false for it, so
/// under `NOT` it is read, and under `OR` it is read when the other side
/// holds. That is what the comparison this check replaced, `(SELECT account
/// FROM _jazz_authors WHERE n = code) IS ?`, returns, run here on the file.
///
/// ```
/// alice ──insert rows 0, 1, 3, 4──► own, not_own, own_or_public
/// bob   ──insert row 2────────────►     (rows 2 and 4 are "public")
/// file  ──set rows 3 and 4's creator code to NULL
/// alice ──read──► own: {0, 1}  not_own: {2, 3, 4}  own_or_public: {0, 1, 2, 4}
/// ```
#[test]
fn a_row_with_no_creator_code_matches_no_creator_check() {
    let alice = person("alice", Some(0xa));
    let bob = person("bob", Some(0xb));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    let open_at = || {
        block_on(Db::open_at(
            DbConfig::new(
                schema(),
                DbIdentity {
                    node: NodeUuid::from_bytes([3; 16]),
                    author: AuthorSubject::SYSTEM,
                },
            ),
            &path,
            FileOptions::default(),
        ))
        .unwrap()
    };
    let tables = ["own", "not_own", "own_or_public"];
    {
        let db = open_at();
        for n in 0..5 {
            let body = if n % 2 == 0 && n > 0 {
                "public"
            } else {
                "private"
            };
            let writer = if n == 2 { &bob } else { &alice };
            for table in tables {
                block_on(db.insert(
                    table,
                    BTreeMap::from([("body".to_owned(), Value::String(body.to_owned()))]),
                    InsertOptions {
                        row_id: Some(row(n)),
                        identity: WriteIdentity::Attribution(writer.who),
                        ..Default::default()
                    },
                ))
                .unwrap();
            }
        }
    }
    let account = alice.account.unwrap();
    // The rows the replaced comparison returns, by `filter` around it.
    let old_sql = |table: &str, filter: &str| -> BTreeSet<RowUuid> {
        let conn = rusqlite::Connection::open(&path).unwrap();
        let check =
            "((SELECT account FROM _jazz_authors WHERE n = t.\"$createdBy\") IS ?1)".to_string();
        // The public rows by id: the file stores `body` by another name.
        let public = format!(
            "t.id IN (X'{}', X'{}')",
            row(2).0.simple(),
            row(4).0.simple()
        );
        let sql = format!(
            "SELECT id FROM \"{table}\" AS t WHERE {}",
            filter.replace("CHECK", &check).replace("PUBLIC", &public)
        );
        let mut statement = conn.prepare(&sql).unwrap();
        statement
            .query_map([account.as_bytes().to_vec()], |r| r.get::<_, Vec<u8>>(0))
            .unwrap()
            .map(|id| RowUuid::from_bytes(id.unwrap().try_into().unwrap()))
            .collect()
    };
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        for table in tables {
            conn.execute(
                &format!("UPDATE \"{table}\" SET \"$createdBy\" = NULL WHERE id IN (?1, ?2)"),
                [row(3).as_bytes().to_vec(), row(4).as_bytes().to_vec()],
            )
            .unwrap();
        }
    }
    let rows = |ns: &[usize]| -> BTreeSet<RowUuid> { ns.iter().map(|n| row(*n)).collect() };
    let shapes = [
        ("own", "CHECK", rows(&[0, 1])),
        ("not_own", "NOT CHECK", rows(&[2, 3, 4])),
        ("own_or_public", "(CHECK OR PUBLIC)", rows(&[0, 1, 2, 4])),
    ];
    for (table, filter, expected) in &shapes {
        assert_eq!(
            &old_sql(table, filter),
            expected,
            "the replaced SQL, {table}"
        );
    }

    let db = open_at();
    for (table, _, expected) in &shapes {
        let prepared = db.prepare_query(&Query::from(*table)).unwrap();
        let read =
            block_on(db.all_for_identity(&prepared, ReadOpts::default(), alice.who)).unwrap();
        assert_eq!(&ids(&read), expected, "{table} read by alice");
    }
    let by = || eq(col("$createdBy.account"), lit(Value::Uuid(account)));
    let filters = [
        (by(), rows(&[0, 1])),
        (not(by()), rows(&[2, 3, 4])),
        (
            any_of([
                by(),
                eq(col("body"), lit(Value::String("public".to_owned()))),
            ]),
            rows(&[0, 1, 2, 4]),
        ),
    ];
    for (filter, expected) in filters {
        let prepared = db
            .prepare_query(&Query::from("own").filter(filter.clone()))
            .unwrap();
        let read = block_on(db.all(&prepared, ReadOpts::default())).unwrap();
        assert_eq!(ids(&read), expected, "{filter:?}");
    }
}
