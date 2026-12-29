//! A read policy whose last comparison is with a claim the session lacks:
//! the comparison holds for no row, and every read goes on answering.

use std::collections::BTreeMap;

use jazz::db::{Db, ReadOpts, block_on};
use jazz::query::{ArraySubquery, Query, provider_claim_key};
use jazz::records::Value;
use jazz::tools::{CmpOp, ColumnType, PolicyExpr, SchemaBuilder, TableSchemaBuilder};

use crate::common::{allow_all_policies, compile_schema, read_and_allow_all_writes, session_eq};
use crate::fanout_correlation::{check, id, insert, open, subscribe, text, user, uuid};

const FOLDER: u8 = 0x51;
const PAGE: u8 = 0x52;

/// `session.claims.<claim> = true`.
fn claimed(claim: &str) -> PolicyExpr {
    PolicyExpr::SessionCmp {
        path: vec!["claims".to_owned(), claim.to_owned()],
        op: CmpOp::Eq,
        value: jazz::tools::Value::Boolean(true),
    }
}

/// Policies that let everyone read what is open, and claims open the rest.
fn rules() -> [(&'static str, PolicyExpr); 3] {
    // Compares a column, and so binds nothing.
    let team = || session_eq("audience", &["claims", "team"]);
    let everyone = || PolicyExpr::eq_literal("audience", jazz::tools::Value::Text("all".into()));
    [
        (
            "one claim",
            PolicyExpr::Or(vec![everyone(), claimed("editor")]),
        ),
        (
            "two claims",
            PolicyExpr::Or(vec![everyone(), claimed("editor"), claimed("admin")]),
        ),
        (
            "claims in an and",
            PolicyExpr::Or(vec![
                everyone(),
                team(),
                PolicyExpr::And(vec![claimed("editor"), claimed("editor")]),
            ]),
        ),
    ]
}

/// Folder 0 with page 0, for everyone, and page 1, for editors.
fn folders(rule: PolicyExpr) -> impl std::ops::Deref<Target = Db> {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("folders")
                    .column("name", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("pages")
                    .column("folder", ColumnType::Uuid)
                    .column("folder_name", ColumnType::Text)
                    .column("audience", ColumnType::Text)
                    .policies(read_and_allow_all_writes(rule)),
            )
            .build(),
    );
    let db = open(schema, 1);
    insert(&db, "folders", id(FOLDER, 0), &[("name", text("f"))]);
    page(&db, 0, "all");
    page(&db, 1, "editors");
    db
}

fn page(db: &Db, n: usize, audience: &str) {
    let cells = [
        ("folder", uuid(id(FOLDER, 0))),
        ("folder_name", text("f")),
        ("audience", text(audience)),
    ];
    insert(db, "pages", id(PAGE, n), &cells);
}

/// The claims a session may have, and whether they make it an editor.
fn sessions() -> [(&'static str, BTreeMap<String, Value>, bool); 3] {
    let editor = |value| BTreeMap::from([(provider_claim_key("editor"), Value::Bool(value))]);
    [
        ("no claim", BTreeMap::new(), false),
        ("a false claim", editor(false), false),
        ("a true claim", editor(true), true),
    ]
}

/// Which of pages `0..n` the answer to `query` holds for user 0: a row, a
/// joined row, or a nested record, which starts with its row's id.
fn pages(db: &Db, query: &Query, n: usize) -> Vec<usize> {
    let query = db.prepare_query(query).unwrap();
    let rows = block_on(db.all_nested(&query, ReadOpts::default(), Some(user(0)))).unwrap();
    let rows = format!("{rows:?}");
    let holds = |n: &usize| {
        let id = id(PAGE, *n);
        let bytes = format!("{:?}", id.0.as_bytes());
        let record = format!("raw: {}, ", bytes.trim_end_matches(']'));
        rows.contains(&format!("{id:?}")) || rows.contains(&record)
    };
    (0..n).filter(holds).collect()
}

/// Each folder with its pages: the pages of a level are one statement.
fn with_pages() -> Query {
    Query::from("folders").array_subquery(ArraySubquery::new("pages", "pages", "folder", "id"))
}

fn joined() -> Query {
    Query::from("folders").flat_join("pages", "folders.name", "pages.folder_name")
}

#[test]
fn a_one_time_read_answers_without_the_claim() {
    for (rule, policy) in rules() {
        let db = folders(policy);
        for (session, claims, editor) in sessions() {
            block_on(db.set_identity_claims(user(0), claims));
            let readable: &[usize] = if editor { &[0, 1] } else { &[0] };
            for (read, query) in [
                ("pages", Query::from("pages")),
                ("folders with their pages", with_pages()),
                ("folders joined with pages", joined()),
            ] {
                assert_eq!(pages(&db, &query, 2), readable, "{read}: {rule}, {session}");
            }
        }
    }
}

/// `check` compares each live result with a one-time read of its query.
#[test]
fn a_live_read_follows_without_the_claim() {
    for (rule, policy) in rules() {
        for (session, claims, editor) in sessions() {
            let db = folders(policy.clone());
            block_on(db.set_identity_claims(user(0), claims));
            let mut lives = vec![
                subscribe(&db, "with pages", with_pages(), Some(user(0))),
                subscribe(&db, "joined", joined(), Some(user(0))),
            ];
            check(&db, &mut lives, "subscribe");
            page(&db, 2, "all");
            page(&db, 3, "editors");
            check(&db, &mut lives, "two more pages");
            let readable: &[usize] = if editor { &[0, 1, 2, 3] } else { &[0, 2] };
            for query in [with_pages(), joined()] {
                assert_eq!(pages(&db, &query, 4), readable, "{rule}, {session}");
            }
        }
    }
}
