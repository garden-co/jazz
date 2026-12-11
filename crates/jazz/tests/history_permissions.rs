//! History rules (`readHistory`, SPEC 7.6, INV-RLS-27): which versions of
//! a row `history.<table>` lists, and to whom. The rule is evaluated by
//! the authority on the current row (and, for `past`, at an end of the
//! version's span), in place of the current row's read policy; reading the
//! current row is unchanged.

use crate::common;

use std::collections::BTreeMap;

use jazz::db::{CurrentRow, Db, DbConfig, DbIdentity, ReadOpts, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{OrderDirection, Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnType, HistoryPolicy, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder,
};

use common::compile_schema;

const NODE: [u8; 16] = [0x11; 16];

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn bob() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xb0; 16])
}

fn subject(author: AuthorSubject) -> String {
    author.principal_parts().1
}

/// `column = session.identity.subject`.
fn is_me(column: &str) -> PolicyExpr {
    PolicyExpr::eq_session(column, vec!["identity".into(), "subject".into()])
}

/// Notes with an owner and a reviewer: the owner and the reviewer read a
/// note; anyone writes; `history` is the history rule.
fn notes_schema(history: HistoryPolicy) -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("owner", ColumnType::Text)
                    .column("reviewer", ColumnType::Text)
                    .column("title", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::Or(vec![is_me("owner"), is_me("reviewer")]))
                            .with_insert(PolicyExpr::True)
                            .with_update(Some(PolicyExpr::True), PolicyExpr::True)
                            .with_history(history),
                    ),
            )
            .build(),
    )
}

fn open(schema: JazzSchema) -> Db {
    block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes(NODE),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap()
}

fn note() -> RowUuid {
    RowUuid::from_bytes([1; 16])
}

fn cells(
    owner: AuthorSubject,
    reviewer: Option<AuthorSubject>,
    title: &str,
) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("owner".to_owned(), Value::String(subject(owner))),
        (
            "reviewer".to_owned(),
            Value::String(reviewer.map_or(String::new(), subject)),
        ),
        ("title".to_owned(), Value::String(title.to_owned())),
    ])
}

/// The note's versions, oldest first: `(owner, reviewer, title)` per step.
fn write_versions(db: &Db, steps: &[(AuthorSubject, Option<AuthorSubject>, &str)]) {
    let mut steps = steps.iter();
    let (owner, reviewer, title) = steps.next().unwrap();
    block_on(db.insert(
        "notes",
        cells(*owner, *reviewer, title),
        jazz::db::InsertOptions {
            row_id: Some(note()),
            ..Default::default()
        },
    ))
    .unwrap();
    for (owner, reviewer, title) in steps {
        block_on(db.update(
            "notes",
            note(),
            cells(*owner, *reviewer, title),
            Default::default(),
        ))
        .unwrap();
    }
}

fn titles(rows: &[CurrentRow]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            match row
                .cells()
                .find(|(cell, _)| *cell == "title")
                .and_then(|(_, value)| value.cloned())
            {
                Some(Value::String(text)) => text,
                other => panic!("title {other:?}"),
            }
        })
        .collect()
}

fn history_of(id: RowUuid) -> Query {
    Query::from("history.notes")
        .filter(eq(col("id"), lit(Value::Uuid(id.0))))
        .order_by("$acceptedAt", OrderDirection::Asc)
}

/// `who`'s history of the note, as the authority lists it.
fn history(db: &Db, who: AuthorSubject) -> Result<Vec<String>, String> {
    let prepared = db.prepare_query(&history_of(note())).unwrap();
    block_on(db.all_for_identity(&prepared, ReadOpts::default(), who))
        .map(|rows| titles(&rows))
        .map_err(|error| error.message)
}

/// `who`'s read of the note as it stands.
fn current(db: &Db, who: AuthorSubject) -> Vec<String> {
    let query = Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(note().0))));
    let prepared = db.prepare_query(&query).unwrap();
    titles(&block_on(db.all_for_identity(&prepared, ReadOpts::default(), who)).unwrap())
}

/// `readHistory: false`: Alice owns the note throughout, yet lists none of
/// its versions, the current one included; she still reads the note.
#[test]
fn no_history_hides_every_version_but_not_the_current_row() {
    let db = open(notes_schema(HistoryPolicy::None));
    write_versions(&db, &[(alice(), None, "draft"), (alice(), None, "final")]);
    assert_eq!(history(&db, alice()).unwrap(), Vec::<String>::new());
    assert_eq!(current(&db, alice()), ["final"]);
}

/// `readHistory: true`: Alice gave the note to Bob, so she can't read it
/// now, but she lists all its versions, his included.
#[test]
fn all_history_lists_versions_of_a_row_the_reader_cannot_read_now() {
    let db = open(notes_schema(HistoryPolicy::All));
    write_versions(&db, &[(alice(), None, "mine"), (bob(), None, "his")]);
    assert!(current(&db, alice()).is_empty());
    assert_eq!(history(&db, alice()).unwrap(), ["mine", "his"]);
}

/// `readHistory: { now: { reviewer: me } }`: the current reviewer, Bob,
/// lists every version, from before he was reviewer too; the owner,
/// Alice, reads the note but lists none of its history.
///
/// ```text
/// v1 owner alice              v2 owner alice, reviewer bob
///                                   bob ──history──► v1, v2
///                                   alice ──history──► (none)
/// ```
#[test]
fn a_now_rule_shows_all_history_to_whoever_passes_it_now() {
    let db = open(notes_schema(HistoryPolicy::Rule(is_me("reviewer"))));
    write_versions(
        &db,
        &[
            (alice(), None, "draft"),
            (alice(), Some(bob()), "for review"),
        ],
    );
    assert_eq!(history(&db, bob()).unwrap(), ["draft", "for review"]);
    assert_eq!(current(&db, alice()), ["for review"]);
    assert_eq!(history(&db, alice()).unwrap(), Vec::<String>::new());
}

/// `readHistory: hasCurrentAccess()` lists what an omitted rule lists
/// today: every version to whoever reads the note now (Bob, given it
/// last), none to whoever doesn't (Alice, its first owner).
#[test]
fn has_current_access_follows_the_current_rows_read_policy() {
    for history_rule in [
        HistoryPolicy::Omitted,
        HistoryPolicy::Rule(PolicyExpr::SelfRead),
    ] {
        let db = open(notes_schema(history_rule.clone()));
        write_versions(&db, &[(alice(), None, "hers"), (bob(), None, "his")]);
        assert_eq!(
            history(&db, bob()).unwrap(),
            ["hers", "his"],
            "{history_rule:?}"
        );
        assert_eq!(
            history(&db, alice()).unwrap(),
            Vec::<String>::new(),
            "{history_rule:?}"
        );
    }
}

/// Current-state checks compose: `allOf(hasCurrentAccess(), anyOf({
/// owner: me }, { reviewer: me }))` lists history to the owner, Alice, and
/// the reviewer, Bob, and to no one else.
#[test]
fn now_rules_compose_with_any_of_and_all_of() {
    let rule = PolicyExpr::And(vec![
        PolicyExpr::SelfRead,
        PolicyExpr::Or(vec![is_me("owner"), is_me("reviewer")]),
    ]);
    let db = open(notes_schema(HistoryPolicy::Rule(rule)));
    write_versions(
        &db,
        &[(alice(), None, "draft"), (alice(), Some(bob()), "review")],
    );
    assert_eq!(history(&db, alice()).unwrap(), ["draft", "review"]);
    assert_eq!(history(&db, bob()).unwrap(), ["draft", "review"]);
    let mallory = AuthorSubject::for_test_bytes([0x66; 16]);
    assert_eq!(history(&db, mallory).unwrap(), Vec::<String>::new());
}

/// The system identity reads every version under every rule (INV-RLS-2).
#[test]
fn the_system_identity_reads_all_history_under_every_rule() {
    for history_rule in [HistoryPolicy::None, HistoryPolicy::Rule(is_me("reviewer"))] {
        let db = open(notes_schema(history_rule));
        write_versions(&db, &[(alice(), None, "one"), (bob(), None, "two")]);
        let prepared = db.prepare_query(&history_of(note())).unwrap();
        let rows = block_on(db.all(&prepared, ReadOpts::default())).unwrap();
        assert_eq!(titles(&rows), ["one", "two"]);
    }
}
