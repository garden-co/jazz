//! History rules (`readHistory`, SPEC 7.6, INV-RLS-27): which versions of
//! a row `history.<table>` lists, and to whom. The rule is evaluated by
//! the authority on the current row (and, for `past`, at an end of the
//! version's span). Listing a version that is still current additionally
//! requires the current row's read policy.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{CurrentRow, Db, DbConfig, DbIdentity, ReadOpts, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{OrderDirection, Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    CmpOp, ColumnType, HistoryPolicy, PolicyExpr, PolicyValue, SchemaBuilder, TablePolicies,
    TableSchemaBuilder,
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
    compile_schema(&SchemaBuilder::new().table(notes_table(history)).build())
}

fn notes_table(history: HistoryPolicy) -> TableSchemaBuilder {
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
/// now. She can still list her earlier version.
#[test]
fn all_history_lists_versions_of_a_row_the_reader_cannot_read_now() {
    let db = open(notes_schema(HistoryPolicy::All));
    write_versions(&db, &[(alice(), None, "mine"), (bob(), None, "his")]);
    assert!(current(&db, alice()).is_empty());
    assert_eq!(history(&db, alice()).unwrap(), ["mine"]);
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

/// `readHistory: hasCurrentAccess()`, the opt-out from the default:
/// every version to whoever reads the note now (Bob, given it last), none
/// to whoever doesn't (Alice, its first owner).
#[test]
fn has_current_access_follows_the_current_rows_read_policy() {
    let history_rule = HistoryPolicy::Rule(PolicyExpr::SelfRead);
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

// ---- past: membership granted and revoked over a document's history ----

fn carol() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xca; 16])
}

/// A member row of `docs` for me: `exists members where doc = this.id
/// and account = me` (and `role = 'admin'` when `admin`).
fn member_of_doc(admin: bool) -> PolicyExpr {
    let mut condition = vec![
        PolicyExpr::Cmp {
            column: "doc".to_owned(),
            op: CmpOp::Eq,
            value: PolicyValue::SessionRef(vec!["__jazz_outer_row".to_owned(), "id".to_owned()]),
        },
        is_me("account"),
    ];
    if admin {
        condition.push(PolicyExpr::eq_literal(
            "role",
            jazz::tools::Value::Text("admin".into()),
        ));
    }
    PolicyExpr::Exists {
        table: "members".to_owned(),
        condition: Box::new(PolicyExpr::And(condition)),
    }
}

/// Documents members read, and their members, readable by all.
fn docs_schema(history: HistoryPolicy) -> JazzSchema {
    let writable = || {
        TablePolicies::new()
            .with_insert(PolicyExpr::True)
            .with_update(Some(PolicyExpr::True), PolicyExpr::True)
            .with_delete(PolicyExpr::True)
    };
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("docs")
                    .column("title", ColumnType::Text)
                    .policies(
                        writable()
                            .with_select(member_of_doc(false))
                            .with_history(history),
                    ),
            )
            .table(
                TableSchemaBuilder::new("members")
                    .fk_column("doc", "docs")
                    .column("account", ColumnType::Text)
                    .column("role", ColumnType::Text)
                    .policies(writable().with_select(PolicyExpr::True)),
            )
            .build(),
    )
}

/// One shared document and its membership, written step by step.
struct Doc {
    db: Db,
}

impl Doc {
    fn new(history: HistoryPolicy) -> Self {
        Self {
            db: open(docs_schema(history)),
        }
    }

    fn write(&self, title: &str) {
        let cells = BTreeMap::from([("title".to_owned(), Value::String(title.to_owned()))]);
        let exists = !block_on(
            self.db.all(
                &self
                    .db
                    .prepare_query(
                        &Query::from("docs").filter(eq(col("id"), lit(Value::Uuid(note().0)))),
                    )
                    .unwrap(),
                ReadOpts::default(),
            ),
        )
        .unwrap()
        .is_empty();
        if exists {
            block_on(self.db.update("docs", note(), cells, Default::default())).unwrap();
        } else {
            block_on(self.db.insert(
                "docs",
                cells,
                jazz::db::InsertOptions {
                    row_id: Some(note()),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
    }

    fn member_row(who: AuthorSubject) -> RowUuid {
        RowUuid::from_bytes([who.principal_parts().1.as_bytes()[0] ^ 0x5a; 16])
    }

    /// Make `who` a member with `role`, or change their role.
    fn grant(&self, who: AuthorSubject, role: &str) {
        let cells = BTreeMap::from([
            ("doc".to_owned(), Value::Uuid(note().0)),
            ("account".to_owned(), Value::String(subject(who))),
            ("role".to_owned(), Value::String(role.to_owned())),
        ]);
        let row = Self::member_row(who);
        if block_on(
            self.db
                .update("members", row, cells.clone(), Default::default()),
        )
        .is_ok()
        {
            return;
        }
        let inserted = block_on(self.db.insert(
            "members",
            cells.clone(),
            jazz::db::InsertOptions {
                row_id: Some(row),
                ..Default::default()
            },
        ));
        if inserted.is_err() {
            // A member removed earlier comes back.
            block_on(
                self.db
                    .restore("members", row, Some(cells), Default::default()),
            )
            .unwrap();
        }
    }

    fn revoke(&self, who: AuthorSubject) {
        block_on(
            self.db
                .delete("members", Self::member_row(who), Default::default()),
        )
        .unwrap();
    }

    fn history(&self, who: AuthorSubject) -> Vec<String> {
        let query = Query::from("history.docs")
            .filter(eq(col("id"), lit(Value::Uuid(note().0))))
            .order_by("$acceptedAt", OrderDirection::Asc);
        let prepared = self.db.prepare_query(&query).unwrap();
        titles(
            &block_on(
                self.db
                    .all_for_identity(&prepared, ReadOpts::default(), who),
            )
            .unwrap(),
        )
    }
}

/// `allOf(hasCurrentAccess(), hasHistoricalAccess())`: Alice, a member
/// throughout, lists every version. Bob joined while v2 was current: he
/// lists v2 and v3 but not v1, superseded before he joined. Under
/// `hasCurrentAccess()` alone he lists all three.
///
/// ```text
/// alice joins ── v1 ── v2 ── bob joins ── v3
///                 ✗     ✓                  ✓    (bob, current and historical)
///                 ✓     ✓                  ✓    (bob, current only)
/// ```
#[test]
fn has_historical_access_hides_versions_superseded_before_a_grant() {
    // The omitted rule is `allOf(hasCurrentAccess(), hasHistoricalAccess())`.
    let doc = Doc::new(HistoryPolicy::Omitted);
    doc.grant(alice(), "editor");
    doc.write("v1");
    doc.write("v2");
    doc.grant(bob(), "editor");
    doc.write("v3");
    assert_eq!(doc.history(alice()), ["v1", "v2", "v3"]);
    assert_eq!(doc.history(bob()), ["v2", "v3"]);

    let doc = Doc::new(HistoryPolicy::Rule(
        HistoryPolicy::current_and_historical_access(),
    ));
    doc.grant(alice(), "editor");
    doc.write("v1");
    doc.write("v2");
    doc.grant(bob(), "editor");
    doc.write("v3");
    assert_eq!(doc.history(alice()), ["v1", "v2", "v3"]);
    assert_eq!(doc.history(bob()), ["v2", "v3"]);

    let doc = Doc::new(HistoryPolicy::Rule(PolicyExpr::SelfRead));
    doc.grant(alice(), "editor");
    doc.write("v1");
    doc.write("v2");
    doc.grant(bob(), "editor");
    doc.write("v3");
    assert_eq!(doc.history(bob()), ["v1", "v2", "v3"]);
}

/// Losing current access hides every version, whatever was readable at
/// the time: Alice, removed, lists nothing.
#[test]
fn has_historical_access_still_needs_current_access() {
    let doc = Doc::new(HistoryPolicy::Rule(
        HistoryPolicy::current_and_historical_access(),
    ));
    doc.grant(alice(), "editor");
    doc.grant(bob(), "editor");
    doc.write("v1");
    doc.write("v2");
    doc.revoke(alice());
    assert!(doc.history(alice()).is_empty());
    assert_eq!(doc.history(bob()), ["v1", "v2"]);
}

/// Only the ends of a version's span count (SPEC 19.9): Carol was a
/// member for a while in the middle of v1's span, not at either end, so
/// v1 stays hidden from her once she rejoins.
///
/// ```text
/// v1 ── carol joins ── carol leaves ── v2 ── carol joins
/// ✗ (neither end)                       ✓ (current)
/// ```
#[test]
fn a_grant_that_came_and_went_within_a_span_is_not_seen() {
    let doc = Doc::new(HistoryPolicy::Rule(
        HistoryPolicy::current_and_historical_access(),
    ));
    doc.write("v1");
    doc.grant(carol(), "editor");
    doc.revoke(carol());
    doc.write("v2");
    doc.grant(carol(), "editor");
    assert_eq!(doc.history(carol()), ["v2"]);
}

/// `{ now: admin, past: admin }`: admins who were admins at the time.
/// Bob was an admin for v1 and v2, then demoted; Carol was promoted while
/// v2 was current. Now Bob is promoted again: he lists v1 and v2 (admin
/// then) and v3 (current, admin now). Carol, an editor now, lists nothing.
#[test]
fn now_and_past_admins_list_the_versions_they_administered() {
    let admin = member_of_doc(true);
    let doc = Doc::new(HistoryPolicy::Rule(HistoryPolicy::now_past(
        Some(admin.clone()),
        Some(admin),
    )));
    doc.grant(bob(), "admin");
    doc.grant(carol(), "editor");
    doc.write("v1");
    doc.write("v2");
    doc.grant(carol(), "admin");
    doc.grant(bob(), "editor");
    doc.write("v3");
    doc.grant(bob(), "admin");
    doc.grant(carol(), "editor");
    assert_eq!(doc.history(bob()), ["v1", "v2", "v3"]);
    assert!(doc.history(carol()).is_empty());
    doc.grant(carol(), "admin");
    // Carol was an admin at the end of v2's span, and is one now (v3).
    assert_eq!(doc.history(carol()), ["v2", "v3"]);
}

/// `anyOf(hasCurrentAccess(), { now: admin, past: admin })`: members list
/// every version (hasCurrentAccess), and so do admins; a rule that mixes
/// current and past checks under `anyOf` passes either way.
#[test]
fn any_of_mixes_current_and_past_checks() {
    let admin = member_of_doc(true);
    let rule = PolicyExpr::Or(vec![
        PolicyExpr::SelfRead,
        HistoryPolicy::now_past(Some(admin.clone()), Some(admin)),
    ]);
    let doc = Doc::new(HistoryPolicy::Rule(rule));
    doc.grant(alice(), "editor");
    doc.write("v1");
    doc.write("v2");
    doc.grant(bob(), "editor");
    assert_eq!(doc.history(bob()), ["v1", "v2"]);
    let mallory = AuthorSubject::for_test_bytes([0x66; 16]);
    assert!(doc.history(mallory).is_empty());
}

/// A rule with `past` reads the membership table through a cut per
/// version, by the policy's correlated keys: never a scan of every
/// member of every document (#4298).
#[test]
fn past_reads_its_evidence_by_key() {
    let doc = Doc::new(HistoryPolicy::Rule(
        HistoryPolicy::current_and_historical_access(),
    ));
    doc.grant(alice(), "editor");
    doc.write("v1");
    doc.write("v2");
    let query = Query::from("history.docs").filter(eq(col("id"), lit(Value::Uuid(note().0))));
    let prepared = doc.db.prepare_query(&query).unwrap();
    let (_, plan) = block_on(doc.db.explain_query_plan(&prepared, Some(alice()))).unwrap();
    assert!(!plan.contains("SCAN members"), "{plan}");
}

/// A deleted document hides its history unless the read includes deleted
/// rows; with them, `past` judges each version by its span as before.
#[test]
fn past_rules_apply_to_a_deleted_rows_history_when_deleted_rows_are_read() {
    let doc = Doc::new(HistoryPolicy::Rule(
        HistoryPolicy::current_and_historical_access(),
    ));
    doc.grant(alice(), "editor");
    doc.write("v1");
    doc.write("v2");
    doc.grant(bob(), "editor");
    block_on(doc.db.delete("docs", note(), Default::default())).unwrap();
    let deleted = ReadOpts {
        read_view: jazz::protocol::ReadViewSpec {
            include_deleted: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let query = Query::from("history.docs")
        .filter(eq(col("id"), lit(Value::Uuid(note().0))))
        .order_by("$acceptedAt", OrderDirection::Asc);
    let prepared = doc.db.prepare_query(&query).unwrap();
    let read = |who: AuthorSubject, opts: ReadOpts| {
        titles(&block_on(doc.db.all_for_identity(&prepared, opts, who)).unwrap())
    };
    assert!(read(alice(), ReadOpts::default()).is_empty());
    assert_eq!(read(alice(), deleted.clone()), ["v1", "v2"]);
    // Bob joined while v2 was current, before the delete superseded it.
    assert_eq!(read(bob(), deleted), ["v2"]);
}

// ---- subscriptions follow the rule ----

/// Every delta a subscription has ready: titles added and how many rows
/// were removed.
fn drain(subscription: &mut jazz::db::SubscriptionStream) -> (Vec<String>, usize) {
    let mut added = Vec::new();
    let mut removed = 0;
    while let Some(event) = subscription.try_next_event() {
        if let jazz::db::SubscriptionEvent::Delta {
            added: rows,
            removed: gone,
            ..
        } = event
        {
            let rows: Vec<CurrentRow> = rows.iter().map(|row| (**row).clone()).collect();
            added.extend(titles(&rows));
            removed += gone.len();
        }
    }
    (added, removed)
}

/// `readHistory: true`: Alice subscribes to the history of a note she
/// gave Bob. She sees his first version only after he replaces it.
#[test]
fn a_history_subscription_under_all_follows_rows_the_reader_cannot_read() {
    let db = open(notes_schema(HistoryPolicy::All));
    write_versions(&db, &[(alice(), None, "mine"), (bob(), None, "his")]);
    let prepared = db.prepare_query(&history_of(note())).unwrap();
    let mut subscription =
        block_on(db.subscribe_for_identity(&prepared, ReadOpts::default(), alice())).unwrap();
    assert_eq!(drain(&mut subscription), (vec!["mine".into()], 0));
    block_on(db.update(
        "notes",
        note(),
        cells(bob(), None, "his, again"),
        Default::default(),
    ))
    .unwrap();
    assert_eq!(drain(&mut subscription), (vec!["his".into()], 0));
}

/// Losing what a rule checks of current state retracts every version from
/// a history subscription, under a `now` rule and under the default
/// shape alike: Bob's membership ends, and the document's history leaves
/// his result.
///
/// ```text
/// bob ──subscribe──► v1, v2
/// revoke(bob) ─────► −v1, −v2
/// ```
#[test]
fn revoking_current_access_retracts_history_under_every_rule() {
    for rule in [
        PolicyExpr::SelfRead,
        member_of_doc(false),
        HistoryPolicy::current_and_historical_access(),
    ] {
        let doc = Doc::new(HistoryPolicy::Rule(rule.clone()));
        doc.grant(bob(), "editor");
        doc.write("v1");
        doc.write("v2");
        let query = Query::from("history.docs")
            .filter(eq(col("id"), lit(Value::Uuid(note().0))))
            .order_by("$acceptedAt", OrderDirection::Asc);
        let prepared = doc.db.prepare_query(&query).unwrap();
        let mut subscription = block_on(doc.db.subscribe_for_identity(
            &prepared,
            ReadOpts::default(),
            bob(),
        ))
        .unwrap();
        assert_eq!(
            drain(&mut subscription),
            (vec!["v1".into(), "v2".into()], 0),
            "{rule:?}"
        );
        doc.revoke(bob());
        assert_eq!(drain(&mut subscription), (vec![], 2), "{rule:?}");
    }
}

/// A grant that makes a superseded version readable at the time is
/// history: Carol, made an admin, now lists the versions she administered
/// under `{ now: admin, past: admin }`, as they enter her subscription.
#[test]
fn a_history_subscription_follows_now_and_past_checks() {
    let admin = member_of_doc(true);
    let doc = Doc::new(HistoryPolicy::Rule(HistoryPolicy::now_past(
        Some(admin.clone()),
        Some(admin),
    )));
    doc.grant(carol(), "admin");
    doc.write("v1");
    doc.grant(carol(), "editor");
    doc.write("v2");
    let query = Query::from("history.docs")
        .filter(eq(col("id"), lit(Value::Uuid(note().0))))
        .order_by("$acceptedAt", OrderDirection::Asc);
    let prepared = doc.db.prepare_query(&query).unwrap();
    let mut subscription = block_on(doc.db.subscribe_for_identity(
        &prepared,
        ReadOpts::default(),
        carol(),
    ))
    .unwrap();
    assert_eq!(drain(&mut subscription), (vec![], 0));
    doc.grant(carol(), "admin");
    // v1: admin at its own position. v2: current, and she is admin now.
    assert_eq!(
        drain(&mut subscription),
        (vec!["v1".into(), "v2".into()], 0)
    );
}

// ---- clients: the authority decides what a replica receives ----

const SERVER_NODE: [u8; 16] = [0x01; 16];

/// A server, and a client for `who` connected to it.
fn synced(schema: JazzSchema, who: AuthorSubject) -> (Db, Db) {
    let server = block_on(Db::open(DbConfig::new(
        schema.clone(),
        DbIdentity {
            node: NodeUuid::from_bytes(SERVER_NODE),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap();
    let client = block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([0x02; 16]),
            author: who,
        },
    )))
    .unwrap();
    let (client_side, server_side) = jazz::db::duplex();
    std::mem::forget(block_on(client.connect_upstream(client_side)));
    server.accept_subscriber(server_side, who).unwrap();
    block_on(client.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
    (server, client)
}

fn pump(server: &Db, client: &Db) {
    for _ in 0..4 {
        block_on(client.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    block_on(client.tick()).unwrap();
}

/// A client's remote read of `query`, ticking both while it waits.
fn remote_read(server: &Db, client: &Db, query: &Query) -> Vec<String> {
    use std::future::Future;
    let bytes = postcard::to_allocvec(query).unwrap();
    let opts = ReadOpts {
        tier: jazz::db::ReadTier::Remote,
        ..Default::default()
    };
    let read = client.all_serialized_query(&bytes, opts, None, None, None);
    let mut read = std::pin::pin!(read);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..50 {
        if let std::task::Poll::Ready(result) = read.as_mut().poll(&mut context) {
            return match result.unwrap() {
                jazz::db::SerializedReadResult::Rows(rows) => titles(&rows),
                other => panic!("{other:?}"),
            };
        }
        block_on(server.tick()).unwrap();
        block_on(client.tick()).unwrap();
    }
    panic!("the read did not complete");
}

/// Alice's client reads the history of a note she gave Bob: under
/// `readHistory: true` the server sends only the replaced version, under `false`
/// none, under the omitted rule none (she can't read the note now).
#[test]
fn a_remote_history_read_gets_what_the_rule_allows() {
    for (rule, expected) in [
        (HistoryPolicy::All, vec!["mine"]),
        (HistoryPolicy::None, vec![]),
        (HistoryPolicy::Omitted, vec![]),
    ] {
        let (server, client) = synced(notes_schema(rule.clone()), alice());
        write_versions(&server, &[(alice(), None, "mine"), (bob(), None, "his")]);
        pump(&server, &client);
        assert_eq!(
            remote_read(&server, &client, &history_of(note())),
            expected,
            "{rule:?}"
        );
    }
}

/// Bob joined a document while v2 was current. Under the default shape
/// his client's history subscription receives v2 and v3, never v1; Alice's
/// receives all three.
#[test]
fn a_local_first_history_subscription_receives_only_versions_past_allows() {
    let schema = docs_schema(HistoryPolicy::Rule(
        HistoryPolicy::current_and_historical_access(),
    ));
    for (who, expected) in [(alice(), vec!["v1", "v2", "v3"]), (bob(), vec!["v2", "v3"])] {
        let (server, client) = synced(schema.clone(), who);
        let doc = Doc { db: server };
        doc.grant(alice(), "editor");
        doc.write("v1");
        doc.write("v2");
        doc.grant(bob(), "editor");
        doc.write("v3");
        let query = Query::from("history.docs")
            .filter(eq(col("id"), lit(Value::Uuid(note().0))))
            .order_by("$acceptedAt", OrderDirection::Asc);
        let prepared = client.prepare_query(&query).unwrap();
        let mut subscription = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
        pump(&doc.db, &client);
        let (added, _) = drain(&mut subscription);
        assert_eq!(added, expected);
    }
}

// ---- deployment checks ----

/// `docs` with `history` as its history rule and `read` as its read
/// policy, checked as a deployment checks it.
fn deploy(read: PolicyExpr, history: HistoryPolicy) -> Result<(), String> {
    let mut schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("docs")
                .column("title", ColumnType::Text)
                .policies(
                    TablePolicies::new()
                        .with_select(read)
                        .with_insert(PolicyExpr::True)
                        .with_history(history),
                ),
        )
        .table(
            TableSchemaBuilder::new("members")
                .fk_column("doc", "docs")
                .column("account", ColumnType::Text)
                .column("role", ColumnType::Text)
                .policies(TablePolicies::new().with_select(PolicyExpr::True)),
        )
        .build();
    let _ = &mut schema;
    jazz::schema::JazzSchema::new(&schema).map_err(|error| error.to_string())?;
    jazz::tools::public_schema_convert::check_deployable_policies(&schema)
        .map_err(|error| error.to_string())
}

fn past(expr: PolicyExpr) -> PolicyExpr {
    PolicyExpr::AtVersion(Box::new(expr))
}

/// A history rule must check current state on every way it can pass
/// (SPEC 7.6): the four refused shapes of the spec, and the four allowed.
#[test]
fn a_history_rule_without_a_current_check_is_refused() {
    let admin = member_of_doc(true);
    let has_historical = || past(PolicyExpr::SelfRead);
    for refused in [
        past(admin.clone()),
        has_historical(),
        PolicyExpr::Or(vec![PolicyExpr::SelfRead, has_historical()]),
        PolicyExpr::And(vec![PolicyExpr::True, past(admin.clone())]),
    ] {
        let error = deploy(member_of_doc(false), HistoryPolicy::Rule(refused.clone()))
            .expect_err("refused");
        assert!(
            error.contains("must check current access"),
            "{refused:?}: {error}"
        );
        assert!(error.contains("$.docs.policies.history"), "{error}");
    }
    for allowed in [
        admin.clone(),
        HistoryPolicy::now_past(Some(admin.clone()), Some(admin.clone())),
        HistoryPolicy::current_and_historical_access(),
        PolicyExpr::Or(vec![
            PolicyExpr::SelfRead,
            HistoryPolicy::now_past(Some(admin.clone()), Some(admin.clone())),
        ]),
    ] {
        deploy(member_of_doc(false), HistoryPolicy::Rule(allowed.clone()))
            .unwrap_or_else(|error| panic!("{allowed:?}: {error}"));
    }
    for plain in [
        HistoryPolicy::None,
        HistoryPolicy::All,
        HistoryPolicy::Omitted,
    ] {
        deploy(member_of_doc(false), plain).unwrap();
    }
}

/// History is never a condition of a permission, and the history helpers
/// belong to history rules only (SPEC 7.6, "No chaining").
#[test]
fn history_cannot_be_a_condition_of_a_permission() {
    let reads_history = PolicyExpr::Exists {
        table: "history.docs".to_owned(),
        condition: Box::new(PolicyExpr::True),
    };
    for (read, history, refusal) in [
        // A policy that reads a history table.
        (
            reads_history.clone(),
            HistoryPolicy::Omitted,
            "history.docs",
        ),
        (
            member_of_doc(false),
            HistoryPolicy::Rule(PolicyExpr::And(vec![PolicyExpr::SelfRead, reads_history])),
            "history.docs",
        ),
        // The helpers outside a history rule.
        (
            PolicyExpr::SelfRead,
            HistoryPolicy::Omitted,
            "only allowed in a table's readHistory",
        ),
        (
            past(PolicyExpr::True),
            HistoryPolicy::Omitted,
            "only allowed in a table's readHistory",
        ),
        // `past` inside `past`, and hasCurrentAccess() inside `past`.
        (
            member_of_doc(false),
            HistoryPolicy::Rule(PolicyExpr::And(vec![
                PolicyExpr::SelfRead,
                past(past(PolicyExpr::SelfRead)),
            ])),
            "cannot hold another `past`",
        ),
        (
            member_of_doc(false),
            HistoryPolicy::Rule(PolicyExpr::And(vec![
                PolicyExpr::SelfRead,
                past(PolicyExpr::And(vec![
                    PolicyExpr::SelfRead,
                    member_of_doc(true),
                ])),
            ])),
            "cannot hold hasCurrentAccess()",
        ),
        // `not` around a helper.
        (
            member_of_doc(false),
            HistoryPolicy::Rule(PolicyExpr::And(vec![
                member_of_doc(false),
                PolicyExpr::Not(Box::new(past(PolicyExpr::SelfRead))),
            ])),
            "`not` cannot wrap",
        ),
    ] {
        let error = deploy(read.clone(), history.clone()).expect_err("refused");
        assert!(error.contains(refusal), "{read:?} / {history:?}: {error}");
    }
}

/// A history rule's conditions are checked like a read policy's: a column
/// the table doesn't have is refused where the schema compiles.
#[test]
fn a_history_rules_conditions_name_real_columns() {
    let error = deploy(
        member_of_doc(false),
        HistoryPolicy::Rule(PolicyExpr::eq_literal(
            "nope",
            jazz::tools::Value::Text("x".into()),
        )),
    )
    .expect_err("refused");
    assert!(error.contains("policies.history"), "{error}");
}

// ---- past on branches ----

/// A branched note, readable while `visibility = 'shared'`, with
/// `history` as its history rule.
fn branched_schema(history: HistoryPolicy) -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("branch_id", ColumnType::Uuid)
                    .column("visibility", ColumnType::Text)
                    .column("title", ColumnType::Text)
                    .branch_by("branch_id")
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::eq_literal(
                                "visibility",
                                jazz::tools::Value::Text("shared".into()),
                            ))
                            .with_insert(PolicyExpr::True)
                            .with_update(Some(PolicyExpr::True), PolicyExpr::True)
                            .with_history(history),
                    ),
            )
            .build(),
    )
}

fn branch(n: u8) -> jazz::protocol::BranchSelector {
    jazz::protocol::BranchSelector::new([(
        "branch_id",
        Value::Uuid(uuid::Uuid::from_bytes([n; 16])),
    )])
}

/// `main` (branch 1) is shared throughout. A draft (branch 2) of the same
/// row is written privately twice, then published. Reading the draft's
/// history, `past` judges each version by the draft's own state at its
/// span, not by `main`'s: under `allOf(hasCurrentAccess(),
/// hasHistoricalAccess())` Bob sees only the published version, under
/// `hasCurrentAccess()` all three.
///
/// ```text
/// main:  "main" (shared) ─────────────────────────────────────────
/// draft: "draft 1" (private) ── "draft 2" (private) ── "draft 3" (shared)
///          ✗                      ✗                      ✓   (current and historical)
///          ✓                      ✓                      ✓   (current only)
/// ```
#[test]
fn past_on_a_branch_reads_that_branchs_own_history() {
    let fields = |visibility: &str, title: &str| {
        BTreeMap::from([
            (
                "visibility".to_owned(),
                Value::String(visibility.to_owned()),
            ),
            ("title".to_owned(), Value::String(title.to_owned())),
        ])
    };
    let write = |db: &Db| {
        for (n, visibility, title) in [(1, "shared", "main"), (2, "private", "draft 1")] {
            block_on(db.insert(
                "notes",
                fields(visibility, title),
                jazz::db::InsertOptions {
                    row_id: Some(note()),
                    target: jazz::db::ExactWriteTarget::Branch(branch(n)),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
        for (visibility, title) in [("private", "draft 2"), ("shared", "draft 3")] {
            block_on(db.update(
                "notes",
                note(),
                fields(visibility, title),
                jazz::db::UpdateOptions {
                    target: jazz::db::WriteTarget::BranchView {
                        head: branch(2),
                        base: None,
                    },
                    ..Default::default()
                },
            ))
            .unwrap();
        }
    };
    let history = |db: &Db, n: u8| {
        let prepared = db.prepare_query(&history_of(note())).unwrap();
        titles(
            &block_on(db.all_for_identity(
                &prepared,
                ReadOpts::default().branch_view(branch(n), None),
                bob(),
            ))
            .unwrap(),
        )
    };

    let strict = open(branched_schema(HistoryPolicy::Rule(
        HistoryPolicy::current_and_historical_access(),
    )));
    write(&strict);
    assert_eq!(history(&strict, 1), ["main"]);
    assert_eq!(history(&strict, 2), ["draft 3"]);

    let retroactive = open(branched_schema(HistoryPolicy::Rule(PolicyExpr::SelfRead)));
    write(&retroactive);
    assert_eq!(history(&retroactive, 1), ["main"]);
    assert_eq!(history(&retroactive, 2), ["draft 1", "draft 2", "draft 3"]);
}

/// A `past` condition on the branch row's own columns judges each version
/// by its own state: whoever reads a shared draft sees the versions
/// written while it was shared, not the private one between them.
///
/// ```text
/// draft: "a" (shared) ── "b" (private) ── "c" (shared)
///          ✓               ✗                ✓
/// ```
#[test]
fn past_conditions_on_a_branch_judge_each_version_by_its_own_state() {
    let db = open(branched_schema(HistoryPolicy::Rule(
        HistoryPolicy::now_past(
            Some(PolicyExpr::SelfRead),
            Some(PolicyExpr::eq_literal(
                "visibility",
                jazz::tools::Value::Text("shared".into()),
            )),
        ),
    )));
    let fields = |visibility: &str, title: &str| {
        BTreeMap::from([
            (
                "visibility".to_owned(),
                Value::String(visibility.to_owned()),
            ),
            ("title".to_owned(), Value::String(title.to_owned())),
        ])
    };
    block_on(db.insert(
        "notes",
        fields("shared", "a"),
        jazz::db::InsertOptions {
            row_id: Some(note()),
            target: jazz::db::ExactWriteTarget::Branch(branch(2)),
            ..Default::default()
        },
    ))
    .unwrap();
    for (visibility, title) in [("private", "b"), ("shared", "c")] {
        block_on(db.update(
            "notes",
            note(),
            fields(visibility, title),
            jazz::db::UpdateOptions {
                target: jazz::db::WriteTarget::BranchView {
                    head: branch(2),
                    base: None,
                },
                ..Default::default()
            },
        ))
        .unwrap();
    }
    let prepared = db.prepare_query(&history_of(note())).unwrap();
    let seen = titles(
        &block_on(db.all_for_identity(
            &prepared,
            ReadOpts::default().branch_view(branch(2), None),
            bob(),
        ))
        .unwrap(),
    );
    assert_eq!(seen, ["a", "c"]);
}

/// Branched notes, and branched members readable by all: a note is
/// readable while shared, and `history` is its history rule.
fn branched_members_schema(history: HistoryPolicy) -> JazzSchema {
    let writable = || {
        TablePolicies::new()
            .with_insert(PolicyExpr::True)
            .with_update(Some(PolicyExpr::True), PolicyExpr::True)
    };
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("branch_id", ColumnType::Uuid)
                    .column("visibility", ColumnType::Text)
                    .column("title", ColumnType::Text)
                    .branch_by("branch_id")
                    .policies(
                        writable()
                            .with_select(PolicyExpr::eq_literal(
                                "visibility",
                                jazz::tools::Value::Text("shared".into()),
                            ))
                            .with_history(history),
                    ),
            )
            .table(
                TableSchemaBuilder::new("members")
                    .column("branch_id", ColumnType::Uuid)
                    .column("account", ColumnType::Text)
                    .branch_by("branch_id")
                    .policies(writable().with_select(PolicyExpr::True)),
            )
            .build(),
    )
}

/// A draft (branch 2) read over `main` (branch 1), live or frozen at a
/// snapshot, is refused for history. Inside `past` every row is read as of
/// the version's position, which would override a frozen base's snapshot
/// (`Ctx::at_version`): when history over a base is supported, `past` has
/// to read the base as of the earlier of the two. Bob joins `main` after
/// the snapshot, so through the frozen view he should list nothing, and
/// over `main` as it stands, `v2` (its span ended after he joined) and
/// `v3`.
///
/// ```text
/// main:  snapshot ─────────────── bob joins ──────────
/// draft:   "v1" ── "v2" ──────────────────── "v3"
/// ```
#[test]
fn past_through_a_branch_base_is_refused_until_it_reads_the_base_as_of_the_snapshot() {
    let db = open(branched_members_schema(HistoryPolicy::Rule(
        HistoryPolicy::now_past(
            Some(PolicyExpr::SelfRead),
            Some(PolicyExpr::Exists {
                table: "members".to_owned(),
                condition: Box::new(is_me("account")),
            }),
        ),
    )));
    let note_cells = |title: &str| {
        BTreeMap::from([
            ("visibility".to_owned(), Value::String("shared".to_owned())),
            ("title".to_owned(), Value::String(title.to_owned())),
        ])
    };
    let insert = |table: &str, cells: BTreeMap<String, Value>, row: RowUuid, n: u8| {
        block_on(db.insert(
            table,
            cells,
            jazz::db::InsertOptions {
                row_id: Some(row),
                target: jazz::db::ExactWriteTarget::Branch(branch(n)),
                ..Default::default()
            },
        ))
        .unwrap();
    };
    let update_draft = |title: &str| {
        block_on(db.update(
            "notes",
            note(),
            note_cells(title),
            jazz::db::UpdateOptions {
                target: jazz::db::WriteTarget::BranchView {
                    head: branch(2),
                    base: None,
                },
                ..Default::default()
            },
        ))
        .unwrap();
    };
    let carol_member = RowUuid::from_bytes([0xc0; 16]);
    insert(
        "members",
        BTreeMap::from([("account".to_owned(), Value::String(subject(carol())))]),
        carol_member,
        1,
    );
    let snapshot = block_on(db.capture_snapshot()).unwrap();
    insert("notes", note_cells("v1"), note(), 2);
    update_draft("v2");
    insert(
        "members",
        BTreeMap::from([("account".to_owned(), Value::String(subject(bob())))]),
        RowUuid::from_bytes([0xb1; 16]),
        1,
    );
    update_draft("v3");

    let prepared = db.prepare_query(&history_of(note())).unwrap();
    let history = |base: jazz::protocol::BranchViewBase| {
        block_on(db.all_for_identity(
            &prepared,
            ReadOpts::default().branch_view(branch(2), Some(base)),
            bob(),
        ))
        .map(|rows| titles(&rows))
        .map_err(|error| error.to_string())
    };
    for base in [
        jazz::protocol::BranchViewBase::Current(branch(1)),
        jazz::protocol::BranchViewBase::Snapshot {
            branch: branch(1),
            snapshot,
        },
    ] {
        let error = history(base).expect_err("history over a branch base is refused");
        assert!(error.contains("history with a branch base"), "{error}");
    }
}

// ---- reads of the past (snapshots, pinned positions, frozen bases) ----

/// Reads `notes` as `who` as of `snapshot`.
fn notes_as_of(db: &Db, snapshot: &jazz::protocol::SnapshotRef, who: AuthorSubject) -> Vec<String> {
    let query = Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(note().0))));
    let prepared = db.prepare_query(&query).unwrap();
    let mut opts = ReadOpts::default();
    opts.read_view.source = jazz::protocol::ReadViewSourceSpec::Snapshot {
        snapshot: snapshot.clone(),
    };
    titles(&block_on(db.all_for_identity(&prepared, opts, who)).unwrap())
}

/// A read as of a snapshot reaches the version current then. Once a later
/// write supersedes it, that version is history: a table's history rule
/// gates it as `history.notes` does, on top of the read policy at the
/// snapshot. Alice owned "draft"; "final" adds Bob as reviewer. Under each
/// rule, Alice's read as of the snapshot shows "draft" exactly when her
/// history lists it.
#[test]
fn a_snapshot_read_of_a_superseded_version_follows_the_history_rule() {
    for (rule, shown) in [
        (HistoryPolicy::Omitted, true),
        (HistoryPolicy::None, false),
        (HistoryPolicy::All, true),
        (HistoryPolicy::Rule(PolicyExpr::SelfRead), true),
        (
            HistoryPolicy::Rule(HistoryPolicy::current_and_historical_access()),
            true,
        ),
        // Only current reviewers read history: Alice is not one.
        (HistoryPolicy::Rule(is_me("reviewer")), false),
    ] {
        let db = open(notes_schema(rule.clone()));
        write_versions(&db, &[(alice(), None, "draft")]);
        let snapshot = block_on(db.capture_snapshot()).unwrap();
        block_on(db.update(
            "notes",
            note(),
            cells(alice(), Some(bob()), "final"),
            Default::default(),
        ))
        .unwrap();
        let listed = history(&db, alice()).unwrap().contains(&"draft".to_owned());
        let expected: &[&str] = if shown { &["draft"] } else { &[] };
        assert_eq!(notes_as_of(&db, &snapshot, alice()), expected, "{rule:?}");
        assert_eq!(listed, shown, "rows and history agree under {rule:?}");
    }
}

/// The version current at the snapshot that no later write superseded is
/// not history: a snapshot read shows it under every rule.
#[test]
fn a_snapshot_read_of_the_current_version_needs_only_the_read_policy() {
    for rule in [HistoryPolicy::None, HistoryPolicy::Rule(is_me("reviewer"))] {
        let db = open(notes_schema(rule.clone()));
        write_versions(&db, &[(alice(), None, "draft"), (alice(), None, "final")]);
        let snapshot = block_on(db.capture_snapshot()).unwrap();
        assert_eq!(notes_as_of(&db, &snapshot, alice()), ["final"], "{rule:?}");
    }
}

/// Under the default, a reader who has since lost access to a row does not
/// read its old version as of a snapshot: Bob reviewed "draft", and "final"
/// drops him. His `history.notes` lists nothing, and his read as of the
/// snapshot shows nothing either, though the read policy held for him there.
#[test]
fn under_the_default_a_snapshot_read_needs_current_access_too() {
    let db = open(notes_schema(HistoryPolicy::Omitted));
    write_versions(&db, &[(alice(), Some(bob()), "draft")]);
    let snapshot = block_on(db.capture_snapshot()).unwrap();
    block_on(db.update(
        "notes",
        note(),
        cells(alice(), None, "final"),
        Default::default(),
    ))
    .unwrap();
    assert!(history(&db, bob()).unwrap().is_empty());
    assert!(notes_as_of(&db, &snapshot, bob()).is_empty());
    assert_eq!(notes_as_of(&db, &snapshot, alice()), ["draft"]);
}

/// A draft (branch 2) over `main` (branch 1) frozen at a snapshot reads
/// `main`'s row as it was then. Once `main` writes again, that base version
/// is history: it is shown through the frozen view only when the history
/// rule passes for it. The note is shared on `main`, then made private
/// there: Bob, who reads shared notes, can't read it now, so the frozen
/// view shows him nothing under the default, and the snapshot's version
/// under `readHistory: true`.
#[test]
fn a_frozen_branch_base_follows_the_history_rule() {
    for (rule, expected) in [
        (HistoryPolicy::Omitted, &[][..]),
        (HistoryPolicy::Rule(PolicyExpr::SelfRead), &[][..]),
        (HistoryPolicy::All, &["main"][..]),
    ] {
        let db = open(branched_schema(rule.clone()));
        let fields = |visibility: &str| {
            BTreeMap::from([
                (
                    "visibility".to_owned(),
                    Value::String(visibility.to_owned()),
                ),
                ("title".to_owned(), Value::String("main".to_owned())),
            ])
        };
        block_on(db.insert(
            "notes",
            fields("shared"),
            jazz::db::InsertOptions {
                row_id: Some(note()),
                target: jazz::db::ExactWriteTarget::Branch(branch(1)),
                ..Default::default()
            },
        ))
        .unwrap();
        let snapshot = block_on(db.capture_snapshot()).unwrap();
        let read = |db: &Db| {
            let prepared = db
                .prepare_query(
                    &Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(note().0)))),
                )
                .unwrap();
            titles(
                &block_on(db.all_for_identity(
                    &prepared,
                    ReadOpts::default().branch_view(
                        branch(2),
                        Some(jazz::protocol::BranchViewBase::Snapshot {
                            branch: branch(1),
                            snapshot: snapshot.clone(),
                        }),
                    ),
                    bob(),
                ))
                .unwrap(),
            )
        };
        // Current on `main` still: only the read policy applies.
        assert_eq!(read(&db), ["main"], "{rule:?}");
        block_on(db.update(
            "notes",
            note(),
            fields("private"),
            jazz::db::UpdateOptions {
                target: jazz::db::WriteTarget::BranchView {
                    head: branch(1),
                    base: None,
                },
                ..Default::default()
            },
        ))
        .unwrap();
        assert_eq!(read(&db), expected, "{rule:?}");
    }
}

/// A policy's evidence is not history: `notes` is readable to whoever holds
/// a `grants` row, and no one can read `grants`. Bob holds a grant on
/// `main` when the draft freezes; then `main` edits it (Bob keeps it). The
/// grant's frozen version is superseded, but the policy reads it as
/// evidence, so the frozen view still shows Bob the note, as the live one
/// does.
#[test]
fn a_policy_reads_a_frozen_bases_evidence_ungated() {
    use common::{exists, outer_eq, session_eq};
    let writable = || {
        TablePolicies::new()
            .with_insert(PolicyExpr::True)
            .with_update(Some(PolicyExpr::True), PolicyExpr::True)
    };
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("branch_id", ColumnType::Uuid)
                    .column("title", ColumnType::Text)
                    .branch_by("branch_id")
                    .policies(writable().with_select(exists(
                        "grants",
                        vec![
                            outer_eq("note", "id"),
                            session_eq("account", &["identity", "subject"]),
                        ],
                    ))),
            )
            .table(
                TableSchemaBuilder::new("grants")
                    .column("branch_id", ColumnType::Uuid)
                    .fk_column("note", "notes")
                    .column("account", ColumnType::Text)
                    .column("level", ColumnType::Text)
                    .branch_by("branch_id")
                    .policies(writable()),
            )
            .build(),
    );
    let db = open(schema);
    let on_main = |table: &str, id: RowUuid, cells: BTreeMap<String, Value>| {
        block_on(db.insert(
            table,
            cells,
            jazz::db::InsertOptions {
                row_id: Some(id),
                target: jazz::db::ExactWriteTarget::Branch(branch(1)),
                ..Default::default()
            },
        ))
        .unwrap();
    };
    let grant = RowUuid::from_bytes([9; 16]);
    let grant_cells = |level: &str| {
        BTreeMap::from([
            ("note".to_owned(), Value::Uuid(note().0)),
            ("account".to_owned(), Value::String(subject(bob()))),
            ("level".to_owned(), Value::String(level.into())),
        ])
    };
    on_main(
        "notes",
        note(),
        BTreeMap::from([("title".to_owned(), Value::String("shared".into()))]),
    );
    on_main("grants", grant, grant_cells("read"));
    let snapshot = block_on(db.capture_snapshot()).unwrap();
    let read = |base: Option<jazz::protocol::BranchViewBase>| {
        let prepared = db.prepare_query(&Query::from("notes")).unwrap();
        block_on(db.all_for_identity(
            &prepared,
            ReadOpts::default().branch_view(branch(2), base),
            bob(),
        ))
        .map(|rows| titles(&rows))
        .map_err(|e| e.to_string())
    };
    let frozen = || {
        Some(jazz::protocol::BranchViewBase::Snapshot {
            branch: branch(1),
            snapshot: snapshot.clone(),
        })
    };
    let live = || Some(jazz::protocol::BranchViewBase::Current(branch(1)));
    assert_eq!(read(frozen()), Ok(vec!["shared".to_owned()]));
    assert_eq!(read(live()), Ok(vec!["shared".to_owned()]));
    block_on(db.update(
        "grants",
        grant,
        grant_cells("read+comment"),
        jazz::db::UpdateOptions {
            target: jazz::db::WriteTarget::BranchView {
                head: branch(1),
                base: None,
            },
            ..Default::default()
        },
    ))
    .unwrap();
    assert_eq!(read(frozen()), Ok(vec!["shared".to_owned()]));
    assert_eq!(read(live()), Ok(vec!["shared".to_owned()]));
}

/// Bob reviewed Alice's note, then lost the reviewer role. A rule that
/// lets anyone read the past of Alice's notes, at versions they reviewed,
/// lists him the reviewed version only. His client must not also receive
/// the current version, which neither his read policy nor the rule shows
/// him, nor take the reviewed version for the note's current state.
#[test]
fn a_remote_history_read_does_not_ship_a_current_version_the_reader_cannot_see() {
    let alices = PolicyExpr::eq_literal("owner", jazz::tools::Value::Text(subject(alice())));
    let rule = HistoryPolicy::now_past(Some(alices), Some(is_me("reviewer")));
    let (server, client) = synced(notes_schema(HistoryPolicy::Rule(rule)), bob());
    write_versions(
        &server,
        &[
            (alice(), Some(bob()), "reviewed"),
            (alice(), None, "private"),
        ],
    );
    assert_eq!(history(&server, bob()).unwrap(), ["reviewed"]);
    assert!(current(&server, bob()).is_empty());

    let local = |query: &Query| {
        let prepared = client.prepare_query(query).unwrap();
        let opts = ReadOpts {
            tier: jazz::db::ReadTier::LocalOnly,
            ..Default::default()
        };
        titles(&block_on(client.all(&prepared, opts)).unwrap())
    };
    let notes = Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(note().0))));
    pump(&server, &client);
    assert!(local(&notes).is_empty(), "before the history read");
    assert_eq!(
        remote_read(&server, &client, &history_of(note())),
        ["reviewed"]
    );
    // Told a newer version exists that he may not read, his client keeps
    // the listed one as history, not as the note's current state.
    assert_eq!(
        local(&notes),
        Vec::<String>::new(),
        "the current note reached Bob's client"
    );
    assert_eq!(local(&history_of(note())), ["reviewed"]);

    // Made reviewer again, he reads the note's new version as its current.
    write_versions_after(&server, (alice(), Some(bob()), "back"));
    assert_eq!(remote_read(&server, &client, &notes), ["back"]);
    assert_eq!(local(&notes), ["back"]);
}

/// One more version of the note, after `write_versions`.
fn write_versions_after(
    db: &Db,
    (owner, reviewer, title): (AuthorSubject, Option<AuthorSubject>, &str),
) {
    block_on(db.update(
        "notes",
        note(),
        cells(owner, reviewer, title),
        Default::default(),
    ))
    .unwrap();
}

/// The same, through a live history subscription: Bob's client lists the
/// reviewed version and holds no readable current note.
#[test]
fn a_history_subscription_does_not_ship_a_current_version_the_reader_cannot_see() {
    let alices = PolicyExpr::eq_literal("owner", jazz::tools::Value::Text(subject(alice())));
    let rule = HistoryPolicy::now_past(Some(alices), Some(is_me("reviewer")));
    let (server, client) = synced(notes_schema(HistoryPolicy::Rule(rule)), bob());
    write_versions(
        &server,
        &[
            (alice(), Some(bob()), "reviewed"),
            (alice(), None, "private"),
        ],
    );
    let prepared = client.prepare_query(&history_of(note())).unwrap();
    let mut subscription = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(drain(&mut subscription).0, ["reviewed"]);
    let notes = Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(note().0))));
    let prepared = client.prepare_query(&notes).unwrap();
    let opts = ReadOpts {
        tier: jazz::db::ReadTier::LocalOnly,
        ..Default::default()
    };
    assert!(titles(&block_on(client.all(&prepared, opts)).unwrap()).is_empty());
}

/// The same through a worker: Bob's tab asks his worker, which asks the
/// server. The worker passes on that the current version is not his, so
/// the tab, like the worker, holds no readable current note.
#[test]
fn a_tab_through_its_worker_holds_no_current_version_the_reader_cannot_see() {
    let alices = PolicyExpr::eq_literal("owner", jazz::tools::Value::Text(subject(alice())));
    let rule = HistoryPolicy::now_past(Some(alices), Some(is_me("reviewer")));
    let schema = notes_schema(HistoryPolicy::Rule(rule));
    let (server, worker) = synced(schema.clone(), bob());
    write_versions(
        &server,
        &[
            (alice(), Some(bob()), "reviewed"),
            (alice(), None, "private"),
        ],
    );
    let tab = block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([0x03; 16]),
            author: bob(),
        },
    )))
    .unwrap();
    block_on(tab.set_non_durable_client());
    block_on(tab.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
    let (tab_side, worker_side) = jazz::db::duplex();
    std::mem::forget(block_on(tab.connect_upstream(tab_side)));
    worker.accept_subscriber(worker_side, bob()).unwrap();

    use std::future::Future;
    let bytes = postcard::to_allocvec(&history_of(note())).unwrap();
    let opts = ReadOpts {
        tier: jazz::db::ReadTier::Remote,
        ..Default::default()
    };
    let read = tab.all_serialized_query(&bytes, opts, None, None, None);
    let mut read = std::pin::pin!(read);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let listed = (0..50)
        .find_map(|_| {
            if let std::task::Poll::Ready(result) = read.as_mut().poll(&mut context) {
                return Some(match result.unwrap() {
                    jazz::db::SerializedReadResult::Rows(rows) => titles(&rows),
                    other => panic!("{other:?}"),
                });
            }
            block_on(server.tick()).unwrap();
            block_on(worker.tick()).unwrap();
            block_on(tab.tick()).unwrap();
            None
        })
        .expect("the read did not complete");
    assert_eq!(listed, ["reviewed"]);
    let notes = Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(note().0))));
    for db in [&worker, &tab] {
        let prepared = db.prepare_query(&notes).unwrap();
        let opts = ReadOpts {
            tier: jazz::db::ReadTier::LocalOnly,
            ..Default::default()
        };
        assert!(titles(&block_on(db.all(&prepared, opts)).unwrap()).is_empty());
    }
}

/// Alice removes Bob as reviewer in a private edit. His open subscription
/// keeps the version he reviewed, just as a fresh history read does.
#[test]
fn a_private_edit_keeps_the_reviewed_version_in_bobs_history() {
    let alices = PolicyExpr::eq_literal("owner", jazz::tools::Value::Text(subject(alice())));
    let rule = HistoryPolicy::now_past(Some(alices), Some(is_me("reviewer")));
    let (server, client) = synced(notes_schema(HistoryPolicy::Rule(rule)), bob());
    write_versions(&server, &[(alice(), Some(bob()), "reviewed")]);
    let prepared = client.prepare_query(&history_of(note())).unwrap();
    let mut subscription = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &client);
    assert_eq!(drain(&mut subscription).0, ["reviewed"]);
    let notes = Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(note().0))));
    let local = |query: &Query| {
        let prepared = client.prepare_query(query).unwrap();
        let opts = ReadOpts {
            tier: jazz::db::ReadTier::LocalOnly,
            ..Default::default()
        };
        titles(&block_on(client.all(&prepared, opts)).unwrap())
    };
    assert_eq!(local(&notes), ["reviewed"]);
    write_versions_after(&server, (alice(), None, "private"));
    pump(&server, &client);
    assert_eq!(history(&server, bob()).unwrap(), ["reviewed"]);
    assert_eq!(drain(&mut subscription), (vec![], 0));
    assert!(local(&notes).is_empty());
    assert_eq!(local(&history_of(note())), ["reviewed"]);

    // The history rule itself stops passing when Alice gives up ownership.
    write_versions_after(&server, (carol(), None, "transferred"));
    pump(&server, &client);
    assert_eq!(drain(&mut subscription).1, 1);
    assert!(local(&history_of(note())).is_empty());
}

/// Bob's reviewer setup on `server`: "reviewed" (Bob reviewer), then
/// "private" (no reviewer), which he may not read now.
fn reviewed_then_private(server: &Db) {
    write_versions(
        server,
        &[
            (alice(), Some(bob()), "reviewed"),
            (alice(), None, "private"),
        ],
    );
}

/// The past-reviewer history rule: anyone lists Alice's notes' versions
/// they reviewed.
fn reviewer_history() -> HistoryPolicy {
    let alices = PolicyExpr::eq_literal("owner", jazz::tools::Value::Text(subject(alice())));
    HistoryPolicy::Rule(HistoryPolicy::now_past(
        Some(alices),
        Some(is_me("reviewer")),
    ))
}

fn reviewer_history_schema() -> JazzSchema {
    notes_schema(reviewer_history())
}

fn the_note() -> Query {
    Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(note().0))))
}

/// What `db`'s own store answers for `query`, asking nobody.
fn local(db: &Db, query: &Query) -> Vec<String> {
    let prepared = db.prepare_query(query).unwrap();
    let opts = ReadOpts {
        tier: jazz::db::ReadTier::LocalOnly,
        ..Default::default()
    };
    titles(&block_on(db.all(&prepared, opts)).unwrap())
}

/// Bob's store at `path`, as his worker or his client opens it.
fn open_bobs_store(schema: &JazzSchema, path: &std::path::Path) -> Db {
    block_on(Db::open_at(
        DbConfig::new(
            schema.clone(),
            DbIdentity {
                node: NodeUuid::from_bytes([0x02; 16]),
                author: bob(),
            },
        ),
        path,
        jazz::db::FileOptions::default(),
    ))
    .unwrap()
}

/// An in-memory server for `schema`.
fn open_server(schema: &JazzSchema) -> Db {
    block_on(Db::open(DbConfig::new(
        schema.clone(),
        DbIdentity {
            node: NodeUuid::from_bytes(SERVER_NODE),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap()
}

/// Link `client` to `server` as Bob, both ends offering `features`.
/// `hidden` counts the `CurrentHidden` messages the server sends.
fn link_with_features(
    client: &Db,
    server: &Db,
    features: jazz::wire::WireFeatures,
) -> Rc<Cell<usize>> {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let hidden = Rc::new(Cell::new(0));
    std::mem::forget(block_on(client.connect_upstream(Box::new(Pipe {
        features,
        out: up.clone(),
        inbound: down.clone(),
        hidden: Rc::default(),
    }))));
    server
        .accept_subscriber(
            Box::new(Pipe {
                features,
                out: down,
                inbound: up,
                hidden: hidden.clone(),
            }),
            bob(),
        )
        .unwrap();
    block_on(client.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
    hidden
}

/// One end of an in-memory link that encodes each message as for a peer
/// offering `features`.
struct Pipe {
    features: jazz::wire::WireFeatures,
    out: Rc<RefCell<VecDeque<jazz::db::SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<jazz::db::SyncMessage>>>,
    hidden: Rc<Cell<usize>>,
}

impl jazz::db::Transport for Pipe {
    fn send(&mut self, message: jazz::db::SyncMessage) -> Result<(), jazz::db::TransportError> {
        if matches!(message, jazz::db::SyncMessage::CurrentHidden(_)) {
            self.hidden.set(self.hidden.get() + 1);
        }
        let mut joiner = jazz::db::FrameJoiner::default();
        for frame in jazz::db::encode_frames_for_peer(message, self.features)? {
            if let Some(message) = joiner.push(&frame)? {
                self.out.borrow_mut().push_back(message);
            }
        }
        Ok(())
    }

    fn try_recv(&mut self) -> Option<jazz::db::SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.features
    }
}

/// A replica without `CurrentHidden` support (an older build) is told
/// nothing it cannot decode and sent no current version it may not read:
/// Bob's client takes the newest version it lists, "reviewed", for the
/// note's current state, and never receives "private".
#[test]
fn a_replica_without_hidden_current_support_gets_no_current_version_it_may_not_read() {
    let schema = reviewer_history_schema();
    let server = open_server(&schema);
    let client = open(schema.clone());
    let older = jazz::wire::current_wire_features() & !jazz::wire::FEATURE_HIDDEN_CURRENT;
    let hidden = link_with_features(&client, &server, older);
    reviewed_then_private(&server);
    pump(&server, &client);
    assert_eq!(
        remote_read(&server, &client, &history_of(note())),
        ["reviewed"]
    );
    assert_eq!(
        hidden.get(),
        0,
        "CurrentHidden sent to a replica without it"
    );
    assert_eq!(local(&client, &the_note()), ["reviewed"]);
    assert_eq!(local(&client, &history_of(note())), ["reviewed"]);
}

/// Bob's file-backed worker learns that the note's current version is not
/// his, then restarts. Served from the worker's store alone, his tab's
/// history read holds no current note either: the worker still knows the
/// version it holds is older than the current one, and says so.
#[test]
fn a_tab_holds_no_stale_current_version_through_a_restarted_worker() {
    use std::future::Future;
    let schema = reviewer_history_schema();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("worker.sqlite");
    let server = open_server(&schema);
    {
        let worker = open_bobs_store(&schema, &path);
        let (client_side, server_side) = jazz::db::duplex();
        std::mem::forget(block_on(worker.connect_upstream(client_side)));
        server.accept_subscriber(server_side, bob()).unwrap();
        block_on(worker.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
        reviewed_then_private(&server);
        pump(&server, &worker);
        assert_eq!(
            remote_read(&server, &worker, &history_of(note())),
            ["reviewed"]
        );
        assert!(local(&worker, &the_note()).is_empty());
    }
    // Restarted, offline.
    let worker = open_bobs_store(&schema, &path);
    block_on(worker.become_replica()).unwrap();
    assert!(local(&worker, &the_note()).is_empty(), "reopened worker");
    let tab = block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([0x03; 16]),
            author: bob(),
        },
    )))
    .unwrap();
    block_on(tab.set_non_durable_client());
    block_on(tab.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
    let (tab_side, worker_side) = jazz::db::duplex();
    std::mem::forget(block_on(tab.connect_upstream(tab_side)));
    worker.accept_subscriber(worker_side, bob()).unwrap();
    let bytes = postcard::to_allocvec(&history_of(note())).unwrap();
    let opts = ReadOpts {
        tier: jazz::db::ReadTier::LocalFirst,
        ..Default::default()
    };
    let read = tab.all_serialized_query(&bytes, opts, None, None, None);
    let mut read = std::pin::pin!(read);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let listed = (0..50)
        .find_map(|_| {
            if let std::task::Poll::Ready(result) = read.as_mut().poll(&mut context) {
                return Some(match result.unwrap() {
                    jazz::db::SerializedReadResult::Rows(rows) => titles(&rows),
                    other => panic!("{other:?}"),
                });
            }
            block_on(worker.tick()).unwrap();
            block_on(tab.tick()).unwrap();
            None
        })
        .expect("the read did not complete");
    assert_eq!(listed, ["reviewed"]);
    for _ in 0..6 {
        block_on(worker.tick()).unwrap();
        block_on(tab.tick()).unwrap();
    }
    assert_eq!(local(&worker, &the_note()), Vec::<String>::new(), "worker");
    assert_eq!(local(&tab, &the_note()), Vec::<String>::new(), "tab");
    assert_eq!(local(&tab, &history_of(note())), ["reviewed"]);
}

/// Bob's file-backed client learns that the note's current version is not
/// his, restarts, and reconnects over a link that carries no
/// `CurrentHidden` (a server without it). The reviewed version it is sent
/// again is older than the current one it was told of, so it stays
/// history: the client still holds no current note.
#[test]
fn a_reopened_client_keeps_an_older_version_as_history() {
    let schema = reviewer_history_schema();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("client.sqlite");
    let server = open_server(&schema);
    {
        let client = open_bobs_store(&schema, &path);
        link_with_features(&client, &server, jazz::wire::current_wire_features());
        reviewed_then_private(&server);
        pump(&server, &client);
        assert_eq!(
            remote_read(&server, &client, &history_of(note())),
            ["reviewed"]
        );
        assert!(local(&client, &the_note()).is_empty());
    }
    let client = open_bobs_store(&schema, &path);
    assert!(local(&client, &the_note()).is_empty(), "reopened");
    let older = jazz::wire::current_wire_features() & !jazz::wire::FEATURE_HIDDEN_CURRENT;
    let hidden = link_with_features(&client, &server, older);
    pump(&server, &client);
    assert_eq!(
        remote_read(&server, &client, &history_of(note())),
        ["reviewed"]
    );
    assert_eq!(hidden.get(), 0);
    assert_eq!(local(&client, &the_note()), Vec::<String>::new());
    assert_eq!(local(&client, &history_of(note())), ["reviewed"]);
}

/// A marker on a row of one table costs reads of another nothing: Bob's
/// client, told the note's current version is not his, reads its labels
/// in the same steps as before.
#[test]
fn a_withheld_row_of_one_table_leaves_reads_of_another_alone() {
    let labels = TableSchemaBuilder::new("labels")
        .column("title", ColumnType::Text)
        .policies(
            TablePolicies::new()
                .with_select(PolicyExpr::True)
                .with_insert(PolicyExpr::True),
        );
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(notes_table(reviewer_history()))
            .table(labels)
            .build(),
    );
    let (server, client) = synced(schema, bob());
    for n in 0..20u8 {
        block_on(server.insert(
            "labels",
            BTreeMap::from([("title".to_owned(), Value::String(format!("l{n}")))]),
            Default::default(),
        ))
        .unwrap();
    }
    let all_labels = Query::from("labels");
    let _held = block_on(client.subscribe(
        &client.prepare_query(&all_labels).unwrap(),
        ReadOpts::default(),
    ))
    .unwrap();
    pump(&server, &client);
    let steps = || {
        assert_eq!(local(&client, &all_labels).len(), 20);
        jazz::db::take_vm_steps_for_test();
        assert_eq!(local(&client, &all_labels).len(), 20);
        jazz::db::take_vm_steps_for_test()
    };
    let before = steps();
    reviewed_then_private(&server);
    pump(&server, &client);
    assert_eq!(
        remote_read(&server, &client, &history_of(note())),
        ["reviewed"]
    );
    assert!(local(&client, &the_note()).is_empty());
    assert_eq!(steps(), before);
}

/// A store whose withheld markers carry no position (written before they
/// had one) opens and reads without gaining the column, so its file is
/// left as it was, and keeps skipping the marked row. The next marker with
/// a position adds the column and records it.
#[test]
fn a_store_from_before_marker_positions_keeps_its_markers() {
    let schema = reviewer_history_schema();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("client.sqlite");
    let server = open_server(&schema);
    {
        let client = open_bobs_store(&schema, &path);
        link_with_features(&client, &server, jazz::wire::current_wire_features());
        reviewed_then_private(&server);
        pump(&server, &client);
        assert_eq!(
            remote_read(&server, &client, &history_of(note())),
            ["reviewed"]
        );
    }
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("ALTER TABLE _jazz_withheld DROP COLUMN at")
            .unwrap();
    }
    let positioned = || {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.query_row(
            "SELECT count(*) > 0 FROM pragma_table_info('_jazz_withheld') WHERE name = 'at'",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    };
    let client = open_bobs_store(&schema, &path);
    assert!(local(&client, &the_note()).is_empty());
    assert_eq!(local(&client, &history_of(note())), ["reviewed"]);
    assert!(!positioned(), "opening and reading add no column");
    link_with_features(&client, &server, jazz::wire::current_wire_features());
    pump(&server, &client);
    assert_eq!(
        remote_read(&server, &client, &history_of(note())),
        ["reviewed"]
    );
    assert!(local(&client, &the_note()).is_empty());
    let conn = rusqlite::Connection::open(&path).unwrap();
    let at: Option<i64> = conn
        .query_row("SELECT at FROM _jazz_withheld", [], |row| row.get(0))
        .unwrap();
    assert!(at.is_some(), "the next positioned marker adds the column");
}

/// A tick that adds the position column to a store from before marker
/// positions, and then fails, rolls the column back with the marker. The
/// store reads its markers from the file again rather than keep assuming
/// the column: history reads of the marked table still work, and the next
/// `CurrentHidden` adds the column again.
#[test]
fn a_rolled_back_tick_takes_the_position_column_with_it() {
    use std::future::Future;
    let schema = reviewer_history_schema();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("client.sqlite");
    let server = open_server(&schema);
    {
        let client = open_bobs_store(&schema, &path);
        link_with_features(&client, &server, jazz::wire::current_wire_features());
        reviewed_then_private(&server);
        pump(&server, &client);
        assert_eq!(
            remote_read(&server, &client, &history_of(note())),
            ["reviewed"]
        );
    }
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("ALTER TABLE _jazz_withheld DROP COLUMN at")
            .unwrap();
    }
    let positioned = || {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.query_row(
            "SELECT count(*) > 0 FROM pragma_table_info('_jazz_withheld') WHERE name = 'at'",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    };
    let client = open_bobs_store(&schema, &path);
    link_with_features(&client, &server, jazz::wire::current_wire_features());
    pump(&server, &client);
    client.fail_after_next_withhold_for_test();
    let bytes = postcard::to_allocvec(&history_of(note())).unwrap();
    let opts = ReadOpts {
        tier: jazz::db::ReadTier::Remote,
        ..Default::default()
    };
    {
        let read = client.all_serialized_query(&bytes, opts, None, None, None);
        let mut read = std::pin::pin!(read);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let mut failed = false;
        for _ in 0..50 {
            if failed || read.as_mut().poll(&mut context).is_ready() {
                break;
            }
            block_on(server.tick()).unwrap();
            failed = block_on(client.tick()).is_err();
        }
        assert!(failed, "the tick that wrote the marker failed");
    }
    assert!(!positioned(), "the column rolled back with the tick");
    assert_eq!(local(&client, &history_of(note())), ["reviewed"]);
    assert!(local(&client, &the_note()).is_empty());
    assert_eq!(
        remote_read(&server, &client, &history_of(note())),
        ["reviewed"]
    );
    assert!(positioned(), "the next CurrentHidden adds it again");
    assert_eq!(local(&client, &history_of(note())), ["reviewed"]);
}

/// Bob's tab gives the note back to Alice, a version the server will not
/// let him read; his worker holds the write, not yet settled. A history
/// read from the tab, answered by the worker, lists the reviewed version
/// and sends no `CurrentHidden`: the unsettled version has no authority
/// position, and the tab already holds it as its current note, as the
/// worker does.
#[test]
fn a_relay_sends_no_hidden_current_for_an_unsettled_version() {
    use std::future::Future;
    let schema = reviewer_history_schema();
    let (server, worker) = synced(schema.clone(), bob());
    write_versions(&server, &[(alice(), Some(bob()), "reviewed")]);
    assert_eq!(remote_read(&server, &worker, &the_note()), ["reviewed"]);
    assert_eq!(
        remote_read(&server, &worker, &history_of(note())),
        ["reviewed"]
    );
    let tab = block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([0x03; 16]),
            author: bob(),
        },
    )))
    .unwrap();
    block_on(tab.set_non_durable_client());
    block_on(tab.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let features = jazz::wire::current_wire_features();
    std::mem::forget(block_on(tab.connect_upstream(Box::new(Pipe {
        features,
        out: up.clone(),
        inbound: down.clone(),
        hidden: Rc::default(),
    }))));
    let hidden = Rc::new(Cell::new(0));
    worker
        .accept_subscriber(
            Box::new(Pipe {
                features,
                out: down,
                inbound: up,
                hidden: hidden.clone(),
            }),
            bob(),
        )
        .unwrap();
    let tick = || {
        block_on(worker.tick()).unwrap();
        block_on(tab.tick()).unwrap();
    };
    (0..4).for_each(|_| tick());
    let bytes = postcard::to_allocvec(&the_note()).unwrap();
    let opts = ReadOpts {
        tier: jazz::db::ReadTier::Remote,
        ..Default::default()
    };
    {
        let read = tab.all_serialized_query(&bytes, opts, None, None, None);
        let mut read = std::pin::pin!(read);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        (0..50)
            .find(|_| {
                let ready = read.as_mut().poll(&mut context).is_ready();
                block_on(server.tick()).unwrap();
                tick();
                ready
            })
            .expect("the read did not complete");
    }
    write_versions_after(&tab, (alice(), None, "given back"));
    (0..4).for_each(|_| tick());
    let bytes = postcard::to_allocvec(&history_of(note())).unwrap();
    let opts = ReadOpts {
        tier: jazz::db::ReadTier::LocalFirst,
        ..Default::default()
    };
    let read = tab.all_serialized_query(&bytes, opts, None, None, None);
    let mut read = std::pin::pin!(read);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let listed = (0..50)
        .find_map(|_| {
            if let std::task::Poll::Ready(result) = read.as_mut().poll(&mut context) {
                return Some(match result.unwrap() {
                    jazz::db::SerializedReadResult::Rows(rows) => titles(&rows),
                    other => panic!("{other:?}"),
                });
            }
            tick();
            None
        })
        .expect("the read did not complete");
    (0..6).for_each(|_| tick());
    assert_eq!(listed, ["reviewed"]);
    assert_eq!(hidden.get(), 0, "CurrentHidden for an unsettled version");
    assert_eq!(local(&worker, &the_note()), ["given back"]);
    assert_eq!(local(&tab, &the_note()), ["given back"]);
    assert_eq!(local(&tab, &history_of(note())), ["reviewed"]);
}

/// Bob's worker writes a version of the note he may not read ("given
/// back": no reviewer); his tab holds the note through the worker. Once
/// the server accepts the write, it tells the worker the note's current
/// version is not Bob's (it keeps "reviewed" as history under a marker).
/// The worker passes that on: the tab, like the worker, holds no current
/// note, rather than taking "reviewed" back for the note's current state.
/// A tab with a live history read keeps "reviewed" in its history
/// (`CurrentHidden`); one without drops the row (`AccessLost`).
#[test]
fn a_relay_passes_on_that_a_version_it_wrote_is_not_the_readers() {
    use std::future::Future;
    for live in [false, true] {
        let schema = reviewer_history_schema();
        let (server, worker) = synced(schema.clone(), bob());
        write_versions(&server, &[(alice(), Some(bob()), "reviewed")]);
        assert_eq!(remote_read(&server, &worker, &the_note()), ["reviewed"]);
        assert_eq!(
            remote_read(&server, &worker, &history_of(note())),
            ["reviewed"]
        );
        let tab = block_on(Db::open(DbConfig::new(
            schema,
            DbIdentity {
                node: NodeUuid::from_bytes([0x03; 16]),
                author: bob(),
            },
        )))
        .unwrap();
        block_on(tab.set_non_durable_client());
        block_on(tab.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
        let up = Rc::new(RefCell::new(VecDeque::new()));
        let down = Rc::new(RefCell::new(VecDeque::new()));
        let features = jazz::wire::current_wire_features();
        std::mem::forget(block_on(tab.connect_upstream(Box::new(Pipe {
            features,
            out: up.clone(),
            inbound: down.clone(),
            hidden: Rc::default(),
        }))));
        let hidden = Rc::new(Cell::new(0));
        worker
            .accept_subscriber(
                Box::new(Pipe {
                    features,
                    out: down,
                    inbound: up,
                    hidden: hidden.clone(),
                }),
                bob(),
            )
            .unwrap();
        let tick = || {
            block_on(worker.tick()).unwrap();
            block_on(tab.tick()).unwrap();
        };
        (0..4).for_each(|_| tick());
        let mut subscription = live.then(|| {
            let prepared = tab.prepare_query(&history_of(note())).unwrap();
            block_on(tab.subscribe(&prepared, ReadOpts::default())).unwrap()
        });
        write_versions_after(&worker, (alice(), None, "given back"));
        (0..4).for_each(|_| tick());
        let bytes = postcard::to_allocvec(&history_of(note())).unwrap();
        let opts = ReadOpts {
            tier: jazz::db::ReadTier::LocalFirst,
            ..Default::default()
        };
        let read = tab.all_serialized_query(&bytes, opts, None, None, None);
        let mut read = std::pin::pin!(read);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let listed = (0..50)
            .find_map(|_| {
                if let std::task::Poll::Ready(result) = read.as_mut().poll(&mut context) {
                    return Some(match result.unwrap() {
                        jazz::db::SerializedReadResult::Rows(rows) => titles(&rows),
                        other => panic!("{other:?}"),
                    });
                }
                tick();
                None
            })
            .expect("the read did not complete");
        assert_eq!(listed, ["reviewed"]);
        // Unsettled, the write is each store's own to read.
        assert_eq!(local(&worker, &the_note()), ["given back"]);
        assert_eq!(local(&tab, &the_note()), ["given back"]);
        if let Some(subscription) = &mut subscription {
            assert_eq!(drain(subscription).0, ["reviewed"]);
        }
        let before = hidden.get();
        for _ in 0..6 {
            block_on(server.tick()).unwrap();
            tick();
        }
        assert!(local(&worker, &the_note()).is_empty(), "live={live}");
        assert!(local(&tab, &the_note()).is_empty(), "live={live}");
        if let Some(subscription) = &mut subscription {
            assert_eq!(hidden.get(), before + 1);
            assert_eq!(drain(subscription), (vec![], 0));
            assert_eq!(local(&tab, &history_of(note())), ["reviewed"]);
        }
    }
}

/// Bob's worker, linked to a server, and his tab, linked to the worker,
/// with a live history of the note in the tab.
struct TabHistory {
    server: Db,
    worker: Db,
    tab: Db,
    live: jazz::db::SubscriptionStream,
}

impl TabHistory {
    fn open() -> Self {
        let schema = reviewer_history_schema();
        let (server, worker) = synced(schema.clone(), bob());
        let tab = block_on(Db::open(DbConfig::new(
            schema,
            DbIdentity {
                node: NodeUuid::from_bytes([0x03; 16]),
                author: bob(),
            },
        )))
        .unwrap();
        block_on(tab.set_non_durable_client());
        link_with_features(&tab, &worker, jazz::wire::current_wire_features());
        let prepared = tab.prepare_query(&history_of(note())).unwrap();
        let live = block_on(tab.subscribe(&prepared, ReadOpts::default())).unwrap();
        let net = Self {
            server,
            worker,
            tab,
            live,
        };
        net.settle();
        net
    }

    /// The tab first, so that the worker takes what the tab wrote before
    /// it hears from the server.
    fn settle(&self) {
        for _ in 0..8 {
            for db in [&self.tab, &self.worker, &self.server, &self.worker] {
                block_on(db.tick()).unwrap();
            }
        }
    }

    /// Settled, the tab and the worker list what the server lists for Bob.
    fn assert_lists(&self, expected: &[&str], case: &str) {
        self.settle();
        assert_eq!(history(&self.server, bob()).unwrap(), expected, "{case}");
        assert_eq!(local(&self.worker, &history_of(note())), expected, "{case}");
        assert_eq!(local(&self.tab, &history_of(note())), expected, "{case}");
    }
}

/// Bob's tab holds "reviewed" as history: the note's current version is
/// not his. He then writes the note in the tab. His worker holds that
/// write, not yet settled, over the version it holds as history; what it
/// was told of the hidden version still stands. It passes that on, and
/// the tab keeps the older version in its history. The server accepts the
/// write if it gave the note back to Bob meanwhile, and refuses it if the
/// current version is still not his.
///
/// ```text
/// server: reviewed, private ──CurrentHidden, [reviewed]──► worker ──► tab
/// server: again (not sent yet)
/// tab ──Commit "bob's"──► worker ──CurrentHidden──► tab (keeps "reviewed")
/// server ──[again, bob's]──► worker ──► tab: reviewed, again, bob's
/// ```
#[test]
fn a_tabs_own_write_keeps_the_older_versions_its_worker_sent_it() {
    for given_back in [false, true] {
        let case = format!("given_back={given_back}");
        let mut net = TabHistory::open();
        reviewed_then_private(&net.server);
        net.assert_lists(&["reviewed"], &case);
        assert_eq!(drain(&mut net.live), (vec!["reviewed".into()], 0), "{case}");
        if given_back {
            write_versions_after(&net.server, (alice(), Some(bob()), "again"));
        }
        write_versions_after(&net.tab, (alice(), Some(bob()), "bob's"));
        let (listed, added, current): (&[_], _, &[_]) = if given_back {
            let added = vec!["again".to_owned(), "bob's".to_owned()];
            (&["reviewed", "again", "bob's"], added, &["bob's"])
        } else {
            (&["reviewed"], vec![], &[])
        };
        net.assert_lists(listed, &case);
        let (mut arrived, removed) = drain(&mut net.live);
        arrived.sort();
        assert_eq!((arrived, removed), (added, 0), "{case}");
        assert_eq!(local(&net.tab, &the_note()), current, "{case}");
    }
}
