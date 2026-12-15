//! Reads as of a past time (`ReadOpts::as_of`, SPEC 11.1): one-shot reads
//! of the database as it was just after the commits accepted at or before a
//! moment, answered by the authority. A row is returned when the read
//! policy passes at the cut and the version is still readable today,
//! under the current read policy or, if replaced, the history rule.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::Future;
use std::rc::Rc;

use jazz::db::{
    AsOf, CurrentRow, Db, DbConfig, DbIdentity, ErrorCode, ReadOpts, ReadTier, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    CmpOp, ColumnType, HistoryPolicy, PolicyExpr, PolicyValue, SchemaBuilder, TablePolicies,
    TableSchemaBuilder,
};

use common::compile_schema;

/// 1 November 2026, 09:00 UTC: when the stores' clocks start.
const START_MS: u64 = 1_793_523_600_000;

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

fn writable() -> TablePolicies {
    TablePolicies::new()
        .with_insert(PolicyExpr::True)
        .with_update(Some(PolicyExpr::True), PolicyExpr::True)
        .with_delete(PolicyExpr::True)
}

/// Projects their members read, their tasks (read as their project is),
/// and the members, readable by all. `history` is the projects' history
/// rule.
fn projects_schema(history: HistoryPolicy) -> JazzSchema {
    projects_schema_with(history, member_exists())
}

/// A project is the reader's to read if a member row of it names them.
fn member_exists() -> PolicyExpr {
    PolicyExpr::Exists {
        table: "members".to_owned(),
        condition: Box::new(PolicyExpr::And(vec![
            PolicyExpr::Cmp {
                column: "project".to_owned(),
                op: CmpOp::Eq,
                value: PolicyValue::SessionRef(vec![
                    "__jazz_outer_row".to_owned(),
                    "id".to_owned(),
                ]),
            },
            is_me("account"),
        ])),
    }
}

/// [`member_exists`] as a relation: the members naming the reader, keyed
/// by their project.
fn member_relation() -> PolicyExpr {
    use jazz::tools::public_schema::{
        RelationCmpOp, RelationColumnRef, RelationExpr, RelationPredicate, RelationRowIdRef,
        RelationValueRef,
    };
    let column = |name: &str| RelationColumnRef {
        scope: None,
        column: name.to_owned(),
    };
    PolicyExpr::ExistsRel {
        rel: RelationExpr::Filter {
            input: Box::new(RelationExpr::TableScan {
                table: "members".into(),
                alias: None,
            }),
            predicate: RelationPredicate::And(vec![
                RelationPredicate::Cmp {
                    left: column("project"),
                    op: RelationCmpOp::Eq,
                    right: RelationValueRef::RowId(RelationRowIdRef::Outer),
                },
                RelationPredicate::Cmp {
                    left: column("account"),
                    op: RelationCmpOp::Eq,
                    right: RelationValueRef::SessionRef(vec![
                        "identity".to_owned(),
                        "subject".to_owned(),
                    ]),
                },
            ]),
        },
    }
}

/// Projects readable by `member`, tasks inheriting read from their
/// project, members readable by all.
fn projects_schema_with(history: HistoryPolicy, member: PolicyExpr) -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("projects")
                    .column("title", ColumnType::Text)
                    .policies(writable().with_select(member).with_history(history)),
            )
            .table(
                TableSchemaBuilder::new("tasks")
                    .fk_column("project", "projects")
                    .column("title", ColumnType::Text)
                    .policies(writable().with_select(PolicyExpr::inherits(
                        jazz::tools::Operation::Select,
                        "project",
                    ))),
            )
            .table(
                TableSchemaBuilder::new("members")
                    .fk_column("project", "projects")
                    .column("account", ColumnType::Text)
                    .policies(writable().with_select(PolicyExpr::True)),
            )
            .build(),
    )
}

fn project() -> RowUuid {
    RowUuid::from_bytes([1; 16])
}

fn member_row(who: AuthorSubject) -> RowUuid {
    RowUuid::from_bytes([who.principal_parts().1.as_bytes()[0] ^ 0x5a; 16])
}

/// A server whose clock the test moves, and the clients connected to it.
struct World {
    clock: Rc<Cell<u64>>,
    schema: JazzSchema,
    server: Db,
}

impl World {
    fn new(schema: JazzSchema) -> Self {
        let clock = Rc::new(Cell::new(START_MS));
        let read = clock.clone();
        let server = block_on(Db::open(
            DbConfig::new(
                schema.clone(),
                DbIdentity {
                    node: NodeUuid::from_bytes([0x01; 16]),
                    author: AuthorSubject::SYSTEM,
                },
            )
            .with_clock(move || read.get()),
        ))
        .unwrap();
        Self {
            clock,
            schema,
            server,
        }
    }

    /// Move the server's clock on by `ms`, and return the time it reads.
    fn later(&self, ms: u64) -> u64 {
        self.clock.set(self.clock.get() + ms);
        self.clock.get()
    }

    fn now(&self) -> u64 {
        self.clock.get()
    }

    /// A client for `who` connected to the server.
    fn client(&self, who: AuthorSubject, node: u8) -> Db {
        let client = block_on(Db::open(DbConfig::new(
            self.schema.clone(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author: who,
            },
        )))
        .unwrap();
        let (client_side, server_side) = jazz::db::duplex();
        std::mem::forget(block_on(client.connect_upstream(client_side)));
        self.server.accept_subscriber(server_side, who).unwrap();
        block_on(client.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
        self.pump(&client);
        client
    }

    fn pump(&self, client: &Db) {
        for _ in 0..4 {
            block_on(client.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
        }
        block_on(client.tick()).unwrap();
    }

    fn put(&self, table: &str, row: RowUuid, cells: BTreeMap<String, Value>) {
        if block_on(
            self.server
                .update(table, row, cells.clone(), Default::default()),
        )
        .is_ok()
        {
            return;
        }
        let inserted = block_on(self.server.insert(
            table,
            cells.clone(),
            jazz::db::InsertOptions {
                row_id: Some(row),
                ..Default::default()
            },
        ));
        if inserted.is_err() {
            block_on(
                self.server
                    .restore(table, row, Some(cells), Default::default()),
            )
            .unwrap();
        }
    }

    fn title(&self, title: &str) {
        self.put(
            "projects",
            project(),
            BTreeMap::from([("title".to_owned(), text(title))]),
        );
    }

    fn task(&self, id: u8, title: &str) {
        self.put(
            "tasks",
            RowUuid::from_bytes([0x70 | id; 16]),
            BTreeMap::from([
                ("project".to_owned(), Value::Uuid(project().0)),
                ("title".to_owned(), text(title)),
            ]),
        );
    }

    fn join(&self, who: AuthorSubject) {
        self.put(
            "members",
            member_row(who),
            BTreeMap::from([
                ("project".to_owned(), Value::Uuid(project().0)),
                ("account".to_owned(), text(&subject(who))),
            ]),
        );
    }

    fn leave(&self, who: AuthorSubject) {
        block_on(
            self.server
                .delete("members", member_row(who), Default::default()),
        )
        .unwrap();
    }

    fn delete(&self, table: &str, row: RowUuid) {
        block_on(self.server.delete(table, row, Default::default())).unwrap();
    }

    /// The authority's own read as `who` (`None`: unchecked) as of `as_of`.
    fn read_as(&self, query: &Query, who: Option<AuthorSubject>, as_of: AsOf) -> Vec<String> {
        let prepared = self.server.prepare_query(query).unwrap();
        let opts = ReadOpts::default().as_of(as_of);
        let rows = match who {
            Some(who) => block_on(self.server.all_for_identity(&prepared, opts, who)),
            None => block_on(self.server.all(&prepared, opts)),
        };
        titles(&rows.unwrap())
    }
}

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn titles(rows: &[CurrentRow]) -> Vec<String> {
    let mut titles: Vec<String> = rows
        .iter()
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
        .collect();
    titles.sort();
    titles
}

/// The titles of the rows nested in `row`'s relation `name`.
fn nested_titles(row: &CurrentRow, name: &str) -> Vec<String> {
    let Some(Value::Array(rows)) = row.cell(name) else {
        panic!("{name}: {:?}", row.cell(name));
    };
    let mut titles: Vec<String> = rows
        .iter()
        .map(|row| match row {
            Value::Record(record) => match record.get("title") {
                Ok(Value::String(title)) => title,
                other => panic!("title {other:?}"),
            },
            other => panic!("nested {other:?}"),
        })
        .collect();
    titles.sort();
    titles
}

fn projects() -> Query {
    Query::from("projects")
}

fn the_project() -> Query {
    Query::from("projects").filter(eq(col("id"), lit(Value::Uuid(project().0))))
}

fn tasks() -> Query {
    Query::from("tasks")
}

/// A client's one-shot read of `query` with `opts`, ticking the client and
/// the server while it waits: its rows' titles and the position it was
/// answered at.
fn client_read(
    world: &World,
    client: &Db,
    query: &Query,
    opts: ReadOpts,
) -> Result<(Vec<CurrentRow>, Option<u64>), jazz::db::Error> {
    client_read_for(world, client, query, opts, None)
}

/// [`client_read`] for an explicit identity (`None`: the client's own).
fn client_read_for(
    world: &World,
    client: &Db,
    query: &Query,
    opts: ReadOpts,
    identity: Option<AuthorSubject>,
) -> Result<(Vec<CurrentRow>, Option<u64>), jazz::db::Error> {
    let bytes = postcard::to_allocvec(query).unwrap();
    let scope = identity.map(|who| (who, BTreeMap::new()));
    let read = client.all_serialized_query_answered(&bytes, opts, None, scope, None);
    let mut read = std::pin::pin!(read);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..50 {
        if let std::task::Poll::Ready(result) = read.as_mut().poll(&mut context) {
            return result.map(|(result, _, at)| match result {
                jazz::db::SerializedReadResult::Rows(rows) => (rows, at),
                jazz::db::SerializedReadResult::Relation(snapshot) => {
                    (snapshot.rows[..snapshot.root_count].to_vec(), at)
                }
            });
        }
        block_on(world.server.tick()).unwrap();
        block_on(client.tick()).unwrap();
    }
    panic!("the read did not complete");
}

fn as_of(ms: u64) -> ReadOpts {
    ReadOpts::for_read_tier(ReadTier::Remote).as_of(AsOf::Time(ms))
}

/// The client's titles of `query` as of `ms`.
fn client_titles(world: &World, client: &Db, query: &Query, ms: u64) -> Vec<String> {
    titles(&client_read(world, client, query, as_of(ms)).unwrap().0)
}

/// What the client's own store answers now, asking nobody.
fn local_titles(client: &Db, query: &Query) -> Vec<String> {
    let prepared = client.prepare_query(query).unwrap();
    titles(&block_on(client.all(&prepared, ReadOpts::for_read_tier(ReadTier::LocalOnly))).unwrap())
}

// ---- the authority ----

/// INV-TIME-1, INV-TIME-3: a read as of the time each version was accepted
/// sees that version: inserted, renamed, deleted, restored. Before the
/// first commit there is nothing; within one millisecond every commit
/// accepted in it is in.
///
/// ```text
/// t0      t1        t2       t3        t4
///  │    "draft"  "final"  deleted  "restored"
/// ```
#[test]
fn the_authority_reads_each_version_at_the_time_it_was_accepted() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    let t0 = world.now();
    let t1 = world.later(1_000);
    world.title("draft");
    let t2 = world.later(1_000);
    world.title("final");
    let t3 = world.later(1_000);
    world.delete("projects", project());
    let t4 = world.later(1_000);
    world.title("restored");
    let read = |ms| world.read_as(&projects(), None, AsOf::Time(ms));
    assert!(read(t0).is_empty());
    assert_eq!(read(t1), ["draft"]);
    assert_eq!(read(t1 + 999), ["draft"]);
    assert_eq!(read(t2), ["final"]);
    assert!(read(t3).is_empty());
    assert_eq!(read(t4), ["restored"]);
    // Two commits in one millisecond: both are in.
    world.task(1, "one");
    world.task(2, "two");
    assert_eq!(
        world.read_as(&tasks(), None, AsOf::Time(t4)),
        ["one", "two"]
    );
    // Before positions begin, and before 1970: nothing.
    assert!(read(0).is_empty());
}

/// A time later than the authority has settled reads its latest state;
/// exact positions read the state just after the commit at them.
#[test]
fn a_future_time_reads_the_latest_state() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.title("draft");
    world.later(1_000);
    world.title("final");
    assert_eq!(
        world.read_as(&projects(), None, AsOf::Time(world.now() + 3_600_000)),
        ["final"]
    );
    assert_eq!(
        world.read_as(&projects(), None, AsOf::Time(u64::MAX)),
        ["final"]
    );
}

/// Read policy at the cut and the history rule now must both pass
/// (SPEC 7.6). Alice is a member throughout; Bob was a member when "draft"
/// was current and has left. Under the default, Bob's read as of then
/// shows nothing, though `read` passed for him then; under
/// `readHistory: true` it shows "draft". Carol joined after "draft" was
/// superseded: `read` fails at the cut, so she sees nothing under either.
///
/// ```text
/// alice, bob join ── "draft" ── (then) ── "final" ── bob leaves ── carol joins
/// ```
#[test]
fn a_read_of_the_past_needs_read_then_and_the_history_rule_now() {
    let carol = AuthorSubject::for_test_bytes([0xca; 16]);
    for (rule, bob_sees) in [
        (HistoryPolicy::Omitted, false),
        (HistoryPolicy::Rule(PolicyExpr::SelfRead), false),
        (HistoryPolicy::All, true),
    ] {
        let world = World::new(projects_schema(rule.clone()));
        world.later(1_000);
        world.title("draft");
        world.join(alice());
        world.join(bob());
        let then = world.later(1_000);
        world.later(1_000);
        world.title("final");
        world.leave(bob());
        world.join(carol);
        let read = |who| world.read_as(&projects(), Some(who), AsOf::Time(then));
        assert_eq!(read(alice()), ["draft"], "{rule:?}");
        assert_eq!(!read(bob()).is_empty(), bob_sees, "{rule:?}");
        assert!(read(carol).is_empty(), "{rule:?}");
        // Now, Carol reads the project and Bob doesn't.
        let now = |who| world.read_as(&projects(), Some(who), AsOf::Time(u64::MAX));
        assert_eq!(now(carol), ["final"]);
        assert!(now(bob()).is_empty());
    }
}

/// A project that nobody edited is still current. No history setting
/// grants Bob access after leaving, or hides it from Alice, who stayed.
#[test]
fn an_unchanged_project_needs_read_access_now_under_every_history_rule() {
    for rule in [
        HistoryPolicy::Omitted,
        HistoryPolicy::All,
        HistoryPolicy::None,
        HistoryPolicy::Rule(PolicyExpr::SelfRead),
        HistoryPolicy::Rule(PolicyExpr::False),
    ] {
        let world = World::new(projects_schema(rule.clone()));
        world.later(1_000);
        world.join(alice());
        world.join(bob());
        world.title("secret");
        let then = world.later(1_000);
        world.later(1_000);
        world.leave(bob());
        let read = |who| world.read_as(&the_project(), Some(who), AsOf::Time(then));
        assert!(read(bob()).is_empty(), "{rule:?}");
        assert_eq!(read(alice()), ["secret"], "{rule:?}");
        let alices = world.client(alice(), 0x02);
        assert_eq!(
            client_titles(&world, &alices, &the_project(), then),
            ["secret"],
            "{rule:?}"
        );
        let client = world.client(bob(), 0x03);
        assert!(
            client_titles(&world, &client, &the_project(), then).is_empty(),
            "{rule:?}"
        );
        assert!(local_titles(&client, &the_project()).is_empty(), "{rule:?}");
    }
}

/// Related rows are read as of the cut too: a task renamed and a task
/// added since read as they were.
#[test]
fn includes_and_relations_read_as_of_the_cut() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.title("p");
    world.join(alice());
    world.task(1, "write");
    let then = world.later(1_000);
    world.later(1_000);
    world.task(1, "write more");
    world.task(2, "ship");
    assert_eq!(
        world.read_as(&tasks(), Some(alice()), AsOf::Time(then)),
        ["write"]
    );
    // Through a relation nested in its project.
    let with_tasks = projects().array_subquery(jazz::query::ArraySubquery::new(
        "tasks", "tasks", "project", "id",
    ));
    let prepared = world.server.prepare_query(&with_tasks).unwrap();
    let rows = block_on(world.server.all_nested(
        &prepared,
        ReadOpts::default().as_of(AsOf::Time(then)),
        Some(alice()),
    ))
    .unwrap();
    assert_eq!(nested_titles(&rows[0], "tasks"), ["write"]);
}

// ---- truncated and erased rows ----

/// A row whose history was truncated reads from the versions it still
/// holds: a read before its oldest kept version omits it, one after reads
/// the kept version.
///
/// ```text
/// t1 "draft"   t2 "final"   truncate   t3
///  (removed)   (kept)
/// ```
#[test]
fn a_truncated_row_reads_from_its_kept_versions() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    block_on(world.server.set_authority()).unwrap();
    let t1 = world.later(1_000);
    world.title("draft");
    let t2 = world.later(1_000);
    world.title("final");
    world.later(1_000);
    block_on(world.server.truncate_history("projects", &[project()])).unwrap();
    let t3 = world.later(1_000);
    let read = |ms| world.read_as(&projects(), None, AsOf::Time(ms));
    assert!(read(t1).is_empty(), "before the oldest kept version");
    assert_eq!(read(t2), ["final"]);
    assert_eq!(read(t3), ["final"]);
}

/// An erased row is gone from every read of the past, as of any time.
#[test]
fn an_erased_row_is_gone_from_every_read_of_the_past() {
    let world = World::new(projects_schema(HistoryPolicy::All));
    block_on(world.server.set_authority()).unwrap();
    let t1 = world.later(1_000);
    world.title("draft");
    let t2 = world.later(1_000);
    world.title("final");
    world.later(1_000);
    block_on(world.server.erase_rows("projects", &[project()])).unwrap();
    let t3 = world.later(1_000);
    for ms in [t1, t2, t3] {
        assert!(
            world.read_as(&projects(), None, AsOf::Time(ms)).is_empty(),
            "as of {ms}"
        );
    }
}

// ---- refusals ----

#[test]
fn a_read_of_the_past_is_one_shot_and_outside_transactions() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.title("draft");
    let prepared = world.server.prepare_query(&projects()).unwrap();
    let opts = ReadOpts::default().as_of(AsOf::Time(world.now()));
    let subscribed = block_on(world.server.subscribe(&prepared, opts.clone()));
    assert_eq!(subscribed.err().unwrap().code, ErrorCode::Query);
    let history =
        Query::from("history.projects").filter(eq(col("id"), lit(Value::Uuid(project().0))));
    let prepared = world.server.prepare_query(&history).unwrap();
    let error = block_on(world.server.all(&prepared, opts.clone())).unwrap_err();
    assert_eq!(error.code, ErrorCode::Query);
    assert!(
        error.message.contains("history.projects"),
        "{}",
        error.message
    );
    let snapshot = block_on(world.server.capture_snapshot()).unwrap();
    let mut frozen = opts.clone();
    frozen.read_view.source = jazz::protocol::ReadViewSourceSpec::Snapshot { snapshot };
    let prepared = world.server.prepare_query(&projects()).unwrap();
    let error = block_on(world.server.all(&prepared, frozen)).unwrap_err();
    assert_eq!(error.code, ErrorCode::Query);
    // Inside a transaction, which reads its own snapshot.
    let open = jazz::model::transaction::OpenTransactionId::new();
    block_on(world.server.begin_serializable(open)).unwrap();
    let bytes = postcard::to_allocvec(&projects()).unwrap();
    let error = block_on(
        world
            .server
            .all_serialized_query(&bytes, opts, Some(open), None, None),
    )
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::Query);
    assert!(error.message.contains("transaction"), "{}", error.message);
}

/// A client can't read a flat join as of a time yet: the answer would
/// need each joined row's past version.
#[test]
fn a_clients_flat_join_of_the_past_is_refused() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.join(alice());
    world.title("p");
    let client = world.client(alice(), 0x02);
    let joined = tasks().flat_join("projects", "tasks.project", "projects.id");
    let error = client_read(&world, &client, &joined, as_of(world.now())).unwrap_err();
    assert_eq!(error.code, ErrorCode::Query);
    assert!(error.message.contains("flat join"), "{}", error.message);
}

/// A read of the past reads every row changed since the cut, in each
/// table it touches (SPEC 11.1): with one row of 200 changed since, it
/// costs about what a read of the present does, not more.
#[test]
fn a_read_of_the_recent_past_costs_about_a_present_read() {
    let world = World::new(projects_schema(HistoryPolicy::All));
    world.later(1_000);
    world.title("p");
    for n in 0..200u8 {
        world.put(
            "tasks",
            RowUuid::from_bytes([n; 16]),
            BTreeMap::from([
                ("project".to_owned(), Value::Uuid(project().0)),
                ("title".to_owned(), text(&format!("t{n}"))),
            ]),
        );
    }
    let then = world.later(1_000);
    world.later(1_000);
    world.put(
        "tasks",
        RowUuid::from_bytes([7; 16]),
        BTreeMap::from([
            ("project".to_owned(), Value::Uuid(project().0)),
            ("title".to_owned(), text("changed")),
        ]),
    );
    let one = Query::from("tasks").filter(eq(
        col("id"),
        lit(Value::Uuid(RowUuid::from_bytes([3; 16]).0)),
    ));
    let prepared = world.server.prepare_query(&one).unwrap();
    jazz::db::take_vm_steps_for_test();
    assert_eq!(
        titles(&block_on(world.server.all(&prepared, ReadOpts::default())).unwrap()),
        ["t3"]
    );
    let present = jazz::db::take_vm_steps_for_test();
    assert_eq!(world.read_as(&one, None, AsOf::Time(then)), ["t3"]);
    let past = jazz::db::take_vm_steps_for_test();
    assert!(
        past <= present * 4 + 200,
        "past {past} vs present {present}"
    );
}

// ---- clients ----

/// A client's read as of a past time is answered by the server, at the
/// position the server names: Alice's client reads "draft" as of then,
/// though it holds "final"; its own reads of the present are unchanged.
///
/// ```text
/// alice's client ──Read as of t1──► server
///        ◄── "draft" at t1 ──────────┘
/// ```
#[test]
fn a_client_reads_the_past_from_the_server() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.join(alice());
    world.title("draft");
    let then = world.later(1_000);
    world.later(1_000);
    world.title("final");
    let client = world.client(alice(), 0x02);
    assert_eq!(
        client_titles(&world, &client, &projects(), world.now()),
        ["final"]
    );
    assert_eq!(local_titles(&client, &projects()), ["final"]);
    let (rows, at) = client_read(&world, &client, &projects(), as_of(then)).unwrap();
    assert_eq!(titles(&rows), ["draft"]);
    let at = at.expect("answered at a position");
    assert_eq!(jazz::db::shard::hlc_ms(at), then);
    assert_eq!(local_titles(&client, &projects()), ["final"]);
}

/// A row deleted since the cut, which the client never held, reads as it
/// was; the client's present state doesn't gain it (cache isolation): the
/// answer carries each row's present version too.
#[test]
fn a_client_reads_a_row_deleted_since_without_holding_it_now() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.join(alice());
    world.title("p");
    world.task(1, "gone");
    world.task(2, "kept");
    let then = world.later(1_000);
    world.later(1_000);
    world.delete("tasks", RowUuid::from_bytes([0x71; 16]));
    let client = world.client(alice(), 0x02);
    assert_eq!(
        client_titles(&world, &client, &tasks(), then),
        ["gone", "kept"]
    );
    // It holds both rows' present state: "gone" is deleted.
    assert_eq!(local_titles(&client, &tasks()), ["kept"]);
    assert_eq!(
        client_titles(&world, &client, &tasks(), world.now()),
        ["kept"]
    );
    assert_eq!(local_titles(&client, &tasks()), ["kept"]);
}

/// A time later than the server has settled is answered as of its latest
/// position, and the client is told which.
#[test]
fn a_client_asking_for_the_future_is_told_the_servers_position() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.join(alice());
    world.title("draft");
    let client = world.client(alice(), 0x02);
    let (rows, at) =
        client_read(&world, &client, &projects(), as_of(world.now() + 60_000)).unwrap();
    assert_eq!(titles(&rows), ["draft"]);
    assert_eq!(jazz::db::shard::hlc_ms(at.unwrap()), world.now());
}

/// INV-TIME-4: a client never answers a read of the past from its own
/// store.
#[test]
fn a_local_only_read_of_the_past_on_a_client_requires_the_server() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.join(alice());
    world.title("draft");
    let client = world.client(alice(), 0x02);
    let opts = ReadOpts::for_read_tier(ReadTier::LocalOnly).as_of(AsOf::Time(world.now()));
    let error = client_read(&world, &client, &projects(), opts).unwrap_err();
    assert_eq!(error.code, ErrorCode::HistoricalReadRequiresServer);
    let prepared = client.prepare_query(&projects()).unwrap();
    let error = block_on(client.all(&prepared, as_of(world.now()))).unwrap_err();
    assert_eq!(error.code, ErrorCode::HistoricalReadRequiresServer);
}

/// Bob's client, after he left, reads nothing of the project's past under
/// the default rule; Alice's reads it.
#[test]
fn a_clients_read_of_the_past_follows_the_history_rule() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.join(alice());
    world.join(bob());
    world.title("draft");
    let then = world.later(1_000);
    world.later(1_000);
    world.title("final");
    world.leave(bob());
    let alices = world.client(alice(), 0x02);
    let bobs = world.client(bob(), 0x03);
    assert_eq!(
        client_titles(&world, &alices, &the_project(), then),
        ["draft"]
    );
    assert!(client_titles(&world, &bobs, &the_project(), then).is_empty());
}

/// Bob can read a replaced draft under readHistory: true after leaving.
/// His client must keep both the draft and the private edit out of current reads.
#[test]
fn a_past_read_after_leaving_does_not_cache_a_private_edit() {
    let world = World::new(projects_schema(HistoryPolicy::All));
    world.later(1_000);
    world.join(alice());
    world.join(bob());
    world.title("draft");
    let then = world.later(1_000);
    world.later(1_000);
    world.title("final");
    world.leave(bob());
    assert_eq!(
        world.read_as(&the_project(), Some(bob()), AsOf::Time(then)),
        ["draft"]
    );
    let bobs = world.client(bob(), 0x03);
    assert_eq!(
        client_titles(&world, &bobs, &the_project(), then),
        ["draft"]
    );
    assert!(local_titles(&bobs, &the_project()).is_empty());
}

/// What Bob receives for a pinned request, including rows his client
/// would filter out before returning a result.
fn pinned_answer(
    world: &World,
    query: Query,
    at: u64,
    mode: Option<jazz::db::PinnedRead>,
) -> Vec<jazz::db::SyncMessage> {
    pinned_answer_in(
        world,
        query,
        at,
        mode,
        jazz::protocol::ReadViewSourceSpec::Current,
    )
}

fn pinned_answer_in(
    world: &World,
    query: Query,
    at: u64,
    mode: Option<jazz::db::PinnedRead>,
    view: jazz::protocol::ReadViewSourceSpec,
) -> Vec<jazz::db::SyncMessage> {
    use jazz::db::{ReadSpan, SyncMessage};
    let (mut peer, endpoint) = jazz::db::duplex();
    world.server.accept_subscriber(endpoint, bob()).unwrap();
    peer.send(SyncMessage::Read {
        id: 1,
        query: Box::new(query),
        binding: Default::default(),
        include_deleted: false,
        tier: ReadTier::Remote,
        wait: None,
        view: Box::new(view),
        since: None,
        span: ReadSpan::Once { at: Some(at), mode },
    })
    .unwrap();
    block_on(world.server.tick()).unwrap();
    std::iter::from_fn(|| peer.try_recv()).collect()
}

/// Adding a snapshot reference to a raw pinned request must not let Bob
/// read an unchanged project after leaving it.
#[test]
fn a_snapshot_reference_cannot_bypass_a_pinned_reads_current_access_check() {
    use jazz::db::SyncMessage;
    let world = World::new(projects_schema(HistoryPolicy::All));
    world.join(bob());
    world.title("secret");
    let snapshot = block_on(world.server.capture_snapshot()).unwrap();
    let cut = AsOf::Time(world.later(1_000)).position();
    world.later(1_000);
    world.leave(bob());
    let view = jazz::protocol::ReadViewSourceSpec::Snapshot { snapshot };
    let answer = pinned_answer_in(&world, the_project(), cut, None, view);
    assert!(
        answer
            .iter()
            .any(|message| matches!(message, SyncMessage::Settled { id: 1, .. }))
    );
    for message in answer {
        if let SyncMessage::Rows { images, .. } = message {
            assert!(
                images
                    .iter()
                    .all(|image| image.id != *project().0.as_bytes())
            );
        }
    }
}

/// Bob bypasses the client API's flat join refusal and asks the server
/// directly. His membership at the cut joins the project, but its new
/// title must never reach the wire after he leaves.
#[test]
fn a_pinned_flat_join_withholds_the_projects_private_current_image() {
    use jazz::db::{SyncMessage, encode_frames};

    let world = World::new(projects_schema(HistoryPolicy::All));
    world.later(1_000);
    world.join(bob());
    world.title("draft");
    let then = world.later(1_000);
    world.later(1_000);
    world.title("private edit");
    world.leave(bob());

    let joined = Query::from("members").flat_join("projects", "members.project", "projects.id");
    let at = AsOf::Time(then).position();
    let mut hidden = false;
    let mut listed = false;
    for message in pinned_answer(&world, joined, at, None) {
        match &message {
            SyncMessage::CurrentHidden(row) if row.id == *project().0.as_bytes() => hidden = true,
            SyncMessage::Settled {
                id: 1,
                members: Some(rows),
                ..
            } => {
                assert_eq!(rows, &[*member_row(bob()).0.as_bytes()]);
                listed = true;
            }
            SyncMessage::Rows { images, .. } => {
                assert!(
                    images
                        .iter()
                        .all(|image| image.id != *project().0.as_bytes() || image.at.seq <= at)
                );
            }
            _ => {}
        }
        for frame in encode_frames(message).unwrap() {
            assert!(
                !frame
                    .windows(b"private edit".len())
                    .any(|bytes| bytes == b"private edit")
            );
        }
    }
    assert!(listed);
    assert!(hidden);
}

/// Every delta a subscription has ready: titles added, updated and how
/// many rows were removed.
fn drain(subscription: &mut jazz::db::SubscriptionStream) -> (Vec<String>, Vec<String>, usize) {
    let (mut added, mut updated, mut removed) = (Vec::new(), Vec::new(), 0);
    while let Some(event) = subscription.try_next_event() {
        if let jazz::db::SubscriptionEvent::Delta {
            added: rows,
            updated: changed,
            removed: gone,
            ..
        } = event
        {
            let rows: Vec<CurrentRow> = rows.iter().map(|row| (**row).clone()).collect();
            added.extend(titles(&rows));
            let rows: Vec<CurrentRow> = changed.iter().map(|row| row.row.clone()).collect();
            updated.extend(titles(&rows));
            removed += gone.len();
        }
    }
    (added, updated, removed)
}

/// A live subscription on the client sees nothing of a read of the past
/// on the same table: the past versions the answer brings are history in
/// the client's store, not changes to the present.
#[test]
fn a_read_of_the_past_leaves_live_subscriptions_alone() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.join(alice());
    world.title("p");
    world.task(1, "write");
    world.task(2, "ship");
    let then = world.later(1_000);
    world.later(1_000);
    world.task(1, "write more");
    world.delete("tasks", RowUuid::from_bytes([0x72; 16]));
    let client = world.client(alice(), 0x02);
    let prepared = client.prepare_query(&tasks()).unwrap();
    let mut live = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    world.pump(&client);
    assert_eq!(drain(&mut live).0, ["write more"]);
    assert_eq!(
        client_titles(&world, &client, &tasks(), then),
        ["ship", "write"]
    );
    world.pump(&client);
    assert_eq!(drain(&mut live), (vec![], vec![], 0));
    assert_eq!(local_titles(&client, &tasks()), ["write more"]);
}

/// A client can't yet nest related rows in a read of the past: its
/// answer lists only the root rows, not the related rows the server
/// nests, so it would nest its own copies, which no read policy judges
/// as of the cut. An include and a relation are refused, and the store
/// keeps the related rows' present state.
#[test]
fn a_clients_read_of_the_past_nesting_related_rows_is_refused() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.join(alice());
    world.title("p");
    world.task(1, "write");
    world.task(2, "ship");
    let then = world.later(1_000);
    world.later(1_000);
    world.task(1, "write more");
    world.delete("tasks", RowUuid::from_bytes([0x72; 16]));
    world.task(3, "celebrate");
    let client = world.client(alice(), 0x02);
    let with_tasks = projects().array_subquery(jazz::query::ArraySubquery::new(
        "tasks", "tasks", "project", "id",
    ));
    let with_project = tasks().include("project");
    for (query, shape) in [
        (with_tasks, "nested relations"),
        (with_project, "an include"),
    ] {
        let error = client_read(&world, &client, &query, as_of(then)).unwrap_err();
        assert_eq!(error.code, ErrorCode::Query, "{shape}");
        assert!(error.message.contains(shape), "{}", error.message);
        assert!(
            error
                .message
                .contains("https://github.com/garden-co/jazz/issues/6702"),
            "{}",
            error.message
        );
    }
    assert!(
        local_titles(&client, &tasks())
            .iter()
            .all(|title| title != "ship" && title != "write")
    );
}

/// A tab (a non-durable client) asks its worker, which asks the server: the
/// tab reads the past and learns the position the server answered at.
///
/// ```text
/// tab ──as of──► worker ──as of──► server
///  ◄──── rows at p ◄──────────────────┘
/// ```
#[test]
fn a_tab_reads_the_past_through_its_worker() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.join(alice());
    world.title("draft");
    let then = world.later(1_000);
    world.later(1_000);
    world.title("final");
    let worker = world.client(alice(), 0x02);
    let tab = block_on(Db::open(DbConfig::new(
        world.schema.clone(),
        DbIdentity {
            node: NodeUuid::from_bytes([0x03; 16]),
            author: alice(),
        },
    )))
    .unwrap();
    block_on(tab.set_non_durable_client());
    block_on(tab.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
    let (tab_side, worker_side) = jazz::db::duplex();
    std::mem::forget(block_on(tab.connect_upstream(tab_side)));
    worker.accept_subscriber(worker_side, alice()).unwrap();
    let read = |ms| {
        let bytes = postcard::to_allocvec(&projects()).unwrap();
        let read = tab.all_serialized_query_answered(&bytes, as_of(ms), None, None, None);
        let mut read = std::pin::pin!(read);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..50 {
            if let std::task::Poll::Ready(result) = read.as_mut().poll(&mut context) {
                let (result, _, at) = result.unwrap();
                let jazz::db::SerializedReadResult::Rows(rows) = result else {
                    panic!("rows");
                };
                return (titles(&rows), jazz::db::shard::hlc_ms(at.unwrap()));
            }
            block_on(world.server.tick()).unwrap();
            block_on(worker.tick()).unwrap();
            block_on(tab.tick()).unwrap();
        }
        panic!("the read did not complete");
    };
    assert_eq!(read(then), (vec!["draft".to_owned()], then));
    assert_eq!(
        read(world.now() + 60_000),
        (vec!["final".to_owned()], world.now())
    );
}

// ---- branches ----

fn branched_schema() -> JazzSchema {
    branched_schema_with_read(PolicyExpr::True)
}

fn branched_schema_with_read(read: PolicyExpr) -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("branch_id", ColumnType::Uuid)
                    .column("title", ColumnType::Text)
                    .branch_by("branch_id")
                    .policies(writable().with_select(read)),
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

/// Alice writes a public and a private branch of the same note in one
/// commit. An id and position identify both images, but Bob's past read
/// may receive only the public branch.
#[test]
fn a_past_read_does_not_ship_a_private_branch_at_the_same_position() {
    let world = shared_and_private_branches();
    let note = RowUuid::from_bytes([9; 16]);
    let query = Query::from("notes");
    let cut = AsOf::Time(world.now());
    assert_eq!(world.read_as(&query, Some(bob()), cut), ["shared"]);
    let check = |expected: usize| {
        use jazz::db::{SyncCell, SyncMessage};
        let mut images = Vec::new();
        for message in pinned_answer(&world, query.clone(), cut.position(), None) {
            match message {
                SyncMessage::Rows { images: rows, .. } => images.extend(rows),
                SyncMessage::CurrentHidden(_) => panic!("disclosed a private branch"),
                _ => {}
            }
        }
        assert_eq!(images.len(), expected);
        assert!(images.iter().any(|image| image.at.seq <= cut.position()));
        for image in images {
            assert!(
                image
                    .cells
                    .iter()
                    .any(|(_, cell)| matches!(cell, SyncCell::Text(text) if text == b"shared"))
            );
        }
    };
    check(1);
    // Only the private sibling is still current at the original position.
    world.later(1_000);
    block_on(world.server.update(
        "notes",
        note,
        BTreeMap::from([("title".to_owned(), text("shared"))]),
        jazz::db::UpdateOptions {
            target: jazz::db::WriteTarget::BranchView {
                head: branch(1),
                base: None,
            },
            ..Default::default()
        },
    ))
    .unwrap();
    check(2);
}

/// A branch view reads as of the cut too: a draft (branch 2) over a live
/// `main` (branch 1) shows `main`'s row as it was until the draft wrote
/// its own, and the draft's own version from then.
///
/// ```text
/// main:  "main 1" ──(t1)── "main 2" ─────────────────────
/// draft:                            "draft" ──(t2)───────
/// ```
#[test]
fn a_branch_view_reads_as_of_the_cut() {
    let world = World::new(branched_schema());
    let write = |n, title: &str| write_note_branch(&world, n, title);
    world.later(1_000);
    write(1, "main 1");
    let t1 = world.later(1_000);
    world.later(1_000);
    write(1, "main 2");
    write(2, "draft");
    let t2 = world.later(1_000);
    world.later(1_000);
    write(2, "draft 2");
    let prepared = world.server.prepare_query(&Query::from("notes")).unwrap();
    let read = |ms| {
        let opts = ReadOpts::default()
            .branch_view(
                branch(2),
                Some(jazz::protocol::BranchViewBase::Current(branch(1))),
            )
            .as_of(AsOf::Time(ms));
        titles(&block_on(world.server.all(&prepared, opts)).unwrap())
    };
    assert_eq!(read(t1), ["main 1"]);
    assert_eq!(read(t2), ["draft"]);
    assert_eq!(read(world.now()), ["draft 2"]);
}

// ---- clients: only what the server's answer allows ----

fn carol() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xca; 16])
}

/// Alice's project "p", unchanged since before the cut; Carol joins it
/// after the cut. The authority shows Carol nothing as of then.
fn carol_joins_after_the_cut(history: HistoryPolicy) -> (World, u64) {
    let world = World::new(projects_schema(history));
    world.later(1_000);
    world.join(alice());
    world.title("p");
    world.task(1, "write");
    let then = world.later(1_000);
    world.later(1_000);
    world.join(carol());
    assert!(
        world
            .read_as(&projects(), Some(carol()), AsOf::Time(then))
            .is_empty()
    );
    (world, then)
}

/// A client holding the project's present state (Carol reads it now)
/// returns only what the server lists as of the cut: nothing. It holds
/// the version that was current then, which no read policy on the client
/// judges (INV-TIME-2, INV-TIME-4).
#[test]
fn a_warm_client_shows_a_reader_who_joined_after_the_cut_nothing_then() {
    let (world, then) = carol_joins_after_the_cut(HistoryPolicy::Omitted);
    let client = world.client(carol(), 0x04);
    assert_eq!(
        client_titles(&world, &client, &projects(), world.now()),
        ["p"]
    );
    assert!(client_titles(&world, &client, &projects(), then).is_empty());
}

/// The same with an empty client store: nothing held before the read.
#[test]
fn a_cold_client_shows_a_reader_who_joined_after_the_cut_nothing_then() {
    let (world, then) = carol_joins_after_the_cut(HistoryPolicy::Omitted);
    let client = world.client(carol(), 0x04);
    assert!(client_titles(&world, &client, &projects(), then).is_empty());
}

/// A window is the server's: the client holds a row before it that the
/// server left out ("a", Carol's after the cut), and returns the row the
/// server's window holds ("b"), not an empty window.
#[test]
fn a_clients_windowed_read_of_the_past_is_the_servers_window() {
    let (world, then) = {
        let world = World::new(projects_schema(HistoryPolicy::Omitted));
        world.later(1_000);
        world.join(alice());
        world.title("a");
        let other = RowUuid::from_bytes([2; 16]);
        world.put(
            "projects",
            other,
            BTreeMap::from([("title".to_owned(), text("b"))]),
        );
        world.put(
            "members",
            RowUuid::from_bytes([0xc2; 16]),
            BTreeMap::from([
                ("project".to_owned(), Value::Uuid(other.0)),
                ("account".to_owned(), text(&subject(carol()))),
            ]),
        );
        let then = world.later(1_000);
        world.later(1_000);
        world.join(carol());
        (world, then)
    };
    let first = projects()
        .order_by("title", jazz::query::OrderDirection::Asc)
        .limit(1);
    assert_eq!(
        world.read_as(&first, Some(carol()), AsOf::Time(then)),
        ["b"]
    );
    let client = world.client(carol(), 0x04);
    assert_eq!(client_titles(&world, &client, &first, world.now()), ["a"]);
    assert_eq!(client_titles(&world, &client, &first, then), ["b"]);
}

/// A row deleted before the cut, which the client still holds from an
/// earlier read, reads as the server reads it then: gone.
#[test]
fn a_client_holding_a_row_deleted_before_the_cut_reads_it_gone() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.join(alice());
    world.title("p");
    world.task(1, "gone");
    world.task(2, "kept");
    let client = world.client(alice(), 0x02);
    assert_eq!(
        client_titles(&world, &client, &tasks(), world.now()),
        ["gone", "kept"]
    );
    world.later(1_000);
    world.delete("tasks", RowUuid::from_bytes([0x71; 16]));
    let then = world.later(1_000);
    world.later(1_000);
    world.task(3, "new");
    assert_eq!(
        world.read_as(&tasks(), Some(alice()), AsOf::Time(then)),
        ["kept"]
    );
    assert_eq!(client_titles(&world, &client, &tasks(), then), ["kept"]);
}

/// `readHistory: none`: the authority lists no superseded version. The
/// client held "draft" live before it was renamed, and shows nothing as
/// of then either.
#[test]
fn a_client_under_read_history_none_shows_no_version_it_held_live() {
    let world = World::new(projects_schema(HistoryPolicy::None));
    world.later(1_000);
    world.join(alice());
    world.title("draft");
    let client = world.client(alice(), 0x02);
    let prepared = client.prepare_query(&projects()).unwrap();
    let mut live = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    world.pump(&client);
    assert_eq!(drain(&mut live).0, ["draft"]);
    let then = world.later(1_000);
    world.later(1_000);
    world.title("final");
    world.pump(&client);
    assert!(
        world
            .read_as(&projects(), Some(alice()), AsOf::Time(then))
            .is_empty()
    );
    assert!(client_titles(&world, &client, &projects(), then).is_empty());
}

/// The authority nests under a root only the related rows the reader may
/// read as of the cut: Carol's membership row is readable by all, the
/// tasks were not hers to read then.
#[test]
fn the_authority_nests_no_rows_a_reader_could_not_read_then() {
    let (world, then) = carol_joins_after_the_cut(HistoryPolicy::Omitted);
    assert!(
        world
            .read_as(&tasks(), Some(carol()), AsOf::Time(then))
            .is_empty()
    );
    let members = Query::from("members").array_subquery(jazz::query::ArraySubquery::new(
        "tasks", "tasks", "project", "project",
    ));
    let prepared = world.server.prepare_query(&members).unwrap();
    let rows = block_on(world.server.all_nested(
        &prepared,
        ReadOpts::default().as_of(AsOf::Time(then)),
        Some(carol()),
    ))
    .unwrap();
    assert!(!rows.is_empty());
    for row in &rows {
        assert!(nested_titles(row, "tasks").is_empty());
    }
}

/// A client, warm (holding the tasks Carol reads now) or cold, refuses
/// Carol's read of the past nesting tasks under memberships, rather than
/// nest its own copies, which she could not read then.
#[test]
fn a_late_joiners_client_refuses_a_read_of_the_past_nesting_rows() {
    let (world, then) = carol_joins_after_the_cut(HistoryPolicy::Omitted);
    let members = Query::from("members").array_subquery(jazz::query::ArraySubquery::new(
        "tasks", "tasks", "project", "project",
    ));
    let cold = world.client(carol(), 0x04);
    let warm = world.client(carol(), 0x05);
    assert_eq!(
        client_titles(&world, &warm, &tasks(), world.now()),
        ["write"]
    );
    for client in [&cold, &warm] {
        let error = client_read(&world, client, &members, as_of(then)).unwrap_err();
        assert_eq!(error.code, ErrorCode::Query);
        assert!(
            error.message.contains("nested relations")
                && error
                    .message
                    .contains("https://github.com/garden-co/jazz/issues/6702"),
            "{}",
            error.message
        );
    }
    assert_eq!(local_titles(&warm, &tasks()), ["write"]);
}

/// A read of the past that lists nothing leaves the present alone: the
/// client still holds the project Carol reads now, whether a live read
/// holds it or a one-shot read brought it.
#[test]
fn a_read_of_the_past_listing_nothing_keeps_the_present_rows() {
    let (world, then) = carol_joins_after_the_cut(HistoryPolicy::Omitted);
    let client = world.client(carol(), 0x04);
    let prepared = client.prepare_query(&projects()).unwrap();
    let mut live = block_on(client.subscribe(&prepared, ReadOpts::default())).unwrap();
    world.pump(&client);
    assert_eq!(drain(&mut live).0, ["p"]);
    assert!(client_titles(&world, &client, &projects(), then).is_empty());
    world.pump(&client);
    assert_eq!(drain(&mut live), (vec![], vec![], 0));
    assert_eq!(local_titles(&client, &projects()), ["p"]);
}

/// A tab reads the past through its worker: the worker asks the server
/// and serves the tab, and keeps what it holds of the present. The project
/// Carol reads now, unchanged since she joined after the cut, stays in the
/// worker's store though the past read lists nothing.
#[test]
fn a_tabs_read_of_the_past_through_its_worker_keeps_the_workers_present() {
    let (world, then) = carol_joins_after_the_cut(HistoryPolicy::Omitted);
    let worker = world.client(carol(), 0x02);
    assert_eq!(
        client_titles(&world, &worker, &projects(), world.now()),
        ["p"]
    );
    let tab = block_on(Db::open(DbConfig::new(
        world.schema.clone(),
        DbIdentity {
            node: NodeUuid::from_bytes([0x03; 16]),
            author: carol(),
        },
    )))
    .unwrap();
    block_on(tab.set_non_durable_client());
    block_on(tab.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
    let (tab_side, worker_side) = jazz::db::duplex();
    std::mem::forget(block_on(tab.connect_upstream(tab_side)));
    worker.accept_subscriber(worker_side, carol()).unwrap();
    let bytes = postcard::to_allocvec(&projects()).unwrap();
    let read = tab.all_serialized_query_answered(&bytes, as_of(then), None, None, None);
    let mut read = std::pin::pin!(read);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let rows = (0..50)
        .find_map(|_| {
            if let std::task::Poll::Ready(result) = read.as_mut().poll(&mut context) {
                let (result, _, _) = result.unwrap();
                let jazz::db::SerializedReadResult::Rows(rows) = result else {
                    panic!("rows");
                };
                return Some(titles(&rows));
            }
            block_on(world.server.tick()).unwrap();
            block_on(worker.tick()).unwrap();
            block_on(tab.tick()).unwrap();
            None
        })
        .expect("the read did not complete");
    assert!(rows.is_empty());
    for _ in 0..4 {
        block_on(world.server.tick()).unwrap();
        block_on(worker.tick()).unwrap();
        block_on(tab.tick()).unwrap();
    }
    assert_eq!(local_titles(&worker, &projects()), ["p"]);
}

#[test]
fn a_read_of_the_past_listing_nothing_keeps_a_row_a_one_shot_read_brought() {
    let (world, then) = carol_joins_after_the_cut(HistoryPolicy::Omitted);
    let client = world.client(carol(), 0x04);
    let opts = ReadOpts::for_read_tier(ReadTier::Remote);
    let now = titles(&client_read(&world, &client, &projects(), opts).unwrap().0);
    assert_eq!(now, ["p"]);
    assert_eq!(local_titles(&client, &projects()), ["p"]);
    assert!(client_titles(&world, &client, &projects(), then).is_empty());
    assert_eq!(local_titles(&client, &projects()), ["p"]);
}

/// `readHistory: true`: Bob left; his client reads the past ("draft"),
/// again, and does not take it for the project's present.
#[test]
fn a_client_reads_the_past_after_leaving_without_holding_it_now() {
    let world = World::new(projects_schema(HistoryPolicy::All));
    world.later(1_000);
    world.join(alice());
    world.join(bob());
    world.title("draft");
    let then = world.later(1_000);
    world.later(1_000);
    world.title("final");
    world.leave(bob());
    assert_eq!(
        world.read_as(&the_project(), Some(bob()), AsOf::Time(then)),
        ["draft"]
    );
    let bobs = world.client(bob(), 0x03);
    assert_eq!(
        client_titles(&world, &bobs, &the_project(), then),
        ["draft"]
    );
    assert_eq!(
        client_titles(&world, &bobs, &the_project(), then),
        ["draft"]
    );
    assert!(client_titles(&world, &bobs, &the_project(), world.now()).is_empty());
    assert!(local_titles(&bobs, &the_project()).is_empty());
}

/// A client's read of the past for another identity (a backend acting for
/// a user) is refused: the server answers as the client's own identity,
/// and this replica can't judge the other one's read and history rules as
/// of the cut. Bob, who has left, reads nothing then on the server; the
/// replica, which held his membership then, would show him the draft.
#[test]
fn a_clients_read_of_the_past_for_another_identity_is_refused() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.join(alice());
    world.join(bob());
    world.title("draft");
    let client = world.client(alice(), 0x02);
    let members = Query::from("members");
    assert_eq!(
        client_read(
            &world,
            &client,
            &members,
            ReadOpts::for_read_tier(ReadTier::Remote)
        )
        .unwrap()
        .0
        .len(),
        2
    );
    let then = world.later(1_000);
    world.later(1_000);
    world.title("final");
    world.leave(bob());
    assert!(
        world
            .read_as(&projects(), Some(bob()), AsOf::Time(then))
            .is_empty()
    );
    assert_eq!(client_titles(&world, &client, &projects(), then), ["draft"]);
    let error = client_read_for(&world, &client, &projects(), as_of(then), Some(bob()))
        .map(|(rows, _)| titles(&rows))
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Query);
    assert!(
        error.message.contains("for another identity")
            && error
                .message
                .contains("https://github.com/garden-co/jazz/issues/6702"),
        "{}",
        error.message
    );
}

/// A client can't yet read the past through another table: its answer
/// carries the root rows' versions then, not those of the rows that
/// admit them. The tasks of a project titled "p" then, renamed since,
/// are refused rather than read over the project's present copy.
#[test]
fn a_clients_read_of_the_past_through_another_table_is_refused() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.join(alice());
    world.title("p");
    world.task(1, "write");
    let then = world.later(1_000);
    world.later(1_000);
    world.title("renamed");
    let in_p = tasks().join_via_row_id("projects", "project", [eq(col("title"), lit(text("p")))]);
    assert_eq!(
        world.read_as(&in_p, Some(alice()), AsOf::Time(then)),
        ["write"]
    );
    let client = world.client(alice(), 0x02);
    let required = |requirement| {
        projects().array_subquery(
            jazz::query::ArraySubquery::new("tasks", "tasks", "project", "id")
                .requirement(requirement),
        )
    };
    for (query, shape) in [
        (in_p, "a join"),
        (
            tasks().include_with(jazz::query::Include::new("project").require_includes()),
            "an include",
        ),
        (
            required(jazz::query::ArraySubqueryRequirement::AtLeastOne),
            "nested relations",
        ),
        (tasks().count(), "an aggregate"),
    ] {
        let error = client_read(&world, &client, &query, as_of(then)).unwrap_err();
        assert_eq!(error.code, ErrorCode::Query, "{shape}");
        assert!(error.message.contains(shape), "{}", error.message);
        assert!(
            error
                .message
                .contains("https://github.com/garden-co/jazz/issues/6702"),
            "{}",
            error.message
        );
    }
}

/// An upstream that negotiated features without hidden current versions.
struct PredatesThePast(Box<dyn jazz::db::Transport>, Rc<Cell<usize>>);

impl jazz::db::Transport for PredatesThePast {
    fn send(&mut self, message: jazz::db::SyncMessage) -> Result<(), jazz::db::TransportError> {
        if matches!(
            message,
            jazz::db::SyncMessage::Read {
                span: jazz::db::ReadSpan::Once { at: Some(_), .. },
                ..
            }
        ) {
            self.1.set(self.1.get() + 1);
        }
        self.0.send(message)
    }
    fn try_recv(&mut self) -> Option<jazz::db::SyncMessage> {
        self.0.try_recv()
    }
    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::current_wire_features() & !jazz::wire::FEATURE_HIDDEN_CURRENT
    }
    fn features_known(&self) -> bool {
        true
    }
}

/// A server that predates reads of the past would answer one with the
/// present: the client refuses to ask it, and reads the present as before.
#[test]
fn a_client_does_not_ask_a_server_that_predates_reads_of_the_past() {
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.later(1_000);
    world.join(alice());
    world.title("draft");
    let then = world.later(1_000);
    world.later(1_000);
    world.title("final");
    let client = block_on(Db::open(DbConfig::new(
        world.schema.clone(),
        DbIdentity {
            node: NodeUuid::from_bytes([0x02; 16]),
            author: alice(),
        },
    )))
    .unwrap();
    let (client_side, server_side) = jazz::db::duplex();
    let pinned = Rc::new(Cell::new(0));
    std::mem::forget(block_on(client.connect_upstream(Box::new(
        PredatesThePast(client_side, pinned.clone()),
    ))));
    world
        .server
        .accept_subscriber(server_side, alice())
        .unwrap();
    block_on(client.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
    world.pump(&client);
    let error = client_read(&world, &client, &projects(), as_of(then)).unwrap_err();
    assert_eq!(error.code, ErrorCode::HistoricalReadRequiresServer);
    assert_eq!(pinned.get(), 0);
    let opts = ReadOpts::for_read_tier(ReadTier::Remote);
    assert_eq!(
        titles(&client_read(&world, &client, &projects(), opts).unwrap().0),
        ["final"]
    );
}

/// Alice pins a transaction by reading membership, then fetches one
/// project by id and waits for the authority to validate the transaction.
fn project_transaction(
    history: HistoryPolicy,
    edit: Option<RowUuid>,
) -> Result<(), jazz::db::Error> {
    fn drive<T>(world: &World, client: &Db, future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..50 {
            if let std::task::Poll::Ready(result) = future.as_mut().poll(&mut context) {
                return result;
            }
            world.pump(client);
        }
        panic!("the transaction did not complete");
    }

    let world = World::new(projects_schema(history));
    world.join(alice());
    world.title("draft");
    if let Some(other) = edit.filter(|id| *id != project()) {
        world.put(
            "projects",
            other,
            BTreeMap::from([("title".into(), text("other"))]),
        );
        world.put(
            "members",
            RowUuid::from_bytes([8; 16]),
            BTreeMap::from([
                ("project".into(), Value::Uuid(other.0)),
                ("account".into(), text(&subject(alice()))),
            ]),
        );
    }
    let client = world.client(alice(), 0x02);
    let id = jazz::tools::OpenTransactionId::new();
    block_on(client.begin_serializable(id)).unwrap();
    let tx = client.tx_ref(id);
    let read = |query: Query| {
        let prepared = client.prepare_query(&query).unwrap();
        drive(
            &world,
            &client,
            tx.all_prepared_at(&prepared, false, None, ReadTier::Remote),
        )
    };
    assert!(!read(Query::from("members")).unwrap().is_empty());
    if let Some(id) = edit {
        world.later(1_000);
        world.put(
            "projects",
            id,
            BTreeMap::from([("title".into(), text("final"))]),
        );
    }
    assert_eq!(titles(&read(the_project())?), ["draft"]);
    let receipt = block_on(client.commit_serializable_handle(id)).unwrap();
    drive(
        &world,
        &client,
        client.wait_for_transaction(receipt.0, jazz::tx::DurabilityTier::Global),
    )
    .unwrap();
    Ok(())
}

#[test]
fn a_transaction_commits_when_history_is_closed_and_the_row_is_unchanged() {
    project_transaction(HistoryPolicy::None, None).unwrap();
}

#[test]
fn a_transaction_fails_when_history_cannot_supply_its_snapshot() {
    assert_eq!(
        project_transaction(HistoryPolicy::None, Some(project()))
            .unwrap_err()
            .code,
        ErrorCode::TransactionConflict
    );
}

/// The membership itself is visible. Losing its nested project must
/// refuse the entire transaction read before any images go on the wire.
#[test]
fn a_complete_read_refuses_a_missing_nested_version_before_sending_the_parent() {
    use jazz::db::{PinnedRead, SyncMessage};
    let world = World::new(projects_schema(HistoryPolicy::None));
    world.join(bob());
    world.title("draft");
    let cut = AsOf::Time(world.later(1_000)).position();
    world.later(1_000);
    world.title("final");
    let query = Query::from("members").array_subquery(jazz::query::ArraySubquery::new(
        "projects", "projects", "id", "project",
    ));
    for mode in [None, Some(PinnedRead::Past), Some(PinnedRead::Complete)] {
        let answer = pinned_answer(&world, query.clone(), cut, mode);
        let complete = mode == Some(PinnedRead::Complete);
        assert_eq!(
            answer.iter().any(|msg| matches!(
                msg,
                SyncMessage::Refused {
                    id: 1,
                    code: ErrorCode::TransactionConflict,
                    ..
                }
            )),
            complete,
            "{answer:?}"
        );
        assert_eq!(
            answer
                .iter()
                .any(|msg| matches!(msg, SyncMessage::Settled { id: 1, .. })),
            !complete,
            "{answer:?}"
        );
        let mut parent = false;
        for message in &answer {
            if let SyncMessage::Rows { images, .. } = message {
                assert!(!complete || images.is_empty(), "{answer:?}");
                for image in images {
                    parent |= image.id == *member_row(bob()).0.as_bytes();
                    // Bob can still read the current project as support for
                    // the membership, but cannot receive its old version.
                    assert!(
                        image.id != *project().0.as_bytes() || image.at.seq > cut,
                        "{answer:?}"
                    );
                }
            }
        }
        assert_eq!(parent, !complete);
    }
}

/// Alice only asks for the first project. An unreadable version of
/// another project in that table still prevents a complete fetch.
#[test]
fn a_withheld_version_outside_the_transaction_filter_conflicts() {
    let other = RowUuid::from_bytes([7; 16]);
    assert_eq!(
        project_transaction(HistoryPolicy::None, Some(other))
            .unwrap_err()
            .code,
        ErrorCode::TransactionConflict
    );
}

/// Alice can still see the other project's old version under the default.
#[test]
fn an_unrelated_readable_edit_does_not_conflict() {
    let other = RowUuid::from_bytes([7; 16]);
    project_transaction(HistoryPolicy::Omitted, Some(other)).unwrap();
}

/// Bob cannot use the refusal of a complete request to learn which
/// title matched a project he can no longer read.
#[test]
fn a_complete_read_refuses_both_right_and_wrong_guesses() {
    use jazz::db::{PinnedRead, SyncMessage};
    let world = World::new(projects_schema(HistoryPolicy::Omitted));
    world.join(bob());
    world.title("secret draft");
    let cut = AsOf::Time(world.later(1_000)).position();
    world.later(1_000);
    world.leave(bob());
    let guess = |title: &str| {
        let query = projects().filter(eq(col("title"), lit(text(title))));
        let answer = pinned_answer(&world, query, cut, Some(PinnedRead::Complete));
        assert!(
            !answer.iter().any(|msg| matches!(
                msg,
                SyncMessage::Settled { id: 1, .. } | SyncMessage::Rows { .. }
            )),
            "guess {title}: {answer:?}"
        );
        answer
            .into_iter()
            .find_map(|msg| match msg {
                SyncMessage::Refused {
                    id: 1,
                    code: ErrorCode::TransactionConflict,
                    message,
                } => Some(message),
                _ => None,
            })
            .expect("a complete read must conflict")
    };
    assert_eq!(guess("secret draft"), guess("wrong"));
}

/// Bob sends raw requests that the encoder would reject or downgrade.
/// The authority checks both the position and the negotiated feature.
#[test]
fn a_pinned_mode_needs_a_position_and_peer_support() {
    use jazz::db::{PinnedRead, ReadSpan, SyncMessage};
    let world = World::new(projects_schema(HistoryPolicy::All));
    world.join(bob());
    world.title("secret");
    for at in [None, Some(AsOf::Time(world.now()).position())] {
        let (mut peer, mut endpoint) = jazz::db::duplex();
        if at.is_some() {
            endpoint = Box::new(PredatesThePast(endpoint, Rc::default()));
        }
        world.server.accept_subscriber(endpoint, bob()).unwrap();
        peer.send(SyncMessage::Read {
            id: 1,
            query: Box::new(the_project()),
            binding: Default::default(),
            include_deleted: false,
            tier: ReadTier::Remote,
            wait: None,
            view: Box::new(jazz::protocol::ReadViewSourceSpec::Current),
            since: None,
            span: ReadSpan::Once {
                at,
                mode: Some(PinnedRead::Past),
            },
        })
        .unwrap();
        block_on(world.server.tick()).unwrap();
        let answer: Vec<_> = std::iter::from_fn(|| peer.try_recv()).collect();
        assert!(
            answer.iter().any(|msg| matches!(
                msg,
                SyncMessage::Refused {
                    id: 1,
                    code: ErrorCode::Query,
                    ..
                }
            )),
            "{answer:?}"
        );
        assert!(!answer.iter().any(|msg| matches!(
            msg,
            SyncMessage::Rows { .. } | SyncMessage::Settled { id: 1, .. }
        )));
    }
}

fn write_note_branch(world: &World, n: u8, title: &str) {
    let row = RowUuid::from_bytes([9; 16]);

    let cells = BTreeMap::from([("title".to_owned(), text(title))]);
    let target = jazz::db::ExactWriteTarget::Branch(branch(n));
    let updated = block_on(world.server.update(
        "notes",
        row,
        cells.clone(),
        jazz::db::UpdateOptions {
            target: jazz::db::WriteTarget::BranchView {
                head: branch(n),
                base: None,
            },
            ..Default::default()
        },
    ));
    if updated.is_err() {
        block_on(world.server.insert(
            "notes",
            cells,
            jazz::db::InsertOptions {
                row_id: Some(row),
                target,
                ..Default::default()
            },
        ))
        .unwrap();
    }
}

/// Bob cannot read a replaced draft on the head, alone or over a base.
/// The unreadable head still masks the base.
#[test]
fn a_branch_view_head_version_replaced_since_the_cut_follows_the_history_rule() {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("branch_id", ColumnType::Uuid)
                    .column("title", ColumnType::Text)
                    .branch_by("branch_id")
                    .policies(
                        writable()
                            .with_select(PolicyExpr::True)
                            .with_history(HistoryPolicy::None),
                    ),
            )
            .build(),
    );
    let world = World::new(schema);
    let write = |n, title: &str| write_note_branch(&world, n, title);
    world.later(1_000);
    write(1, "main 1");
    write(2, "draft");
    let then = world.later(1_000);
    world.later(1_000);
    write(2, "draft 2");
    let prepared = world.server.prepare_query(&Query::from("notes")).unwrap();
    let read = |base: bool, ms| {
        let base = base.then(|| jazz::protocol::BranchViewBase::Current(branch(1)));
        let opts = ReadOpts::default()
            .branch_view(branch(2), base)
            .as_of(AsOf::Time(ms));
        titles(&block_on(world.server.all_for_identity(&prepared, opts, bob())).unwrap())
    };
    assert!(read(false, then).is_empty());
    assert!(read(true, then).is_empty());
    assert_eq!(read(true, world.now()), ["draft 2"]);
}

/// Bob presents a snapshot he captured as a project member. Even a raw
/// subscription or one-shot read must withhold the unchanged secret.
fn check_snapshot_after_leaving(span: jazz::db::ReadSpan) {
    use jazz::db::SyncMessage;
    let world = World::new(projects_schema(HistoryPolicy::All));
    world.join(bob());
    world.title("secret");
    let snapshot = block_on(world.server.capture_snapshot()).unwrap();
    world.later(1_000);
    world.leave(bob());
    let (mut peer, endpoint) = jazz::db::duplex();
    world.server.accept_subscriber(endpoint, bob()).unwrap();
    peer.send(SyncMessage::Read {
        id: 1,
        query: Box::new(the_project()),
        binding: Default::default(),
        include_deleted: false,
        tier: ReadTier::Remote,
        wait: None,
        view: Box::new(jazz::protocol::ReadViewSourceSpec::Snapshot { snapshot }),
        since: None,
        span,
    })
    .unwrap();
    block_on(world.server.tick()).unwrap();
    let mut settled = false;
    while let Some(message) = peer.try_recv() {
        match message {
            SyncMessage::Rows { images, .. } => {
                assert!(
                    images
                        .iter()
                        .all(|image| image.id != *project().0.as_bytes())
                );
            }
            SyncMessage::Settled { id: 1, members, .. } => {
                assert!(members.is_none_or(|listed| listed.is_empty()));
                settled = true;
            }
            _ => {}
        }
    }
    assert!(settled, "the snapshot request did not settle");
}

/// Bob cannot fetch a current secret using only a snapshot reference.
#[test]
fn a_one_shot_snapshot_withholds_an_unchanged_project_after_bob_leaves() {
    check_snapshot_after_leaving(jazz::db::ReadSpan::Once {
        at: None,
        mode: None,
    });
}

/// The same check applies when Bob subscribes to the snapshot.
#[test]
fn a_live_snapshot_withholds_an_unchanged_project_after_bob_leaves() {
    check_snapshot_after_leaving(jazz::db::ReadSpan::Live);
}

/// All history lets Bob read the replaced draft, but the current secret
/// stays private after he leaves. Alice is still a member and sees both.
#[test]
fn all_history_withholds_the_current_project_after_bob_leaves() {
    let world = World::new(projects_schema(HistoryPolicy::All));
    world.join(alice());
    world.join(bob());
    world.title("draft");
    world.later(1_000);
    world.title("secret");
    world.leave(bob());
    let history =
        Query::from("history.projects").filter(eq(col("id"), lit(Value::Uuid(project().0))));
    let prepared = world.server.prepare_query(&history).unwrap();
    let versions = |who| {
        titles(
            &block_on(
                world
                    .server
                    .all_for_identity(&prepared, ReadOpts::default(), who),
            )
            .unwrap(),
        )
    };
    assert_eq!(versions(alice()), ["draft", "secret"]);
    assert_eq!(versions(bob()), ["draft"]);
}

fn shared_and_private_branches() -> World {
    shared_and_private_branches_under(HistoryPolicy::Omitted)
}

/// One commit writes note 9 on a branch all may read ("shared") and on
/// one no one may ("private"), under `history`.
fn shared_and_private_branches_under(history: HistoryPolicy) -> World {
    let world = World::new(compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("branch_id", ColumnType::Uuid)
                    .column("title", ColumnType::Text)
                    .branch_by("branch_id")
                    .policies(
                        writable()
                            .with_select(PolicyExpr::eq_literal(
                                "title",
                                jazz::tools::Value::Text("shared".into()),
                            ))
                            .with_history(history),
                    ),
            )
            .build(),
    ));
    let tx = jazz::tools::OpenTransactionId::new();
    block_on(world.server.begin_mergeable(tx)).unwrap();
    let note = RowUuid::from_bytes([9; 16]);
    for (n, title) in [(1, "shared"), (2, "private")] {
        block_on(world.server.tx_ref(tx).insert(
            "notes",
            BTreeMap::from([("title".to_owned(), text(title))]),
            jazz::db::InsertOptions {
                row_id: Some(note),
                target: jazz::db::ExactWriteTarget::Branch(branch(n)),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    block_on(world.server.commit_mergeable_handle(tx)).unwrap();
    world
}

/// Bob requests a public note through a snapshot and a history listing.
/// The same commit wrote a second branch that he cannot read.
#[test]
fn snapshot_and_history_reads_never_send_a_private_sibling_at_the_same_position() {
    use jazz::db::{ReadSpan, SyncCell, SyncMessage};
    use jazz::protocol::ReadViewSourceSpec;
    let world = shared_and_private_branches();
    let snapshot = block_on(world.server.capture_snapshot()).unwrap();
    for (name, view) in [
        ("history.notes", ReadViewSourceSpec::Current),
        ("notes", ReadViewSourceSpec::Snapshot { snapshot }),
    ] {
        for span in [
            ReadSpan::Once {
                at: None,
                mode: None,
            },
            ReadSpan::Live,
        ] {
            let (mut peer, endpoint) = jazz::db::duplex();
            world.server.accept_subscriber(endpoint, bob()).unwrap();
            let query = Query::from(name).filter(eq(
                col("id"),
                lit(Value::Uuid(uuid::Uuid::from_bytes([9; 16]))),
            ));
            peer.send(SyncMessage::Read {
                id: 1,
                query: Box::new(query),
                binding: Default::default(),
                include_deleted: false,
                tier: ReadTier::Remote,
                wait: None,
                view: Box::new(view.clone()),
                since: None,
                span: span.clone(),
            })
            .unwrap();
            block_on(world.server.tick()).unwrap();
            let mut shared = false;
            while let Some(message) = peer.try_recv() {
                if let SyncMessage::Rows { images, .. } = message {
                    for image in images {
                        assert!(image.cells.iter().any(|(_, cell)| matches!(cell, SyncCell::Text(value) if value == b"shared")), "{name} {span:?}: {image:?}");
                        shared = true;
                    }
                }
            }
            assert!(shared, "{name} {span:?}");
        }
    }
}

/// Alice and Bob open the same live history query in one tick. Only Alice
/// may receive the current version with the older draft.
#[test]
fn concurrent_history_subscriptions_do_not_share_private_current_images() {
    use jazz::db::{ReadSpan, SyncCell, SyncMessage};
    let world = World::new(projects_schema(HistoryPolicy::All));
    world.join(alice());
    world.join(bob());
    world.title("draft");
    world.title("secret");
    world.leave(bob());
    let subscribe = |who| {
        let (mut peer, endpoint) = jazz::db::duplex();
        world.server.accept_subscriber(endpoint, who).unwrap();
        let query =
            Query::from("history.projects").filter(eq(col("id"), lit(Value::Uuid(project().0))));
        peer.send(SyncMessage::Read {
            id: 1,
            query: Box::new(query),
            binding: Default::default(),
            include_deleted: false,
            tier: ReadTier::Remote,
            wait: None,
            view: Box::new(jazz::protocol::ReadViewSourceSpec::Current),
            since: None,
            span: ReadSpan::Live,
        })
        .unwrap();
        peer
    };
    let mut first = subscribe(alice());
    let mut second = subscribe(bob());
    block_on(world.server.tick()).unwrap();
    let check = |peer: &mut dyn jazz::db::Transport, member: bool| {
        let (mut draft, mut secret, mut hidden) = (false, false, false);
        while let Some(message) = peer.try_recv() {
            match message {
                SyncMessage::Rows { images, .. } => {
                    for (_, cell) in images.iter().flat_map(|image| &image.cells) {
                        if let SyncCell::Text(value) = cell {
                            draft |= value == b"draft";
                            secret |= value == b"secret";
                        }
                    }
                }
                SyncMessage::CurrentHidden(row) if row.id == *project().0.as_bytes() => {
                    hidden = true
                }
                _ => {}
            }
        }
        assert!(draft);
        assert_eq!(secret, member);
        assert_eq!(hidden, !member);
    };
    check(&mut *first, true);
    check(&mut *second, false);
}

/// Whether a pinned answer refused its read as a transaction conflict.
fn conflicted(answer: &[jazz::db::SyncMessage]) -> bool {
    answer.iter().any(|message| {
        matches!(
            message,
            jazz::db::SyncMessage::Refused {
                id: 1,
                code: ErrorCode::TransactionConflict,
                ..
            }
        )
    })
}

/// Bob's project "p" and `others` more projects; a cut; then Alice joins
/// one of the others, a membership that is no evidence for Bob's rows.
fn projects_and_an_unrelated_join(others: u32) -> (World, u64) {
    projects_and_an_unrelated_join_under(member_exists(), others)
}

/// Bob's project with a task, and `others` projects of other people with
/// a task each, readable by `member`; after the cut Alice joins one of
/// the others.
fn projects_and_an_unrelated_join_under(member: PolicyExpr, others: u32) -> (World, u64) {
    let world = World::new(projects_schema_with(HistoryPolicy::None, member));
    world.join(bob());
    world.title("p");
    world.task(1, "write");
    for n in 0..others {
        let other = uuid::Uuid::from_u128(0x7000_0000 + u128::from(n));
        world.put(
            "projects",
            RowUuid(other),
            BTreeMap::from([("title".to_owned(), text("other"))]),
        );
        world.put(
            "tasks",
            RowUuid(uuid::Uuid::from_u128(0x8000_0000 + u128::from(n))),
            BTreeMap::from([
                ("project".to_owned(), Value::Uuid(other)),
                ("title".to_owned(), text("other")),
            ]),
        );
    }
    let cut = AsOf::Time(world.later(1_000)).position();
    world.later(1_000);
    world.put(
        "members",
        member_row(alice()),
        BTreeMap::from([
            (
                "project".to_owned(),
                Value::Uuid(uuid::Uuid::from_u128(0x7000_0000)),
            ),
            ("account".to_owned(), text(&subject(alice()))),
        ]),
    );
    (world, cut)
}

/// A membership written since the cut that governs none of Bob's rows
/// leaves his complete read to commit.
#[test]
fn a_complete_read_commits_past_an_unrelated_membership_change() {
    let (world, cut) = projects_and_an_unrelated_join(3);
    let answer = pinned_answer(
        &world,
        the_project(),
        cut,
        Some(jazz::db::PinnedRead::Complete),
    );
    assert!(!conflicted(&answer), "{answer:?}");
}

/// Bob leaving the project since the cut is evidence for its row: his
/// complete read of it, unchanged since, conflicts.
#[test]
fn a_complete_read_conflicts_once_its_reader_lost_the_row() {
    let world = World::new(projects_schema(HistoryPolicy::None));
    world.join(bob());
    world.title("p");
    let cut = AsOf::Time(world.later(1_000)).position();
    world.later(1_000);
    world.leave(bob());
    let answer = pinned_answer(
        &world,
        the_project(),
        cut,
        Some(jazz::db::PinnedRead::Complete),
    );
    assert!(conflicted(&answer), "{answer:?}");
}

/// The check reads the rows evidence written since the cut governs, not
/// the table: ten times the unrelated projects cost about the same.
#[test]
fn a_complete_read_past_an_unrelated_change_does_not_scan_its_table() {
    let timed = |others| {
        let (world, cut) = projects_and_an_unrelated_join(others);
        (0..5)
            .map(|_| {
                let start = std::time::Instant::now();
                let answer = pinned_answer(
                    &world,
                    the_project(),
                    cut,
                    Some(jazz::db::PinnedRead::Complete),
                );
                let spent = start.elapsed();
                assert!(!conflicted(&answer), "{answer:?}");
                spent
            })
            .min()
            .unwrap()
    };
    let (few, many) = (timed(500), timed(5_000));
    assert!(
        many < few * 2,
        "500 projects {few:?}, 5000 projects {many:?}"
    );
}

/// Bob's tasks inherit read from his project, whose old versions no one
/// may read (`readHistory: false`). His complete read of the tasks ships
/// no project version: the project's edit since the cut is evidence for
/// the tasks, which are unchanged and still his, so it commits. Once he
/// leaves the project, the tasks are no longer his to read: it conflicts.
#[test]
fn a_complete_read_ships_no_version_of_the_rows_its_policy_reads() {
    let world = World::new(projects_schema(HistoryPolicy::None));
    world.join(bob());
    world.title("p");
    world.task(1, "write");
    let cut = AsOf::Time(world.later(1_000)).position();
    world.later(1_000);
    world.title("renamed");
    let complete = Some(jazz::db::PinnedRead::Complete);
    let answer = pinned_answer(&world, tasks(), cut, complete);
    assert!(!conflicted(&answer), "{answer:?}");
    world.leave(bob());
    let answer = pinned_answer(&world, tasks(), cut, complete);
    assert!(conflicted(&answer), "{answer:?}");
}

/// Bob's client, and a tab reading through it as its worker.
struct BobsStores {
    client: Db,
    tab: Option<Db>,
}

impl BobsStores {
    fn open(world: &World, through_worker: bool) -> Self {
        let client = world.client(bob(), 0x03);
        let tab = through_worker.then(|| {
            let tab = block_on(Db::open(DbConfig::new(
                world.schema.clone(),
                DbIdentity {
                    node: NodeUuid::from_bytes([0x04; 16]),
                    author: bob(),
                },
            )))
            .unwrap();
            block_on(tab.set_non_durable_client());
            block_on(tab.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
            let (tab_side, worker_side) = jazz::db::duplex();
            std::mem::forget(block_on(tab.connect_upstream(tab_side)));
            client.accept_subscriber(worker_side, bob()).unwrap();
            tab
        });
        Self { client, tab }
    }

    /// The store Bob reads from.
    fn reader(&self) -> &Db {
        self.tab.as_ref().unwrap_or(&self.client)
    }

    fn tick(&self, world: &World) {
        for _ in 0..4 {
            block_on(world.server.tick()).unwrap();
            block_on(self.client.tick()).unwrap();
            if let Some(tab) = &self.tab {
                block_on(tab.tick()).unwrap();
            }
        }
    }
}

/// Under `readHistory: all`, Bob may still list the draft replaced while
/// he was a member after he leaves, but not the current secret. His live
/// history ends where a fresh read does: the draft stays, as history.
#[test]
fn a_live_history_keeps_what_its_reader_may_still_list_after_leaving() {
    for through_worker in [false, true] {
        let world = World::new(projects_schema(HistoryPolicy::All));
        world.join(alice());
        world.join(bob());
        world.title("draft");
        world.later(1_000);
        world.title("secret");
        let history =
            Query::from("history.projects").filter(eq(col("id"), lit(Value::Uuid(project().0))));
        let stores = BobsStores::open(&world, through_worker);
        let reader = stores.reader();
        let tick = || stores.tick(&world);
        let prepared = reader.prepare_query(&history).unwrap();
        let mut live = block_on(reader.subscribe(&prepared, ReadOpts::default())).unwrap();
        let current = reader.prepare_query(&the_project()).unwrap();
        let mut present = block_on(reader.subscribe(&current, ReadOpts::default())).unwrap();
        tick();
        assert_eq!(drain(&mut live).0, ["draft", "secret"], "{through_worker}");
        assert_eq!(drain(&mut present).0, ["secret"], "{through_worker}");
        world.leave(bob());
        tick();
        let on_server = world.server.prepare_query(&history).unwrap();
        let fresh = block_on(
            world
                .server
                .all_for_identity(&on_server, ReadOpts::default(), bob()),
        );
        assert_eq!(titles(&fresh.unwrap()), ["draft"]);
        let (_, _, removed) = drain(&mut live);
        assert_eq!(removed, 1, "only the secret leaves: {through_worker}");
        assert_eq!(
            local_titles(reader, &history),
            ["draft"],
            "{through_worker}"
        );
        assert!(
            local_titles(reader, &the_project()).is_empty(),
            "{through_worker}"
        );
        assert_eq!(drain(&mut present).2, 1, "{through_worker}");
    }
}

/// The texts of every image `peer` was sent.
fn sent_texts(peer: &mut dyn jazz::db::Transport) -> Vec<String> {
    let mut seen = Vec::new();
    while let Some(message) = peer.try_recv() {
        if let jazz::db::SyncMessage::Rows { images, .. } = message {
            for (_, cell) in images.iter().flat_map(|image| &image.cells) {
                if let jazz::db::SyncCell::Text(value) = cell {
                    seen.push(String::from_utf8_lossy(value).into_owned());
                }
            }
        }
    }
    seen
}

/// `who` opens `query`, live, on the server.
fn live_read(world: &World, who: AuthorSubject, query: Query) -> Box<dyn jazz::db::Transport> {
    use jazz::db::{ReadSpan, SyncMessage};
    let (mut peer, endpoint) = jazz::db::duplex();
    world.server.accept_subscriber(endpoint, who).unwrap();
    peer.send(SyncMessage::Read {
        id: 1,
        query: Box::new(query),
        binding: Default::default(),
        include_deleted: false,
        tier: ReadTier::Remote,
        wait: None,
        view: Box::new(jazz::protocol::ReadViewSourceSpec::Current),
        since: None,
        span: ReadSpan::Live,
    })
    .unwrap();
    peer
}

/// Alice and Bob open the same live read of a branched table in one tick.
/// One commit wrote a branch both may read and one only Alice may: the
/// images found for Alice's read are not Bob's.
#[test]
fn concurrent_reads_of_a_branched_table_do_not_share_a_private_sibling() {
    let world = World::new(branched_schema_with_read(PolicyExpr::Or(vec![
        PolicyExpr::eq_literal("title", jazz::tools::Value::Text("shared".into())),
        is_me("title"),
    ])));
    let private = subject(alice());
    let tx = jazz::tools::OpenTransactionId::new();
    block_on(world.server.begin_mergeable(tx)).unwrap();
    for (n, title) in [(1, "shared"), (2, private.as_str())] {
        block_on(world.server.tx_ref(tx).insert(
            "notes",
            BTreeMap::from([("title".to_owned(), text(title))]),
            jazz::db::InsertOptions {
                row_id: Some(RowUuid::from_bytes([9; 16])),
                target: jazz::db::ExactWriteTarget::Branch(branch(n)),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    block_on(world.server.commit_mergeable_handle(tx)).unwrap();
    let mut hers = live_read(&world, alice(), Query::from("notes"));
    let mut his = live_read(&world, bob(), Query::from("notes"));
    block_on(world.server.tick()).unwrap();
    let (hers, his) = (sent_texts(&mut *hers), sent_texts(&mut *his));
    assert!(hers.contains(&private), "{hers:?}");
    assert!(his.contains(&"shared".to_owned()), "{his:?}");
    assert!(!his.contains(&private), "{his:?}");
}

/// Under `readHistory: all` the history rule lets Bob list every version,
/// but the private branch's version, still current, also needs read
/// access now: his history of the note lists only the shared branch.
#[test]
fn a_history_lookup_reads_a_current_sibling_under_the_read_rule_too() {
    use jazz::db::{ReadSpan, SyncMessage};
    let world = shared_and_private_branches_under(HistoryPolicy::All);
    let (mut peer, endpoint) = jazz::db::duplex();
    world.server.accept_subscriber(endpoint, bob()).unwrap();
    let query = Query::from("history.notes").filter(eq(
        col("id"),
        lit(Value::Uuid(uuid::Uuid::from_bytes([9; 16]))),
    ));
    peer.send(SyncMessage::Read {
        id: 1,
        query: Box::new(query),
        binding: Default::default(),
        include_deleted: false,
        tier: ReadTier::Remote,
        wait: None,
        view: Box::new(jazz::protocol::ReadViewSourceSpec::Current),
        since: None,
        span: ReadSpan::Once {
            at: None,
            mode: None,
        },
    })
    .unwrap();
    block_on(world.server.tick()).unwrap();
    let texts = sent_texts(&mut *peer);
    assert!(texts.contains(&"shared".to_owned()), "{texts:?}");
    assert!(!texts.contains(&"private".to_owned()), "{texts:?}");
}

/// Bob's pinned complete read, with or without deleted rows, of his
/// projects as of a cut. Project 7, deleted before the cut, was his: he
/// has left it since. Only a read of deleted rows would ship it.
fn deleted_before_the_cut(include_deleted: bool) -> Vec<jazz::db::SyncMessage> {
    use jazz::db::{PinnedRead, ReadSpan, SyncMessage};
    let world = World::new(projects_schema(HistoryPolicy::None));
    world.join(bob());
    world.title("p");
    let gone = RowUuid::from_bytes([7; 16]);
    world.put(
        "projects",
        gone,
        BTreeMap::from([("title".to_owned(), text("gone"))]),
    );
    let membership = RowUuid::from_bytes([8; 16]);
    world.put(
        "members",
        membership,
        BTreeMap::from([
            ("project".to_owned(), Value::Uuid(gone.0)),
            ("account".to_owned(), text(&subject(bob()))),
        ]),
    );
    world.delete("projects", gone);
    let cut = AsOf::Time(world.later(1_000)).position();
    world.later(1_000);
    world.delete("members", membership);
    let (mut peer, endpoint) = jazz::db::duplex();
    world.server.accept_subscriber(endpoint, bob()).unwrap();
    peer.send(SyncMessage::Read {
        id: 1,
        query: Box::new(the_project()),
        binding: Default::default(),
        include_deleted,
        tier: ReadTier::Remote,
        wait: None,
        view: Box::new(jazz::protocol::ReadViewSourceSpec::Current),
        since: None,
        span: ReadSpan::Once {
            at: Some(cut),
            mode: Some(PinnedRead::Complete),
        },
    })
    .unwrap();
    block_on(world.server.tick()).unwrap();
    std::iter::from_fn(|| peer.try_recv()).collect()
}

/// A complete read without deleted rows ships no deleted version, so one
/// its reader lost access to doesn't conflict it; with deleted rows it
/// would ship, so it does.
#[test]
fn a_complete_read_counts_deleted_rows_only_when_it_reads_them() {
    let without = deleted_before_the_cut(false);
    assert!(!conflicted(&without), "{without:?}");
    let with = deleted_before_the_cut(true);
    assert!(conflicted(&with), "{with:?}");
}

/// Bob's tasks inherit read from his project, which a relation policy
/// grants him through his member row. A member row written since the cut
/// for another project leaves his complete read of the tasks to commit;
/// his own removed, it conflicts. The same with the policy as `exists`.
#[test]
fn a_complete_read_of_inherited_rows_traces_a_relation_policy() {
    let complete = Some(jazz::db::PinnedRead::Complete);
    for member in [member_relation(), member_exists()] {
        let (world, cut) = projects_and_an_unrelated_join_under(member.clone(), 3);
        let answer = pinned_answer(&world, tasks(), cut, complete);
        assert!(!conflicted(&answer), "{member:?}: {answer:?}");
        world.leave(bob());
        let answer = pinned_answer(&world, tasks(), cut, complete);
        assert!(conflicted(&answer), "{member:?}: {answer:?}");
    }
}

/// Tracing the relation policy through the inherited tasks reads the rows
/// the member written since governs: ten times the unrelated projects and
/// tasks cost about the same. (It reads the tasks of Bob's project, so
/// the read itself reads no more rows.)
#[test]
fn a_complete_read_of_inherited_rows_does_not_scan_their_table() {
    let his_tasks = tasks().filter(eq(col("project"), lit(Value::Uuid(project().0))));
    let timed = |others| {
        let (world, cut) = projects_and_an_unrelated_join_under(member_relation(), others);
        (0..5)
            .map(|_| {
                let start = std::time::Instant::now();
                let complete = Some(jazz::db::PinnedRead::Complete);
                let answer = pinned_answer(&world, his_tasks.clone(), cut, complete);
                let spent = start.elapsed();
                assert!(!conflicted(&answer), "{answer:?}");
                spent
            })
            .min()
            .unwrap()
    };
    let (few, many) = (timed(500), timed(5_000));
    assert!(
        many < few * 2,
        "500 projects {few:?}, 5000 projects {many:?}"
    );
}

/// Bob reads a project through a team of it he is a member of: a relation
/// joining teams and members. Since the cut his member row moved to
/// another team, the team alone (written in the relation's second scan),
/// or that and the team to another project, so no row of either table is
/// the evidence alone: the project he read is no longer his, and his
/// complete read of it conflicts.
#[test]
fn a_complete_read_traces_a_relation_whose_joined_rows_all_changed() {
    use jazz::tools::public_schema::{
        RelationCmpOp, RelationColumnRef, RelationExpr, RelationJoinCondition, RelationJoinKind,
        RelationPredicate, RelationRowIdRef, RelationValueRef,
    };
    let column = |scope: &str, name: &str| RelationColumnRef {
        scope: Some(scope.to_owned()),
        column: name.to_owned(),
    };
    let scan = |table: &str, alias: &str| {
        Box::new(RelationExpr::TableScan {
            table: table.into(),
            alias: Some(alias.to_owned()),
        })
    };
    let through_a_team = PolicyExpr::ExistsRel {
        rel: RelationExpr::Filter {
            input: Box::new(RelationExpr::Join {
                left: scan("teams", "team"),
                right: scan("members", "m"),
                on: vec![RelationJoinCondition {
                    left: column("team", "id"),
                    right: column("m", "team"),
                }],
                join_kind: RelationJoinKind::Inner,
            }),
            predicate: RelationPredicate::And(vec![
                RelationPredicate::Cmp {
                    left: column("team", "project"),
                    op: RelationCmpOp::Eq,
                    right: RelationValueRef::RowId(RelationRowIdRef::Outer),
                },
                RelationPredicate::Cmp {
                    left: column("m", "account"),
                    op: RelationCmpOp::Eq,
                    right: RelationValueRef::SessionRef(vec![
                        "identity".to_owned(),
                        "subject".to_owned(),
                    ]),
                },
            ]),
        },
    };
    for team_moves in [false, true] {
        let world = World::new(compile_schema(
            &SchemaBuilder::new()
                .table(
                    TableSchemaBuilder::new("projects")
                        .column("title", ColumnType::Text)
                        .policies(writable().with_select(through_a_team.clone())),
                )
                .table(
                    TableSchemaBuilder::new("teams")
                        .fk_column("project", "projects")
                        .policies(writable().with_select(PolicyExpr::True)),
                )
                .table(
                    TableSchemaBuilder::new("members")
                        .fk_column("team", "teams")
                        .column("account", ColumnType::Text)
                        .policies(writable().with_select(PolicyExpr::True)),
                )
                .build(),
        ));
        let other = RowUuid::from_bytes([2; 16]);
        let (first, second) = (
            RowUuid::from_bytes([0x31; 16]),
            RowUuid::from_bytes([0x32; 16]),
        );
        let membership = RowUuid::from_bytes([0x41; 16]);
        for row in [project(), other] {
            world.put(
                "projects",
                row,
                BTreeMap::from([("title".to_owned(), text("p"))]),
            );
        }
        let team = |row: RowUuid, of: RowUuid| {
            world.put(
                "teams",
                row,
                BTreeMap::from([("project".to_owned(), Value::Uuid(of.0))]),
            )
        };
        let member_of = |team: RowUuid| {
            world.put(
                "members",
                membership,
                BTreeMap::from([
                    ("team".to_owned(), Value::Uuid(team.0)),
                    ("account".to_owned(), text(&subject(bob()))),
                ]),
            )
        };
        team(first, project());
        team(second, other);
        member_of(first);
        let cut = AsOf::Time(world.later(1_000)).position();
        world.later(1_000);
        let complete = Some(jazz::db::PinnedRead::Complete);
        let answer = pinned_answer(&world, the_project(), cut, complete);
        assert!(!conflicted(&answer), "{answer:?}");
        if team_moves {
            team(first, other);
        }
        member_of(second);
        let answer = pinned_answer(&world, the_project(), cut, complete);
        assert!(conflicted(&answer), "team moves {team_moves}: {answer:?}");
    }
}

/// Docs readable through a grant row of the same table naming the reader
/// (`exists` over its own table). Since the cut Bob's grant moved to
/// Alice; the doc is unchanged. His complete read of it conflicts under
/// every history rule: the grant is evidence in the doc's own table.
#[test]
fn a_complete_read_traces_evidence_in_its_own_table() {
    let doc = RowUuid::from_bytes([0xd1; 16]);
    let grant = RowUuid::from_bytes([0xd2; 16]);
    for history in [
        HistoryPolicy::Omitted,
        HistoryPolicy::None,
        HistoryPolicy::All,
    ] {
        let granted = PolicyExpr::Exists {
            table: "docs".to_owned(),
            condition: Box::new(PolicyExpr::And(vec![
                PolicyExpr::Cmp {
                    column: "doc".to_owned(),
                    op: CmpOp::Eq,
                    value: PolicyValue::SessionRef(vec![
                        "__jazz_outer_row".to_owned(),
                        "id".to_owned(),
                    ]),
                },
                is_me("grantee"),
            ])),
        };
        let world = World::new(compile_schema(
            &SchemaBuilder::new()
                .table(
                    TableSchemaBuilder::new("docs")
                        .column("title", ColumnType::Text)
                        .nullable_fk_column("doc", "docs")
                        .nullable_column("grantee", ColumnType::Text)
                        .policies(
                            writable()
                                .with_select(granted)
                                .with_history(history.clone()),
                        ),
                )
                .build(),
        ));
        world.put(
            "docs",
            doc,
            BTreeMap::from([("title".to_owned(), text("doc"))]),
        );
        let grant_to = |who: AuthorSubject| {
            world.put(
                "docs",
                grant,
                BTreeMap::from([
                    ("title".to_owned(), text("grant")),
                    ("doc".to_owned(), Value::Uuid(doc.0)),
                    ("grantee".to_owned(), text(&subject(who))),
                ]),
            )
        };
        grant_to(bob());
        let cut = AsOf::Time(world.later(1_000)).position();
        world.later(1_000);
        let the_doc = Query::from("docs").filter(eq(col("id"), lit(Value::Uuid(doc.0))));
        let complete = Some(jazz::db::PinnedRead::Complete);
        let answer = pinned_answer(&world, the_doc.clone(), cut, complete);
        assert!(!conflicted(&answer), "{history:?}: {answer:?}");
        grant_to(alice());
        let answer = pinned_answer(&world, the_doc, cut, complete);
        assert!(conflicted(&answer), "{history:?}: {answer:?}");
    }
}

/// Folders readable by their owner or through their parent (`inherits`
/// through their own table). Since the cut the parent went to Alice; the
/// child, someone else's, is unchanged. Bob's complete read of the child
/// conflicts: a parent chain through its own table isn't traced.
#[test]
fn a_complete_read_conflicts_through_a_parent_chain_in_its_own_table() {
    let world = World::new(compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("folders")
                    .column("owner", ColumnType::Text)
                    .nullable_fk_column("parent", "folders")
                    .policies(
                        writable()
                            .with_select(PolicyExpr::Or(vec![
                                is_me("owner"),
                                PolicyExpr::inherits(jazz::tools::Operation::Select, "parent"),
                            ]))
                            .with_history(HistoryPolicy::All),
                    ),
            )
            .build(),
    ));
    let (parent, child) = (
        RowUuid::from_bytes([0xf1; 16]),
        RowUuid::from_bytes([0xf2; 16]),
    );
    let owned_by = |who: &str| BTreeMap::from([("owner".to_owned(), text(who))]);
    world.put("folders", parent, owned_by(&subject(bob())));
    let mut cells = owned_by("carol");
    cells.insert("parent".to_owned(), Value::Uuid(parent.0));
    world.put("folders", child, cells);
    let cut = AsOf::Time(world.later(1_000)).position();
    world.later(1_000);
    world.put("folders", parent, owned_by(&subject(alice())));
    let the_child = Query::from("folders").filter(eq(col("id"), lit(Value::Uuid(child.0))));
    let answer = pinned_answer(&world, the_child, cut, Some(jazz::db::PinnedRead::Complete));
    assert!(conflicted(&answer), "{answer:?}");
}

/// Bob reads the tasks of the project whose title was "draft" at the cut,
/// through a join or a required include. The project's title changed
/// since, and under `readHistory: false` its old version is not his to
/// read: the answer would be short, so it conflicts. (Under the default
/// rule the version is his, and the answer has the task:
/// [`a_transaction_reads_a_join_through_an_edited_parent_at_its_snapshot`].
/// A project edit consulted only by the tasks' policy commits:
/// [`a_complete_read_ships_no_version_of_the_rows_its_policy_reads`].)
#[test]
fn a_complete_read_counts_the_tables_its_query_reads() {
    let through_the_title = tasks().join_via_row_id(
        "projects",
        "project",
        [eq(col("title"), lit(text("draft")))],
    );
    let with_its_project =
        tasks().include_with(jazz::query::Include::new("project").require_includes());
    for query in [through_the_title, with_its_project] {
        let world = World::new(projects_schema(HistoryPolicy::None));
        world.join(bob());
        world.title("draft");
        world.task(1, "write");
        let cut = AsOf::Time(world.later(1_000)).position();
        world.later(1_000);
        let complete = Some(jazz::db::PinnedRead::Complete);
        let answer = pinned_answer(&world, query.clone(), cut, complete);
        assert!(!conflicted(&answer), "{query:?}: {answer:?}");
        world.title("final");
        let answer = pinned_answer(&world, query.clone(), cut, complete);
        assert!(conflicted(&answer), "{query:?}: {answer:?}");
    }
}

/// Tasks all may read; a project only its members, with no history; the
/// members all may read, with history. Bob left the project since the
/// cut. His complete read of the tasks, with their project included or
/// joined through its title, would leave out the project he read at the
/// cut: it conflicts.
#[test]
fn a_complete_read_counts_an_included_or_joined_table() {
    let world = World::new(compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("projects")
                    .column("title", ColumnType::Text)
                    .policies(
                        writable()
                            .with_select(member_exists())
                            .with_history(HistoryPolicy::None),
                    ),
            )
            .table(
                TableSchemaBuilder::new("tasks")
                    .fk_column("project", "projects")
                    .column("title", ColumnType::Text)
                    .policies(writable().with_select(PolicyExpr::True)),
            )
            .table(
                TableSchemaBuilder::new("members")
                    .fk_column("project", "projects")
                    .column("account", ColumnType::Text)
                    .policies(
                        writable()
                            .with_select(PolicyExpr::True)
                            .with_history(HistoryPolicy::All),
                    ),
            )
            .build(),
    ));
    world.join(bob());
    world.title("secret");
    world.task(1, "write");
    let cut = AsOf::Time(world.later(1_000)).position();
    world.later(1_000);
    world.leave(bob());
    for query in [
        tasks().include("project"),
        tasks().join_via_row_id(
            "projects",
            "project",
            [eq(col("title"), lit(text("secret")))],
        ),
    ] {
        let answer = pinned_answer(
            &world,
            query.clone(),
            cut,
            Some(jazz::db::PinnedRead::Complete),
        );
        assert!(conflicted(&answer), "{query:?}: {answer:?}");
    }
}

fn drive_tx<T>(world: &World, client: &Db, future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..50 {
        if let std::task::Poll::Ready(result) = future.as_mut().poll(&mut context) {
            return result;
        }
        world.pump(client);
    }
    panic!("the transaction did not complete");
}

/// Alice's serializable transaction pins its snapshot, her project's
/// title then changes, and she reads its tasks through the title it had:
/// a join or a required include of the project. The read is of the
/// snapshot, so it finds the task (or conflicts), never no task with a
/// commit that is accepted after it.
#[test]
fn a_transaction_reads_a_join_through_an_edited_parent_at_its_snapshot() {
    let through_the_title = tasks().join_via_row_id(
        "projects",
        "project",
        [eq(col("title"), lit(text("draft")))],
    );
    let with_its_project =
        tasks().include_with(jazz::query::Include::new("project").require_includes());
    for query in [through_the_title, with_its_project] {
        let world = World::new(projects_schema(HistoryPolicy::Omitted));
        world.join(alice());
        world.title("draft");
        world.task(1, "write");
        let client = world.client(alice(), 0x02);
        let id = jazz::tools::OpenTransactionId::new();
        block_on(client.begin_serializable(id)).unwrap();
        let tx = client.tx_ref(id);
        let read = |query: &Query| {
            let prepared = client.prepare_query(query).unwrap();
            drive_tx(
                &world,
                &client,
                tx.all_prepared_at(&prepared, false, None, ReadTier::Remote),
            )
        };
        assert_eq!(read(&Query::from("members")).unwrap().len(), 1);
        world.later(1_000);
        world.title("final");
        let found = read(&query);
        let task = BTreeMap::from([
            ("project".to_owned(), Value::Uuid(project().0)),
            ("title".to_owned(), text("new")),
        ]);
        drive_tx(
            &world,
            &client,
            tx.insert("tasks", task, Default::default()),
        )
        .unwrap();
        let commit =
            drive_tx(&world, &client, client.commit_serializable_handle(id)).and_then(|receipt| {
                drive_tx(
                    &world,
                    &client,
                    client.wait_for_transaction(receipt.0, jazz::tx::DurabilityTier::Global),
                )
            });
        match found {
            Ok(rows) if rows.is_empty() => {
                assert!(
                    commit.is_err(),
                    "{query:?}: no task, and the commit was accepted"
                )
            }
            Ok(rows) => assert_eq!(rows.len(), 1, "{query:?}"),
            Err(error) => assert_eq!(error.code, ErrorCode::TransactionConflict, "{query:?}"),
        }
    }
}

/// A complete read checks at most 10,000 rows written since its snapshot,
/// in the tables it checks and their policies' evidence: past that it
/// conflicts unchecked, so no old snapshot costs more. Unrelated projects
/// or members written since count alike.
#[test]
fn a_complete_read_of_an_old_snapshot_conflicts_past_the_write_cap() {
    let message = |answer: &[jazz::db::SyncMessage]| {
        answer.iter().find_map(|msg| match msg {
            jazz::db::SyncMessage::Refused { message, .. } => Some(message.clone()),
            _ => None,
        })
    };
    for table in ["projects", "members"] {
        let world = World::new(projects_schema(HistoryPolicy::None));
        world.join(bob());
        world.title("p");
        let cut = AsOf::Time(world.later(1_000)).position();
        world.later(1_000);
        let write = |n: u32| {
            let id = RowUuid(uuid::Uuid::from_u128(0x7000_0000 + u128::from(n)));
            let cells = match table {
                "projects" => BTreeMap::from([("title".to_owned(), text("other"))]),
                _ => BTreeMap::from([
                    (
                        "project".to_owned(),
                        Value::Uuid(uuid::Uuid::from_bytes([2; 16])),
                    ),
                    ("account".to_owned(), text("somebody else")),
                ]),
            };
            world.put(table, id, cells);
        };
        // Bob's own member row was written before the cut; the project row
        // the other members name, after it.
        world.put(
            "projects",
            RowUuid::from_bytes([2; 16]),
            BTreeMap::from([("title".to_owned(), text("other"))]),
        );
        for n in 0..9_999 {
            write(n);
        }
        let complete = Some(jazz::db::PinnedRead::Complete);
        let answer = pinned_answer(&world, the_project(), cut, complete);
        assert!(!conflicted(&answer), "{table}: {answer:?}");
        write(9_999);
        let answer = pinned_answer(&world, the_project(), cut, complete);
        assert!(conflicted(&answer), "{table}: {answer:?}");
        assert!(
            message(&answer).is_some_and(|text| text.contains("more than 10000 rows")),
            "{table}: {answer:?}"
        );
    }
}

/// Folders readable by their members or as their parent is; items read as
/// their folder is. Bob is a member of the parent folder only.
fn nested_folders_schema() -> JazzSchema {
    let member = PolicyExpr::Exists {
        table: "fmembers".to_owned(),
        condition: Box::new(PolicyExpr::And(vec![
            PolicyExpr::Cmp {
                column: "folder".to_owned(),
                op: CmpOp::Eq,
                value: PolicyValue::SessionRef(vec![
                    "__jazz_outer_row".to_owned(),
                    "id".to_owned(),
                ]),
            },
            is_me("account"),
        ])),
    };
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("folders")
                    .column("title", ColumnType::Text)
                    .nullable_fk_column("parent", "folders")
                    .policies(writable().with_select(PolicyExpr::Or(vec![
                        member,
                        PolicyExpr::inherits(jazz::tools::Operation::Select, "parent"),
                    ]))),
            )
            .table(
                TableSchemaBuilder::new("items")
                    .column("title", ColumnType::Text)
                    .fk_column("folder", "folders")
                    .policies(writable().with_select(PolicyExpr::inherits(
                        jazz::tools::Operation::Select,
                        "folder",
                    ))),
            )
            .table(
                TableSchemaBuilder::new("fmembers")
                    .fk_column("folder", "folders")
                    .column("account", ColumnType::Text)
                    .policies(writable().with_select(PolicyExpr::True)),
            )
            .build(),
    )
}

/// An item in a child folder is Bob's through the parent's membership,
/// along a parent chain the check can't trace: once he leaves after the
/// cut, his complete read of the item conflicts rather than come back
/// short.
#[test]
fn a_complete_read_through_an_untraced_parent_chain_conflicts() {
    use jazz::db::PinnedRead;
    let world = World::new(nested_folders_schema());
    let (parent, child, item, member) = (
        RowUuid::from_bytes([0x41; 16]),
        RowUuid::from_bytes([0x42; 16]),
        RowUuid::from_bytes([0x43; 16]),
        RowUuid::from_bytes([0x44; 16]),
    );
    world.put(
        "folders",
        parent,
        BTreeMap::from([("title".to_owned(), text("parent"))]),
    );
    world.put(
        "folders",
        child,
        BTreeMap::from([
            ("title".to_owned(), text("child")),
            ("parent".to_owned(), Value::Uuid(parent.0)),
        ]),
    );
    world.put(
        "items",
        item,
        BTreeMap::from([
            ("title".to_owned(), text("item")),
            ("folder".to_owned(), Value::Uuid(child.0)),
        ]),
    );
    world.put(
        "fmembers",
        member,
        BTreeMap::from([
            ("folder".to_owned(), Value::Uuid(parent.0)),
            ("account".to_owned(), text(&subject(bob()))),
        ]),
    );
    let cut = AsOf::Time(world.later(1_000)).position();
    let query = Query::from("items").filter(eq(col("id"), lit(Value::Uuid(item.0))));
    let before = pinned_answer(&world, query.clone(), cut, Some(PinnedRead::Complete));
    world.later(1_000);
    world.delete("fmembers", member);
    let after = pinned_answer(&world, query.clone(), cut, Some(PinnedRead::Complete));
    assert!(!conflicted(&before), "{before:?}");
    assert!(conflicted(&after), "{after:?}");
}
/// Projects readable by their owner, tasks by their project. Since the
/// cut the project went to Alice; its tasks are unchanged. The parent row
/// written since is the tasks' evidence: Bob's complete read of them
/// conflicts.
#[test]
fn a_complete_read_traces_a_parent_written_since_the_cut() {
    let world = World::new(compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("projects")
                    .column("owner", ColumnType::Text)
                    .policies(writable().with_select(is_me("owner"))),
            )
            .table(
                TableSchemaBuilder::new("tasks")
                    .fk_column("project", "projects")
                    .column("title", ColumnType::Text)
                    .policies(writable().with_select(PolicyExpr::inherits(
                        jazz::tools::Operation::Select,
                        "project",
                    ))),
            )
            .build(),
    ));
    let owned_by = |who: AuthorSubject| BTreeMap::from([("owner".to_owned(), text(&subject(who)))]);
    world.put("projects", project(), owned_by(bob()));
    world.task(1, "write");
    let cut = AsOf::Time(world.later(1_000)).position();
    world.later(1_000);
    let complete = Some(jazz::db::PinnedRead::Complete);
    let answer = pinned_answer(&world, tasks(), cut, complete);
    assert!(!conflicted(&answer), "{answer:?}");
    world.put("projects", project(), owned_by(alice()));
    let answer = pinned_answer(&world, tasks(), cut, complete);
    assert!(conflicted(&answer), "{answer:?}");
}

/// Alice reads notes live as they are now, and Bob as of a snapshot, in
/// one tick. One commit wrote note 9 on two branches; the second was
/// edited after the snapshot, so its version there is history. Bob's
/// lookup reads history for it; one shared with Alice's, which finds the
/// first branch's current image and stops, would not.
#[test]
fn a_live_read_as_of_a_snapshot_looks_up_its_own_branched_versions() {
    use jazz::protocol::ReadViewSourceSpec;
    let world = World::new(branched_schema());
    let note = RowUuid::from_bytes([9; 16]);
    let tx = jazz::tools::OpenTransactionId::new();
    block_on(world.server.begin_mergeable(tx)).unwrap();
    for (n, title) in [(1, "first"), (2, "second")] {
        block_on(world.server.tx_ref(tx).insert(
            "notes",
            BTreeMap::from([("title".to_owned(), text(title))]),
            jazz::db::InsertOptions {
                row_id: Some(note),
                target: jazz::db::ExactWriteTarget::Branch(branch(n)),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    block_on(world.server.commit_mergeable_handle(tx)).unwrap();
    let snapshot = block_on(world.server.capture_snapshot()).unwrap();
    block_on(world.server.update(
        "notes",
        note,
        BTreeMap::from([("title".to_owned(), text("second, edited"))]),
        jazz::db::UpdateOptions {
            target: jazz::db::WriteTarget::BranchView {
                head: branch(2),
                base: None,
            },
            ..Default::default()
        },
    ))
    .unwrap();
    let mut hers = live_read(&world, alice(), Query::from("notes"));
    let (mut his, endpoint) = jazz::db::duplex();
    world.server.accept_subscriber(endpoint, bob()).unwrap();
    his.send(jazz::db::SyncMessage::Read {
        id: 1,
        query: Box::new(Query::from("notes")),
        binding: Default::default(),
        include_deleted: false,
        tier: ReadTier::Remote,
        wait: None,
        view: Box::new(ReadViewSourceSpec::Snapshot { snapshot }),
        since: None,
        span: jazz::db::ReadSpan::Live,
    })
    .unwrap();
    block_on(world.server.tick()).unwrap();
    let (hers, his) = (sent_texts(&mut *hers), sent_texts(&mut *his));
    assert!(hers.contains(&"second, edited".to_owned()), "{hers:?}");
    assert!(his.contains(&"first".to_owned()), "{his:?}");
    assert!(his.contains(&"second".to_owned()), "{his:?}");
}

/// The tasks of the project titled "draft", as a relation: the tasks
/// joined to their project, filtered by its title, as the tasks' rows.
fn tasks_through_a_relation() -> Query {
    use jazz::query::RelationQuery;
    use jazz::tools::public_schema::{
        RelationCmpOp, RelationColumnRef, RelationExpr, RelationJoinCondition, RelationJoinKind,
        RelationPredicate, RelationProjectColumn, RelationProjectExpr, RelationRowIdRef,
        RelationValueRef,
    };
    let column = |scope: &str, name: &str| RelationColumnRef {
        scope: Some(scope.to_owned()),
        column: name.to_owned(),
    };
    let scan = |table: &str, alias: &str| {
        Box::new(RelationExpr::TableScan {
            table: table.into(),
            alias: Some(alias.to_owned()),
        })
    };
    let mut query = tasks();
    query.relation = Some(RelationQuery {
        rel: RelationExpr::Project {
            input: Box::new(RelationExpr::Filter {
                input: Box::new(RelationExpr::Join {
                    left: scan("tasks", "t"),
                    right: scan("projects", "p"),
                    on: vec![RelationJoinCondition {
                        left: column("t", "project"),
                        right: column("p", "id"),
                    }],
                    join_kind: RelationJoinKind::Inner,
                }),
                predicate: RelationPredicate::Cmp {
                    left: column("p", "title"),
                    op: RelationCmpOp::Eq,
                    right: RelationValueRef::literal(jazz::tools::Value::Text("draft".into())),
                },
            }),
            columns: std::iter::once(RelationProjectColumn {
                alias: "id".to_owned(),
                expr: RelationProjectExpr::RowId(RelationRowIdRef::Current),
            })
            .chain(["project", "title"].map(|name| RelationProjectColumn {
                alias: name.to_owned(),
                expr: RelationProjectExpr::Column(column("t", name)),
            }))
            .collect(),
        },
    });
    query
}

/// Under `readHistory: false`, Bob's complete read of the tasks flat-joined
/// to their project, or read through a relation joining it, after
/// the project's title changed since the cut: the project's version at the
/// cut is no longer his to read, so it conflicts.
#[test]
fn a_complete_read_counts_flat_joined_and_relation_tables() {
    for query in [
        tasks().flat_join("projects", "tasks.project", "projects.id"),
        tasks_through_a_relation(),
    ] {
        let world = World::new(projects_schema(HistoryPolicy::None));
        world.join(bob());
        world.title("draft");
        world.task(1, "write");
        let cut = AsOf::Time(world.later(1_000)).position();
        world.later(1_000);
        let complete = Some(jazz::db::PinnedRead::Complete);
        let answer = pinned_answer(&world, query.clone(), cut, complete);
        assert!(!conflicted(&answer), "{query:?}: {answer:?}");
        world.title("final");
        let answer = pinned_answer(&world, query.clone(), cut, complete);
        assert!(conflicted(&answer), "{query:?}: {answer:?}");
    }
}

/// Teams named "leaf" gathered up to their parents, through their own
/// parent column or a table of edges.
fn gathered_teams(edges: bool) -> (World, Query) {
    let open = || writable().with_select(PolicyExpr::True);
    let world = World::new(compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("teams")
                    .column("name", ColumnType::Text)
                    .nullable_fk_column("parent_id", "teams")
                    .policies(open()),
            )
            .table(
                TableSchemaBuilder::new("team_edges")
                    .fk_column("child_team", "teams")
                    .fk_column("parent_team", "teams")
                    .policies(open()),
            )
            .build(),
    ));
    let (root, leaf) = (
        RowUuid::from_bytes([0xb1; 16]),
        RowUuid::from_bytes([0xb2; 16]),
    );
    world.put(
        "teams",
        root,
        BTreeMap::from([("name".to_owned(), text("root"))]),
    );
    world.put(
        "teams",
        leaf,
        BTreeMap::from([
            ("name".to_owned(), text("leaf")),
            ("parent_id".to_owned(), Value::Uuid(root.0)),
        ]),
    );
    world.put(
        "team_edges",
        RowUuid::from_bytes([0xb3; 16]),
        BTreeMap::from([
            ("child_team".to_owned(), Value::Uuid(leaf.0)),
            ("parent_team".to_owned(), Value::Uuid(root.0)),
        ]),
    );
    let step = if edges {
        jazz::query::Gather::from("team_edges")
            .where_current("child_team")
            .hop_to("parent_team")
    } else {
        jazz::query::Gather::from("teams")
            .where_current("id")
            .hop_to("parent_id")
    };
    let query = Query::from("teams")
        .filter(eq(col("name"), lit(text("leaf"))))
        .gather(step.max_depth(10));
    (world, query)
}

/// Bob's serializable transaction, on his client or a tab through it as
/// its worker, reads the gathered teams: first, after another read pinned
/// its snapshot, or after that and the leaf's parent link (its column, or
/// its edge) was removed since. Each read is of the snapshot, judged by
/// the upstream's listing rather than a walk of the edges a store holds
/// today: both teams, and a commit after a change since conflicts. Never
/// one team with an accepted commit.
#[test]
fn a_transaction_reads_a_gather_at_its_snapshot() {
    fn drive<T>(world: &World, stores: &BobsStores, future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..80 {
            if let std::task::Poll::Ready(result) = future.as_mut().poll(&mut context) {
                return result;
            }
            stores.tick(world);
        }
        panic!("the transaction did not complete");
    }
    for through_worker in [false, true] {
        for edges in [false, true] {
            for case in ["first read", "follow-up", "detached since the pin"] {
                let (world, gathered) = gathered_teams(edges);
                let stores = BobsStores::open(&world, through_worker);
                let db = stores.reader();
                let id = jazz::tools::OpenTransactionId::new();
                block_on(db.begin_serializable(id)).unwrap();
                let tx = db.tx_ref(id);
                let read = |query: &Query| {
                    let prepared = db.prepare_query(query).unwrap();
                    drive(
                        &world,
                        &stores,
                        tx.all_prepared_at(&prepared, false, None, ReadTier::Remote),
                    )
                    .map(|rows| rows.len())
                };
                if case != "first read" {
                    let root = Query::from("teams").filter(eq(col("name"), lit(text("root"))));
                    assert_eq!(read(&root).unwrap(), 1);
                }
                let changed = case == "detached since the pin";
                if changed {
                    world.later(1_000);
                    if edges {
                        world.delete("team_edges", RowUuid::from_bytes([0xb3; 16]));
                    } else {
                        world.put(
                            "teams",
                            RowUuid::from_bytes([0xb2; 16]),
                            BTreeMap::from([("parent_id".to_owned(), Value::Nullable(None))]),
                        );
                    }
                    stores.tick(&world);
                }
                let found = read(&gathered);
                let commit = drive(&world, &stores, async {
                    let receipt = db.commit_serializable_handle(id).await?;
                    db.wait_for_transaction(receipt.0, jazz::tx::DurabilityTier::Global)
                        .await
                });
                let label = format!("worker {through_worker}, edges {edges}, {case}");
                match found {
                    Ok(teams) => {
                        assert_eq!(teams, 2, "{label}");
                        assert_eq!(commit.is_err(), changed, "{label}: {commit:?}");
                    }
                    Err(error) => {
                        assert!(changed, "{label}: {error:?}");
                        assert_eq!(error.code, ErrorCode::TransactionConflict, "{label}");
                    }
                }
            }
        }
    }
}

/// Projects readable by their members, under `history`; tasks and members
/// readable by all, so a task's project is reached only as its support.
fn open_tasks_schema(history: HistoryPolicy) -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("projects")
                    .column("title", ColumnType::Text)
                    .policies(
                        writable()
                            .with_select(member_exists())
                            .with_history(history),
                    ),
            )
            .table(
                TableSchemaBuilder::new("tasks")
                    .fk_column("project", "projects")
                    .column("title", ColumnType::Text)
                    .policies(writable().with_select(PolicyExpr::True)),
            )
            .table(
                TableSchemaBuilder::new("members")
                    .fk_column("project", "projects")
                    .column("account", ColumnType::Text)
                    .policies(writable().with_select(PolicyExpr::True)),
            )
            .build(),
    )
}

/// The project titles a pinned answer sends.
fn project_titles_sent(answer: &[jazz::db::SyncMessage]) -> Vec<String> {
    let mut sent: Vec<String> = answer
        .iter()
        .filter_map(|message| match message {
            jazz::db::SyncMessage::Rows { images, .. } => Some(images),
            _ => None,
        })
        .flatten()
        .filter(|image| image.id == *project().0.as_bytes())
        .flat_map(|image| &image.cells)
        .filter_map(|(_, cell)| match cell {
            jazz::db::SyncCell::Text(value) => Some(String::from_utf8_lossy(value).into_owned()),
            _ => None,
        })
        .filter(|title| title == "draft" || title == "final")
        .collect();
    sent.sort();
    sent
}

/// A pinned answer ships a task's project, reached through an include or
/// a join, as of the snapshot only as far as Bob may have it: the version
/// there if he could read it then and the history rule lets him have it
/// now, the current one if he can read it now. Each history rule, each
/// membership story, each pinned mode.
#[test]
fn a_pinned_answers_support_rows_follow_the_readers_access() {
    use jazz::db::PinnedRead;
    // (story, member at the cut, leaves after, joins after, edited after)
    let stories = [
        (
            "never a member, project edited since",
            false,
            false,
            false,
            true,
        ),
        ("member at the cut, left since", true, true, false, false),
        (
            "member at the cut, left, then edited",
            true,
            true,
            false,
            true,
        ),
        (
            "joined after the cut, edited before",
            false,
            false,
            true,
            true,
        ),
        ("member throughout, edited since", true, false, false, true),
    ];
    let mut leaks = Vec::new();
    for history in [
        HistoryPolicy::None,
        HistoryPolicy::Omitted,
        HistoryPolicy::All,
    ] {
        for (story, member, leaves, joins, edited) in stories {
            for query in [
                tasks().include("project"),
                tasks().join_via_row_id("projects", "project", std::iter::empty()),
            ] {
                for mode in [None, Some(PinnedRead::Past), Some(PinnedRead::Complete)] {
                    let world = World::new(open_tasks_schema(history.clone()));
                    world.join(alice());
                    if member {
                        world.join(bob());
                    }
                    world.title("draft");
                    world.task(1, "task");
                    let cut = AsOf::Time(world.later(1_000)).position();
                    world.later(1_000);
                    if leaves {
                        world.leave(bob());
                    }
                    if edited {
                        world.later(1_000);
                        world.title("final");
                    }
                    if joins {
                        world.later(1_000);
                        world.join(bob());
                    }
                    let now = (member && !leaves) || joins;
                    let then = member
                        && match (edited, &history) {
                            (false, _) => now,
                            (true, HistoryPolicy::None) => false,
                            (true, HistoryPolicy::All) => true,
                            (true, _) => now,
                        };
                    let allowed = |title: &str| match title {
                        "draft" => then || (!edited && now),
                        _ => edited && now,
                    };
                    let sent =
                        project_titles_sent(&pinned_answer(&world, query.clone(), cut, mode));
                    if let Some(title) = sent.iter().find(|title| !allowed(title)) {
                        leaks.push(format!(
                            "{history:?}, {story}, {mode:?}, {query:?}: {title}"
                        ));
                    }
                }
            }
        }
    }
    assert!(leaks.is_empty(), "sent what Bob may not have: {leaks:#?}");
}

/// Projects, their tasks and the tasks' notes, all readable by everyone.
fn noted_tasks_schema() -> JazzSchema {
    let open = || writable().with_select(PolicyExpr::True);
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("projects")
                    .column("title", ColumnType::Text)
                    .policies(open()),
            )
            .table(
                TableSchemaBuilder::new("tasks")
                    .fk_column("project", "projects")
                    .column("title", ColumnType::Text)
                    .policies(open()),
            )
            .table(
                TableSchemaBuilder::new("notes")
                    .fk_column("task", "tasks")
                    .column("body", ColumnType::Text)
                    .policies(open()),
            )
            .build(),
    )
}

fn note_row() -> RowUuid {
    RowUuid::from_bytes([0xc1; 16])
}

fn note(world: &World, body: &str) {
    world.put(
        "notes",
        note_row(),
        BTreeMap::from([
            (
                "task".to_owned(),
                Value::Uuid(RowUuid::from_bytes([0x71; 16]).0),
            ),
            ("body".to_owned(), text(body)),
        ]),
    );
}

/// Alice's transaction pins its snapshot, a note then changes, and she
/// reads the projects with a task that has a note as it was: a join
/// nested in a join. The nested rows are read at the snapshot too, so she
/// finds the project (or conflicts), never no project with an accepted
/// commit.
#[test]
fn a_transaction_reads_a_nested_join_at_its_snapshot() {
    let noted = Query::from("notes").filter(eq(col("body"), lit(text("draft"))));
    let with_a_note = Query::from("tasks")
        .join_via("notes", "task", noted.filters.clone())
        .joins
        .remove(0);
    let query =
        Query::from("projects").join_via_with_nested_joins("tasks", "project", [], [with_a_note]);
    let world = World::new(noted_tasks_schema());
    world.title("project");
    world.task(1, "task");
    note(&world, "draft");
    let client = world.client(alice(), 0x02);
    let id = jazz::tools::OpenTransactionId::new();
    block_on(client.begin_serializable(id)).unwrap();
    let tx = client.tx_ref(id);
    let read = |query: &Query| {
        let prepared = client.prepare_query(query).unwrap();
        drive_tx(
            &world,
            &client,
            tx.all_prepared_at(&prepared, false, None, ReadTier::Remote),
        )
    };
    assert_eq!(read(&Query::from("tasks")).unwrap().len(), 1);
    world.later(1_000);
    note(&world, "final");
    let found = read(&query);
    let commit =
        drive_tx(&world, &client, client.commit_serializable_handle(id)).and_then(|receipt| {
            drive_tx(
                &world,
                &client,
                client.wait_for_transaction(receipt.0, jazz::tx::DurabilityTier::Global),
            )
        });
    match found {
        Ok(rows) if rows.is_empty() => {
            assert!(commit.is_err(), "no project, and the commit was accepted")
        }
        Ok(rows) => assert_eq!(rows.len(), 1),
        Err(error) => assert_eq!(error.code, ErrorCode::TransactionConflict),
    }
}

/// The versions of the first task's note a pinned answer sends with
/// content, not as deleted.
fn notes_sent(answer: &[jazz::db::SyncMessage]) -> usize {
    answer
        .iter()
        .filter_map(|message| match message {
            jazz::db::SyncMessage::Rows { images, .. } => Some(images),
            _ => None,
        })
        .flatten()
        .filter(|image| image.id == *note_row().0.as_bytes() && !image.deleted)
        .count()
}

/// A pinned answer walks a join's rows as of the snapshot. The project
/// is found through its live task's note; its other task was deleted
/// before the snapshot, so that task is not one of its rows there, and
/// the note it had, deleted since, is not shipped as it was then.
#[test]
fn a_pinned_answer_skips_support_rows_deleted_at_its_snapshot() {
    let with_a_note = Query::from("tasks")
        .join_via("notes", "task", [])
        .joins
        .remove(0);
    let query =
        Query::from("projects").join_via_with_nested_joins("tasks", "project", [], [with_a_note]);
    for deleted in [false, true] {
        let world = World::new(noted_tasks_schema());
        world.title("project");
        world.task(1, "task");
        note(&world, "draft");
        world.task(2, "kept");
        world.put(
            "notes",
            RowUuid::from_bytes([0xc2; 16]),
            BTreeMap::from([
                (
                    "task".to_owned(),
                    Value::Uuid(RowUuid::from_bytes([0x72; 16]).0),
                ),
                ("body".to_owned(), text("kept")),
            ]),
        );
        world.later(1_000);
        if deleted {
            world.delete("tasks", RowUuid::from_bytes([0x71; 16]));
        }
        let cut = AsOf::Time(world.later(1_000)).position();
        world.later(1_000);
        world.delete("notes", note_row());
        let answer = pinned_answer(
            &world,
            query.clone(),
            cut,
            Some(jazz::db::PinnedRead::Complete),
        );
        assert_eq!(
            notes_sent(&answer) > 0,
            !deleted,
            "deleted {deleted}: {answer:?}"
        );
    }
}

/// A member's pinned answer through an include or a join of the project,
/// edited since the snapshot, carries each version of it once: the one
/// at the snapshot and the current one.
#[test]
fn a_pinned_answer_ships_each_support_version_once() {
    for query in [
        tasks().include("project"),
        tasks().join_via_row_id("projects", "project", std::iter::empty()),
    ] {
        let world = World::new(open_tasks_schema(HistoryPolicy::Omitted));
        world.join(bob());
        world.title("draft");
        world.task(1, "task");
        let cut = AsOf::Time(world.later(1_000)).position();
        world.later(1_000);
        world.title("final");
        let answer = pinned_answer(
            &world,
            query.clone(),
            cut,
            Some(jazz::db::PinnedRead::Complete),
        );
        assert_eq!(
            project_titles_sent(&answer),
            ["draft", "final"],
            "{query:?}: {answer:?}"
        );
    }
}

/// The message of a refused pinned answer.
fn refusal(answer: &[jazz::db::SyncMessage]) -> Option<String> {
    answer.iter().find_map(|message| match message {
        jazz::db::SyncMessage::Refused { message, .. } => Some(message.clone()),
        _ => None,
    })
}

/// A complete read of a snapshot more than 60 seconds old on the
/// server's clock conflicts unchecked once any commit has followed it;
/// within that it is checked. Rewriting a row keeps nothing alive: the
/// snapshot's age is its own. A snapshot nothing has followed is current
/// however old its position, so a database nobody wrote to commits; once
/// a write follows it, it conflicts, and the retry pins at that write.
#[test]
fn a_complete_read_of_a_snapshot_older_than_a_minute_conflicts() {
    let complete = Some(jazz::db::PinnedRead::Complete);
    let other = |world: &World, title: &str| {
        world.put(
            "projects",
            RowUuid::from_bytes([2; 16]),
            BTreeMap::from([("title".to_owned(), text(title))]),
        )
    };
    let start = || {
        let world = World::new(projects_schema(HistoryPolicy::None));
        world.join(bob());
        world.title("p");
        let cut = AsOf::Time(world.later(1_000)).position();
        (world, cut)
    };
    for (age, conflicts) in [(59_000, false), (61_000, true)] {
        let (world, cut) = start();
        world.later(1);
        other(&world, "other");
        world.later(age - 1);
        let answer = pinned_answer(&world, the_project(), cut, complete);
        assert_eq!(conflicted(&answer), conflicts, "{age}: {answer:?}");
        if conflicts {
            assert!(
                refusal(&answer).is_some_and(|text| text.contains("more than 60 seconds old")),
                "{answer:?}"
            );
        }
    }
    // Another row rewritten every 30 seconds for 10 minutes.
    let (world, cut) = start();
    for n in 0..20 {
        world.later(30_000);
        other(&world, &format!("other {n}"));
    }
    let answer = pinned_answer(&world, the_project(), cut, complete);
    assert!(conflicted(&answer), "rewritten for 10 minutes: {answer:?}");
    // A quiet hour, then a write.
    let (world, cut) = start();
    world.later(3_600_000);
    let answer = pinned_answer(&world, the_project(), cut, complete);
    assert!(!conflicted(&answer), "a quiet hour: {answer:?}");
    other(&world, "other");
    let answer = pinned_answer(&world, the_project(), cut, complete);
    assert!(
        conflicted(&answer),
        "a quiet hour, then a write: {answer:?}"
    );
    let fresh = AsOf::Time(world.now()).position();
    let answer = pinned_answer(&world, the_project(), fresh, complete);
    assert!(!conflicted(&answer), "the retry: {answer:?}");
}

/// Any membership grants every project: evidence not keyed to the row.
/// Once Bob's membership changed since the snapshot, every project can
/// have moved, and those rows count against the same 10,000 as writes:
/// a table of more conflicts unchecked rather than checking each.
#[test]
fn a_complete_read_caps_the_rows_unkeyed_evidence_can_have_moved() {
    let any_member = PolicyExpr::Exists {
        table: "members".to_owned(),
        condition: Box::new(is_me("account")),
    };
    for (others, conflicts) in [(9_000u32, false), (10_000, true)] {
        let world = World::new(projects_schema_with(
            HistoryPolicy::Omitted,
            any_member.clone(),
        ));
        world.join(bob());
        world.title("p");
        for n in 0..others {
            world.put(
                "projects",
                RowUuid(uuid::Uuid::from_u128(0x7000_0000 + u128::from(n))),
                BTreeMap::from([("title".to_owned(), text("other"))]),
            );
        }
        let cut = AsOf::Time(world.later(1_000)).position();
        world.later(1_000);
        world.put(
            "members",
            RowUuid::from_bytes([0x98; 16]),
            BTreeMap::from([
                ("project".to_owned(), Value::Uuid(project().0)),
                ("account".to_owned(), text(&subject(bob()))),
            ]),
        );
        let answer = pinned_answer(
            &world,
            the_project(),
            cut,
            Some(jazz::db::PinnedRead::Complete),
        );
        assert_eq!(conflicted(&answer), conflicts, "{others}: {answer:?}");
        if conflicts {
            assert!(
                refusal(&answer).is_some_and(|text| text.contains("more than 10000 rows")),
                "{answer:?}"
            );
        }
    }
}

/// The step of [`gathered_teams`]' gather: the parent column, or the
/// table of edges.
fn gather_step(edges: bool) -> jazz::query::Gather {
    if edges {
        jazz::query::Gather::from("team_edges")
            .where_current("child_team")
            .hop_to("parent_team")
    } else {
        jazz::query::Gather::from("teams")
            .where_current("id")
            .hop_to("parent_id")
    }
    .max_depth(10)
}

/// Links `child` to `parent`: its parent column, or edge row `edge`.
fn link_teams(world: &World, edges: bool, edge: u8, child: RowUuid, parent: RowUuid) {
    if edges {
        world.put(
            "team_edges",
            RowUuid::from_bytes([edge; 16]),
            BTreeMap::from([
                ("child_team".to_owned(), Value::Uuid(child.0)),
                ("parent_team".to_owned(), Value::Uuid(parent.0)),
            ]),
        );
    } else {
        world.put(
            "teams",
            child,
            BTreeMap::from([("parent_id".to_owned(), Value::Uuid(parent.0))]),
        );
    }
}

fn names_of(rows: &[CurrentRow]) -> Vec<String> {
    let mut names: Vec<String> = rows
        .iter()
        .filter_map(
            |row| match row.cells().find(|(cell, _)| *cell == "name")?.1 {
                Some(Value::String(name)) => Some(name.clone()),
                _ => None,
            },
        )
        .collect();
    names.sort();
    names
}

/// Bob's transaction, on his client or a tab through its worker, reads
/// the root team (or, `all`, every team and edge), pinning its snapshot;
/// `since` happens on
/// the server, the transaction stages `staged`, then reads the gathered
/// leaf teams and commits. What it read, and whether the commit went in.
fn gather_in_a_transaction(
    through_worker: bool,
    edges: bool,
    all: bool,
    name: &str,
    since: impl Fn(&World),
    staged: impl Fn(&jazz::db::TxRef<'_>),
) -> (Result<Vec<String>, ErrorCode>, bool) {
    fn drive<T>(world: &World, stores: &BobsStores, future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..80 {
            if let std::task::Poll::Ready(result) = future.as_mut().poll(&mut context) {
                return result;
            }
            stores.tick(world);
        }
        panic!("the transaction did not complete");
    }
    let (world, _) = gathered_teams(edges);
    let gathered = Query::from("teams")
        .filter(eq(col("name"), lit(text(name))))
        .gather(gather_step(edges));
    let stores = BobsStores::open(&world, through_worker);
    let db = stores.reader();
    let id = jazz::tools::OpenTransactionId::new();
    block_on(db.begin_serializable(id)).unwrap();
    let tx = db.tx_ref(id);
    let read = |query: &Query| {
        let prepared = db.prepare_query(query).unwrap();
        drive(
            &world,
            &stores,
            tx.all_prepared_at(&prepared, false, None, ReadTier::Remote),
        )
    };
    if all {
        assert!(!read(&Query::from("teams")).unwrap().is_empty());
        read(&Query::from("team_edges")).unwrap();
    } else {
        let root = Query::from("teams").filter(eq(col("name"), lit(text("root"))));
        assert_eq!(read(&root).unwrap().len(), 1);
    }
    world.later(1_000);
    since(&world);
    stores.tick(&world);
    staged(&tx);
    let found = read(&gathered)
        .map(|rows| names_of(&rows))
        .map_err(|error| error.code);
    let committed = drive(&world, &stores, async {
        let receipt = db.commit_serializable_handle(id).await?;
        db.wait_for_transaction(receipt.0, jazz::tx::DurabilityTier::Global)
            .await
    })
    .is_ok();
    (found, committed)
}

/// A transaction's gather reads the closure at its snapshot, walked over
/// the edges there and its own staged writes: a link it removed itself is
/// gone, one removed by others since is not, and a commit after a change
/// to the closure since conflicts. On a client and through a worker,
/// through the parent column and through a table of edges.
#[test]
fn a_transactions_gather_reads_its_snapshot_and_its_own_writes() {
    let (root, leaf) = (
        RowUuid::from_bytes([0xb1; 16]),
        RowUuid::from_bytes([0xb2; 16]),
    );
    let (top, other) = (
        RowUuid::from_bytes([0xb5; 16]),
        RowUuid::from_bytes([0xb6; 16]),
    );
    let named = |world: &World, id: RowUuid, name: &str| {
        world.put(
            "teams",
            id,
            BTreeMap::from([("name".to_owned(), text(name))]),
        );
    };
    let both = || Ok(vec!["leaf".to_owned(), "root".to_owned()]);
    for through_worker in [false, true] {
        for edges in [false, true] {
            let nothing = |_: &jazz::db::TxRef<'_>| {};
            type Case = (
                &'static str,
                &'static str,
                Box<dyn Fn(&World)>,
                Result<Vec<String>, ErrorCode>,
                bool,
            );
            let cases: Vec<Case> = vec![
                ("nothing since", "leaf", Box::new(|_| {}), both(), true),
                (
                    "an unrelated team since",
                    "leaf",
                    Box::new(move |w| named(w, other, "other")),
                    both(),
                    true,
                ),
                (
                    "the root got a parent since",
                    "leaf",
                    Box::new(move |w| {
                        named(w, top, "top");
                        link_teams(w, edges, 0xb7, root, top);
                    }),
                    both(),
                    false,
                ),
                (
                    "the root renamed since",
                    "leaf",
                    Box::new(move |w| named(w, root, "renamed")),
                    both(),
                    false,
                ),
                (
                    "the root deleted since",
                    "leaf",
                    Box::new(move |w| w.delete("teams", root)),
                    both(),
                    false,
                ),
                (
                    "another leaf since",
                    "leaf",
                    Box::new(move |w| named(w, other, "leaf")),
                    both(),
                    false,
                ),
                (
                    "a matching team since",
                    "ghost",
                    Box::new(move |w| {
                        named(w, other, "ghost");
                        link_teams(w, edges, 0xb7, other, root);
                    }),
                    Ok(Vec::new()),
                    false,
                ),
            ];
            for (case, name, since, read, commits) in cases {
                let label = format!("worker {through_worker}, edges {edges}, {case}");
                let got =
                    gather_in_a_transaction(through_worker, edges, false, name, since, nothing);
                assert_eq!(got, (read, commits), "{label}");
            }
            let detached = gather_in_a_transaction(
                through_worker,
                edges,
                true,
                "leaf",
                |_| {},
                |tx| {
                    if edges {
                        block_on(tx.delete(
                            "team_edges",
                            RowUuid::from_bytes([0xb3; 16]),
                            Default::default(),
                        ))
                        .unwrap();
                    } else {
                        block_on(tx.update(
                            "teams",
                            leaf,
                            BTreeMap::from([("parent_id".to_owned(), Value::Nullable(None))]),
                            Default::default(),
                        ))
                        .unwrap();
                    }
                },
            );
            assert_eq!(
                detached,
                (Ok(vec!["leaf".to_owned()]), true),
                "worker {through_worker}, edges {edges}: the transaction detached the leaf"
            );
        }
    }
}

/// Documents reachable through a team's access row and the team edges
/// above it: not a gather, whose closure is its own rows. A pinned read
/// of them would need each hop's version at the cut: it is refused by
/// name, in either mode, never answered short.
#[test]
fn a_pinned_read_through_a_reachability_other_than_a_gather_is_refused() {
    let open = || writable().with_select(PolicyExpr::True);
    let world = World::new(compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("teams")
                    .column("name", ColumnType::Text)
                    .policies(open()),
            )
            .table(
                TableSchemaBuilder::new("documents")
                    .column("title", ColumnType::Text)
                    .policies(open()),
            )
            .table(
                TableSchemaBuilder::new("access")
                    .fk_column("document", "documents")
                    .fk_column("team", "teams")
                    .policies(open()),
            )
            .table(
                TableSchemaBuilder::new("team_edges")
                    .fk_column("member", "teams")
                    .fk_column("parent", "teams")
                    .policies(open()),
            )
            .build(),
    ));
    let (team, document) = (
        RowUuid::from_bytes([0xa2; 16]),
        RowUuid::from_bytes([0xa0; 16]),
    );
    world.put(
        "teams",
        team,
        BTreeMap::from([("name".to_owned(), text("team"))]),
    );
    world.put(
        "documents",
        document,
        BTreeMap::from([("title".to_owned(), text("doc"))]),
    );
    world.put(
        "access",
        RowUuid::from_bytes([0xa1; 16]),
        BTreeMap::from([
            ("document".to_owned(), Value::Uuid(document.0)),
            ("team".to_owned(), Value::Uuid(team.0)),
        ]),
    );
    let cut = AsOf::Time(world.later(1_000)).position();
    world.later(1_000);
    let reachable = Query::from("documents").reachable_via(
        "access",
        "document",
        "team",
        lit(Value::Uuid(team.0)),
        "team_edges",
        "member",
        "parent",
        [],
    );
    for mode in [jazz::db::PinnedRead::Past, jazz::db::PinnedRead::Complete] {
        let answer = pinned_answer(&world, reachable.clone(), cut, Some(mode));
        assert!(
            answer.iter().any(|msg| matches!(
                msg,
                jazz::db::SyncMessage::Refused { code: ErrorCode::Query, message, .. }
                    if message.contains("through a reachability other than a gather")
            )),
            "{mode:?}: {answer:?}"
        );
    }
}

/// After two quiet minutes Bob's transaction pins its snapshot, someone
/// writes a second later, and the transaction reads again after each of
/// `waits`, on his client or a tab through its worker. Whether its last
/// read was answered, or conflicted (the earlier ones must be answered).
fn read_after_a_quiet_spell(through_worker: bool, waits: &[u64]) -> Result<usize, ErrorCode> {
    fn drive<T>(world: &World, stores: &BobsStores, future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..80 {
            if let std::task::Poll::Ready(result) = future.as_mut().poll(&mut context) {
                return result;
            }
            stores.tick(world);
        }
        panic!("the transaction did not complete");
    }
    let world = World::new(projects_schema(HistoryPolicy::None));
    world.join(bob());
    world.title("p");
    world.later(120_000);
    let stores = BobsStores::open(&world, through_worker);
    let db = stores.reader();
    let id = jazz::tools::OpenTransactionId::new();
    block_on(db.begin_serializable(id)).unwrap();
    let tx = db.tx_ref(id);
    let read = || {
        let prepared = db.prepare_query(&the_project()).unwrap();
        drive(
            &world,
            &stores,
            tx.all_prepared_at(&prepared, false, None, ReadTier::Remote),
        )
        .map(|rows| rows.len())
        .map_err(|error| error.code)
    };
    assert_eq!(read(), Ok(1));
    world.later(1_000);
    world.put(
        "projects",
        RowUuid::from_bytes([2; 16]),
        BTreeMap::from([("title".to_owned(), text("other"))]),
    );
    stores.tick(&world);
    let (last, earlier) = waits.split_last().unwrap();
    for wait in earlier {
        world.later(*wait);
        assert_eq!(read(), Ok(1), "after {wait} ms");
    }
    world.later(*last);
    read()
}

/// A snapshot's age runs from when it was served to the transaction, not
/// from the last write before it: after a quiet spell, a write a second
/// after the pin leaves a read a second later answered, and one more
/// than a minute later conflicts, even after a read in between (which
/// doesn't serve the snapshot afresh). A tab's snapshot is its worker's.
#[test]
fn a_snapshot_ages_from_when_it_was_served() {
    for through_worker in [false, true] {
        assert_eq!(
            read_after_a_quiet_spell(through_worker, &[1_000]),
            Ok(1),
            "worker {through_worker}, a second later"
        );
        assert_eq!(
            read_after_a_quiet_spell(through_worker, &[61_000]),
            Err(ErrorCode::TransactionConflict),
            "worker {through_worker}, a minute later"
        );
        assert_eq!(
            read_after_a_quiet_spell(through_worker, &[30_000, 31_000]),
            Err(ErrorCode::TransactionConflict),
            "worker {through_worker}, half a minute later and again"
        );
    }
}

fn guard_row(who: AuthorSubject) -> RowUuid {
    RowUuid::from_bytes([who.principal_parts().1.as_bytes()[0] ^ 0x3c; 16])
}

/// Teams all may read; an edge only the guards, under `history`.
fn guarded_edges_schema(history: HistoryPolicy) -> JazzSchema {
    let guard = PolicyExpr::Exists {
        table: "guards".to_owned(),
        condition: Box::new(is_me("account")),
    };
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("teams")
                    .column("name", ColumnType::Text)
                    .policies(writable().with_select(PolicyExpr::True)),
            )
            .table(
                TableSchemaBuilder::new("team_edges")
                    .fk_column("child_team", "teams")
                    .fk_column("parent_team", "teams")
                    .column("note", ColumnType::Text)
                    .policies(writable().with_select(guard).with_history(history)),
            )
            .table(
                TableSchemaBuilder::new("guards")
                    .column("account", ColumnType::Text)
                    .policies(writable().with_select(PolicyExpr::True)),
            )
            .build(),
    )
}

/// A pinned gather ships the edges it walks as of the snapshot only as
/// far as Bob may have them: the version there if he could read it then
/// and the history rule lets him have it now, the current one if he can
/// read it now. Edges are readable only by guards; each history rule,
/// each guard story, each pinned mode.
#[test]
fn a_pinned_gathers_edges_follow_the_readers_access() {
    use jazz::db::PinnedRead;
    let (root, leaf, edge) = (
        RowUuid::from_bytes([0xb1; 16]),
        RowUuid::from_bytes([0xb2; 16]),
        RowUuid::from_bytes([0xb3; 16]),
    );
    let guard = |world: &World, who: AuthorSubject| {
        world.put(
            "guards",
            guard_row(who),
            BTreeMap::from([("account".to_owned(), text(&subject(who)))]),
        );
    };
    let note = |world: &World, note: &str| {
        world.put(
            "team_edges",
            edge,
            BTreeMap::from([
                ("child_team".to_owned(), Value::Uuid(leaf.0)),
                ("parent_team".to_owned(), Value::Uuid(root.0)),
                ("note".to_owned(), text(note)),
            ]),
        );
    };
    // (case, guard at the cut, leaves after, joins after, change: 0 none, 1 edited, 2 deleted)
    type Case = (&'static str, bool, bool, bool, u8);
    let cases: [Case; 8] = [
        ("never a guard, edge edited since", false, false, false, 1),
        ("never a guard, edge deleted since", false, false, false, 2),
        (
            "guard at the cut, left since, unchanged",
            true,
            true,
            false,
            0,
        ),
        (
            "guard at the cut, left since, edited after leaving",
            true,
            true,
            false,
            1,
        ),
        (
            "guard at the cut, left since, deleted after leaving",
            true,
            true,
            false,
            2,
        ),
        (
            "joined after the cut, edited before joining",
            false,
            false,
            true,
            1,
        ),
        (
            "joined after the cut, deleted before joining",
            false,
            false,
            true,
            2,
        ),
        ("guard throughout, edited since", true, false, false, 1),
    ];
    let mut leaks = Vec::new();
    for history in [
        HistoryPolicy::None,
        HistoryPolicy::Omitted,
        HistoryPolicy::All,
    ] {
        let rule = format!("{history:?}");
        for (case, member, leaves, joins, change) in cases {
            for mode in [None, Some(PinnedRead::Past), Some(PinnedRead::Complete)] {
                let world = World::new(guarded_edges_schema(history.clone()));
                guard(&world, alice());
                if member {
                    guard(&world, bob());
                }
                for (id, name) in [(root, "root"), (leaf, "leaf")] {
                    world.put(
                        "teams",
                        id,
                        BTreeMap::from([("name".to_owned(), text(name))]),
                    );
                }
                note(&world, "draft");
                let cut = AsOf::Time(world.later(1_000)).position();
                world.later(1_000);
                if leaves {
                    world.delete("guards", guard_row(bob()));
                }
                world.later(1_000);
                match change {
                    1 => note(&world, "final"),
                    2 => world.delete("team_edges", edge),
                    _ => {}
                }
                if joins {
                    world.later(1_000);
                    guard(&world, bob());
                }
                let query = Query::from("teams")
                    .filter(eq(col("name"), lit(text("leaf"))))
                    .gather(
                        jazz::query::Gather::from("team_edges")
                            .where_current("child_team")
                            .hop_to("parent_team")
                            .max_depth(10),
                    );
                let answer = pinned_answer(&world, query, cut, mode);
                let mut sent = Vec::new();
                for message in &answer {
                    if let jazz::db::SyncMessage::Rows { images, .. } = message {
                        for image in images {
                            // A deleted row's current image is the reader's to
                            // read now (`includeDeleted`), not a version at the cut.
                            if image.id != *edge.0.as_bytes() || image.deleted {
                                continue;
                            }
                            for (_, cell) in &image.cells {
                                if let jazz::db::SyncCell::Text(value) = cell {
                                    let value = String::from_utf8_lossy(value).into_owned();
                                    if value == "draft" || value == "final" {
                                        sent.push(value);
                                    }
                                }
                            }
                        }
                    }
                }
                sent.sort();
                let now_readable = (member && !leaves) || joins;
                let changed = change != 0;
                let then_allowed = member
                    && if changed {
                        match rule.as_str() {
                            "None" => false,
                            "All" => true,
                            _ => now_readable,
                        }
                    } else {
                        now_readable
                    };
                let draft_ok = then_allowed || (!changed && now_readable);
                let final_ok = change == 1 && now_readable;
                let bad: Vec<&String> = sent
                    .iter()
                    .filter(|note| {
                        (note.as_str() == "draft" && !draft_ok)
                            || (note.as_str() == "final" && !final_ok)
                    })
                    .collect();
                if !bad.is_empty() {
                    leaks.push(format!("{rule} / {case} / {mode:?}: {bad:?}"));
                }
            }
        }
    }
    assert!(leaks.is_empty(), "sent what Bob may not have: {leaks:#?}");
}
