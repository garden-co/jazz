//! Reads as of a past time (`ReadOpts::as_of`, SPEC 11.1): one-shot reads
//! of the database as it was just after the commits accepted at or before a
//! moment, answered by the authority. A row is returned when the read
//! policy passes at the cut and, for a version a later write superseded,
//! the table's history rule passes as `history.<table>` checks it (SPEC
//! 7.6, "Reads of the past").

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
    let member = PolicyExpr::Exists {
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
    };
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
    let bytes = postcard::to_allocvec(query).unwrap();
    let read = client.all_serialized_query_answered(&bytes, opts, None, None, None);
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

/// A client's read of the past through a relation gets the related rows
/// as they were, and its store keeps their present state.
#[test]
fn a_client_reads_relations_as_of_the_cut() {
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
    let (rows, _) = client_read(&world, &client, &with_tasks, as_of(then)).unwrap();
    assert_eq!(nested_titles(&rows[0], "tasks"), ["ship", "write"]);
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
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("branch_id", ColumnType::Uuid)
                    .column("title", ColumnType::Text)
                    .branch_by("branch_id")
                    .policies(writable().with_select(PolicyExpr::True)),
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
    let row = RowUuid::from_bytes([9; 16]);
    let write = |n: u8, title: &str| {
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
    };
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
