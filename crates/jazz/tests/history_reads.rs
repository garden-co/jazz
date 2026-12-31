//! History relations: `history.<table>` reads list a row's
//! accepted content versions, current and superseded, with `$transactionId`
//! and `$acceptedAt`. Access follows the current row's read policy, deleted
//! rows hide their history unless deleted rows are included, branches
//! select one branch's versions, and schema views read old versions through
//! their lens.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{
    CurrentRow, Db, DbConfig, DbIdentity, ReadOpts, ReadTier, SyncMessage, Transport,
    TransportError, block_on, duplex,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, SnapshotRef};
use jazz::query::{OrderDirection, Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    CmpOp, ColumnType, PolicyExpr, PolicyValue, SchemaBuilder, TablePolicies, TableSchemaBuilder,
    Value as PublicValue,
};

use common::{allow_all_policies, compile_schema};

const NODE: [u8; 16] = [0x11; 16];

fn notes_schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn open(schema: JazzSchema, node: [u8; 16], author: AuthorSubject) -> Db {
    block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes(node),
            author,
        },
    )))
    .unwrap()
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn title(text: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("title".to_owned(), Value::String(text.to_owned()))])
}

fn insert(db: &Db, id: RowUuid, text: &str) -> u64 {
    block_on(db.insert(
        "notes",
        title(text),
        jazz::db::InsertOptions {
            row_id: Some(id),
            ..Default::default()
        },
    ))
    .unwrap()
    .mergeable_tx_id()
}

fn update(db: &Db, id: RowUuid, text: &str) -> u64 {
    block_on(db.update("notes", id, title(text), Default::default()))
        .unwrap()
        .mergeable_tx_id()
}

fn history_of(id: RowUuid) -> Query {
    Query::from("history.notes")
        .filter(eq(col("id"), lit(Value::Uuid(id.0))))
        .order_by("$acceptedAt", OrderDirection::Asc)
}

fn read(db: &Db, query: &Query, opts: ReadOpts) -> Vec<CurrentRow> {
    block_on(db.all(&db.prepare_query(query).unwrap(), opts)).unwrap()
}

fn cell(row: &CurrentRow, name: &str) -> Option<Value> {
    row.cells()
        .find(|(cell, _)| *cell == name)
        .and_then(|(_, value)| value.cloned())
}

fn titles(rows: &[CurrentRow]) -> Vec<String> {
    rows.iter()
        .map(|row| match cell(row, "title") {
            Some(Value::String(text)) => text,
            other => panic!("title {other:?}"),
        })
        .collect()
}

fn accepted_at(row: &CurrentRow) -> u64 {
    match cell(row, "$acceptedAt") {
        Some(Value::U64(at)) => at,
        other => panic!("$acceptedAt {other:?}"),
    }
}

fn transaction_id(row: &CurrentRow) -> (u64, [u8; 16]) {
    match cell(row, "$transactionId") {
        Some(Value::Tuple(parts)) => match parts.as_slice() {
            [Value::U64(time), Value::Uuid(node)] => (*time, *node.as_bytes()),
            other => panic!("$transactionId {other:?}"),
        },
        other => panic!("$transactionId {other:?}"),
    }
}

fn error_of(db: &Db, query: &Query, opts: ReadOpts) -> String {
    let error = match db.prepare_query(query) {
        Err(error) => error,
        Ok(prepared) => block_on(db.all(&prepared, opts)).expect_err("the read must be refused"),
    };
    error.message
}

/// Alice writes a note three times. Its history lists all three versions,
/// the current one included, each with the transaction that wrote it and
/// an acceptance time that orders them; every version keeps the row's id.
#[test]
fn history_lists_every_accepted_version_with_its_transaction() {
    let db = open(notes_schema(), NODE, AuthorSubject::SYSTEM);
    let note = row(1);
    let txs = [
        insert(&db, note, "first"),
        update(&db, note, "second"),
        update(&db, note, "third"),
    ];
    insert(&db, row(2), "other row");

    let versions = read(&db, &history_of(note), ReadOpts::default());
    assert_eq!(titles(&versions), ["first", "second", "third"]);
    assert!(versions.iter().all(|version| version.row_uuid() == note));
    assert_eq!(
        versions.iter().map(transaction_id).collect::<Vec<_>>(),
        txs.map(|tx| (tx, NODE)).to_vec(),
        "the authority's own commits are named by their seq and its node"
    );
    let times: Vec<u64> = versions.iter().map(accepted_at).collect();
    assert!(times.windows(2).all(|pair| pair[0] < pair[1]), "{times:?}");
    assert!(
        times
            .iter()
            .all(|at| at & ((1 << 18) - 1) < 1 << 10 && at >> 18 > 0),
        "acceptance time is an HLC: milliseconds over the accepted position's counter"
    );

    let newest_first = read(
        &db,
        &Query::from("history.notes")
            .filter(eq(col("id"), lit(Value::Uuid(note.0))))
            .order_by("$acceptedAt", OrderDirection::Desc)
            .limit(2),
        ReadOpts::default(),
    );
    assert_eq!(titles(&newest_first), ["third", "second"]);
}

/// History reads take an id list, filter historical values and select
/// columns: filters run over versions, not over current rows.
#[test]
fn history_filters_versions_of_an_id_list() {
    let db = open(notes_schema(), NODE, AuthorSubject::SYSTEM);
    insert(&db, row(1), "draft");
    update(&db, row(1), "final");
    insert(&db, row(2), "draft");
    insert(&db, row(3), "draft");

    let drafts = read(
        &db,
        &Query::from("history.notes")
            .filter(jazz::query::Predicate::In(
                jazz::query::Operand::Column("id".into()),
                [row(1), row(2)]
                    .map(|id| jazz::query::Operand::Literal(Value::Uuid(id.0)))
                    .to_vec(),
            ))
            .filter(eq(col("title"), lit(Value::String("draft".into()))))
            .select(["title", "$acceptedAt"]),
        ReadOpts::default(),
    );
    assert_eq!(
        drafts.iter().map(CurrentRow::row_uuid).collect::<Vec<_>>(),
        [row(1), row(2)],
        "row 1's superseded draft matches, row 3 is not in the id list"
    );
    assert_eq!(
        drafts[0].cells().map(|(name, _)| name).collect::<Vec<_>>(),
        ["title", "$acceptedAt"]
    );
}

/// Shapes history does not support are refused by name, never answered
/// partially: a read over all rows' histories, `$transactionId` filters and
/// ordering, relationships, aggregates, snapshot reads and branch bases.
#[test]
fn unsupported_history_shapes_are_explicit_errors() {
    let db = open(notes_schema(), NODE, AuthorSubject::SYSTEM);
    insert(&db, row(1), "first");
    let one = || Query::from("history.notes").filter(eq(col("id"), lit(Value::Uuid(row(1).0))));
    let cases = [
        (
            Query::from("history.notes"),
            "history without an id equality or IN constraint",
        ),
        (
            Query::from("history.notes").filter(eq(col("title"), lit(Value::String("a".into())))),
            "history without an id equality or IN constraint",
        ),
        (
            one().filter(eq(
                col("$transactionId"),
                lit(Value::Tuple(vec![
                    Value::U64(1),
                    Value::Uuid(uuid::Uuid::from_bytes(NODE)),
                ])),
            )),
            "user-provided $transactionId predicates",
        ),
        (
            one().order_by("$transactionId", OrderDirection::Asc),
            "ordering by $transactionId",
        ),
        (one().include("missing"), "joins or relationships"),
    ];
    for (query, expected) in cases {
        let message = error_of(&db, &query, ReadOpts::default());
        assert!(
            message.contains(expected) && message.contains("not supported in history queries yet"),
            "{query:?}: {message}"
        );
    }

    let snapshot = SnapshotRef {
        owner: NodeUuid::from_bytes(NODE),
        global_base: jazz::time::GlobalTime(1),
        local_base: jazz::time::TxTime(0),
        dots: Vec::new(),
    };
    let message = error_of(
        &db,
        &one(),
        ReadOpts {
            read_view: jazz::protocol::ReadViewSpec {
                source: jazz::protocol::ReadViewSourceSpec::Snapshot { snapshot },
                include_deleted: false,
            },
            ..Default::default()
        },
    );
    assert!(
        message.contains("Reading history at a snapshot"),
        "{message}"
    );
}

/// Deleting a note hides its history; including deleted rows lists its
/// content versions, never the deletion itself. A restore without content
/// brings the history back without a new version; a restore with content
/// adds one.
#[test]
fn deletion_hides_history_and_restores_reveal_it() {
    let db = open(notes_schema(), NODE, AuthorSubject::SYSTEM);
    let note = row(1);
    insert(&db, note, "first");
    update(&db, note, "second");
    block_on(db.delete("notes", note, Default::default())).unwrap();

    let deleted = ReadOpts {
        read_view: jazz::protocol::ReadViewSpec {
            include_deleted: true,
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(read(&db, &history_of(note), ReadOpts::default()).is_empty());
    assert_eq!(
        titles(&read(&db, &history_of(note), deleted.clone())),
        ["first", "second"]
    );

    block_on(db.restore("notes", note, None, Default::default())).unwrap();
    assert_eq!(
        titles(&read(&db, &history_of(note), ReadOpts::default())),
        ["first", "second"],
        "a restore without content is not a version"
    );

    block_on(db.delete("notes", note, Default::default())).unwrap();
    block_on(db.restore("notes", note, Some(title("restored")), Default::default())).unwrap();
    assert_eq!(
        titles(&read(&db, &history_of(note), ReadOpts::default())),
        ["first", "second", "restored"]
    );
}

/// Access to history needs the current row: Bob reads none of a note he no
/// longer owns, including versions from when it was. Under the omitted
/// history rule, `allOf(hasCurrentAccess(), hasHistoricalAccess())` (SPEC
/// 7.6), a note's new owner reads the versions from since it was theirs,
/// not those from before.
#[test]
fn the_current_rows_read_policy_gates_its_history() {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("owner", ColumnType::Text)
                    .column("title", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::Cmp {
                                column: "owner".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "identity".to_owned(),
                                    "subject".to_owned(),
                                ]),
                            })
                            .with_insert(PolicyExpr::True)
                            .with_update(Some(PolicyExpr::True), PolicyExpr::True),
                    ),
            )
            .build(),
    );
    let db = open(schema, NODE, AuthorSubject::SYSTEM);
    let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
    let bob = AuthorSubject::for_test_bytes([0xb0; 16]);
    let owned = |author: AuthorSubject, text: &str| {
        BTreeMap::from([
            (
                "owner".to_owned(),
                Value::String(author.principal_parts().1),
            ),
            ("title".to_owned(), Value::String(text.to_owned())),
        ])
    };
    let given = row(1);
    let taken = row(2);
    for (id, from, to) in [(given, alice, bob), (taken, bob, alice)] {
        block_on(db.insert(
            "notes",
            owned(from, "before"),
            jazz::db::InsertOptions {
                row_id: Some(id),
                ..Default::default()
            },
        ))
        .unwrap();
        block_on(db.update("notes", id, owned(to, "after"), Default::default())).unwrap();
    }
    let history = |id: RowUuid, who: AuthorSubject| {
        let prepared = db.prepare_query(&history_of(id)).unwrap();
        titles(&block_on(db.all_for_identity(&prepared, ReadOpts::default(), who)).unwrap())
    };
    assert_eq!(history(given, bob), ["after"]);
    assert!(history(taken, bob).is_empty());
    assert_eq!(history(taken, alice), ["after"]);
}

/// History reads select one branch with a branch view and refuse a base;
/// without a view they read every branch's versions.
#[test]
fn branch_history_reads_one_branch_and_refuses_a_base() {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("branch_id", ColumnType::Uuid)
                    .column("title", ColumnType::Text)
                    .branch_by("branch_id")
                    .policies(allow_all_policies()),
            )
            .build(),
    );
    let db = open(schema, NODE, AuthorSubject::SYSTEM);
    let branch =
        |n: u8| BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([n; 16])))]);
    let note = row(1);
    for (n, text) in [(1, "main"), (2, "draft")] {
        block_on(db.insert(
            "notes",
            title(text),
            jazz::db::InsertOptions {
                row_id: Some(note),
                target: jazz::db::ExactWriteTarget::Branch(branch(n)),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    block_on(db.update(
        "notes",
        note,
        title("draft 2"),
        jazz::db::UpdateOptions {
            target: jazz::db::WriteTarget::BranchView {
                head: branch(2),
                base: None,
            },
            ..Default::default()
        },
    ))
    .unwrap();

    let in_branch = |n: u8| ReadOpts::default().branch_view(branch(n), None);
    assert_eq!(
        titles(&read(&db, &history_of(note), in_branch(1))),
        ["main"]
    );
    assert_eq!(
        titles(&read(&db, &history_of(note), in_branch(2))),
        ["draft", "draft 2"]
    );
    assert_eq!(
        titles(&read(&db, &history_of(note), ReadOpts::default())),
        ["main", "draft", "draft 2"]
    );
    let message = error_of(
        &db,
        &history_of(note),
        ReadOpts::default().branch_view(
            branch(2),
            Some(jazz::protocol::BranchViewBase::Current(branch(1))),
        ),
    );
    assert!(
        message
            .contains("Reading history with a branch base is not supported in history queries yet"),
        "{message}"
    );
}

/// A schema view reads history through its lens: a column it adds reads
/// its default on versions written before it existed, and a handle on the
/// older schema does not see the column at all.
#[test]
fn history_reads_through_schema_lenses() {
    let v2 = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .column_with_default("tag", ColumnType::Text, PublicValue::Text("none".into()))
                    .policies(allow_all_policies()),
            )
            .build(),
    );
    let db = open(notes_schema(), NODE, AuthorSubject::SYSTEM);
    let note = row(1);
    insert(&db, note, "first");
    let view = block_on(db.register_schema_view(v2)).unwrap();
    block_on(view.update(
        "notes",
        note,
        BTreeMap::from([
            ("title".to_owned(), Value::String("second".into())),
            ("tag".to_owned(), Value::String("urgent".into())),
        ]),
        Default::default(),
    ))
    .unwrap();

    let through_view = read(&view, &history_of(note), ReadOpts::default());
    assert_eq!(
        through_view
            .iter()
            .map(|version| cell(version, "tag"))
            .collect::<Vec<_>>(),
        [
            Some(Value::String("none".into())),
            Some(Value::String("urgent".into()))
        ]
    );
    let through_owner = read(&db, &history_of(note), ReadOpts::default());
    assert_eq!(titles(&through_owner), ["first", "second"]);
    assert!(
        through_owner
            .iter()
            .all(|version| cell(version, "tag").is_none())
    );
}

/// An uploaded commit's versions are named by the transaction the client
/// committed, at the authority and in the client's own replica. A replica
/// never lists its pending writes as history.
#[test]
fn uploaded_versions_keep_the_writers_transaction_id() {
    let server_node = [0x01; 16];
    let client_node = [0x02; 16];
    let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
    let server = open(notes_schema(), server_node, AuthorSubject::SYSTEM);
    let client = open(notes_schema(), client_node, alice);
    let (client_side, server_side): (Box<dyn Transport>, Box<dyn Transport>) = duplex();
    let _upstream = block_on(client.connect_upstream(client_side));
    server.accept_subscriber(server_side, alice).unwrap();
    let pump = || {
        for _ in 0..4 {
            block_on(client.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
    };

    let note = row(1);
    let first = insert(&client, note, "first");
    let local = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..Default::default()
    };
    assert!(
        read(&client, &history_of(note), local.clone()).is_empty(),
        "a pending write is not history"
    );
    pump();
    let second = update(&client, note, "second");
    pump();

    let at_server = read(&server, &history_of(note), ReadOpts::default());
    assert_eq!(titles(&at_server), ["first", "second"]);
    assert_eq!(
        at_server.iter().map(transaction_id).collect::<Vec<_>>(),
        [(first, client_node), (second, client_node)]
    );
    let at_client = read(&client, &history_of(note), local);
    assert_eq!(
        at_client.iter().map(transaction_id).collect::<Vec<_>>(),
        [(first, client_node), (second, client_node)],
        "the replica lists its own accepted commits"
    );
    assert_eq!(
        at_client.iter().map(accepted_at).collect::<Vec<_>>(),
        at_server.iter().map(accepted_at).collect::<Vec<_>>(),
        "acceptance times are the authority's"
    );
}

fn next_delta(
    subscription: &mut jazz::db::SubscriptionStream,
) -> (Vec<String>, Vec<String>, usize) {
    match subscription.try_next_event() {
        Some(jazz::db::SubscriptionEvent::Delta {
            added,
            updated,
            removed,
            ..
        }) => {
            let added: Vec<CurrentRow> = added.iter().map(|row| (**row).clone()).collect();
            let updated: Vec<CurrentRow> = updated.iter().map(|row| (**row).clone()).collect();
            (titles(&added), titles(&updated), removed.len())
        }
        other => panic!("expected a delta, got {other:?}"),
    }
}

/// A history subscription gains a version when one is accepted, keeps the
/// versions it has (they share the row's id, so a new version is never
/// mistaken for an update of an old one), and follows the current row:
/// deleting it removes every version, restoring brings them back.
#[test]
fn history_subscriptions_follow_accepted_versions() {
    let db = open(notes_schema(), NODE, AuthorSubject::SYSTEM);
    let note = row(1);
    insert(&db, note, "first");
    let prepared = db.prepare_query(&history_of(note)).unwrap();
    let mut subscription = block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap();
    assert_eq!(
        next_delta(&mut subscription),
        (vec!["first".into()], vec![], 0)
    );

    update(&db, note, "second");
    assert_eq!(
        next_delta(&mut subscription),
        (vec!["second".into()], vec![], 0)
    );
    insert(&db, row(2), "another row");
    assert!(
        subscription.try_next_event().is_none(),
        "another row's write does not touch this history"
    );

    block_on(db.delete("notes", note, Default::default())).unwrap();
    assert_eq!(next_delta(&mut subscription), (vec![], vec![], 2));
    block_on(db.restore("notes", note, None, Default::default())).unwrap();
    assert_eq!(
        next_delta(&mut subscription),
        (vec!["first".into(), "second".into()], vec![], 0)
    );
}

/// A history subscription under a read policy follows the current row's
/// access: when the note is handed to someone else, its whole history
/// leaves Bob's result.
#[test]
fn history_subscriptions_follow_current_access() {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("owner", ColumnType::Text)
                    .column("title", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::Cmp {
                                column: "owner".to_owned(),
                                op: CmpOp::Eq,
                                value: PolicyValue::SessionRef(vec![
                                    "identity".to_owned(),
                                    "subject".to_owned(),
                                ]),
                            })
                            .with_insert(PolicyExpr::True)
                            .with_update(Some(PolicyExpr::True), PolicyExpr::True),
                    ),
            )
            .build(),
    );
    let db = open(schema, NODE, AuthorSubject::SYSTEM);
    let bob = AuthorSubject::for_test_bytes([0xb0; 16]);
    let note = row(1);
    let owner = |who: String| BTreeMap::from([("owner".to_owned(), Value::String(who))]);
    let mut cells = owner(bob.principal_parts().1);
    cells.insert("title".to_owned(), Value::String("mine".into()));
    block_on(db.insert(
        "notes",
        cells,
        jazz::db::InsertOptions {
            row_id: Some(note),
            ..Default::default()
        },
    ))
    .unwrap();
    let prepared = db.prepare_query(&history_of(note)).unwrap();
    let mut subscription =
        block_on(db.subscribe_for_identity(&prepared, ReadOpts::default(), bob)).unwrap();
    assert_eq!(
        next_delta(&mut subscription),
        (vec!["mine".into()], vec![], 0)
    );
    block_on(db.update(
        "notes",
        note,
        owner("someone else".into()),
        Default::default(),
    ))
    .unwrap();
    assert_eq!(next_delta(&mut subscription), (vec![], vec![], 1));
}

/// A server, plus clients for Alice and Bob connected to it.
struct Synced {
    server: Db,
    alice: Db,
    bob: Db,
    /// Bob's replica holds every note, so he can update them.
    _bob_notes: jazz::db::SubscriptionStream,
}

const SERVER_NODE: [u8; 16] = [0x01; 16];
const ALICE_NODE: [u8; 16] = [0x02; 16];
const BOB_NODE: [u8; 16] = [0x03; 16];

impl Synced {
    fn new() -> Self {
        Self::with_schema(notes_schema())
    }

    fn with_schema(schema: JazzSchema) -> Self {
        let server = open(schema.clone(), SERVER_NODE, AuthorSubject::SYSTEM);
        let connect = |node: [u8; 16], who: u8| {
            let author = AuthorSubject::for_test_bytes([who; 16]);
            let client = open(schema.clone(), node, author);
            let (client_side, server_side) = duplex();
            std::mem::forget(block_on(client.connect_upstream(client_side)));
            server.accept_subscriber(server_side, author).unwrap();
            jazz::db::block_on(client.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
            client
        };
        let alice = connect(ALICE_NODE, 0xa1);
        let bob = connect(BOB_NODE, 0xb0);
        let notes = bob.prepare_query(&Query::from("notes")).unwrap();
        let _bob_notes = block_on(bob.subscribe(&notes, ReadOpts::default())).unwrap();
        Self {
            server,
            alice,
            bob,
            _bob_notes,
        }
    }

    fn pump(&self) {
        for _ in 0..4 {
            block_on(self.alice.tick()).unwrap();
            block_on(self.bob.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
        }
        block_on(self.alice.tick()).unwrap();
        block_on(self.bob.tick()).unwrap();
    }

    /// A host one-shot read on Alice's client, ticking everyone while it
    /// waits for the server.
    fn alice_reads(&self, query: &Query, opts: ReadOpts) -> Result<Vec<CurrentRow>, String> {
        use std::future::Future;
        let bytes = postcard::to_allocvec(query).unwrap();
        let read = self
            .alice
            .all_serialized_query(&bytes, opts, None, None, None);
        let mut read = std::pin::pin!(read);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..50 {
            if let std::task::Poll::Ready(result) = read.as_mut().poll(&mut context) {
                return match result.map_err(|error| error.message)? {
                    jazz::db::SerializedReadResult::Rows(rows) => Ok(rows),
                    other => panic!("{other:?}"),
                };
            }
            block_on(self.server.tick()).unwrap();
            block_on(self.alice.tick()).unwrap();
        }
        panic!("the read did not complete");
    }
}

fn local_only() -> ReadOpts {
    ReadOpts {
        tier: ReadTier::LocalOnly,
        ..Default::default()
    }
}

/// Alice has never seen the note. A remote history read fetches every
/// version with the transaction that wrote it (the server's own commits
/// and Bob's upload alike) and keeps them, so a later local read answers
/// the same.
#[test]
fn remote_history_reads_fetch_versions_with_their_transactions() {
    let synced = Synced::new();
    let note = row(1);
    let first = insert(&synced.server, note, "first");
    synced.pump();
    let second = update(&synced.bob, note, "second");
    synced.pump();
    let third = update(&synced.server, note, "third");
    synced.pump();
    assert!(read(&synced.alice, &history_of(note), local_only()).is_empty());

    let remote = ReadOpts {
        tier: ReadTier::Remote,
        ..Default::default()
    };
    let versions = synced.alice_reads(&history_of(note), remote).unwrap();
    let expected = [
        (first, SERVER_NODE),
        (second, BOB_NODE),
        (third, SERVER_NODE),
    ];
    assert_eq!(titles(&versions), ["first", "second", "third"]);
    assert_eq!(
        versions.iter().map(transaction_id).collect::<Vec<_>>(),
        expected
    );
    let at_server = read(&synced.server, &history_of(note), ReadOpts::default());
    assert_eq!(
        versions.iter().map(accepted_at).collect::<Vec<_>>(),
        at_server.iter().map(accepted_at).collect::<Vec<_>>()
    );

    let cached = read(&synced.alice, &history_of(note), local_only());
    assert_eq!(titles(&cached), ["first", "second", "third"]);
    let current = read(
        &synced.alice,
        &Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(note.0)))),
        local_only(),
    );
    assert_eq!(
        titles(&current),
        ["third"],
        "fetched history never stands in for the current row"
    );
}

/// Alice subscribes to a note's history. Versions arrive from the server
/// with their transactions; Bob's accepted update adds one; Alice's own
/// update joins only once the server accepted it.
#[test]
fn local_first_history_subscriptions_receive_accepted_versions() {
    let synced = Synced::new();
    let note = row(1);
    let first = insert(&synced.server, note, "first");
    synced.pump();
    let prepared = synced.alice.prepare_query(&history_of(note)).unwrap();
    let mut subscription =
        block_on(synced.alice.subscribe(&prepared, ReadOpts::default())).unwrap();
    let mut drain = || {
        let mut added = Vec::new();
        while let Some(event) = subscription.try_next_event() {
            if let jazz::db::SubscriptionEvent::Delta { added: rows, .. } = event {
                added.extend(rows.iter().map(|row| (**row).clone()));
            }
        }
        added
    };
    synced.pump();
    assert_eq!(titles(&drain()), ["first"]);

    let second = update(&synced.bob, note, "second");
    synced.pump();
    let added = drain();
    assert_eq!(titles(&added), ["second"]);
    assert_eq!(transaction_id(&added[0]), (second, BOB_NODE));

    let third = update(&synced.alice, note, "third");
    assert!(drain().is_empty(), "a pending write is not a version");
    synced.pump();
    let added = drain();
    assert_eq!(titles(&added), ["third"]);
    assert_eq!(transaction_id(&added[0]), (third, ALICE_NODE));

    assert_eq!(
        read(&synced.alice, &history_of(note), local_only())
            .iter()
            .map(transaction_id)
            .collect::<Vec<_>>(),
        [
            (first, SERVER_NODE),
            (second, BOB_NODE),
            (third, ALICE_NODE)
        ]
    );
}

type Queue = Rc<RefCell<VecDeque<SyncMessage>>>;

/// One end of a link that hands over at most `allowance` messages.
struct Paced {
    out: Queue,
    inbox: Queue,
    allowance: Rc<Cell<usize>>,
}

impl Transport for Paced {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        if self.allowance.get() == 0 {
            return None;
        }
        let message = self.inbox.borrow_mut().pop_front()?;
        self.allowance.set(self.allowance.get() - 1);
        Some(message)
    }
}

/// A version reaches Alice's store before the server says that her reads are
/// settled past it, here with a tick between any two messages. Until then her
/// live history and one-shot reads list the versions already settled; they
/// are never refused, and another note's change adds nothing (#6852).
///
/// ```text
/// server ──Rows(second)──► alice: [first]
///        ──Settled───────► alice: [first, second]
/// ```
#[test]
fn a_history_read_waits_for_the_settle_of_a_new_version() {
    let server = open(notes_schema(), SERVER_NODE, AuthorSubject::SYSTEM);
    let author = AuthorSubject::for_test_bytes([0xa1; 16]);
    let alice = open(notes_schema(), ALICE_NODE, author);
    let (up, down): (Queue, Queue) = Default::default();
    let allowance = Rc::new(Cell::new(usize::MAX));
    let _upstream = block_on(alice.connect_upstream(Box::new(Paced {
        out: up.clone(),
        inbox: down.clone(),
        allowance: allowance.clone(),
    })));
    block_on(server.accept_subscriber(
        Box::new(Paced {
            out: down.clone(),
            inbox: up,
            allowance: Rc::new(Cell::new(usize::MAX)),
        }),
        author,
    ))
    .unwrap();
    let (note, other) = (row(1), row(2));
    insert(&server, note, "first");
    insert(&server, other, "another note");

    let live = alice.prepare_query(&Query::from("notes")).unwrap();
    let _live = block_on(alice.subscribe(&live, ReadOpts::default())).unwrap();
    let history = alice.prepare_query(&history_of(note)).unwrap();
    let mut subscription = block_on(alice.subscribe(&history, ReadOpts::default())).unwrap();
    let mut listed = Vec::new();
    let mut drain = || {
        while let Some(event) = subscription.try_next_event() {
            match event {
                jazz::db::SubscriptionEvent::Delta { added, removed, .. } => {
                    assert!(removed.is_empty(), "no version leaves");
                    listed.extend(added.iter().flat_map(|row| titles(&[(**row).clone()])));
                }
                other => panic!("the live history failed: {other:?}"),
            }
        }
        listed.clone()
    };
    for _ in 0..4 {
        block_on(alice.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    block_on(alice.tick()).unwrap();
    assert_eq!(drain(), ["first"]);

    let mut before = vec!["first".to_owned()];
    for (changed, text) in [(note, "second"), (other, "unrelated"), (note, "third")] {
        let mut after = before.clone();
        if changed == note {
            after.push(text.to_owned());
        }
        update(&server, changed, text);
        block_on(server.tick()).unwrap();
        let mut waited = false;
        while !down.borrow().is_empty() {
            allowance.set(1);
            block_on(alice.tick()).unwrap();
            let live = drain();
            assert!(live == before || live == after, "{text}: {live:?}");
            waited |= live == before;
            let once = titles(&read(&alice, &history_of(note), local_only()));
            assert!(once == before || once == after, "{text}: {once:?}");
            block_on(server.tick()).unwrap();
        }
        assert!(waited, "{text} arrived before its settle");
        assert_eq!(drain(), after);
        assert_eq!(
            titles(&read(&alice, &history_of(note), local_only())),
            after
        );
        before = after;
    }
}

/// Alice edits a note offline while someone else edits it too. Her edits are
/// accepted before her reads settle past them, and her history lists them at
/// once, however many there are: a parameter per edit would exceed the 100 a
/// Durable Object allows.
#[test]
fn a_history_read_lists_any_number_of_own_versions_before_its_settle() {
    const EDITS: usize = 150;
    let server = open(notes_schema(), SERVER_NODE, AuthorSubject::SYSTEM);
    let author = AuthorSubject::for_test_bytes([0xa1; 16]);
    let alice = open(notes_schema(), ALICE_NODE, author);
    let (up, down): (Queue, Queue) = Default::default();
    let allowance = Rc::new(Cell::new(usize::MAX));
    let _upstream = block_on(alice.connect_upstream(Box::new(Paced {
        out: up.clone(),
        inbox: down.clone(),
        allowance: allowance.clone(),
    })));
    block_on(server.accept_subscriber(
        Box::new(Paced {
            out: down.clone(),
            inbox: up,
            allowance: Rc::new(Cell::new(usize::MAX)),
        }),
        author,
    ))
    .unwrap();
    let note = row(1);
    insert(&server, note, "first");
    let live = alice.prepare_query(&Query::from("notes")).unwrap();
    let _live = block_on(alice.subscribe(&live, ReadOpts::default())).unwrap();
    let history = alice.prepare_query(&history_of(note)).unwrap();
    let _history = block_on(alice.subscribe(&history, ReadOpts::default())).unwrap();
    for _ in 0..4 {
        block_on(alice.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }

    allowance.set(0);
    for n in 0..EDITS {
        update(&alice, note, &format!("mine {n}"));
    }
    block_on(alice.tick()).unwrap();
    block_on(server.tick()).unwrap();
    update(&server, note, "theirs");
    block_on(server.tick()).unwrap();
    let mut own_before_theirs = 0;
    while !down.borrow().is_empty() {
        allowance.set(1);
        block_on(alice.tick()).unwrap();
        let listed = titles(&read(&alice, &history_of(note), local_only()));
        if !listed.contains(&"theirs".to_owned()) {
            own_before_theirs = own_before_theirs.max(listed.len() - 1);
        }
        block_on(server.tick()).unwrap();
    }
    assert_eq!(own_before_theirs, EDITS, "her edits show before the settle");
    let listed = titles(&read(&alice, &history_of(note), local_only()));
    assert_eq!(listed.len(), EDITS + 2);
    assert_eq!(listed.last().unwrap(), "theirs");
}

/// Alice holds a note's history; her own update makes the current row
/// unreadable to her. Once the server accepts it, her local-first history
/// subscription and remote reads lose every version, though her local
/// copies stay readable (INV-SYNC-14).
#[test]
fn local_first_history_retracts_versions_when_access_is_revoked() {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::Cmp {
                                column: "title".to_owned(),
                                op: CmpOp::Ne,
                                value: PolicyValue::Literal(PublicValue::Text("hidden".into())),
                            })
                            .with_insert(PolicyExpr::True)
                            .with_update(Some(PolicyExpr::True), PolicyExpr::True),
                    ),
            )
            .build(),
    );
    let synced = Synced::with_schema(schema);
    let note = row(1);
    insert(&synced.server, note, "first");
    synced.pump();
    let prepared = synced.alice.prepare_query(&history_of(note)).unwrap();
    let mut subscription =
        block_on(synced.alice.subscribe(&prepared, ReadOpts::default())).unwrap();
    synced.pump();
    let mut visible: Vec<String> = Vec::new();
    let mut drain = |visible: &mut Vec<String>| {
        while let Some(event) = subscription.try_next_event() {
            if let jazz::db::SubscriptionEvent::Delta { added, removed, .. } = event {
                let added: Vec<CurrentRow> = added.iter().map(|row| (**row).clone()).collect();
                visible.extend(titles(&added));
                for _ in 0..removed.len() {
                    visible.pop();
                }
            }
        }
    };
    drain(&mut visible);
    assert_eq!(visible, ["first"]);

    update(&synced.alice, note, "hidden");
    synced.pump();
    drain(&mut visible);
    assert_eq!(visible, Vec::<String>::new(), "the subscription retracts");
    let remote = ReadOpts {
        tier: ReadTier::Remote,
        ..Default::default()
    };
    assert!(
        synced
            .alice_reads(&history_of(note), remote)
            .unwrap()
            .is_empty()
    );
}

/// Aggregates over history count and group every listed version, current
/// and superseded, equal values included; a deleted row's versions drop
/// out with it. Aggregates over the history metadata are refused.
#[test]
fn history_aggregates_summarize_every_version() {
    let db = open(notes_schema(), NODE, AuthorSubject::SYSTEM);
    insert(&db, row(1), "a");
    update(&db, row(1), "a");
    update(&db, row(1), "b");
    insert(&db, row(2), "a");
    let rows = |ids: &[u8]| {
        Query::from("history.notes").filter(jazz::query::in_list(
            col("id"),
            ids.iter().map(|n| lit(Value::Uuid(row(*n).0))),
        ))
    };
    let count = |query: Query| {
        read(&db, &query.count(), ReadOpts::default())
            .iter()
            .map(|row| (cell(row, "title"), cell(row, "count")))
            .collect::<Vec<_>>()
    };
    assert_eq!(count(rows(&[1])), [(None, Some(Value::U64(3)))]);
    // A repeated id contributes once.
    assert_eq!(count(rows(&[1, 2, 1])), [(None, Some(Value::U64(4)))]);
    assert_eq!(count(rows(&[])), [(None, Some(Value::U64(0)))]);
    let grouped = read(
        &db,
        &rows(&[1, 2])
            .count()
            .group_by("title")
            .order_by("title", OrderDirection::Asc),
        ReadOpts::default(),
    );
    assert_eq!(
        grouped
            .iter()
            .map(|row| (titles(std::slice::from_ref(row)), cell(row, "count")))
            .collect::<Vec<_>>(),
        [
            (vec!["a".to_owned()], Some(Value::U64(3))),
            (vec!["b".to_owned()], Some(Value::U64(1))),
        ]
    );

    block_on(db.delete("notes", row(1), Default::default())).unwrap();
    assert_eq!(count(rows(&[1, 2])), [(None, Some(Value::U64(1)))]);

    let message = error_of(&db, &rows(&[2]).max("$acceptedAt"), ReadOpts::default());
    assert!(
        message.contains("aggregates over history metadata"),
        "{message}"
    );
}

/// R19: Alice edits a note offline, Bob then edits it from the same
/// version online and the server accepts his edit, and only then does
/// Alice's edit reach the server. The last write the server accepts wins a
/// plain column (SPEC 4, `INV-HIST-8`), so the note ends on Alice's
/// edit, everywhere. Its `$acceptedAt` is the server's time when it
/// accepted it, after Bob's, so history ordered by `$acceptedAt` ends with
/// the current row.
#[test]
fn an_offline_edit_synced_later_wins_and_is_accepted_last() {
    let synced = Synced::new();
    let note = row(1);
    insert(&synced.server, note, "first");
    let alice_notes = synced.alice.prepare_query(&Query::from("notes")).unwrap();
    let _alice_notes = block_on(synced.alice.subscribe(&alice_notes, ReadOpts::default())).unwrap();
    synced.pump();

    // Alice is offline: her client is not ticked, so her edit stays pending.
    let offline = update(&synced.alice, note, "alice offline");
    let online = update(&synced.bob, note, "bob online");
    for _ in 0..4 {
        block_on(synced.bob.tick()).unwrap();
        block_on(synced.server.tick()).unwrap();
    }
    let current_at = |db: &Db| {
        titles(&read(
            db,
            &Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(note.0)))),
            local_only(),
        ))
    };
    assert_eq!(current_at(&synced.server), ["bob online"]);

    // Alice reconnects.
    synced.pump();
    synced.pump();
    for db in [&synced.server, &synced.alice, &synced.bob] {
        assert_eq!(current_at(db), ["alice offline"], "the later arrival wins");
    }
    let versions = read(&synced.server, &history_of(note), ReadOpts::default());
    assert_eq!(titles(&versions), ["first", "bob online", "alice offline"]);
    assert_eq!(
        versions.iter().map(transaction_id).collect::<Vec<_>>()[1..],
        [(online, BOB_NODE), (offline, ALICE_NODE)]
    );
    let times: Vec<u64> = versions.iter().map(accepted_at).collect();
    assert!(
        times[1] < times[2],
        "Alice's edit is stamped when the server accepted it, after Bob's: {times:?}"
    );
    let newest_first = read(
        &synced.server,
        &Query::from("history.notes")
            .filter(eq(col("id"), lit(Value::Uuid(note.0))))
            .order_by("$acceptedAt", OrderDirection::Desc),
        ReadOpts::default(),
    );
    assert_eq!(titles(&newest_first)[0], "alice offline");
}

/// `$acceptedAt` is when the authority accepted a version, not the
/// `updatedAt` its writer named: a backfill with an explicit time years
/// back is stamped as it arrives, so history ordered by `$acceptedAt` still
/// ends with the current row, while `$updatedAt` keeps the writer's time.
#[test]
fn an_explicit_updated_at_does_not_move_accepted_at() {
    let synced = Synced::new();
    let note = row(1);
    insert(&synced.server, note, "first");
    let backfilled_at: u64 = 1_577_836_800_000; // 2020-01-01
    block_on(synced.server.update(
        "notes",
        note,
        title("backfilled"),
        jazz::db::UpdateOptions {
            updated_at_ms: Some(backfilled_at),
            ..Default::default()
        },
    ))
    .unwrap();
    // A later ordinary write, in the same millisecond or not.
    update(&synced.server, note, "after");
    let versions = read(&synced.server, &history_of(note), ReadOpts::default());
    assert_eq!(
        titles(&versions),
        ["first", "backfilled", "after"],
        "in accept order"
    );
    let times: Vec<u64> = versions.iter().map(accepted_at).collect();
    assert!(
        times.windows(2).all(|pair| pair[0] < pair[1]),
        "strictly increasing in accept order: {times:?}"
    );
    let ms = |accepted: u64| accepted >> 18;
    assert!(
        ms(times[1]) > backfilled_at,
        "accepted now, not at the backfilled time: {}",
        ms(times[1])
    );
    // The backfilled version keeps the writer's time.
    let backfilled = read(
        &synced.server,
        &Query::from("history.notes")
            .filter(eq(col("id"), lit(Value::Uuid(note.0))))
            .select(["title", "$updatedAt"])
            .order_by("$acceptedAt", OrderDirection::Asc),
        ReadOpts::default(),
    );
    assert!(
        format!("{:?}", cell(&backfilled[1], "$updatedAt")).contains(&backfilled_at.to_string()),
        "$updatedAt keeps the writer's time: {:?}",
        cell(&backfilled[1], "$updatedAt")
    );
}

/// Notes, links that name one, and drafts, which nobody reads.
fn linked_schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("links")
                    .column("title", ColumnType::Text)
                    .fk_column("note", "notes")
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("drafts")
                    .column("title", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

/// Alice's store, and what the server sent her, which each test hands over
/// as it needs. She holds notes 1 and 2 and link 3 to note 1, and doesn't
/// know which transactions wrote them.
struct Handed {
    server: Db,
    alice: Db,
    down: Queue,
    allowance: Rc<Cell<usize>>,
    _held: Vec<jazz::db::SubscriptionStream>,
}

impl Handed {
    /// One transaction wrote all three rows, or each its own.
    fn new(one_transaction: bool) -> Self {
        let server = open(linked_schema(), SERVER_NODE, AuthorSubject::SYSTEM);
        let author = AuthorSubject::for_test_bytes([0xa1; 16]);
        let alice = open(linked_schema(), ALICE_NODE, author);
        let (up, down): (Queue, Queue) = Default::default();
        let allowance = Rc::new(Cell::new(usize::MAX));
        std::mem::forget(block_on(alice.connect_upstream(Box::new(Paced {
            out: up.clone(),
            inbox: down.clone(),
            allowance: allowance.clone(),
        }))));
        block_on(server.accept_subscriber(
            Box::new(Paced {
                out: down.clone(),
                inbox: up,
                allowance: Rc::new(Cell::new(usize::MAX)),
            }),
            author,
        ))
        .unwrap();
        let mut id = jazz::tools::OpenTransactionId::new();
        block_on(server.begin_mergeable(id)).unwrap();
        let mut link = title("link");
        link.insert("note".into(), Value::Uuid(row(1).0));
        for (table, n, cells) in [
            ("notes", 1, title("first")),
            ("notes", 2, title("other")),
            ("links", 3, link),
        ] {
            let options = jazz::db::InsertOptions {
                row_id: Some(row(n)),
                ..Default::default()
            };
            block_on(server.tx_ref(id).insert(table, cells, options)).unwrap();
            if !one_transaction {
                block_on(server.commit_mergeable_handle(id)).unwrap();
                id = jazz::tools::OpenTransactionId::new();
                block_on(server.begin_mergeable(id)).unwrap();
            }
        }
        block_on(server.commit_mergeable_handle(id)).unwrap();
        let mut handed = Self {
            server,
            alice,
            down,
            allowance,
            _held: Vec::new(),
        };
        handed._held = ["notes", "links"]
            .map(|table| handed.follow(&Query::from(table), ReadOpts::default()))
            .into();
        handed.settle();
        handed
    }

    fn follow(&self, query: &Query, opts: ReadOpts) -> jazz::db::SubscriptionStream {
        let prepared = self.alice.prepare_query(query).unwrap();
        block_on(self.alice.subscribe(&prepared, opts)).unwrap()
    }

    /// A live remote history, asked for but not yet answered.
    fn follow_history(
        &self,
        table: &str,
        filter: jazz::query::Predicate,
    ) -> jazz::db::SubscriptionStream {
        let history = Query::from(format!("history.{table}"))
            .filter(filter)
            .order_by("$acceptedAt", OrderDirection::Asc);
        let remote = ReadOpts {
            tier: ReadTier::Remote,
            ..Default::default()
        };
        self.follow(&history, remote)
    }

    /// The server answers what Alice asked; the answer waits on the link.
    fn answer(&self) {
        self.allowance.set(0);
        block_on(self.alice.tick()).unwrap();
        block_on(self.server.tick()).unwrap();
        assert!(!self.down.borrow().is_empty());
    }

    /// Hand over all that waits, one message a tick.
    fn hand_over(&self) {
        while !self.down.borrow().is_empty() {
            self.allowance.set(1);
            block_on(self.alice.tick()).unwrap();
        }
    }

    fn settle(&self) {
        self.allowance.set(usize::MAX);
        for _ in 0..4 {
            block_on(self.alice.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
        }
        block_on(self.alice.tick()).unwrap();
    }
}

fn ids(rows: &[u8]) -> jazz::query::Predicate {
    let rows = rows.iter().map(|n| lit(Value::Uuid(row(*n).0)));
    jazz::query::in_list(col("id"), rows)
}

/// The versions a live history's events added, in their order.
fn added(subscription: &mut jazz::db::SubscriptionStream) -> Vec<String> {
    let events = events(subscription);
    events.into_iter().flat_map(|(added, _)| added).collect()
}

/// The titles of each event waiting on a subscription: added, then updated.
fn events(subscription: &mut jazz::db::SubscriptionStream) -> Vec<(Vec<String>, Vec<String>)> {
    std::iter::from_fn(|| subscription.try_next_event())
        .map(|event| match event {
            jazz::db::SubscriptionEvent::Delta {
                added,
                updated,
                removed,
                ..
            } => {
                assert!(removed.is_empty());
                let titled = |rows: &[jazz::db::SubscriptionOutputRow]| {
                    let rows: Vec<_> = rows.iter().map(|row| (**row).clone()).collect();
                    titles(&rows)
                };
                (titled(&added), titled(&updated))
            }
            other => panic!("the subscription failed: {other:?}"),
        })
        .collect()
}

/// Alice follows the histories of a note and a link that one transaction
/// wrote, and holds both rows. The server's two answers arrive one after the
/// other. The second names a transaction she knows by then, and its history
/// lists its version all the same.
///
/// ```text
/// server ──Rows(note, its writer)──► alice: note [first]
///        ──Rows(link, same writer)─► alice: link [link]
/// ```
#[test]
fn a_history_lists_a_held_version_whose_writer_another_answer_named() {
    let handed = Handed::new(true);
    let mut note = handed.follow_history("notes", ids(&[1]));
    handed.answer();
    let mut link = handed.follow_history("links", ids(&[3]));
    handed.answer();
    let named = handed
        .down
        .borrow()
        .iter()
        .filter(|message| matches!(message, SyncMessage::Rows { tx_ids, .. } if !tx_ids.is_empty()))
        .count();
    assert_eq!(named, 2, "each answer names the writer");
    handed.hand_over();
    assert_eq!(added(&mut note), ["first"]);
    assert_eq!(added(&mut link), ["link"]);
}

/// Alice follows the histories of two notes, and holds both. The server
/// answers them together, in two messages, as it does with many megabytes: the
/// first names the writers of both versions, the second has only the other
/// note's version. That note's history lists it. The test splits the answer
/// on the link.
///
/// ```text
/// server ──Rows(both writers, note 1)──► alice: note 1 [first]
///        ──Rows(note 2)────────────────► alice: note 2 [other]
/// ```
#[test]
fn histories_list_the_held_versions_of_a_split_answer() {
    let handed = Handed::new(false);
    let mut note = handed.follow_history("notes", ids(&[1]));
    let mut other = handed.follow_history("notes", ids(&[2]));
    handed.answer();
    let mut split = VecDeque::new();
    for message in handed.down.take() {
        let SyncMessage::Rows {
            mut images,
            mut tx_ids,
            merges,
            fates,
        } = message
        else {
            split.push_back(message);
            continue;
        };
        assert_eq!((images.len(), tx_ids.len()), (2, 2));
        images.sort_by_key(|image| image.at);
        for image in images {
            split.push_back(SyncMessage::Rows {
                images: vec![image],
                tx_ids: std::mem::take(&mut tx_ids),
                merges: merges.clone(),
                fates: fates.clone(),
            });
        }
    }
    handed.down.replace(split);
    handed.hand_over();
    assert_eq!(added(&mut note), ["first"]);
    assert_eq!(added(&mut other), ["other"]);
}

/// Alice follows the history of two notes, and holds one of them. The answer
/// brings a new version and one she has, and both come in one change.
#[test]
fn new_and_held_versions_of_an_answer_come_in_one_change() {
    let handed = Handed::new(false);
    handed.allowance.set(0);
    insert(&handed.server, row(5), "new");
    let mut history = handed.follow_history("notes", ids(&[1, 5]));
    handed.settle();
    let mut changes = events(&mut history);
    changes.retain(|(added, updated)| !added.is_empty() || !updated.is_empty());
    let both = vec!["first".to_owned(), "new".to_owned()];
    assert_eq!(changes, [(both, vec![])]);
}

/// The answer to Alice's history of a note brings the version she holds. That
/// changes this history and nothing else: a page of notes, a link shown with
/// its note, the note's other live reads and another note's history neither
/// run again nor report anything. The same answer again changes nothing.
#[test]
fn a_held_version_reaches_only_the_histories_of_its_row() {
    let handed = Handed::new(false);
    let page = Query::from("notes")
        .order_by("title", OrderDirection::Asc)
        .limit(5)
        .offset(1);
    let titled = eq(col("title"), lit(Value::String("other".into())));
    let mut others = [
        handed.follow(&page, ReadOpts::default()),
        handed.follow(&Query::from("links").include("note"), ReadOpts::default()),
        handed.follow_history("notes", ids(&[2])),
        // The same rows, by a filter with the id inside a conjunction.
        handed.follow_history(
            "notes",
            jazz::query::Predicate::All(vec![titled, ids(&[2])]),
        ),
    ];
    handed.settle();
    for other in &mut others {
        assert!(!events(other).is_empty(), "it opened");
    }

    let mut history = handed.follow_history("notes", ids(&[1]));
    handed.answer();
    let answer: VecDeque<_> = handed.down.borrow().clone();
    let woken = || handed.alice.fanout_stats().woken;
    let before = woken();
    handed.hand_over();
    assert_eq!(added(&mut history), ["first"]);
    assert_eq!(woken() - before, 1, "the note's history alone");
    for other in &mut others {
        assert_eq!(events(other), []);
    }

    let rows = |message: &SyncMessage| matches!(message, SyncMessage::Rows { .. });
    handed
        .down
        .borrow_mut()
        .extend(answer.into_iter().filter(rows));
    assert!(!handed.down.borrow().is_empty());
    let before = woken();
    handed.hand_over();
    assert_eq!(woken() - before, 1, "the answer came again");
    assert_eq!(events(&mut history), [], "and changed nothing");
}

/// Rows that come again outside a history's answer name no transactions, as
/// after a reconnect. No live read runs for them.
#[test]
fn rows_sent_again_without_their_writers_wake_nothing() {
    let handed = Handed::new(false);
    let mut history = handed.follow_history("notes", ids(&[1]));
    handed.answer();
    let mut answer = handed.down.borrow().clone();
    handed.hand_over();
    assert_eq!(added(&mut history), ["first"]);

    answer.retain_mut(|message| match message {
        SyncMessage::Rows { tx_ids, images, .. } => {
            tx_ids.clear();
            !images.is_empty()
        }
        _ => false,
    });
    assert!(!answer.is_empty());
    handed.down.replace(answer);
    let before = handed.alice.fanout_stats().woken;
    handed.hand_over();
    assert_eq!(handed.alice.fanout_stats().woken, before);
    assert_eq!(events(&mut history), []);
}

/// Storing the answer to Alice's history fails, after its held version was
/// taken in. Nothing of the failed tick stays behind: the next one wakes no
/// live read. When the server answers again, the history lists the version.
#[test]
fn a_failed_tick_leaves_no_history_to_wake() {
    let handed = Handed::new(false);
    let mut history = handed.follow_history("notes", ids(&[1]));
    handed.answer();
    let answer = handed.down.borrow().clone();
    let at = answer
        .iter()
        .position(|message| matches!(message, SyncMessage::Rows { .. }))
        .expect("the answer has rows");
    // No server sends this by itself here: it gives the failure a place
    // after the rows, in another table.
    handed.down.borrow_mut().insert(
        at + 1,
        SyncMessage::CurrentHidden(jazz::db::HiddenCurrent {
            table: "drafts".into(),
            id: [4; 16],
            key: Vec::new(),
            at: 1,
        }),
    );
    handed.alice.fail_after_next_withhold_for_test();
    handed.allowance.set(usize::MAX);
    let before = handed.alice.fanout_stats();
    block_on(handed.alice.tick()).unwrap_err();
    block_on(handed.alice.tick()).unwrap();
    let after = handed.alice.fanout_stats();
    assert_eq!(after.woken - before.woken, 0, "nothing was stored");
    assert_eq!(events(&mut history), []);

    handed.down.replace(answer);
    handed.hand_over();
    assert_eq!(added(&mut history), ["first"]);
}

/// A tick fails inside the message that names the writers of Alice's history.
/// Alice doesn't take later messages for more of that answer: rows sent again
/// without their writers wake no live read.
#[test]
fn a_failed_answer_does_not_reach_into_later_messages() {
    let handed = Handed::new(false);
    let mut history = handed.follow_history("notes", ids(&[1]));
    handed.answer();
    let is_rows = |message: &SyncMessage| matches!(message, SyncMessage::Rows { .. });
    let mut answer = handed.down.take();
    answer.retain(is_rows);
    let mut replay = answer.clone();
    for message in &mut replay {
        if let SyncMessage::Rows { tx_ids, .. } = message {
            tx_ids.clear();
        }
    }
    let Some(SyncMessage::Rows { images, tx_ids, .. }) = answer.back_mut() else {
        panic!("the answer has rows");
    };
    assert!(!tx_ids.is_empty(), "the answer names its writers");
    // An unsettled version without its writer is refused, after the others.
    let mut refused = images[0].clone();
    refused.at = jazz::db::Pos::pending(1);
    images.push(refused);

    handed.allowance.set(usize::MAX);
    handed.down.replace(answer);
    block_on(handed.alice.tick()).unwrap_err();
    let before = handed.alice.fanout_stats().woken;
    handed.down.replace(replay);
    handed.hand_over();
    assert_eq!(handed.alice.fanout_stats().woken, before);
    assert_eq!(events(&mut history), []);
}
