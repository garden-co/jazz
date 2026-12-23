//! Deletes of a row that is deleted already (SPEC 7, "Deletes of a deleted
//! row"): the authority applies one as a no-op if the writer may delete the
//! row now, or could just before it was deleted, and refuses it as it
//! refuses the delete of a missing row otherwise. And writes that name no
//! branch, to a row on several of them.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use crate::common::duplex_transport;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use duplex_transport::duplex;
use jazz::db::{
    Db, DbConfig, DbIdentity, Error, ExactWriteTarget, InsertOptions, ReadOpts, ReadTier, Upstream,
    block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::BranchSelector;
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    CmpOp, ColumnType, OpenTransactionId, Operation, PolicyExpr, PolicyValue, SchemaBuilder,
    TablePolicies, TableSchemaBuilder,
};
use jazz::tx::DurabilityTier;

use common::compile_schema;

fn me() -> PolicyValue {
    PolicyValue::SessionRef(vec!["identity".to_owned(), "subject".to_owned()])
}

fn outer(column: &str) -> PolicyValue {
    PolicyValue::SessionRef(vec!["__jazz_outer_row".to_owned(), column.to_owned()])
}

fn cmp(column: &str, value: PolicyValue) -> PolicyExpr {
    PolicyExpr::Cmp {
        column: column.to_owned(),
        op: CmpOp::Eq,
        value,
    }
}

/// The writer has a row in `table` naming the project in `column`.
fn listed(table: &str, column: &str) -> PolicyExpr {
    PolicyExpr::Exists {
        table: table.to_owned(),
        condition: Box::new(PolicyExpr::And(vec![
            cmp("project", outer(column)),
            cmp("account", me()),
        ])),
    }
}

/// What the project a link names in `identifier` grants.
fn inherits_from(operation: Operation) -> PolicyExpr {
    PolicyExpr::InheritsFrom {
        operation,
        table_column: "scopeId".to_owned(),
        id_column: "identifier".to_owned(),
        tables: vec!["projects".to_owned()],
        branch_column: None,
    }
}

/// A project's members delete it, its members, tasks and links. `boards` are
/// deleted by anyone who isn't in `bans`. `pages`, on branches, and `logs`
/// are for whoever wrote them.
fn schema() -> JazzSchema {
    let member = |column| {
        TablePolicies::new()
            .with_select(listed("members", column))
            .with_insert(PolicyExpr::True)
            .with_delete(listed("members", column))
    };
    let own = TablePolicies::new()
        .with_select(cmp("account", me()))
        .with_insert(cmp("account", me()))
        .with_update(Some(cmp("account", me())), cmp("account", me()))
        .with_delete(cmp("account", me()));
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("projects")
                    .column("title", ColumnType::Text)
                    .policies(member("id")),
            )
            .table(
                TableSchemaBuilder::new("members")
                    .fk_column("project", "projects")
                    .column("account", ColumnType::Text)
                    .policies(member("project")),
            )
            .table(
                TableSchemaBuilder::new("tasks")
                    .fk_column("project", "projects")
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::inherits(Operation::Select, "project"))
                            .with_insert(PolicyExpr::True)
                            .with_delete(PolicyExpr::inherits(Operation::Delete, "project")),
                    ),
            )
            .table(
                TableSchemaBuilder::new("links")
                    .column("scopeId", ColumnType::Uuid)
                    .fk_column("identifier", "projects")
                    .policies(
                        TablePolicies::new()
                            .with_select(inherits_from(Operation::Select))
                            .with_insert(PolicyExpr::True)
                            .with_delete(inherits_from(Operation::Delete)),
                    ),
            )
            .table(
                TableSchemaBuilder::new("boards")
                    .column("title", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::False)
                            .with_delete(PolicyExpr::Not(Box::new(listed("bans", "id")))),
                    ),
            )
            .table(
                TableSchemaBuilder::new("bans")
                    .fk_column("project", "boards")
                    .column("account", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::False)),
            )
            .table(
                TableSchemaBuilder::new("pages")
                    .column("copy", ColumnType::Text)
                    .column("account", ColumnType::Text)
                    .branch_by("copy")
                    .policies(own.clone()),
            )
            .table(
                TableSchemaBuilder::new("logs")
                    .column("account", ColumnType::Text)
                    .policies(own),
            )
            .build(),
    )
}

fn config(node: u8, author: AuthorSubject) -> DbConfig {
    DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn authority() -> Db {
    block_on(Db::open_history_complete(config(
        0xee,
        AuthorSubject::SYSTEM,
    )))
    .unwrap()
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn bob() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xb0; 16])
}

fn eve() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xe0; 16])
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

const PROJECT: u8 = 0x10;
const TASK: u8 = 0x20;
const LINK: u8 = 0x21;
const ALICE_IN: u8 = 0x31;
const BOB_IN: u8 = 0x32;
const MISSING: u8 = 0x99;

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn account(author: AuthorSubject) -> Value {
    Value::String(author.principal_parts().1)
}

fn cells<const N: usize>(cells: [(&str, Value); N]) -> BTreeMap<String, Value> {
    cells
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value))
        .collect()
}

fn at(id: RowUuid) -> InsertOptions {
    InsertOptions {
        row_id: Some(id),
        ..Default::default()
    }
}

fn put<const N: usize>(db: &Db, table: &str, id: u8, values: [(&str, Value); N]) {
    block_on(db.insert(table, cells(values), at(row(id)))).unwrap();
}

fn set_account(db: &Db, table: &str, id: u8, who: AuthorSubject) {
    let values = cells([("account", account(who))]);
    block_on(db.update(table, row(id), values, Default::default())).unwrap();
}

fn remove(db: &Db, table: &str, id: u8) {
    block_on(db.delete(table, row(id), Default::default())).unwrap();
}

/// The authority with a project, its task and link, and Alice and Bob as members.
fn project() -> Db {
    let server = authority();
    put(&server, "projects", PROJECT, [("title", text("p"))]);
    let of = || Value::Uuid(row(PROJECT).0);
    put(&server, "tasks", TASK, [("project", of())]);
    let scope = block_on(server.table_identity("projects"))
        .unwrap()
        .unwrap();
    put(
        &server,
        "links",
        LINK,
        [("scopeId", Value::Uuid(scope.0)), ("identifier", of())],
    );
    for (id, who) in [(ALICE_IN, alice()), (BOB_IN, bob())] {
        put(
            &server,
            "members",
            id,
            [("project", of()), ("account", account(who))],
        );
    }
    server
}

/// A device, which may hold none of the rows it deletes.
struct Device {
    db: Db,
    author: AuthorSubject,
    upstream: Option<Upstream>,
}

impl Device {
    fn new(node: u8, author: AuthorSubject, server: &Db) -> Self {
        let mut device = Self {
            db: block_on(Db::open(config(node, author))).unwrap(),
            author,
            upstream: None,
        };
        device.connect(server);
        device
    }

    fn connect(&mut self, server: &Db) {
        let (client_side, server_side) = duplex();
        self.upstream = Some(block_on(self.db.connect_upstream(client_side)));
        server.accept_subscriber(server_side, self.author).unwrap();
    }

    fn disconnect(&mut self) {
        let upstream = self.upstream.take().expect("connected");
        assert!(self.db.detach_connection(&upstream));
    }

    fn drive<T>(&self, server: &Db, future: impl Future<Output = T>) -> T {
        let mut future = pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        for _ in 0..200 {
            if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
                return output;
            }
            for db in [&self.db, server, &self.db] {
                block_on(db.tick()).unwrap();
            }
        }
        panic!("did not complete");
    }

    /// Make `writes` one transaction, without waiting for its verdict.
    fn commit(&self, writes: impl FnOnce(&Db, OpenTransactionId)) -> u64 {
        let batch = OpenTransactionId::new();
        block_on(self.db.begin_mergeable(batch)).unwrap();
        writes(&self.db, batch);
        block_on(self.db.commit_mergeable_handle(batch)).unwrap().0
    }

    fn verdict(&self, server: &Db, tx: u64) -> Result<(), Error> {
        self.drive(
            server,
            self.db.wait_for_transaction(tx, DurabilityTier::Global),
        )
        .map(|_| ())
    }

    fn deletes(&self, server: &Db, rows: &[(&str, u8)]) -> Result<(), Error> {
        let tx = self.commit(|db, tx| stage(db, tx, rows));
        self.verdict(server, tx)
    }
}

fn stage(db: &Db, tx: OpenTransactionId, rows: &[(&str, u8)]) {
    for (table, id) in rows {
        block_on(db.tx_ref(tx).delete(table, row(*id), Default::default())).unwrap();
    }
}

/// The rows of `table` that `db` holds.
fn count(db: &Db, table: &str) -> usize {
    let prepared = db.prepare_query(&Query::from(table)).unwrap();
    let opts = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..Default::default()
    };
    block_on(db.all(&prepared, opts)).unwrap().len()
}

/// The answer to `device`'s delete of row `id` is the one it gets for a row
/// that never existed.
fn refused_like_missing(server: &Db, device: &Device, table: &str, id: u8) {
    let missing = device.deletes(server, &[(table, MISSING)]).unwrap_err();
    // Again too: a refusal leaves nothing of the row on the device.
    for _ in 0..2 {
        let refused = device.deletes(server, &[(table, id)]).unwrap_err();
        assert!(refused.is_authorization_denied(), "{refused:?}");
        assert_eq!(
            (refused.code, refused.reason, &refused.message),
            (missing.code, missing.reason, &missing.message)
        );
    }
}

/// Bob and two backends repeat Alice's delete, none of them holding the
/// project.
#[test]
fn a_member_and_the_backend_repeat_a_delete() {
    let server = project();
    for (node, author) in [
        (1, alice()),
        (2, bob()),
        (3, AuthorSubject::SYSTEM),
        (4, AuthorSubject::SYSTEM),
    ] {
        Device::new(node, author, &server)
            .deletes(&server, &[("projects", PROJECT)])
            .unwrap();
    }
}

#[test]
fn an_account_without_access_is_answered_as_for_a_missing_row() {
    let server = project();
    let eve = Device::new(1, eve(), &server);
    refused_like_missing(&server, &eve, "projects", PROJECT);
    remove(&server, "projects", PROJECT);
    refused_like_missing(&server, &eve, "projects", PROJECT);
}

/// A transaction that lets its writer in vouches for none of its deletes.
#[test]
fn a_transaction_does_not_vouch_for_its_own_repeated_delete() {
    let server = project();
    remove(&server, "projects", PROJECT);
    let eve = Device::new(1, eve(), &server);
    let tx = eve.commit(|db, tx| {
        block_on(db.tx_ref(tx).insert(
            "members",
            cells([
                ("project", Value::Uuid(row(PROJECT).0)),
                ("account", account(eve.author)),
            ]),
            Default::default(),
        ))
        .unwrap();
        stage(db, tx, &[("projects", PROJECT)]);
    });
    assert!(
        eve.verdict(&server, tx)
            .unwrap_err()
            .is_authorization_denied()
    );
}

/// Alice and Bob each delete the project with its task, link and members,
/// in one transaction, offline: whichever arrives second finds its access
/// deleted. Both apply, whatever the order of their deletes, with Bob's
/// other write.
#[test]
fn two_members_delete_a_project_with_what_grants_them_access() {
    let forward = [
        ("tasks", TASK),
        ("links", LINK),
        ("projects", PROJECT),
        ("members", ALICE_IN),
        ("members", BOB_IN),
    ];
    let mut backward = forward;
    backward.reverse();
    for rows in [forward, backward] {
        let server = project();
        let alice = Device::new(1, alice(), &server);
        let mut bob = Device::new(2, bob(), &server);
        bob.disconnect();
        let tx = bob.commit(|db, tx| {
            stage(db, tx, &rows);
            block_on(db.tx_ref(tx).insert(
                "logs",
                cells([("account", account(bob.author))]),
                Default::default(),
            ))
            .unwrap();
        });
        alice.deletes(&server, &forward).unwrap();
        bob.connect(&server);
        bob.verdict(&server, tx).unwrap();
        assert_eq!(count(&server, "logs"), 1);
        for table in ["projects", "tasks", "links", "members"] {
            assert_eq!(count(&server, table), 0, "{table}");
        }
    }
}

/// Access Bob lost before the project was deleted doesn't count; access he
/// lost after it does.
#[test]
fn access_counts_as_it_was_when_the_row_was_deleted() {
    let server = project();
    let bob = Device::new(1, bob(), &server);
    remove(&server, "members", BOB_IN);
    remove(&server, "projects", PROJECT);
    refused_like_missing(&server, &bob, "projects", PROJECT);

    let server = project();
    let bob = Device::new(1, bob.author, &server);
    remove(&server, "projects", PROJECT);
    remove(&server, "members", BOB_IN);
    bob.deletes(&server, &[("projects", PROJECT)]).unwrap();
}

/// Bob's device holds the project and deletes it offline, while Alice
/// deletes it too. The delete is accepted while he has access. If he was
/// removed first it is refused, and the project stays gone from his device.
#[test]
fn an_offline_delete_of_a_row_deleted_meanwhile() {
    for removed in [false, true] {
        let server = project();
        let mut bob = Device::new(1, bob(), &server);
        let prepared = bob.db.prepare_query(&Query::from("projects")).unwrap();
        let _held = block_on(bob.db.subscribe(&prepared, ReadOpts::default())).unwrap();
        for _ in 0..4 {
            block_on(bob.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        block_on(bob.db.tick()).unwrap();
        assert_eq!(count(&bob.db, "projects"), 1);

        bob.disconnect();
        let tx = bob.commit(|db, tx| stage(db, tx, &[("projects", PROJECT)]));
        if removed {
            remove(&server, "members", BOB_IN);
        }
        remove(&server, "projects", PROJECT);
        bob.connect(&server);
        assert_eq!(bob.verdict(&server, tx).is_err(), removed);
        for _ in 0..4 {
            block_on(server.tick()).unwrap();
            block_on(bob.db.tick()).unwrap();
        }
        assert_eq!(count(&bob.db, "projects"), 0);
    }
}

/// Without the history that shows Bob had access, only his access now counts.
#[test]
fn truncated_history_grants_nothing() {
    for (table, ids) in [
        ("projects", [PROJECT, PROJECT]),
        ("members", [BOB_IN, ALICE_IN]),
    ] {
        let server = project();
        remove(&server, "projects", PROJECT);
        remove(&server, "members", BOB_IN);
        block_on(server.tick()).unwrap();
        for _ in 0..2 {
            block_on(server.truncate_history(table, &ids.map(row))).unwrap();
            block_on(server.tick()).unwrap();
        }
        let (alice, bob) = (
            Device::new(1, alice(), &server),
            Device::new(2, bob(), &server),
        );
        refused_like_missing(&server, &bob, "projects", PROJECT);
        alice.deletes(&server, &[("projects", PROJECT)]).unwrap();
    }
}

/// The server with a deleted board, and Bob banned from it, before or after
/// it was deleted.
fn board(banned_before: bool) -> Db {
    let server = authority();
    let ban = |server: &Db, id| {
        put(
            server,
            "bans",
            id,
            [
                ("project", Value::Uuid(row(PROJECT).0)),
                ("account", account(bob())),
            ],
        );
    };
    put(&server, "boards", PROJECT, [("title", text("b"))]);
    if banned_before {
        ban(&server, 1);
    }
    remove(&server, "boards", PROJECT);
    ban(&server, 2);
    block_on(server.tick()).unwrap();
    server
}

/// A policy that denies by what exists counts as it was then too.
#[test]
fn a_ban_counts_if_it_was_there_when_the_board_was_deleted() {
    for banned_before in [false, true] {
        let server = board(banned_before);
        let bob = Device::new(1, bob(), &server);
        let answer = bob.deletes(&server, &[("boards", PROJECT)]);
        assert_eq!(answer.is_err(), banned_before, "{answer:?}");
    }
}

/// Erasing Bob's ban, or truncating its history, since the board was
/// deleted must not make him look allowed back then.
#[test]
fn a_past_state_with_rows_removed_grants_nothing() {
    let server = board(true);
    block_on(server.erase_rows("bans", &[row(1)])).unwrap();
    block_on(server.tick()).unwrap();
    let bob = Device::new(1, bob(), &server);
    let refused = bob.deletes(&server, &[("boards", PROJECT)]).unwrap_err();
    assert!(refused.is_authorization_denied(), "{refused:?}");

    let server = board(true);
    for step in 0..2 {
        set_account(&server, "bans", 1, if step == 0 { eve() } else { alice() });
        block_on(server.tick()).unwrap();
        block_on(server.truncate_history("bans", &[row(1)])).unwrap();
        block_on(server.tick()).unwrap();
    }
    let bob = Device::new(1, bob.author, &server);
    let refused = bob.deletes(&server, &[("boards", PROJECT)]).unwrap_err();
    assert!(refused.is_authorization_denied(), "{refused:?}");
}

/// An erased project answers its former member, and a stranger, as a
/// missing one does.
#[test]
fn an_erased_row_answers_as_a_missing_one() {
    let server = project();
    remove(&server, "projects", PROJECT);
    remove(&server, "members", BOB_IN);
    block_on(server.tick()).unwrap();
    block_on(server.erase_rows("projects", &[row(PROJECT)])).unwrap();
    block_on(server.tick()).unwrap();
    for (node, author) in [(1, bob()), (2, eve())] {
        let device = Device::new(node, author, &server);
        refused_like_missing(&server, &device, "projects", PROJECT);
    }
}

/// A page on two branches, written to without naming one: its writer is
/// asked for a branch, and an account that may read neither copy is
/// answered as for a missing page.
#[test]
fn a_row_on_several_branches_names_them_only_to_its_readers() {
    let server = authority();
    for copy in ["main", "next"] {
        block_on(server.insert(
            "pages",
            cells([("account", account(alice()))]),
            InsertOptions {
                row_id: Some(row(1)),
                target: ExactWriteTarget::Branch(BranchSelector::new([("copy", text(copy))])),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    let (alice, eve) = (
        Device::new(1, alice(), &server),
        Device::new(2, eve(), &server),
    );
    refused_like_missing(&server, &eve, "pages", 1);
    let asked = alice.deletes(&server, &[("pages", 1)]).unwrap_err();
    assert!(asked.message.contains("several branches"), "{asked:?}");
}
