//! Deletes of a row that is deleted already (SPEC 7, "Deletes of a deleted
//! row"): the authority applies one as a no-op if the writer may delete the
//! row now, or could if the commit that deleted it were undone, and refuses
//! it as it refuses the delete of a missing row otherwise. And writes that name no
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
    Db, DbConfig, DbIdentity, Error, ExactWriteTarget, InsertOptions, ReadOpts, ReadTier,
    UpdateOptions, UpsertOptions, Upstream, block_on,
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
/// deleted by anyone who isn't in `bans`, and so are their `cards`. `pages`, on branches, and `logs`
/// are for whoever wrote them, who deletes `drafts`, on branches too, but
/// reads none. `rooms` are deleted by their `guests`, a table
/// that keeps only its latest versions.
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
                TableSchemaBuilder::new("cards")
                    .fk_column("board", "boards")
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::False)
                            .with_delete(PolicyExpr::inherits(Operation::Delete, "board")),
                    ),
            )
            .table(
                TableSchemaBuilder::new("bans")
                    .fk_column("project", "boards")
                    .column("account", ColumnType::Text)
                    .policies(TablePolicies::new().with_select(PolicyExpr::False)),
            )
            .table(
                TableSchemaBuilder::new("rooms")
                    .column("title", ColumnType::Text)
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::False)
                            .with_delete(listed("guests", "id")),
                    ),
            )
            .table(
                TableSchemaBuilder::new("guests")
                    .fk_column("project", "rooms")
                    .column("account", ColumnType::Text)
                    .latest_only()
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
                TableSchemaBuilder::new("drafts")
                    .column("copy", ColumnType::Text)
                    .column("account", ColumnType::Text)
                    .branch_by("copy")
                    .policies(
                        TablePolicies::new()
                            .with_select(PolicyExpr::False)
                            .with_delete(cmp("account", me())),
                    ),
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

/// Delete `rows` in one commit of the server's own.
fn delete_together(server: &Db, rows: &[(&str, u8)]) {
    let tx = OpenTransactionId::new();
    block_on(server.begin_mergeable(tx)).unwrap();
    stage(server, tx, rows);
    block_on(server.commit_mergeable_handle(tx)).unwrap();
    block_on(server.tick()).unwrap();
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

/// Access that ended with the project counts, however much changed since.
/// Access Bob lost in another commit doesn't, before or after.
#[test]
fn access_counts_if_the_deleting_commit_ended_it() {
    for first in [("members", BOB_IN), ("projects", PROJECT)] {
        let server = project();
        remove(&server, first.0, first.1);
        for (table, id) in [("members", BOB_IN), ("projects", PROJECT)] {
            if (table, id) != first {
                remove(&server, table, id);
            }
        }
        let bob = Device::new(1, bob(), &server);
        refused_like_missing(&server, &bob, "projects", PROJECT);
    }

    let server = project();
    let bob = Device::new(1, bob(), &server);
    delete_together(&server, &[("projects", PROJECT), ("members", BOB_IN)]);
    put(&server, "projects", 0x11, [("title", text("later"))]);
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
    for (table, id) in [("projects", PROJECT), ("members", BOB_IN)] {
        let server = project();
        delete_together(&server, &[("projects", PROJECT), ("members", BOB_IN)]);
        block_on(server.truncate_history(table, &[row(id)])).unwrap();
        block_on(server.tick()).unwrap();
        let (alice, bob) = (
            Device::new(1, alice(), &server),
            Device::new(2, bob(), &server),
        );
        refused_like_missing(&server, &bob, "projects", PROJECT);
        alice.deletes(&server, &[("projects", PROJECT)]).unwrap();
    }
}

/// A row the deleting commit wrote counts as a later commit left it: Bob's
/// membership was restored since, and deleted once more.
#[test]
fn a_later_write_replaces_what_the_deleting_commit_ended() {
    let server = project();
    delete_together(&server, &[("projects", PROJECT), ("members", BOB_IN)]);
    let bob = Device::new(1, bob(), &server);
    bob.deletes(&server, &[("projects", PROJECT)]).unwrap();
    block_on(server.restore("members", row(BOB_IN), None, Default::default())).unwrap();
    bob.deletes(&server, &[("projects", PROJECT)]).unwrap();
    remove(&server, "members", BOB_IN);
    refused_like_missing(&server, &bob, "projects", PROJECT);

    // Deleted a second time, the project answers by its second deletion.
    let server = project();
    remove(&server, "members", BOB_IN);
    remove(&server, "projects", PROJECT);
    for (table, id) in [("projects", PROJECT), ("members", BOB_IN)] {
        block_on(server.restore(table, row(id), None, Default::default())).unwrap();
    }
    delete_together(&server, &[("projects", PROJECT), ("members", BOB_IN)]);
    let bob = Device::new(1, self::bob(), &server);
    bob.deletes(&server, &[("projects", PROJECT)]).unwrap();
}

/// The deleting commit also gave Bob's place to Alice. A table that keeps
/// its history shows he had it, and one that keeps only its latest versions
/// is not asked, though it may still hold the version before.
#[test]
fn a_latest_only_table_shows_only_access_now() {
    for (table, access, refused) in [("projects", "members", false), ("rooms", "guests", true)] {
        let server = authority();
        put(&server, table, PROJECT, [("title", text("t"))]);
        let of = |who| {
            [
                ("project", Value::Uuid(row(PROJECT).0)),
                ("account", account(who)),
            ]
        };
        put(&server, access, BOB_IN, of(bob()));
        let tx = OpenTransactionId::new();
        block_on(server.begin_mergeable(tx)).unwrap();
        stage(&server, tx, &[(table, PROJECT)]);
        let to_alice = cells(of(alice()));
        block_on(
            server
                .tx_ref(tx)
                .update(access, row(BOB_IN), to_alice, Default::default()),
        )
        .unwrap();
        block_on(server.commit_mergeable_handle(tx)).unwrap();
        block_on(server.tick()).unwrap();
        let (alice, bob) = (
            Device::new(1, alice(), &server),
            Device::new(2, bob(), &server),
        );
        if refused {
            refused_like_missing(&server, &bob, table, PROJECT);
        } else {
            bob.deletes(&server, &[(table, PROJECT)]).unwrap();
        }
        alice.deletes(&server, &[(table, PROJECT)]).unwrap();
    }
}

/// A policy that denies by what exists: a ban from before the deletion
/// still counts, also one the same commit deleted.
#[test]
fn a_ban_counts_unless_it_ended_before() {
    let ban = [
        ("project", Value::Uuid(row(PROJECT).0)),
        ("account", account(bob())),
    ];
    let server = authority();
    put(&server, "boards", PROJECT, [("title", text("b"))]);
    put(&server, "bans", 1, ban);
    delete_together(&server, &[("boards", PROJECT)]);
    let bob = Device::new(1, bob(), &server);
    let refused = bob.deletes(&server, &[("boards", PROJECT)]).unwrap_err();
    assert!(refused.is_authorization_denied(), "{refused:?}");

    remove(&server, "bans", 1);
    bob.deletes(&server, &[("boards", PROJECT)]).unwrap();
}

/// The same behind an inherited rule: no history removed from a ban, before
/// or after the card's deletion, lets Bob repeat it while a ban stands. The
/// commit that deleted the card may have rewritten that ban.
#[test]
fn a_ban_behind_an_inherited_rule_counts_without_its_history() {
    let ban = || {
        [
            ("project", Value::Uuid(row(PROJECT).0)),
            ("account", account(bob())),
        ]
    };
    let board = || {
        let server = authority();
        put(&server, "boards", PROJECT, [("title", text("b"))]);
        let of = Value::Uuid(row(PROJECT).0);
        put(&server, "cards", TASK, [("board", of)]);
        put(&server, "bans", 1, ban());
        block_on(server.tick()).unwrap();
        server
    };
    let truncate = |server: &Db| {
        block_on(server.truncate_history("bans", &[row(1)])).unwrap();
        block_on(server.tick()).unwrap();
    };
    let refused = |server: &Db| {
        let bob = Device::new(1, bob(), server);
        let refused = bob.deletes(server, &[("cards", TASK)]).unwrap_err();
        assert!(refused.is_authorization_denied(), "{refused:?}");
    };

    // Banned again after the deletion, and the first ban erased or truncated.
    for erase in [true, false] {
        let server = board();
        refused(&server);
        delete_together(&server, &[("cards", TASK)]);
        put(&server, "bans", 2, ban());
        block_on(server.tick()).unwrap();
        if erase {
            block_on(server.erase_rows("bans", &[row(1)])).unwrap();
            block_on(server.tick()).unwrap();
        } else {
            truncate(&server);
        }
        refused(&server);
    }

    for (before, after) in [(false, false), (true, false), (false, true), (true, true)] {
        let server = board();
        if before {
            truncate(&server);
        }
        let tx = OpenTransactionId::new();
        block_on(server.begin_mergeable(tx)).unwrap();
        block_on(
            server
                .tx_ref(tx)
                .update("bans", row(1), cells(ban()), Default::default()),
        )
        .unwrap();
        stage(&server, tx, &[("cards", TASK), ("boards", PROJECT)]);
        block_on(server.commit_mergeable_handle(tx)).unwrap();
        block_on(server.tick()).unwrap();
        if after {
            truncate(&server);
        }
        refused(&server);
        remove(&server, "bans", 1);
        Device::new(2, bob(), &server)
            .deletes(&server, &[("cards", TASK)])
            .unwrap();
    }
}

/// Bob deletes his membership, the project and a log one by one, offline,
/// after Alice did the first two one by one. Only the project's delete is
/// refused: it stays gone from his device, and his other writes stand.
#[test]
fn a_refused_repeat_rolls_back_nothing_else() {
    let server = project();
    let mut bob = Device::new(1, bob(), &server);
    put(&server, "logs", 1, [("account", account(bob.author))]);
    let held: Vec<_> = ["projects", "members", "logs"]
        .into_iter()
        .map(|table| {
            let prepared = bob.db.prepare_query(&Query::from(table)).unwrap();
            block_on(bob.db.subscribe(&prepared, ReadOpts::default())).unwrap()
        })
        .collect();
    let settle = |bob: &Device| {
        for _ in 0..6 {
            block_on(bob.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        block_on(bob.db.tick()).unwrap();
    };
    settle(&bob);
    assert_eq!(
        ["projects", "members", "logs"].map(|table| count(&bob.db, table)),
        [1, 2, 1]
    );

    bob.disconnect();
    let [member, project, log] = [("members", BOB_IN), ("projects", PROJECT), ("logs", 1)]
        .map(|write| bob.commit(|db, tx| stage(db, tx, &[write])));
    let added = bob.commit(|db, tx| {
        let own = cells([("account", account(bob.author))]);
        block_on(db.tx_ref(tx).insert("logs", own, at(row(2)))).unwrap();
    });
    remove(&server, "members", BOB_IN);
    remove(&server, "projects", PROJECT);
    bob.connect(&server);
    bob.verdict(&server, member).unwrap();
    let refused = bob.verdict(&server, project).unwrap_err();
    assert!(refused.is_authorization_denied(), "{refused:?}");
    bob.verdict(&server, log).unwrap();
    bob.verdict(&server, added).unwrap();
    settle(&bob);
    for db in [&bob.db, &server] {
        assert_eq!(count(db, "projects"), 0);
        assert_eq!(count(db, "logs"), 1);
    }
    assert!(count(&bob.db, "members") <= 1);
    drop(held);
}

/// The same in one transaction with an unrelated log: all of it is refused,
/// Bob's device is told, the project stays gone, and it goes on syncing.
#[test]
fn a_refused_repeat_refuses_its_transaction() {
    let server = project();
    let mut bob = Device::new(1, bob(), &server);
    let held: Vec<_> = ["projects", "logs"]
        .into_iter()
        .map(|table| {
            let prepared = bob.db.prepare_query(&Query::from(table)).unwrap();
            block_on(bob.db.subscribe(&prepared, ReadOpts::default())).unwrap()
        })
        .collect();
    let settle = |bob: &Device| {
        for _ in 0..6 {
            block_on(bob.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        block_on(bob.db.tick()).unwrap();
    };
    settle(&bob);
    assert_eq!(count(&bob.db, "projects"), 1);

    let log = |db: &Db, tx, id| {
        let own = cells([("account", account(self::bob()))]);
        block_on(db.tx_ref(tx).insert("logs", own, at(row(id)))).unwrap();
    };
    bob.disconnect();
    let both = bob.commit(|db, tx| {
        stage(db, tx, &[("projects", PROJECT)]);
        log(db, tx, 1);
    });
    assert_eq!(count(&bob.db, "logs"), 1);
    remove(&server, "members", BOB_IN);
    remove(&server, "projects", PROJECT);
    bob.connect(&server);
    let refused = bob.verdict(&server, both).unwrap_err();
    assert!(refused.is_authorization_denied(), "{refused:?}");
    settle(&bob);
    for db in [&bob.db, &server] {
        assert_eq!([count(db, "projects"), count(db, "logs")], [0, 0]);
    }

    let next = bob.commit(|db, tx| log(db, tx, 2));
    bob.verdict(&server, next).unwrap();
    put(&server, "logs", 3, [("account", account(bob.author))]);
    settle(&bob);
    assert_eq!([count(&server, "logs"), count(&bob.db, "logs")], [2, 2]);
    drop(held);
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
/// answered as for a missing page. Whoever may delete a draft is asked too,
/// without reading it, but only for a delete.
#[test]
fn a_row_on_several_branches_names_them_only_to_its_readers() {
    let server = authority();
    for (table, copy) in [
        ("pages", "main"),
        ("pages", "next"),
        ("drafts", "main"),
        ("drafts", "next"),
    ] {
        block_on(server.insert(
            table,
            cells([("account", account(alice()))]),
            InsertOptions {
                row_id: Some(row(1)),
                target: ExactWriteTarget::Branch(BranchSelector::new([("copy", text(copy))])),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    // Updates and upserts run in sessions on the server: a device updates
    // only a row it holds.
    let update = |who: AuthorSubject, table: &str, id: u8| {
        let opts = UpdateOptions {
            identity: server.session_as_bound(who),
            ..Default::default()
        };
        block_on(server.update(table, row(id), cells([("account", account(who))]), opts))
            .unwrap_err()
    };
    let upsert = |who: AuthorSubject, table: &str| {
        let opts = UpsertOptions {
            identity: server.session_as_bound(who),
            ..Default::default()
        };
        let own = cells([("account", account(who)), ("copy", text("main"))]);
        block_on(server.upsert(table, row(1), own, opts)).unwrap_err()
    };
    let asked = |error: Error| {
        assert!(error.message.contains("several branches"), "{error:?}");
    };

    for (nodes, table) in [([1, 2], "pages"), ([3, 4], "drafts")] {
        let eve = Device::new(nodes[0], eve(), &server);
        refused_like_missing(&server, &eve, table, 1);
        let alice = Device::new(nodes[1], alice(), &server);
        asked(alice.deletes(&server, &[(table, 1)]).unwrap_err());
    }
    asked(update(alice(), "pages", 1));
    asked(upsert(alice(), "pages"));
    for (who, table) in [(eve(), "pages"), (alice(), "drafts")] {
        let (refused, missing) = (update(who, table, 1), update(who, table, MISSING));
        assert_eq!(
            (refused.code, refused.reason, refused.message),
            (missing.code, missing.reason, missing.message)
        );
        let refused = upsert(who, table);
        assert!(refused.is_authorization_denied(), "{refused:?}");
    }
}
