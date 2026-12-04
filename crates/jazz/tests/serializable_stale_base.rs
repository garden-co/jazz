//! Serializable writes are first-committer-wins against the row image they
//! were built on (SPEC 3 §3.7, `INV-TX-20`), not only against the
//! transaction's snapshot.
//!
//! A replica can hold an image of a row it no longer watches while its
//! connection position (the snapshot a serializable transaction takes)
//! moves past another writer's edit of that row. A serializable write over
//! that stale image missed the edit: the authority refuses it as a
//! serialization conflict, whatever column either side wrote. It neither
//! writes over the edit (a plain column) nor merges with it (a text-merge
//! column, SPEC 4 §4.6): serializable writes never reach the merge path.
//!
//! ```text
//! alice (authority) ──insert──────────edit "The black cat sat."────────►
//!         │                                   ▲ never seen by bob
//! bob ────┴─ holds "The cat sat." ─ stops watching ─ writes elsewhere ─►
//!                                         (snapshot moves past the edit)
//! bob ──serializable update "The cat slept." over his image ──► refused
//! ```
//!
//! The same holds on a branch, through a branch view over an inherited row
//! (a live base that moved, or a frozen base whose head another writer
//! copied into), for every write: insert, update, upsert (both cases),
//! delete and restore. A replica whose image is current commits as before,
//! and a frozen view is not moved by base edits after its cut.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

#[path = "common/duplex_transport.rs"]
mod duplex_transport;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use duplex_transport::duplex;
use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, ExactWriteTarget, InsertOptions, ReadOpts, ReadTier,
    RemoteLinkHint, RestoreOptions, SubscriptionStream, UpdateOptions, UpsertOptions, Upstream,
    WriteTarget, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase, SnapshotRef};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    CmpOp, ColumnDescriptor, ColumnMergeStrategy, ColumnType, HistoryRetention, OpenTransactionId,
    PolicyExpr, PolicyValue, RowDescriptor, Schema, TableName, TablePolicies, TableSchema,
    Value as PublicValue,
};
use jazz::tx::DurabilityTier;

use common::{allow_all_policies, compile_schema};

const MAX_TURNS: usize = 200;

/// A latest-only table (SPEC 4 §4.9): it keeps only each row's newest
/// version, which a writer saw when it built on it.
const LATEST_ONLY: &str = "cursors";

/// `notes` (unbranched) and `docs` (branched by `branch_id`), each with a
/// text-merging `body` and a plain `title`.
fn schema() -> JazzSchema {
    let columns = |branched: bool| {
        let mut columns = Vec::new();
        if branched {
            columns.push(ColumnDescriptor::new("branch_id", ColumnType::Uuid));
        }
        columns.push(
            ColumnDescriptor::new("body", ColumnType::Text)
                .default(PublicValue::Text(String::new()))
                .merge_strategy(ColumnMergeStrategy::Text),
        );
        columns.push(
            ColumnDescriptor::new("title", ColumnType::Text)
                .default(PublicValue::Text(String::new())),
        );
        RowDescriptor::new(columns)
    };
    let table = |branched: bool| TableSchema {
        columns: columns(branched),
        indexed_columns: None,
        composite_indexes: Vec::new(),
        policies: allow_all_policies(),
        branch_by: if branched {
            vec!["branch_id".into()]
        } else {
            Vec::new()
        },
        history: Default::default(),
        specialised_indexes: Vec::new(),
    };
    // Only the row's owner reads, updates or deletes it.
    let owner_only = || {
        let mine = PolicyExpr::Cmp {
            column: "owner".to_owned(),
            op: CmpOp::Eq,
            value: PolicyValue::SessionRef(vec!["identity".to_owned(), "subject".to_owned()]),
        };
        TablePolicies::new()
            .with_select(mine.clone())
            .with_insert(PolicyExpr::True)
            .with_update(Some(mine.clone()), PolicyExpr::True)
            .with_delete(mine)
    };
    let mut secrets = table(false);
    let mut columns = secrets.columns.columns.clone();
    columns.push(ColumnDescriptor::new("owner", ColumnType::Text).nullable());
    secrets.columns = RowDescriptor::new(columns);
    secrets.policies = owner_only();
    compile_schema(&Schema::from([
        (TableName::new("notes"), table(false)),
        (TableName::new("docs"), table(true)),
        (TableName::new(LATEST_ONLY), {
            // Text merging needs the version its writer saw, which a
            // latest-only table does not keep: its `body` is plain too.
            let mut cursors = table(false);
            let mut columns = cursors.columns.columns.clone();
            columns[0] = ColumnDescriptor::new("body", ColumnType::Text)
                .default(PublicValue::Text(String::new()));
            cursors.columns = RowDescriptor::new(columns);
            cursors.history = HistoryRetention::Latest;
            cursors
        }),
        (TableName::new("secrets"), secrets),
    ]))
}

fn open(node: u8, author: AuthorSubject) -> Db {
    block_on(Db::open(DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )))
    .unwrap()
}

fn branch(byte: u8) -> BranchSelector {
    BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([byte; 16])))])
}

fn main_branch() -> BranchSelector {
    branch(0x10)
}

fn draft() -> BranchSelector {
    branch(0x20)
}

fn row() -> RowUuid {
    RowUuid::from_bytes([0xd0; 16])
}

/// The column a test's writes change: a plain one or a text-merging one.
#[derive(Clone, Copy, Debug)]
enum Column {
    Plain,
    Text,
}

impl Column {
    fn name(self) -> &'static str {
        match self {
            Column::Plain => "title",
            Column::Text => "body",
        }
    }

    /// The seeded value, alice's edit and bob's write. On the text column
    /// alice's and bob's edits are disjoint, so a merge would keep both.
    fn values(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Column::Plain => ("Plan", "Alice's plan", "Bob's plan"),
            Column::Text => ("The cat sat.", "The black cat sat.", "The cat slept."),
        }
    }

    fn cells(self, value: &str) -> BTreeMap<String, Value> {
        BTreeMap::from([(self.name().to_owned(), Value::String(value.to_owned()))])
    }
}

const COLUMNS: [Column; 2] = [Column::Plain, Column::Text];

/// Where the row lives and how bob writes it.
#[derive(Clone, Debug)]
enum Place {
    /// The unbranched `notes`.
    Root,
    /// Another unbranched table, on its root.
    Table(&'static str),
    /// `docs` on main, written on main.
    Branch,
    /// `docs` on main, written through a draft over main live: the row is
    /// inherited until a write copies it into the draft.
    Live,
    /// As `Live`, over main frozen at a capture.
    Frozen(SnapshotRef),
}

impl Place {
    fn table(&self) -> &'static str {
        match self {
            Place::Root => "notes",
            Place::Table(table) => table,
            _ => "docs",
        }
    }

    /// The target bob's update, upsert and delete write through.
    fn target(&self) -> WriteTarget {
        match self {
            Place::Root | Place::Table(_) => WriteTarget::Root,
            Place::Branch => main_target(),
            Place::Live => WriteTarget::BranchView {
                head: draft(),
                base: Some(BranchViewBase::Current(main_branch())),
            },
            Place::Frozen(snapshot) => WriteTarget::BranchView {
                head: draft(),
                base: Some(BranchViewBase::Snapshot {
                    branch: main_branch(),
                    snapshot: snapshot.clone(),
                }),
            },
        }
    }

    /// The exact branch inserts and restores (which have no view form)
    /// write.
    fn exact(&self) -> ExactWriteTarget {
        match self {
            Place::Root | Place::Table(_) => ExactWriteTarget::Root,
            Place::Branch => ExactWriteTarget::Branch(main_branch()),
            Place::Live | Place::Frozen(_) => unreachable!("no view form"),
        }
    }

    /// Where the row is seeded: main, or the root.
    fn seed_target(&self) -> ExactWriteTarget {
        match self {
            Place::Root | Place::Table(_) => ExactWriteTarget::Root,
            _ => ExactWriteTarget::Branch(main_branch()),
        }
    }

    /// What alice's unseen edit writes through: the row where bob's view
    /// shows it from. A frozen view's base never moves after its cut, so
    /// there she copies the row into the draft first.
    fn alice_target(&self) -> WriteTarget {
        match self {
            Place::Root | Place::Table(_) => WriteTarget::Root,
            Place::Branch | Place::Live => main_target(),
            Place::Frozen(_) => self.target(),
        }
    }

    /// The view bob reads the row through.
    fn view(&self) -> ReadOpts {
        match self.target() {
            WriteTarget::Root => ReadOpts::default(),
            WriteTarget::BranchView { head, base } => ReadOpts::default().branch_view(head, base),
        }
    }
}

fn main_target() -> WriteTarget {
    WriteTarget::BranchView {
        head: main_branch(),
        base: None,
    }
}

/// The places a test runs in, `Frozen` cut at `core`'s position then.
fn places(core: &Db) -> [Place; 5] {
    [
        Place::Root,
        Place::Table(LATEST_ONLY),
        Place::Branch,
        Place::Live,
        Place::Frozen(block_on(core.capture_snapshot()).unwrap()),
    ]
}

/// What bob does in his serializable transaction.
#[derive(Clone, Copy, Debug)]
enum Write {
    Insert,
    Update,
    Upsert,
    Delete,
    Restore,
}

/// Alice is the authority itself; bob is a replica of it.
struct Net {
    core: Db,
    bob: Db,
    _up: Upstream,
}

impl Net {
    fn new() -> Self {
        let core = open(0xc0, AuthorSubject::SYSTEM);
        let author = AuthorSubject::for_test_bytes([0xb0; 16]);
        let bob = open(0xb0, author);
        let (client_side, server_side) = duplex();
        let up = block_on(bob.connect_upstream(client_side));
        core.accept_subscriber(server_side, author).unwrap();
        block_on(bob.set_remote_link_hint(RemoteLinkHint::Live));
        Net { core, bob, _up: up }
    }

    fn pump(&self) {
        for _ in 0..3 {
            block_on(self.bob.tick()).unwrap();
            block_on(self.core.tick()).unwrap();
            block_on(self.bob.tick()).unwrap();
        }
    }

    fn drive<T>(&self, future: impl Future<Output = T>) -> T {
        let mut future = pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        for _ in 0..MAX_TURNS {
            if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
                return output;
            }
            self.pump();
        }
        panic!("operation did not complete within {MAX_TURNS} turns");
    }

    /// Alice inserts the row where `place` keeps it.
    fn seed(&self, place: &Place) {
        let cells = BTreeMap::from([
            (
                "body".to_owned(),
                Value::String(Column::Text.values().0.into()),
            ),
            (
                "title".to_owned(),
                Value::String(Column::Plain.values().0.into()),
            ),
        ]);
        block_on(self.core.insert(
            place.table(),
            cells,
            InsertOptions {
                row_id: Some(row()),
                target: place.seed_target(),
                ..Default::default()
            },
        ))
        .unwrap();
        self.pump();
    }

    /// Bob subscribes to the row through his view (deleted rows included)
    /// until he holds it, then stops watching: he keeps that image.
    fn hold(&self, place: &Place) -> SubscriptionStream {
        // A frozen view reads at a cut bob's replica must have synced past.
        self.move_bobs_snapshot();
        let query = self.bob.prepare_query(&one(place)).unwrap();
        let mut opts = place.view();
        opts.read_view.include_deleted = true;
        opts.tier = ReadTier::Remote;
        let stream = self.drive(self.bob.subscribe(&query, opts)).unwrap();
        self.pump();
        assert!(
            Self::state(&self.bob, place).is_some(),
            "bob holds the row through {place:?}"
        );
        stream
    }

    /// Bob writes elsewhere and waits for it to settle, so his connection
    /// position (the snapshot of his next serializable transaction) moves
    /// past everything the authority accepted so far.
    fn move_bobs_snapshot(&self) {
        let write = block_on(self.bob.insert(
            "notes",
            Column::Plain.cells("elsewhere"),
            Default::default(),
        ))
        .unwrap();
        self.drive(
            self.bob
                .wait_for_transaction(write.mergeable_tx_id(), DurabilityTier::Global),
        )
        .expect("bob's unrelated write settles");
        self.pump();
    }

    /// Bob's serializable transaction: `write` of `value` to `column` of the
    /// row in `place`. A refusal at staging, at commit or by the authority
    /// comes back as `Err`.
    fn bob_writes(
        &self,
        place: &Place,
        write: Write,
        column: Column,
        value: &str,
    ) -> Result<(), jazz::db::Error> {
        let db = &self.bob;
        let open = OpenTransactionId::new();
        block_on(db.begin_serializable(open)).unwrap();
        let tx = db.tx_ref(open);
        let table = place.table();
        let cells = column.cells(value);
        let staged = match write {
            Write::Insert => self
                .drive(tx.insert(
                    table,
                    cells,
                    InsertOptions {
                        row_id: Some(row()),
                        target: place.exact(),
                        ..Default::default()
                    },
                ))
                .map(drop),
            Write::Update => self
                .drive(tx.update(
                    table,
                    row(),
                    cells,
                    UpdateOptions {
                        target: place.target(),
                        ..Default::default()
                    },
                ))
                .map(drop),
            Write::Upsert => self
                .drive(tx.upsert(
                    table,
                    row(),
                    cells,
                    UpsertOptions {
                        target: place.target(),
                        ..Default::default()
                    },
                ))
                .map(drop),
            Write::Delete => self
                .drive(tx.delete(
                    table,
                    row(),
                    DeleteOptions {
                        target: place.target(),
                        ..Default::default()
                    },
                ))
                .map(drop),
            Write::Restore => self
                .drive(tx.restore(
                    table,
                    row(),
                    Some(cells),
                    RestoreOptions {
                        target: place.exact(),
                        ..Default::default()
                    },
                ))
                .map(drop),
        };
        if let Err(error) = staged {
            db.abandon_transaction_handle(open).unwrap();
            return Err(error);
        }
        let receipt = self.drive(db.commit_serializable_handle(open))?;
        let settled = self.drive(db.wait_for_transaction(receipt.0, DurabilityTier::Global));
        self.pump();
        settled.map(drop)
    }

    /// The row as `db` shows it through `place`'s view: deleted or not,
    /// and its body and title.
    fn state(db: &Db, place: &Place) -> Option<(bool, String, String)> {
        let query = db.prepare_query(&one(place)).unwrap();
        let mut opts = place.view();
        opts.read_view.include_deleted = true;
        opts.tier = ReadTier::LocalOnly;
        let text = |row: &jazz::db::CurrentRow, column: &str| match row.cell(column) {
            Some(Value::String(text)) => text,
            other => panic!("`{column}` is {other:?}"),
        };
        block_on(db.all(&query, opts))
            .unwrap()
            .first()
            .map(|row| (row.is_deleted(), text(row, "body"), text(row, "title")))
    }

    fn value(db: &Db, place: &Place, column: Column) -> Option<String> {
        Self::state(db, place).map(|(_, body, title)| match column {
            Column::Plain => title,
            Column::Text => body,
        })
    }
}

fn one(place: &Place) -> Query {
    Query::from(place.table()).filter(eq(col("id"), lit(Value::Uuid(row().0))))
}

/// Whether bob's write was refused as a conflict, leaving the row as
/// alice left it; otherwise what went wrong.
fn refused(
    outcome: Result<(), jazz::db::Error>,
    net: &Net,
    place: &Place,
    alice: (bool, String, String),
) -> Result<(), String> {
    match outcome {
        Ok(()) => Err(format!(
            "accepted; the authority now holds {:?}",
            Net::state(&net.core, place)
        )),
        Err(error) if !error.is_serialization_conflict() => Err(format!(
            "refused, not as a serialization conflict: {error:?}"
        )),
        // Every writer here is a current client: a retry builds on the row.
        Err(error) if error.message.contains("upgrade") => {
            Err(format!("a current client is told to upgrade: {error:?}"))
        }
        Err(_) if Net::state(&net.core, place).as_ref() != Some(&alice) => Err(format!(
            "refused, but the authority holds {:?}, not alice's {alice:?}",
            Net::state(&net.core, place)
        )),
        Err(_) => Ok(()),
    }
}

/// Fail with every case that went wrong, so one run shows them all.
fn assert_all(failures: Vec<String>) {
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The scenario of the module docs: bob holds the row, stops watching,
/// alice edits `column`, bob's snapshot moves past her edit, and bob writes
/// over his stale image.
fn stale_image(write: Write, column: Column, only: fn(&Place) -> bool, failures: &mut Vec<String>) {
    let (_, alice_value, bob_value) = column.values();
    for index in 0..5 {
        let net = Net::new();
        net.seed(&Place::Branch);
        net.seed(&Place::Root);
        net.seed(&Place::Table(LATEST_ONLY));
        // Cut after the seed, so a frozen view shows the row.
        let place = places(&net.core)[index].clone();
        if !only(&place) {
            continue;
        }
        let case = format!("{write:?} of {column:?} in {place:?}");
        if let Write::Restore = write {
            block_on(net.core.delete(
                place.table(),
                row(),
                DeleteOptions {
                    target: main_or_root(&place),
                    ..Default::default()
                },
            ))
            .unwrap();
            net.pump();
        }
        drop(net.hold(&place));
        net.pump();
        let held = Net::state(&net.bob, &place);

        match write {
            Write::Restore => {
                // Alice restores the row with her value, then deletes it
                // again.
                block_on(net.core.restore(
                    place.table(),
                    row(),
                    Some(column.cells(alice_value)),
                    RestoreOptions {
                        target: place.exact(),
                        ..Default::default()
                    },
                ))
                .unwrap();
                block_on(net.core.delete(
                    place.table(),
                    row(),
                    DeleteOptions {
                        target: main_or_root(&place),
                        ..Default::default()
                    },
                ))
                .unwrap();
            }
            _ => {
                block_on(net.core.update(
                    place.table(),
                    row(),
                    column.cells(alice_value),
                    UpdateOptions {
                        target: place.alice_target(),
                        ..Default::default()
                    },
                ))
                .unwrap();
            }
        }
        net.pump();
        net.move_bobs_snapshot();
        assert_eq!(
            Net::state(&net.bob, &place),
            held,
            "{case}: bob's image is stale"
        );
        let alice = Net::state(&net.core, &place).expect("alice's row");
        let outcome = net.bob_writes(&place, write, column, bob_value);
        if let Err(failure) = refused(outcome, &net, &place, alice) {
            failures.push(format!("{case}: {failure}"));
        }
    }
}

fn main_or_root(place: &Place) -> WriteTarget {
    match place {
        Place::Root | Place::Table(_) => WriteTarget::Root,
        _ => main_target(),
    }
}

fn everywhere(_: &Place) -> bool {
    true
}

fn exact_places(place: &Place) -> bool {
    matches!(place, Place::Root | Place::Table(_) | Place::Branch)
}

/// Bob updates the row over his stale image: on the root, on main, and
/// through a draft over main (live: main moved; frozen: alice copied the
/// row into the draft first). A plain column would lose alice's edit; a
/// text column would merge with it. Both are refused.
#[test]
fn a_serializable_update_over_a_stale_image_conflicts() {
    let mut failures = Vec::new();
    for column in COLUMNS {
        stale_image(Write::Update, column, everywhere, &mut failures);
    }
    assert_all(failures);
}

/// An upsert of a row bob holds a stale image of takes its update case:
/// refused as the update is.
#[test]
fn a_serializable_upsert_over_a_stale_image_conflicts() {
    let mut failures = Vec::new();
    for column in COLUMNS {
        stale_image(Write::Upsert, column, everywhere, &mut failures);
    }
    assert_all(failures);
}

/// Bob deletes the row over his stale image, after alice's edit he never
/// saw: refused, so the edit stays visible.
#[test]
fn a_serializable_delete_over_a_stale_image_conflicts() {
    let mut failures = Vec::new();
    for column in COLUMNS {
        stale_image(Write::Delete, column, everywhere, &mut failures);
    }
    assert_all(failures);
}

/// Bob restores a deleted row he holds, after alice restored it with her
/// value and deleted it again: refused, so the row stays deleted with her
/// value. A restore names an exact branch: there is no view form.
#[test]
fn a_serializable_restore_over_a_stale_image_conflicts() {
    let mut failures = Vec::new();
    for column in COLUMNS {
        stale_image(Write::Restore, column, exact_places, &mut failures);
    }
    assert_all(failures);
}

/// Bob never held the row. After alice created it (on main for a live
/// view; in the draft, through the frozen view, for a frozen one), bob's
/// snapshot moves past it, and his upsert takes its insert case: he wrote
/// over no image, so alice's row is one he never saw. Refused, rather than
/// overwriting her row.
#[test]
fn a_serializable_upsert_of_a_row_created_unseen_conflicts() {
    let mut failures = Vec::new();
    for column in COLUMNS {
        let (_, alice_value, bob_value) = column.values();
        for index in 0..5 {
            let net = Net::new();
            let place = places(&net.core)[index].clone();
            let case = format!("upsert insert case of {column:?} in {place:?}");
            match &place {
                Place::Frozen(_) => {
                    block_on(net.core.upsert(
                        place.table(),
                        row(),
                        column.cells(alice_value),
                        UpsertOptions {
                            target: place.target(),
                            ..Default::default()
                        },
                    ))
                    .unwrap();
                }
                _ => {
                    block_on(net.core.insert(
                        place.table(),
                        column.cells(alice_value),
                        InsertOptions {
                            row_id: Some(row()),
                            target: place.seed_target(),
                            ..Default::default()
                        },
                    ))
                    .unwrap();
                }
            }
            net.pump();
            net.move_bobs_snapshot();
            assert_eq!(
                Net::state(&net.bob, &place),
                None,
                "{case}: bob never held it"
            );
            let alice = Net::state(&net.core, &place).expect("alice's row");
            let outcome = net.bob_writes(&place, Write::Upsert, column, bob_value);
            if let Err(failure) = refused(outcome, &net, &place, alice) {
                failures.push(format!("{case}: {failure}"));
            }
        }
    }
    assert_all(failures);
}

/// Bob inserts an id alice created before his snapshot, in a row he never
/// saw: refused, and alice's row stands.
#[test]
fn a_serializable_insert_of_an_id_created_unseen_is_refused() {
    for column in COLUMNS {
        let (_, alice_value, bob_value) = column.values();
        for place in [Place::Root, Place::Table(LATEST_ONLY), Place::Branch] {
            let net = Net::new();
            let case = format!("insert of {column:?} in {place:?}");
            block_on(net.core.insert(
                place.table(),
                column.cells(alice_value),
                InsertOptions {
                    row_id: Some(row()),
                    target: place.seed_target(),
                    ..Default::default()
                },
            ))
            .unwrap();
            net.pump();
            net.move_bobs_snapshot();
            let alice = Net::state(&net.core, &place).expect("alice's row");
            let outcome = net.bob_writes(&place, Write::Insert, column, bob_value);
            outcome.expect_err(&format!("{case}: refused"));
            assert_eq!(
                Net::state(&net.core, &place),
                Some(alice),
                "{case}: alice's row stands"
            );
        }
    }
}

/// Controls: bob keeps watching the row, so his image is current when he
/// writes, and every write commits, in every place. Through a frozen view,
/// alice's edit of main after the cut is not part of the view, so it does
/// not make bob's write conflict either.
#[test]
fn a_serializable_write_over_a_current_image_commits() {
    for column in COLUMNS {
        let (_, alice_value, bob_value) = column.values();
        for write in [Write::Update, Write::Upsert, Write::Delete] {
            for index in 0..5 {
                let net = Net::new();
                net.seed(&Place::Branch);
                net.seed(&Place::Root);
                net.seed(&Place::Table(LATEST_ONLY));
                let place = places(&net.core)[index].clone();
                let case = format!("{write:?} of {column:?} in {place:?}");
                let _watching = net.hold(&place);
                block_on(net.core.update(
                    place.table(),
                    row(),
                    column.cells(alice_value),
                    UpdateOptions {
                        target: main_or_root(&place),
                        ..Default::default()
                    },
                ))
                .unwrap();
                net.pump();
                net.bob_writes(&place, write, column, bob_value)
                    .unwrap_or_else(|error| panic!("{case}: {error:?}"));
                let state = Net::state(&net.core, &place).expect("the row");
                match write {
                    Write::Delete => assert!(state.0, "{case}: deleted"),
                    _ => assert_eq!(
                        Net::value(&net.core, &place, column).as_deref(),
                        Some(bob_value),
                        "{case}"
                    ),
                }
            }
        }
    }
}

/// Bob writes blind (an upsert, or a delete) a row he may not read, which
/// alice owns: he holds no image of it, so it is one he never saw. The
/// write fails as a write he may not make, as it always did, never as a
/// conflict: a conflict would tell him the row exists. Nothing of the row
/// reaches his replica.
#[test]
fn a_blind_serializable_write_of_an_unreadable_row_is_denied_not_conflicting() {
    let mut failures = Vec::new();
    for write in [Write::Upsert, Write::Delete] {
        let net = Net::new();
        let place = Place::Table("secrets");
        let case = format!("{write:?} of alice's secret");
        let mut cells = Column::Plain.cells("Alice's plan");
        cells.insert("owner".to_owned(), Value::String("alice".to_owned()));
        block_on(net.core.insert(
            "secrets",
            cells,
            InsertOptions {
                row_id: Some(row()),
                ..Default::default()
            },
        ))
        .unwrap();
        net.pump();
        net.move_bobs_snapshot();
        let outcome = net.bob_writes(&place, write, Column::Plain, "Bob's plan");
        match outcome {
            Ok(()) => failures.push(format!("{case}: accepted")),
            Err(error) if error.is_serialization_conflict() => {
                failures.push(format!("{case}: refused as a conflict: {error:?}"))
            }
            Err(error) if !error.message.contains("authorization_denied") => {
                failures.push(format!("{case}: refused, not as denied: {error:?}"))
            }
            Err(_) => {}
        }
        if !net
            .bob
            .write_conflicts("secrets", row(), None)
            .unwrap()
            .is_empty()
        {
            failures.push(format!("{case}: the row reached bob's replica"));
        }
        assert_eq!(
            Net::value(&net.core, &place, Column::Plain).as_deref(),
            Some("Alice's plan"),
            "{case}"
        );
    }
    assert_all(failures);
}

// ---- a base naming another node's commit ----

struct Pipe {
    out: std::rc::Rc<std::cell::RefCell<std::collections::VecDeque<jazz::db::SyncMessage>>>,
    inbound: std::rc::Rc<std::cell::RefCell<std::collections::VecDeque<jazz::db::SyncMessage>>>,
}

impl jazz::db::Transport for Pipe {
    fn send(&mut self, message: jazz::db::SyncMessage) -> Result<(), jazz::db::TransportError> {
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<jazz::db::SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

/// Connect `client` to `server` as `who`; the queue of what it sends up.
fn connect_tapped(
    server: &Db,
    client: &Db,
    who: AuthorSubject,
) -> std::rc::Rc<std::cell::RefCell<std::collections::VecDeque<jazz::db::SyncMessage>>> {
    let up = std::rc::Rc::new(std::cell::RefCell::new(std::collections::VecDeque::new()));
    let down = std::rc::Rc::new(std::cell::RefCell::new(std::collections::VecDeque::new()));
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
    })));
    server
        .accept_subscriber(
            Box::new(Pipe {
                out: down,
                inbound: up.clone(),
            }),
            who,
        )
        .unwrap();
    std::mem::forget(upstream);
    up
}

/// A writer's serializable write to a latest-only row names, as its base,
/// the commit of another node that landed as the row's newest version (as
/// a tab names another tab's write its worker carried). The authority
/// resolves it where it landed, as it does for other tables, when the
/// writer's identity writes as that node: ana's second device built on
/// what her first wrote, so it commits. Mallory naming ana's commit names
/// no version she could have seen, so her write conflicts, and whether
/// ana's commit landed is never disclosed by an acceptance.
///
/// ```text
/// ana (device 1) ──"one"──► authority (newest version)
/// ana (device 2) ──serializable "two", base: device 1's commit──► accepted
/// mallory ─────────serializable "two", base: device 1's commit──► conflict
/// ```
#[test]
fn a_latest_only_base_on_another_nodes_commit_resolves_where_it_landed() {
    let ana = AuthorSubject::for_test_bytes([0xa0; 16]);
    let mallory = AuthorSubject::for_test_bytes([0xe0; 16]);
    let mut failures = Vec::new();
    for (writer, author, accepted) in [(0xa2, ana, true), (0xe1, mallory, false)] {
        let core = open(0xc0, AuthorSubject::SYSTEM);
        let place = Place::Table(LATEST_ONLY);
        block_on(core.insert(
            LATEST_ONLY,
            Column::Plain.cells("Plan"),
            InsertOptions {
                row_id: Some(row()),
                ..Default::default()
            },
        ))
        .unwrap();
        let first = open(0xa1, ana);
        let second = open(writer, author);
        let _first_up = connect_tapped(&core, &first, ana);
        let up = connect_tapped(&core, &second, author);
        let pump = || {
            for _ in 0..12 {
                block_on(first.tick()).unwrap();
                block_on(second.tick()).unwrap();
                block_on(core.tick()).unwrap();
            }
            block_on(first.tick()).unwrap();
            block_on(second.tick()).unwrap();
        };
        let query = second.prepare_query(&one(&place)).unwrap();
        let _watching =
            block_on(second.subscribe(&query, ReadOpts::for_read_tier(ReadTier::Remote))).unwrap();
        pump();
        let write = block_on(first.upsert(
            LATEST_ONLY,
            row(),
            Column::Plain.cells("one"),
            Default::default(),
        ))
        .unwrap();
        pump();
        block_on(first.wait_for_transaction(write.mergeable_tx_id(), DurabilityTier::Global))
            .expect("device 1's write settles");
        pump();
        assert_eq!(
            Net::value(&second, &place, Column::Plain).as_deref(),
            Some("one"),
            "the writer holds device 1's version"
        );

        let open_tx = OpenTransactionId::new();
        block_on(second.begin_serializable(open_tx)).unwrap();
        block_on(second.tx_ref(open_tx).update(
            LATEST_ONLY,
            row(),
            Column::Plain.cells("two"),
            Default::default(),
        ))
        .unwrap();
        let receipt = block_on(second.commit_serializable_handle(open_tx)).unwrap();
        block_on(second.tick()).unwrap();
        let mut renamed = 0;
        for message in up.borrow_mut().iter_mut() {
            if let jazz::db::SyncMessage::Commit { ops, .. } = message {
                for base in ops.iter_mut().flat_map(|op| op.bases.iter_mut()) {
                    base.on = jazz::db::BuiltOn::Commit {
                        node: [0xa1; 16],
                        tx: write.mergeable_tx_id(),
                    };
                    renamed += 1;
                }
            }
        }
        assert_eq!(renamed, 1, "the write names one base");
        pump();
        let fate = block_on(second.wait_for_transaction(receipt.0, DurabilityTier::Global));
        let case = format!("writer {writer:#x}");
        match (accepted, fate) {
            (true, Ok(_)) => {}
            (false, Err(error)) if error.is_serialization_conflict() => {}
            (_, fate) => failures.push(format!("{case}: {fate:?}")),
        }
    }
    assert_all(failures);
}

/// A client older than this check sends a write through a live view of an
/// inherited row without naming the base row it copied: beta.0–5 clients
/// for every such write, beta.6 clients for deletes. Simulated by removing
/// the base from a current client's upload.
/// - A mergeable delete still lands, as before.
/// - A serializable update conflicts, and the message says to upgrade: a
///   current client always names the row it updates, since an update is
///   staged only over a row it holds.
/// - A serializable delete conflicts with the plain message: a current
///   client's blind delete names no base either, and a retry fixes that.
#[test]
fn an_older_clients_live_view_write_without_a_base_row() {
    let mut failures = Vec::new();
    for (write, serializable) in [
        (Write::Delete, false),
        (Write::Delete, true),
        (Write::Update, true),
    ] {
        let core = open(0xc0, AuthorSubject::SYSTEM);
        let place = Place::Live;
        block_on(core.insert(
            "docs",
            Column::Plain.cells("Plan"),
            InsertOptions {
                row_id: Some(row()),
                target: ExactWriteTarget::Branch(main_branch()),
                ..Default::default()
            },
        ))
        .unwrap();
        let author = AuthorSubject::for_test_bytes([0xb0; 16]);
        let bob = open(0xb0, author);
        let up = connect_tapped(&core, &bob, author);
        let pump = || {
            for _ in 0..12 {
                block_on(bob.tick()).unwrap();
                block_on(core.tick()).unwrap();
            }
            block_on(bob.tick()).unwrap();
        };
        let query = bob.prepare_query(&one(&place)).unwrap();
        let mut opts = place.view();
        opts.tier = ReadTier::Remote;
        let _watching = block_on(bob.subscribe(&query, opts)).unwrap();
        pump();
        assert!(Net::state(&bob, &place).is_some(), "bob holds the row");

        let delete = || DeleteOptions {
            target: place.target(),
            ..Default::default()
        };
        let update = || UpdateOptions {
            target: place.target(),
            ..Default::default()
        };
        let cells = || Column::Plain.cells("Bob's plan");
        let tx = if serializable {
            let open_tx = OpenTransactionId::new();
            block_on(bob.begin_serializable(open_tx)).unwrap();
            let tx = bob.tx_ref(open_tx);
            match write {
                Write::Delete => block_on(tx.delete("docs", row(), delete())).map(drop),
                _ => block_on(tx.update("docs", row(), cells(), update())).map(drop),
            }
            .unwrap();
            block_on(bob.commit_serializable_handle(open_tx)).unwrap().0
        } else {
            block_on(bob.delete("docs", row(), delete()))
                .unwrap()
                .mergeable_tx_id()
        };
        block_on(bob.tick()).unwrap();
        let mut stripped = 0;
        for message in up.borrow_mut().iter_mut() {
            if let jazz::db::SyncMessage::Commit { ops, .. } = message {
                for op in ops.iter_mut() {
                    stripped += op.bases.len();
                    op.bases.clear();
                }
            }
        }
        assert_eq!(stripped, 1, "a current client names the base row");
        pump();
        let fate = block_on(bob.wait_for_transaction(tx, DurabilityTier::Global));
        let state = Net::state(&core, &place);
        let unchanged = Some((false, String::new(), "Plan".to_owned()));
        let case = format!("{write:?}, serializable: {serializable}");
        let ok = match (write, serializable, &fate) {
            (_, false, Ok(_)) => state.as_ref().is_some_and(|(deleted, ..)| *deleted),
            (Write::Update, true, Err(error)) => {
                error.is_serialization_conflict()
                    && error.message.contains("upgrade the client")
                    && state == unchanged
            }
            (_, true, Err(error)) => {
                error.is_serialization_conflict()
                    && !error.message.contains("upgrade")
                    && state == unchanged
            }
            _ => false,
        };
        if !ok {
            failures.push(format!("{case}: {fate:?}, the row now: {state:?}"));
        }
    }
    assert_all(failures);
}
