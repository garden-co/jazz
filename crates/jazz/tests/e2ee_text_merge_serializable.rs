//! Serializable writes to encrypted text columns never reach the merge
//! path, so they never create marks (E2EE protocol §5.7 "Serializable
//! transactions"; SPEC 3 §3.7, `INV-TX-20`).
//!
//! Core decides a write to an encrypted text column exactly as it decides
//! one to a plaintext text column (`INV-E2EE-MERGE-1`): where plaintext
//! Core would merge, it stores the write as sent and records a mark. A
//! serializable write whose row has an accepted version its writer never
//! saw is refused as a serialization conflict before that decision, so it
//! is never merged, here or in plaintext, and leaves no mark behind.
//!
//! The scenario mirrors `serializable_stale_base.rs` on an app whose
//! `body` is an encrypted text column (its stored `bytes` with the `text`
//! strategy), written through a reversible stand-in for encryption: Core
//! never looks at the bytes.
//!
//! ```text
//! alice (authority) ──insert──────────edit (unseen by bob)──────────────►
//!         │                                   ▲
//! bob ────┴─ holds the row ─ stops watching ─ writes elsewhere ─►
//!                                         (snapshot moves past the edit)
//! bob ──serializable write over his image ──► refused, no mark
//! ```
//!
//! It holds for every write (insert, update, upsert in both cases, delete
//! and restore), on the root, on a branch, through a live branch view over
//! an inherited row (its first copy), and through a frozen base, and also
//! when the cell bob writes over has its origin at a pending mark: carol's
//! concurrent edit, merged by nobody yet.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, ExactWriteTarget, InsertOptions, ReadOpts, ReadTier,
    RemoteLinkHint, RestoreOptions, SubscriptionStream, SyncMessage, Transport, TransportError,
    UpdateOptions, UpsertOptions, WriteTarget, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase, SnapshotRef};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::deployment::artifact::system_tables::{
    MERGE_RESOLUTIONS, merge_resolutions_table,
};
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, OpenTransactionId, Operation, PolicyExpr,
    RowDescriptor, Schema, TableName, TablePolicies, TableSchema, Value as PublicValue,
};
use jazz::tx::DurabilityTier;

use crate::common::{allow_all_policies, compile_schema};

const MAX_TURNS: usize = 200;

// ---- the app ----

/// The stand-in for a cell cipher: `S` and the plaintext XORed with a
/// constant. Core never looks.
fn seal(text: &str) -> Vec<u8> {
    std::iter::once(b'S')
        .chain(text.bytes().map(|b| b ^ 0x5a))
        .collect()
}

/// `notes` (unbranched) and `docs` (branched by `branch_id`), each with an
/// encrypted text-merging `body` and a plain `title` (both with defaults,
/// so a write may give either alone); and the merge table,
/// read as its target row (R19).
fn schema() -> JazzSchema {
    let table = |branched: bool| {
        let mut columns = Vec::new();
        if branched {
            columns.push(ColumnDescriptor::new("branch_id", ColumnType::Uuid));
        }
        columns.push(
            ColumnDescriptor::new("body", ColumnType::Bytea)
                .default(PublicValue::Bytea(seal("")))
                .merge_strategy(ColumnMergeStrategy::Text),
        );
        columns.push(
            ColumnDescriptor::new("title", ColumnType::Text)
                .default(PublicValue::Text(String::new())),
        );
        TableSchema {
            columns: RowDescriptor::new(columns),
            indexed_columns: None,
            composite_indexes: Vec::new(),
            policies: allow_all_policies(),
            specialised_indexes: Vec::new(),
            sharding: None,
            branch_by: if branched {
                vec!["branch_id".into()]
            } else {
                Vec::new()
            },
            history: Default::default(),
        }
    };
    let mut merges = merge_resolutions_table();
    merges.policies = TablePolicies::new().with_select(PolicyExpr::InheritsFrom {
        operation: Operation::Select,
        table_column: "tableId".to_owned(),
        id_column: "rowId".to_owned(),
        tables: vec!["docs".to_owned(), "notes".to_owned()],
        branch_column: Some("branch".to_owned()),
    });
    compile_schema(&Schema::from([
        (TableName::new("notes"), table(false)),
        (TableName::new("docs"), table(true)),
        (TableName::from(MERGE_RESOLUTIONS), merges),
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

/// The column bob's write changes.
#[derive(Clone, Copy, Debug)]
enum Column {
    Plain,
    Sealed,
}

impl Column {
    fn name(self) -> &'static str {
        match self {
            Column::Plain => "title",
            Column::Sealed => "body",
        }
    }

    fn value(self, text: &str) -> Value {
        match self {
            Column::Plain => Value::String(text.to_owned()),
            Column::Sealed => Value::Bytes(seal(text)),
        }
    }

    fn cells(self, text: &str) -> BTreeMap<String, Value> {
        BTreeMap::from([(self.name().to_owned(), self.value(text))])
    }
}

/// The seeded body, alice's and bob's edits of it: disjoint, so plaintext
/// Core would merge them.
const SEED: &str = "The cat sat.";
const ALICE: &str = "The black cat sat.";
const BOB: &str = "The cat slept.";
/// Carol's offline edit, which makes a pending mark.
const CAROL: &str = "The cat sat down.";

/// Which column bob's write changes, which one alice's unseen edit
/// changes, and whether the body cell's origin is a pending mark when bob
/// holds the row.
#[derive(Clone, Copy, Debug)]
struct Case {
    bob: Column,
    alice: Column,
    pending: bool,
}

/// Bob writes the plain column or the encrypted one over alice's edit of
/// the same column; or, over a body whose origin is a pending mark, the
/// encrypted one, while alice's unseen edit is of the title (so the
/// body's origin is still the mark when bob's write arrives).
const CASES: [Case; 3] = [
    Case {
        bob: Column::Plain,
        alice: Column::Plain,
        pending: false,
    },
    Case {
        bob: Column::Sealed,
        alice: Column::Sealed,
        pending: false,
    },
    Case {
        bob: Column::Sealed,
        alice: Column::Plain,
        pending: true,
    },
];

/// Where the row lives and how bob writes it.
#[derive(Clone, Debug)]
enum Place {
    /// The unbranched `notes`.
    Root,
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
            _ => "docs",
        }
    }

    /// The target bob's update, upsert and delete write through.
    fn target(&self) -> WriteTarget {
        match self {
            Place::Root => WriteTarget::Root,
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
            Place::Root => ExactWriteTarget::Root,
            Place::Branch => ExactWriteTarget::Branch(main_branch()),
            Place::Live | Place::Frozen(_) => unreachable!("no view form"),
        }
    }

    /// Where the row is seeded: main, or the root.
    fn seed_target(&self) -> ExactWriteTarget {
        match self {
            Place::Root => ExactWriteTarget::Root,
            _ => ExactWriteTarget::Branch(main_branch()),
        }
    }

    /// Main, or the root: where the row's own versions are.
    fn home(&self) -> WriteTarget {
        match self {
            Place::Root => WriteTarget::Root,
            _ => main_target(),
        }
    }

    /// What alice's unseen edit writes through: the row where bob's view
    /// shows it from. A frozen view's base never moves after its cut, so
    /// there she copies the row into the draft first.
    fn alice_target(&self) -> WriteTarget {
        match self {
            Place::Frozen(_) => self.target(),
            _ => self.home(),
        }
    }

    /// The view bob reads the row through.
    fn view(&self) -> ReadOpts {
        view_of(&self.target())
    }
}

fn main_target() -> WriteTarget {
    WriteTarget::BranchView {
        head: main_branch(),
        base: None,
    }
}

fn view_of(target: &WriteTarget) -> ReadOpts {
    match target {
        WriteTarget::Root => ReadOpts::default(),
        WriteTarget::BranchView { head, base } => {
            ReadOpts::default().branch_view(head.clone(), base.clone())
        }
    }
}

/// The places a test runs in, `Frozen` cut at `core`'s position now.
fn places(core: &Db) -> [Place; 4] {
    [
        Place::Root,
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

// ---- links ----

struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    online: Rc<std::cell::Cell<bool>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    /// An offline end hears nothing until it is back.
    fn try_recv(&mut self) -> Option<SyncMessage> {
        if !self.online.get() {
            return None;
        }
        self.inbound.borrow_mut().pop_front()
    }

    /// Both ends run this build, encrypted text merges included: a writer
    /// that did not negotiate them could not write `body` at all.
    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::current_wire_features()
    }
}

/// Link `client` to `server`, which serves it as `author`; whether the
/// client is online (both directions stall while it is not).
fn link(server: &Db, client: &Db, author: AuthorSubject) -> Rc<std::cell::Cell<bool>> {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let online = Rc::new(std::cell::Cell::new(true));
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        online: online.clone(),
    })));
    server
        .accept_subscriber(
            Box::new(Pipe {
                out: down,
                inbound: up,
                online: online.clone(),
            }),
            author,
        )
        .unwrap();
    std::mem::forget(upstream);
    online
}

// ---- the network ----

/// Alice is the authority itself; bob and carol are replicas of it.
struct Net {
    core: Db,
    bob: Db,
    carol: Db,
    carol_online: Rc<std::cell::Cell<bool>>,
    carols: RefCell<Vec<SubscriptionStream>>,
}

impl Net {
    fn new() -> Self {
        let core = open(0xc0, AuthorSubject::SYSTEM);
        block_on(core.set_authority()).unwrap();
        let bob_author = AuthorSubject::for_test_bytes([0xb0; 16]);
        let bob = open(0xb0, bob_author);
        link(&core, &bob, bob_author);
        block_on(bob.set_remote_link_hint(RemoteLinkHint::Live));
        let carol_author = AuthorSubject::for_test_bytes([0xca; 16]);
        let carol = open(0xca, carol_author);
        let carol_online = link(&core, &carol, carol_author);
        Net {
            core,
            bob,
            carol,
            carol_online,
            carols: RefCell::default(),
        }
    }

    fn pump(&self) {
        for _ in 0..3 {
            block_on(self.bob.tick()).unwrap();
            block_on(self.carol.tick()).unwrap();
            block_on(self.core.tick()).unwrap();
            block_on(self.bob.tick()).unwrap();
            block_on(self.carol.tick()).unwrap();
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
            ("body".to_owned(), Column::Sealed.value(SEED)),
            ("title".to_owned(), Column::Plain.value("Plan")),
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

    /// Carol holds the row through `target`, goes offline, alice edits the
    /// body there, and carol's edit over the image she held lands after
    /// it: the authority marks carol's write, and nobody resolves it, so
    /// the body's origin is a pending mark.
    fn make_pending(&self, place: &Place, target: WriteTarget) {
        let query = self.carol.prepare_query(&one(place)).unwrap();
        let opts = ReadOpts {
            tier: ReadTier::Remote,
            ..view_of(&target)
        };
        let stream = block_on(self.carol.subscribe(&query, opts)).unwrap();
        self.carols.borrow_mut().push(stream);
        self.pump();
        let marks = self.marks();
        self.carol_online.set(false);
        block_on(self.core.update(
            place.table(),
            row(),
            Column::Sealed.cells(ALICE),
            UpdateOptions {
                target: target.clone(),
                ..Default::default()
            },
        ))
        .unwrap();
        block_on(self.carol.update(
            place.table(),
            row(),
            Column::Sealed.cells(CAROL),
            UpdateOptions {
                target,
                ..Default::default()
            },
        ))
        .unwrap();
        self.pump();
        self.carol_online.set(true);
        self.pump();
        assert_eq!(self.marks(), marks + 1, "carol's write is marked");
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

    /// Bob's serializable transaction: `write` of `column` to the row in
    /// `place`. A refusal at staging, at commit or by the authority comes
    /// back as `Err`.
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
    /// its body as stored and its title.
    fn state(db: &Db, place: &Place) -> Option<(bool, Value, Value)> {
        let query = db.prepare_query(&one(place)).unwrap();
        let mut opts = place.view();
        opts.read_view.include_deleted = true;
        opts.tier = ReadTier::LocalOnly;
        block_on(db.all(&query, opts)).unwrap().first().map(|row| {
            (
                row.is_deleted(),
                row.cell("body").expect("body"),
                row.cell("title").expect("title"),
            )
        })
    }

    /// The authority's mark and copy rows: every merge decision it
    /// recorded.
    fn marks(&self) -> usize {
        let query = self
            .core
            .prepare_query(&Query::from(MERGE_RESOLUTIONS))
            .unwrap();
        block_on(self.core.all(&query, ReadOpts::default()))
            .unwrap()
            .into_iter()
            .filter(|row| row.cell("role") == Some(Value::String("mark".to_owned())))
            .count()
    }
}

fn one(place: &Place) -> Query {
    Query::from(place.table()).filter(eq(col("id"), lit(Value::Uuid(row().0))))
}

/// Whether bob's write was refused as a conflict (any refusal for an
/// insert of an id that exists, as for plaintext), leaving the row as
/// alice left it and recording no mark; otherwise what went wrong.
fn refused(
    outcome: Result<(), jazz::db::Error>,
    net: &Net,
    place: &Place,
    alice: (bool, Value, Value),
    marks: usize,
    write: Write,
) -> Result<(), String> {
    match outcome {
        Ok(()) => Err(format!(
            "accepted; the authority now holds {:?}, with {} marks (was {marks})",
            Net::state(&net.core, place),
            net.marks()
        )),
        Err(error) if !matches!(write, Write::Insert) && !error.is_serialization_conflict() => Err(
            format!("refused, not as a serialization conflict: {error:?}"),
        ),
        Err(_) if net.marks() != marks => Err(format!(
            "refused, but the authority recorded a mark ({} marks, was {marks})",
            net.marks()
        )),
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

/// Seed the row on the root and on main; with `pending`, carol's offline
/// edit marks the body on both.
fn seeded(pending: bool) -> Net {
    let net = Net::new();
    for place in [Place::Branch, Place::Root] {
        net.seed(&place);
        if pending {
            net.make_pending(&place, place.home());
        }
    }
    net
}

/// The scenario of the module docs: bob holds the row, stops watching,
/// alice edits it, bob's snapshot moves past her edit, and bob writes over
/// his stale image.
fn stale_image(write: Write, only: fn(&Place) -> bool, failures: &mut Vec<String>) {
    for case in CASES {
        for index in 0..4 {
            let net = seeded(case.pending);
            // Cut after the seed, so a frozen view shows the row.
            let place = places(&net.core)[index].clone();
            if !only(&place) {
                continue;
            }
            let name = format!("{write:?} in {place:?}, {case:?}");
            if let Write::Restore = write {
                block_on(net.core.delete(
                    place.table(),
                    row(),
                    DeleteOptions {
                        target: place.home(),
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
                    // Alice restores the row with her value, then deletes
                    // it again.
                    block_on(net.core.restore(
                        place.table(),
                        row(),
                        Some(case.alice.cells(ALICE)),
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
                            target: place.home(),
                            ..Default::default()
                        },
                    ))
                    .unwrap();
                }
                _ => {
                    block_on(net.core.update(
                        place.table(),
                        row(),
                        case.alice.cells(ALICE),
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
                "{name}: bob's image is stale"
            );
            let alice = Net::state(&net.core, &place).expect("alice's row");
            let marks = net.marks();
            let outcome = net.bob_writes(&place, write, case.bob, BOB);
            if let Err(failure) = refused(outcome, &net, &place, alice, marks, write) {
                failures.push(format!("{name}: {failure}"));
            }
        }
    }
}

fn everywhere(_: &Place) -> bool {
    true
}

fn exact_places(place: &Place) -> bool {
    matches!(place, Place::Root | Place::Branch)
}

/// Bob updates the row over his stale image: on the root, on main, and
/// through a draft over main (live: main moved; frozen: alice copied the
/// row into the draft first). Plaintext Core would merge an edit of the
/// encrypted body with alice's; the encrypted authority would mark it.
/// Both are refused instead, and no mark is recorded, whether or not the
/// body's origin is a pending mark.
#[test]
fn a_serializable_update_of_an_encrypted_text_column_over_a_stale_image_conflicts() {
    let mut failures = Vec::new();
    stale_image(Write::Update, everywhere, &mut failures);
    assert_all(failures);
}

/// An upsert of a row bob holds a stale image of takes its update case:
/// refused as the update is, with no mark.
#[test]
fn a_serializable_upsert_of_an_encrypted_text_column_over_a_stale_image_conflicts() {
    let mut failures = Vec::new();
    stale_image(Write::Upsert, everywhere, &mut failures);
    assert_all(failures);
}

/// Bob deletes the row over his stale image, after alice's edit he never
/// saw: refused, so the edit stays visible, and no mark is recorded.
#[test]
fn a_serializable_delete_over_a_stale_image_of_an_encrypted_row_conflicts() {
    let mut failures = Vec::new();
    stale_image(Write::Delete, everywhere, &mut failures);
    assert_all(failures);
}

/// Bob restores a deleted row he holds, after alice restored it with her
/// value and deleted it again: refused, so the row stays deleted with her
/// value, and no mark is recorded. A restore names an exact branch: there
/// is no view form.
#[test]
fn a_serializable_restore_over_a_stale_image_of_an_encrypted_row_conflicts() {
    let mut failures = Vec::new();
    stale_image(Write::Restore, exact_places, &mut failures);
    assert_all(failures);
}

/// Alice creates the row bob never saw (on main for a live view; in the
/// draft, through the frozen view, for a frozen one), with a pending mark
/// on its body when `pending`; bob's snapshot moves past it; then bob
/// writes `write` of `column`, which over no image of his is a write over
/// a row he never saw.
fn created_unseen(write: Write, places_of: fn(&Place) -> bool, failures: &mut Vec<String>) {
    for case in CASES {
        for index in 0..4 {
            let net = Net::new();
            let place = places(&net.core)[index].clone();
            if !places_of(&place) {
                continue;
            }
            let name = format!("{write:?} in {place:?}, {case:?}");
            let cells = BTreeMap::from([
                ("body".to_owned(), Column::Sealed.value(SEED)),
                ("title".to_owned(), Column::Plain.value("Alice's plan")),
            ]);
            match &place {
                Place::Frozen(_) => {
                    block_on(net.core.upsert(
                        place.table(),
                        row(),
                        cells,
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
                        cells,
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
            if case.pending {
                net.make_pending(&place, place.alice_target());
            }
            net.move_bobs_snapshot();
            assert_eq!(
                Net::state(&net.bob, &place),
                None,
                "{name}: bob never held it"
            );
            let alice = Net::state(&net.core, &place).expect("alice's row");
            let marks = net.marks();
            let outcome = net.bob_writes(&place, write, case.bob, BOB);
            if let Err(failure) = refused(outcome, &net, &place, alice, marks, write) {
                failures.push(format!("{name}: {failure}"));
            }
        }
    }
}

/// Bob never held the row alice created; his upsert takes its insert case
/// over a row he never saw: refused rather than overwriting her row, and
/// no mark is recorded.
#[test]
fn a_serializable_upsert_of_an_encrypted_row_created_unseen_conflicts() {
    let mut failures = Vec::new();
    created_unseen(Write::Upsert, everywhere, &mut failures);
    assert_all(failures);
}

/// Bob inserts an id alice created before his snapshot, in a row he never
/// saw: refused, alice's row stands, and no mark is recorded.
#[test]
fn a_serializable_insert_of_an_encrypted_row_created_unseen_is_refused() {
    let mut failures = Vec::new();
    created_unseen(Write::Insert, exact_places, &mut failures);
    assert_all(failures);
}

/// Controls: bob keeps watching the row, so his image is current when he
/// writes, and every write commits, in every place, including over a body
/// whose origin is a pending mark. None reaches the merge path, so none
/// records a mark: a serializable write never creates one.
#[test]
fn a_serializable_write_over_a_current_encrypted_image_commits_without_a_mark() {
    let mut failures = Vec::new();
    for case in CASES {
        for write in [Write::Update, Write::Upsert, Write::Delete] {
            for index in 0..4 {
                let net = seeded(case.pending);
                let place = places(&net.core)[index].clone();
                let name = format!("{write:?} in {place:?}, {case:?}");
                let _watching = net.hold(&place);
                block_on(net.core.update(
                    place.table(),
                    row(),
                    case.alice.cells(ALICE),
                    UpdateOptions {
                        target: place.home(),
                        ..Default::default()
                    },
                ))
                .unwrap();
                net.pump();
                let marks = net.marks();
                if let Err(error) = net.bob_writes(&place, write, case.bob, BOB) {
                    failures.push(format!("{name}: refused: {error:?}"));
                    continue;
                }
                if net.marks() != marks {
                    failures.push(format!("{name}: recorded a mark"));
                }
                let state = Net::state(&net.core, &place).expect("the row");
                let ok = match write {
                    Write::Delete => state.0,
                    _ => match case.bob {
                        Column::Plain => state.2 == case.bob.value(BOB),
                        Column::Sealed => state.1 == case.bob.value(BOB),
                    },
                };
                if !ok {
                    failures.push(format!("{name}: the authority holds {state:?}"));
                }
            }
        }
    }
    assert_all(failures);
}
