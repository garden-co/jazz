//! A relay judges, for each session it serves, whether a written row masks
//! a base row in that session's branch views. Judging reads the base row,
//! and a base row whose large values the relay has not received yet cannot
//! be read. That defers the row's masking for that session alone: the tick
//! goes on, every other session is served in it, and the masking follows
//! once the chunks arrive. A failure fanning out to one session ends that
//! session alone.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, ExactWriteTarget, InsertOptions, ReadOpts, ReadTier, SubscriberId,
    SubscriptionEvent, SubscriptionStream, SyncMessage, Transport, TransportError, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase};
use jazz::query::{OrderDirection, Query};
use jazz::records::Value;
use jazz::tools::{
    CmpOp, ColumnType, PolicyExpr, PolicyValue, SchemaBuilder, TablePolicies, TableSchemaBuilder,
};

use crate::common::{allow_all_policies, compile_schema};

/// Large enough to travel chunked: replicas pull its chunks on demand.
const LARGE: usize = 300 * 1024;

fn open(node: u8, author: AuthorSubject) -> Db {
    let notes = TableSchemaBuilder::new("notes")
        .column("branch_id", ColumnType::Uuid)
        .column("title", ColumnType::Text)
        .column("body", ColumnType::Text)
        .branch_by("branch_id")
        .policies(allow_all_policies());
    let tasks = TableSchemaBuilder::new("tasks")
        .column("title", ColumnType::Text)
        .policies(allow_all_policies());
    // Readable while it has no owner, or by its owner: a draft version
    // with another owner hides the row in a view over main.
    let readable = PolicyExpr::Or(vec![
        PolicyExpr::IsNull {
            column: "owner".to_owned(),
        },
        PolicyExpr::Cmp {
            column: "owner".to_owned(),
            op: CmpOp::Eq,
            value: PolicyValue::SessionRef(vec!["identity".to_owned(), "subject".to_owned()]),
        },
    ]);
    let docs = TableSchemaBuilder::new("docs")
        .column("branch_id", ColumnType::Uuid)
        .column("title", ColumnType::Text)
        .column("body", ColumnType::Text)
        .nullable_column("owner", ColumnType::Text)
        .branch_by("branch_id")
        .policies(
            TablePolicies::new()
                .with_select(readable)
                .with_insert(PolicyExpr::True)
                .with_update(Some(PolicyExpr::True), PolicyExpr::True)
                .with_delete(PolicyExpr::True),
        );
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(notes)
            .table(tasks)
            .table(docs)
            .build(),
    );
    block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )))
    .unwrap()
}

fn user() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x55; 16])
}

fn branch(byte: u8) -> BranchSelector {
    BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([byte; 16])))])
}

fn body(seed: u8) -> String {
    (0..LARGE)
        .map(|n| (b'a' + ((n * 7 + seed as usize) % 26) as u8) as char)
        .collect()
}

/// A duplex; its server side records the row images it ships, and the
/// hidden markers.
struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    shipped: Option<Shipped>,
}

type Shipped = Rc<RefCell<Vec<String>>>;

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        match (&self.shipped, &message) {
            (Some(shipped), SyncMessage::Rows { images, .. }) => shipped
                .borrow_mut()
                .extend(images.iter().map(|image| format!("{:?}", image.id))),
            (
                Some(shipped),
                SyncMessage::AccessLost {
                    id, hidden: true, ..
                },
            ) => shipped.borrow_mut().push(format!("hidden {id:?}")),
            _ => {}
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

fn connect(server: &Db, client: &Db) -> SubscriberId {
    connect_counting(server, client).0
}

/// [`connect`], also handing back the ids of the row images the server
/// ships on this link.
fn connect_counting(server: &Db, client: &Db) -> (SubscriberId, Shipped) {
    let (upstream, subscriber, shipped) = link(server, client);
    std::mem::forget(upstream);
    (subscriber, shipped)
}

/// [`connect_counting`], also handing back the client's end, to detach.
fn link(server: &Db, client: &Db) -> (jazz::db::Upstream, SubscriberId, Shipped) {
    let shipped = Shipped::default();
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        shipped: None,
    })));
    let subscriber = server
        .accept_subscriber(
            Box::new(Pipe {
                out: down,
                inbound: up,
                shipped: Some(shipped.clone()),
            }),
            user(),
        )
        .unwrap();
    (upstream, subscriber, shipped)
}

fn put(db: &Db, on: &BranchSelector, row: u8, title: &str, text: String) {
    block_on(db.insert(
        "notes",
        BTreeMap::from([
            ("title".to_owned(), Value::String(title.to_owned())),
            ("body".to_owned(), Value::String(text)),
        ]),
        InsertOptions {
            row_id: Some(RowUuid::from_bytes([row; 16])),
            target: ExactWriteTarget::Branch(on.clone()),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn titles(db: &Db, opts: ReadOpts) -> Vec<String> {
    let query = Query::from("notes")
        .select(["title"])
        .order_by("title", OrderDirection::Asc);
    let prepared = db.prepare_query(&query).unwrap();
    block_on(db.all(
        &prepared,
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..opts
        },
    ))
    .unwrap()
    .iter()
    .map(|row| match row.cell("title") {
        Some(Value::String(title)) => title,
        other => panic!("{other:?}"),
    })
    .collect()
}

fn subscribe(db: &Db, opts: ReadOpts) -> SubscriptionStream {
    let prepared = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.subscribe(&prepared, opts)).unwrap()
}

/// Every hop, in order, each tick expected to succeed.
fn pump(core: &Db, relay: &Db, tabs: &[&Db]) {
    for _ in 0..12 {
        for tab in tabs {
            block_on(tab.tick()).unwrap();
        }
        block_on(relay.tick()).unwrap();
        block_on(core.tick()).unwrap();
        block_on(relay.tick()).unwrap();
        for tab in tabs {
            block_on(tab.tick()).unwrap();
        }
    }
}

/// A core, a relay, and two tabs on the relay: alice's, served first in
/// each relay tick, and bob's. The view alice opens is a draft over main.
fn world() -> (Db, Db, Db, Db, Shipped, ReadOpts) {
    let core = open(0x01, AuthorSubject::SYSTEM);
    block_on(core.set_authority()).unwrap();
    let relay = open(0x02, user());
    let alice = open(0x03, user());
    let bob = open(0x04, user());
    connect(&core, &relay);
    connect(&relay, &alice);
    let (_, to_bob) = connect_counting(&relay, &bob);
    let (main, draft) = (branch(0xa1), branch(0xa2));
    let view = ReadOpts::default().branch_view(draft, Some(BranchViewBase::Current(main)));
    (core, relay, alice, bob, to_bob, view)
}

/// Main's row 0x45 and the draft's version of it, both with a chunked
/// body, and a task for bob, all written at the core.
fn write_rows(core: &Db) {
    let (main, draft) = (branch(0xa1), branch(0xa2));
    put(core, &main, 0x45, "on main", body(1));
    put(core, &draft, 0x45, "on draft", body(2));
    block_on(core.insert(
        "tasks",
        BTreeMap::from([("title".to_owned(), Value::String("task".to_owned()))]),
        InsertOptions {
            row_id: Some(RowUuid::from_bytes([0x46; 16])),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn follow_tasks(bob: &Db) -> SubscriptionStream {
    let tasks = bob.prepare_query(&Query::from("tasks")).unwrap();
    block_on(bob.subscribe(&tasks, ReadOpts::default())).unwrap()
}

/// Alice's draft view needs the relay to judge whether the draft's row
/// masks main's, which reads main's row, whose chunks the relay does not
/// have yet. That waits for the chunks; bob is still served in that very
/// relay tick, and alice sees the draft's version once they arrive.
///
/// ```
/// core ──versions (no chunks)──► relay ─┬─ alice: mask waits for chunks
///                                       └─ bob: task shipped, same tick
/// core ──chunks──► relay ──mask──► alice: "on draft"
/// ```
///
/// Bob's link counts the images the relay ships on it: a local read
/// after one tick could not tell "served in that tick" from "served
/// later".
#[test]
fn a_mask_waiting_for_chunks_holds_back_no_other_session() {
    let (core, relay, alice, bob, to_bob, view) = world();
    let _alice_view = subscribe(&alice, view.clone());
    let _bob_tasks = follow_tasks(&bob);
    pump(&core, &relay, &[&alice, &bob]);

    write_rows(&core);
    block_on(core.tick()).unwrap();
    to_bob.borrow_mut().clear();
    block_on(relay.tick()).expect("a missing chunk ends no relay tick");
    assert_eq!(relay.large_value_nodes_for_test().unwrap().0, 0);
    assert_eq!(
        *to_bob.borrow(),
        [format!("{:?}", [0x46u8; 16])],
        "bob is served his task in that tick"
    );
    // While the masking waits, alice sees neither version: never main's
    // row and the draft's side by side.
    block_on(alice.tick()).unwrap();
    assert!(titles(&alice, view.clone()).is_empty());

    pump(&core, &relay, &[&alice, &bob]);
    assert_eq!(titles(&alice, view), ["on draft"]);
}

/// The same when alice opens her draft view after the rows reached the
/// relay: the opening's masking waits for the chunks rather than ending
/// her session, and bob is served meanwhile.
///
/// ```
/// core ──versions (no chunks)──► relay ──task──► bob
/// alice ──opens view──► relay: opening mask waits for chunks
/// core ──chunks──► relay ──mask──► alice: "on draft"
/// ```
#[test]
fn an_opening_mask_waiting_for_chunks_closes_no_session() {
    let (core, relay, alice, bob, to_bob, view) = world();
    relay.track_closed_subscribers();
    // Alice follows both branches' titles alone, so the relay holds main's
    // and the draft's rows without their chunks.
    let titles_only = alice
        .prepare_query(&Query::from("notes").select(["title"]))
        .unwrap();
    let _main_titles = block_on(alice.subscribe(
        &titles_only,
        ReadOpts::default().branch_view(branch(0xa1), None),
    ))
    .unwrap();
    let _draft_titles = block_on(alice.subscribe(
        &titles_only,
        ReadOpts::default().branch_view(branch(0xa2), None),
    ))
    .unwrap();
    let _bob_tasks = follow_tasks(&bob);
    pump(&core, &relay, &[&alice, &bob]);
    write_rows(&core);
    pump(&core, &relay, &[&alice, &bob]);
    assert_eq!(*to_bob.borrow(), [format!("{:?}", [0x46u8; 16])]);
    assert_eq!(relay.large_value_nodes_for_test().unwrap().0, 0);

    let _alice_view = subscribe(&alice, view.clone());
    pump(&core, &relay, &[&alice, &bob]);
    assert!(
        relay.take_closed_subscribers().is_empty(),
        "no session closes for a missing chunk"
    );
    assert_eq!(titles(&alice, view), ["on draft"]);
}

/// Any other failure fanning out to one session ends that session alone:
/// bob, after alice, is still served in that tick, and alice's session is
/// closed (its state for the tick may be half spent), to reconnect and
/// resume. The failure is injected: no public input makes fanning out
/// fail deterministically.
#[test]
fn a_failure_fanning_out_to_one_session_ends_that_session_alone() {
    let server = open(0x11, AuthorSubject::SYSTEM);
    block_on(server.set_authority()).unwrap();
    server.track_closed_subscribers();
    let alice = open(0x12, user());
    let bob = open(0x13, user());
    let alices = connect(&server, &alice);
    connect(&server, &bob);
    let main = branch(0xb1);
    let on_main = ReadOpts::default().branch_view(main.clone(), None);
    let _alice_read = subscribe(&alice, on_main.clone());
    let _bob_read = subscribe(&bob, on_main.clone());
    for _ in 0..6 {
        block_on(alice.tick()).unwrap();
        block_on(bob.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    assert!(server.take_closed_subscribers().is_empty());

    put(&server, &main, 0x46, "new", "small".to_owned());
    jazz::db::fail_session_fanout_for_test(alices.slot());
    block_on(server.tick()).expect("one session's failure ends no tick");
    block_on(bob.tick()).unwrap();
    assert_eq!(titles(&bob, on_main), ["new"]);
    let closed = server.take_closed_subscribers();
    assert_eq!(closed.len(), 1, "{closed:?}");
    assert_eq!(closed[0].0, alices);
    assert_eq!(server.open_subscribers(), 1);
}

fn bob() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xb0; 16])
}

/// Write `cells` to doc `row` on exactly `on`.
fn put_doc(db: &Db, on: &BranchSelector, row: u8, cells: &[(&str, Value)]) {
    block_on(
        db.insert(
            "docs",
            cells
                .iter()
                .map(|(column, value)| ((*column).to_owned(), value.clone()))
                .collect(),
            InsertOptions {
                row_id: Some(RowUuid::from_bytes([row; 16])),
                target: ExactWriteTarget::Branch(on.clone()),
                ..Default::default()
            },
        ),
    )
    .unwrap();
}

/// Update doc `row` on exactly `on`.
fn edit_doc(db: &Db, on: &BranchSelector, row: u8, cells: &[(&str, Value)]) {
    block_on(
        db.update(
            "docs",
            RowUuid::from_bytes([row; 16]),
            cells
                .iter()
                .map(|(column, value)| ((*column).to_owned(), value.clone()))
                .collect(),
            jazz::db::UpdateOptions {
                target: jazz::db::WriteTarget::BranchView {
                    head: on.clone(),
                    base: None,
                },
                ..Default::default()
            },
        ),
    )
    .unwrap();
}

fn doc_titles(db: &Db, opts: ReadOpts) -> Vec<String> {
    let query = Query::from("docs")
        .select(["title"])
        .order_by("title", OrderDirection::Asc);
    let prepared = db.prepare_query(&query).unwrap();
    block_on(db.all(
        &prepared,
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..opts
        },
    ))
    .unwrap()
    .iter()
    .map(|row| match row.cell("title") {
        Some(Value::String(title)) => title,
        other => panic!("{other:?}"),
    })
    .collect()
}

/// Docs hidden in alice's view of the draft over main (each with a draft
/// version owned by bob, over a main version with a chunked body) and a
/// visible y, through a relay. Alice also follows main's titles, so the
/// relay holds main's versions without needing their bodies.
struct Hidden {
    core: Db,
    relay: Db,
    alice: Db,
    upstream: jazz::db::Upstream,
    /// What the relay ships alice on her first link.
    to_alice: Shipped,
    main: BranchSelector,
    view: ReadOpts,
    view_read: Option<SubscriptionStream>,
    _main_titles: SubscriptionStream,
}

fn hidden(rows: &[u8]) -> Hidden {
    let core = open(0x31, AuthorSubject::SYSTEM);
    block_on(core.set_authority()).unwrap();
    let relay = open(0x32, user());
    let alice = open(0x33, user());
    relay.track_closed_subscribers();
    connect(&core, &relay);
    let (main, draft) = (branch(0xe1), branch(0xe2));
    let title = |t: &str| Value::String(t.to_owned());
    for &row in rows {
        put_doc(
            &core,
            &main,
            row,
            &[
                ("title", title(&format!("x{row:x}"))),
                ("body", Value::String(body(row))),
            ],
        );
        put_doc(
            &core,
            &draft,
            row,
            &[
                ("title", title(&format!("x{row:x} draft"))),
                ("body", title("small")),
                ("owner", Value::String(bob().principal_parts().1)),
            ],
        );
    }
    put_doc(
        &core,
        &main,
        0x46,
        &[("title", title("y")), ("body", title("small"))],
    );
    let view = ReadOpts::default().branch_view(draft, Some(BranchViewBase::Current(main.clone())));
    let (upstream, _, to_alice) = link(&relay, &alice);
    let view_read = Some(open_view(&alice, &view));
    let titles_only = alice
        .prepare_query(&Query::from("docs").select(["title"]))
        .unwrap();
    let main_titles = block_on(alice.subscribe(
        &titles_only,
        ReadOpts::default().branch_view(main.clone(), None),
    ))
    .unwrap();
    pump(&core, &relay, &[&alice]);
    assert_eq!(doc_titles(&alice, view.clone()), ["y"], "hidden");
    Hidden {
        core,
        relay,
        alice,
        upstream,
        to_alice,
        main,
        view,
        view_read,
        _main_titles: main_titles,
    }
}

fn open_view(alice: &Db, view: &ReadOpts) -> SubscriptionStream {
    let docs = alice.prepare_query(&Query::from("docs")).unwrap();
    block_on(alice.subscribe(&docs, view.clone())).unwrap()
}

/// Main's `rows` get new chunked bodies; their versions reach the relay,
/// their chunks a core tick later.
fn new_bodies(world: &Hidden, rows: &[u8]) {
    for &row in rows {
        edit_doc(
            &world.core,
            &world.main,
            row,
            &[("body", Value::String(body(row ^ 0x5a)))],
        );
    }
    block_on(world.core.tick()).unwrap();
    block_on(world.relay.tick()).unwrap();
}

/// Rounds of ticks through alice, the relay and the core; what alice's
/// view shows after each.
fn rounds(world: &Hidden) -> Vec<Vec<String>> {
    (0..12)
        .map(|_| {
            for db in [
                &world.alice,
                &world.relay,
                &world.core,
                &world.relay,
                &world.alice,
            ] {
                block_on(db.tick()).unwrap();
            }
            doc_titles(&world.alice, world.view.clone())
        })
        .collect()
}

fn hidden_markers(shipped: &Shipped) -> BTreeSet<String> {
    shipped
        .borrow()
        .iter()
        .filter(|sent| sent.starts_with("hidden"))
        .cloned()
        .collect()
}

fn hidden_marker(row: u8) -> String {
    format!("hidden {:?}", [row; 16])
}

/// What every test of a hidden row's waiting opening checks: the opening
/// did wait (`deferred` more rows than before), no session closed, and
/// alice saw y alone throughout, never main's version of a hidden row.
fn assert_waited_and_stayed_hidden(
    world: &Hidden,
    before: usize,
    deferred: usize,
    seen: &[Vec<String>],
) {
    assert_eq!(
        world.relay.opening_mask_deferrals_for_test() - before,
        deferred,
        "the opening waited for the chunks"
    );
    assert_eq!(
        world.relay.take_closed_subscribers().len(),
        0,
        "no session closes"
    );
    for titles in seen {
        assert_eq!(*titles, ["y"], "the hidden rows never show: {seen:?}");
    }
}

/// A draft version alice may not read hides doc x in her view of the draft
/// over main (y stays). She disconnects; main's x gets a new chunked body,
/// whose version reaches the relay ahead of its chunks, and she resumes.
/// The resumed opening cannot judge x's mask until the chunks arrive, so
/// it waits; then the relay sends x's hidden marker again, as an opening
/// does. Throughout, alice sees y alone: never main's x.
///
/// ```
/// alice ──view──► relay ◄── core: x (main), x (draft, bob's), y
/// alice ✗ detach            core: x (main) new body ──version──► relay
/// alice ──resume──► relay: opening mask for x waits for chunks
/// core ──chunks──► relay ──hidden x──► alice: ["y"]
/// ```
///
/// Alice's link records what the relay sends: her store still holds the
/// marker from before, so what she sees cannot tell whether the relay sent
/// it again.
#[test]
fn a_hidden_head_row_stays_hidden_when_its_resumed_mask_waits_for_chunks() {
    let world = hidden(&[0x45]);
    assert!(world.alice.detach_connection(&world.upstream));
    new_bodies(&world, &[0x45]);
    let before = world.relay.opening_mask_deferrals_for_test();
    let (_upstream, _, to_alice) = link(&world.relay, &world.alice);
    let seen = rounds(&world);
    assert_waited_and_stayed_hidden(&world, before, 1, &seen);
    assert_eq!(
        hidden_markers(&to_alice),
        BTreeSet::from([hidden_marker(0x45)])
    );
}

/// The same with two hidden rows, x and z, both waiting on the resume:
/// both markers are sent again.
#[test]
fn hidden_head_rows_all_stay_hidden_when_their_resumed_masks_wait_for_chunks() {
    let world = hidden(&[0x45, 0x47]);
    assert!(world.alice.detach_connection(&world.upstream));
    new_bodies(&world, &[0x45, 0x47]);
    let before = world.relay.opening_mask_deferrals_for_test();
    let (_upstream, _, to_alice) = link(&world.relay, &world.alice);
    let seen = rounds(&world);
    assert_waited_and_stayed_hidden(&world, before, 2, &seen);
    assert_eq!(
        hidden_markers(&to_alice),
        BTreeSet::from([hidden_marker(0x45), hidden_marker(0x47)])
    );
}

/// Within one session, alice closes her view and opens it again while
/// main's x waits for its new chunks. Closing released what the view
/// held, so the reopened view's opening waits for x and then sends its
/// hidden marker again, as an opening does.
///
/// ```
/// alice ══ view (x hidden) ══ relay ◄──version── core: x (main) new body
/// alice ──close view, open it again──► relay: opening mask for x waits
/// core ──chunks──► relay ──hidden x──► alice: ["y"]
/// ```
#[test]
fn a_view_reopened_over_a_hidden_row_waiting_for_chunks_shows_it_hidden() {
    let mut world = hidden(&[0x45]);
    drop(world.view_read.take());
    for db in [&world.alice, &world.relay, &world.alice] {
        block_on(db.tick()).unwrap();
    }
    new_bodies(&world, &[0x45]);
    world.to_alice.borrow_mut().clear();
    let before = world.relay.opening_mask_deferrals_for_test();
    world.view_read = Some(open_view(&world.alice, &world.view));
    let seen = rounds(&world);
    assert_waited_and_stayed_hidden(&world, before, 1, &seen);
    assert_eq!(
        hidden_markers(&world.to_alice),
        BTreeSet::from([hidden_marker(0x45)])
    );
}

/// Within one session, a second read of alice's view opens while main's x
/// waits for its new chunks. Her session already holds x hidden, so once
/// the chunks arrive the relay sends nothing more for it (as for any edit
/// under a hidden row, `edits_to_a_hidden_head_row_send_nothing_more`),
/// while the new read is served: y, never x.
///
/// ```
/// alice ══ view (x hidden) ══ relay ◄──version── core: x (main) new body
/// alice ──second read──► relay: opening mask for x waits for chunks
/// core ──chunks──► relay: x judged, already hidden here: nothing sent
/// ```
#[test]
fn a_second_opening_over_a_hidden_row_waiting_for_chunks_shows_it_hidden() {
    let world = hidden(&[0x45]);
    new_bodies(&world, &[0x45]);
    world.to_alice.borrow_mut().clear();
    let before = world.relay.opening_mask_deferrals_for_test();
    // Another query over the view: a read of its own, opened anew.
    let docs = world
        .alice
        .prepare_query(&Query::from("docs").order_by("title", OrderDirection::Desc))
        .unwrap();
    let mut second = block_on(world.alice.subscribe(&docs, world.view.clone())).unwrap();
    let seen = rounds(&world);
    assert_waited_and_stayed_hidden(&world, before, 1, &seen);
    // What the second read delivered: y, never x.
    let mut delivered = BTreeSet::new();
    while let Some(event) = second.try_next_event() {
        if let SubscriptionEvent::Delta { added, .. } = event {
            delivered.extend(added.iter().map(|row| format!("{:?}", row.cell("title"))));
        }
    }
    assert!(
        delivered.iter().any(|title| title.contains('y'))
            && !delivered.iter().any(|title| title.contains('x')),
        "{delivered:?}"
    );
    assert!(
        hidden_markers(&world.to_alice).is_empty(),
        "the session holds x hidden already: nothing more is sent for it: {:?}",
        world.to_alice.borrow()
    );
    assert!(
        world
            .to_alice
            .borrow()
            .contains(&format!("{:?}", [0x46u8; 16])),
        "the second read is served on a live link: {:?}",
        world.to_alice.borrow()
    );
}

/// One head row of many waiting for its base row's chunks costs the
/// opening a few more mask queries, not one per head row: the failed
/// batch is split in halves down to the row that waits. Alice opens a
/// draft view over 65 rows, one of whose main versions (x) has a chunked
/// body the relay lacks; every other row shows its draft version at once,
/// and x's once its chunks arrive.
///
/// The bound reads a test counter of the relay's mask queries: the cost
/// is not visible through what alice sees.
#[test]
fn an_opening_mask_waiting_for_one_rows_chunks_costs_a_few_queries() {
    let core = open(0x41, AuthorSubject::SYSTEM);
    block_on(core.set_authority()).unwrap();
    let relay = open(0x42, user());
    let alice = open(0x43, user());
    connect(&core, &relay);
    connect(&relay, &alice);
    let (main, draft) = (branch(0xf1), branch(0xf2));
    let rows: Vec<u8> = (0x80..0xc0).chain([0x45]).collect();
    for &row in &rows {
        let text = if row == 0x45 {
            body(3)
        } else {
            "small".to_owned()
        };
        put(&core, &main, row, &format!("main {row:x}"), text);
        put(
            &core,
            &draft,
            row,
            &format!("draft {row:x}"),
            "small".to_owned(),
        );
    }
    // Alice follows both branches' titles, so the relay holds every
    // version, and none of x's chunks.
    let titles_only = alice
        .prepare_query(&Query::from("notes").select(["title"]))
        .unwrap();
    let _reads = [&main, &draft].map(|on| {
        block_on(alice.subscribe(
            &titles_only,
            ReadOpts::default().branch_view(on.clone(), None),
        ))
        .unwrap()
    });
    pump(&core, &relay, &[&alice]);
    assert_eq!(relay.large_value_nodes_for_test().unwrap().0, 0);

    let view = ReadOpts::default().branch_view(draft, Some(BranchViewBase::Current(main)));
    let _view = subscribe(&alice, view.clone());
    let mut per_tick = Vec::new();
    for _ in 0..12 {
        for db in [&alice, &relay, &core, &relay, &alice] {
            let before = relay.mask_queries_for_test();
            block_on(db.tick()).unwrap();
            if std::ptr::eq(db, &relay) {
                per_tick.push(relay.mask_queries_for_test() - before);
            }
        }
    }
    // 65 head rows, one waiting: the batch, then two halves per level
    // down to it (2·⌈log2 65⌉), where one query per head row would be 66.
    let opening = *per_tick.iter().max().unwrap();
    assert!(opening > 1, "the opening split its batch: {per_tick:?}");
    assert!(opening <= 1 + 2 * 7, "{opening} queries: {per_tick:?}");
    let mut expected: Vec<String> = rows.iter().map(|row| format!("draft {row:x}")).collect();
    expected.sort();
    assert_eq!(titles(&alice, view), expected);
}
