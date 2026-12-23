//! A ledger read lists every row at one accepted cut, the transaction's own
//! writes included. A replica's own commit the authority accepted above a
//! standing cross-shard hold has no such cut until the hold lands (the
//! authority serves only through the position below it), so a ledger read
//! that pins its transaction's snapshot waits for that commit to settle,
//! and then answers with it. The wait ends when the link can no longer
//! answer or after a bound on the store's clock (5 s), and a snapshot an
//! earlier read already pinned below the commit still refuses with
//! `NotObserved`: as before the wait, for a hold that stands that long.

use crate::common::duplex_transport::duplex;
use crate::common::{allow_all_policies, compile_schema};

use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::shard::{CommitRef, Held};
use jazz::db::{Db, DbConfig, DbIdentity, ErrorCode, ReadTier, RemoteLinkHint, Upstream, block_on};
use jazz::e2ee::LedgerRead;
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};

const CORE: u8 = 0xc1;
const ALICE: u8 = 0xa1;

/// Rounds a read is polled for, with the network pumped between polls:
/// every hop answers within a few.
const ROUNDS: usize = 20;

/// A store on the test clock `now` (Unix ms), which only the test moves.
fn open(node: u8, author: AuthorSubject, now: &Rc<Cell<u64>>) -> Db {
    let clock = Rc::clone(now);
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    );
    block_on(Db::open(
        DbConfig::new(
            schema,
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        )
        .with_clock(move || clock.get()),
    ))
    .unwrap()
}

fn note(db: &Db, body: &str) {
    let cells = BTreeMap::from([("body".to_owned(), Value::String(body.to_owned()))]);
    block_on(db.insert("notes", cells, Default::default())).unwrap();
}

fn bodies(read: &LedgerRead) -> Vec<String> {
    let mut bodies: Vec<String> = read
        .rows
        .iter()
        .map(|(row, _)| match row.cell("body") {
            Some(Value::String(body)) => body,
            other => panic!("body {other:?}"),
        })
        .collect();
    bodies.sort();
    bodies
}

/// The authority (`core`) and alice's replica over a live link, on one
/// test clock.
struct Net {
    core: Db,
    alice: Db,
    now: Rc<Cell<u64>>,
    _link: Upstream,
}

impl Net {
    fn new() -> Self {
        let now = Rc::new(Cell::new(jazz::db::shard::HLC_EPOCH_MS));
        let core = open(CORE, AuthorSubject::SYSTEM, &now);
        let alice_author = AuthorSubject::for_test_bytes([ALICE; 16]);
        let alice = open(ALICE, alice_author, &now);
        let (client_side, server_side) = duplex();
        let link = block_on(alice.connect_upstream(client_side));
        block_on(core.accept_subscriber(server_side, alice_author)).unwrap();
        block_on(alice.set_remote_link_hint(RemoteLinkHint::Live));
        let net = Self {
            core,
            alice,
            now,
            _link: link,
        };
        net.pump();
        net
    }

    fn pump(&self) {
        for _ in 0..3 {
            block_on(self.alice.tick()).unwrap();
            block_on(self.core.tick()).unwrap();
        }
        block_on(self.alice.tick()).unwrap();
    }

    /// A cross-shard hold on the authority, with nothing of its own to land:
    /// it holds back what the authority serves until it is released.
    fn hold(&self) -> (CommitRef, u64) {
        let part = CommitRef {
            node: [9; 16],
            tx: 1,
        };
        match block_on(self.core.shard().hold(part, &[], b"part")).unwrap() {
            Held::At(at) => (part, at),
            other => panic!("not held: {other:?}"),
        }
    }

    /// Releases the hold, then lets alice's replica ask again for the
    /// authority's position: it asks at once when its own commit is
    /// accepted above what it knows, and again 100 ms after an ask answered
    /// below it. One second is well inside a ledger read's 5 s bound, so a
    /// read that answers here learned the position; it did not give up.
    fn release(&self, part: CommitRef) {
        block_on(self.core.shard().release(part)).unwrap();
        self.now.set(self.now.get() + 1_000);
        self.pump();
    }

    /// "before" settled, a hold, then alice's own note accepted above it.
    fn alices_note_above_a_hold() -> (Self, CommitRef) {
        let net = Self::new();
        note(&net.core, "before");
        net.pump();
        let (part, held) = net.hold();
        note(&net.alice, "alice's own");
        net.pump();
        assert_eq!(net.core.shard().served_through(), held - 1);
        (net, part)
    }
}

/// Contract: alice's ledger read in a fresh transaction, while her own
/// accepted note sits above a standing hold, waits instead of refusing; once
/// the hold lands it answers at a cut that covers her note, with every row.
///
/// ```text
/// core: "before" ─ hold ─ alice's note (accepted, served only after the hold)
/// alice ──ledger read──► waits ··· release ··► answers [before, alice's own]
/// ```
#[test]
fn a_ledger_read_waits_for_its_own_commit_above_a_hold_to_settle() {
    let (net, part) = Net::alices_note_above_a_hold();
    let open = OpenTransactionId::new();
    block_on(net.alice.begin_serializable(open)).unwrap();
    let prepared = net.alice.prepare_query(&Query::from("notes")).unwrap();
    let tx = net.alice.tx_ref(open);
    let mut read = pin!(tx.ledger_read(&prepared));
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..ROUNDS {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            panic!("answered while the hold stands: {result:?}");
        }
        net.pump();
    }

    net.release(part);
    let mut answer = None;
    for _ in 0..ROUNDS {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            answer = Some(result.unwrap());
            break;
        }
        net.pump();
    }
    let answer = answer.expect("answers once the hold lands");
    assert_eq!(bodies(&answer), ["alice's own", "before"]);
    assert!(
        answer.rows.iter().all(|(_, at)| *at <= answer.through),
        "every row at the cut: {answer:?}"
    );
    net.alice.abandon_transaction_handle(open).unwrap();
}

/// Contract: the wait for alice's own commit ends when her link fails; her
/// replica then answers at the cut it knows, below her note, so the read
/// refuses with `NotObserved` (retryable) rather than wait on.
#[test]
fn a_ledger_read_stops_waiting_for_its_own_commit_when_the_link_fails() {
    let (net, _part) = Net::alices_note_above_a_hold();
    let open = OpenTransactionId::new();
    block_on(net.alice.begin_serializable(open)).unwrap();
    let prepared = net.alice.prepare_query(&Query::from("notes")).unwrap();
    let tx = net.alice.tx_ref(open);
    let mut read = pin!(tx.ledger_read(&prepared));
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..ROUNDS {
        assert!(read.as_mut().poll(&mut context).is_pending());
        net.pump();
    }

    block_on(net.alice.set_remote_link_hint(RemoteLinkHint::Failed));
    let mut answer = None;
    for _ in 0..ROUNDS {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            answer = Some(result);
            break;
        }
        block_on(net.alice.tick()).unwrap();
    }
    let error = answer
        .expect("answers once the link fails")
        .expect_err("refused below alice's note");
    assert_eq!(error.code, ErrorCode::NotObserved, "{error}");
    net.alice.abandon_transaction_handle(open).unwrap();
}

/// Contract: a transaction whose snapshot an earlier read already pinned
/// below alice's own commit cannot move it; its ledger read refuses with
/// `NotObserved` at once, while the hold still stands, and a fresh
/// transaction is the way to read past the hold.
#[test]
fn a_ledger_read_at_a_snapshot_pinned_below_its_own_commit_still_refuses() {
    let (net, part) = Net::alices_note_above_a_hold();
    let open = OpenTransactionId::new();
    block_on(net.alice.begin_serializable(open)).unwrap();
    let prepared = net.alice.prepare_query(&Query::from("notes")).unwrap();
    let tx = net.alice.tx_ref(open);
    let mut context = Context::from_waker(Waker::noop());
    {
        let mut first = pin!(tx.all_prepared_at(&prepared, false, None, ReadTier::Remote));
        let mut pinned = false;
        for _ in 0..ROUNDS {
            if let Poll::Ready(result) = first.as_mut().poll(&mut context) {
                result.unwrap();
                pinned = true;
                break;
            }
            net.pump();
        }
        assert!(pinned, "the plain read pins the snapshot");
    }

    let mut read = pin!(tx.ledger_read(&prepared));
    let mut answer = None;
    for _ in 0..ROUNDS {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            answer = Some(result);
            break;
        }
        net.pump();
    }
    let error = answer
        .expect("answers while the hold stands")
        .expect_err("refused below alice's note");
    assert_eq!(error.code, ErrorCode::NotObserved, "{error}");
    net.alice.abandon_transaction_handle(open).unwrap();

    net.release(part);
    let open = OpenTransactionId::new();
    block_on(net.alice.begin_serializable(open)).unwrap();
    let tx = net.alice.tx_ref(open);
    let mut read = pin!(tx.ledger_read(&prepared));
    let mut answer = None;
    for _ in 0..ROUNDS {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            answer = Some(result.unwrap());
            break;
        }
        net.pump();
    }
    assert_eq!(
        bodies(&answer.expect("a fresh transaction answers")),
        ["alice's own", "before"]
    );
    net.alice.abandon_transaction_handle(open).unwrap();
}

/// Contract: a hold that outlasts the wait's bound (5 s on alice's clock)
/// leaves the read where it was before it waited: refused with
/// `NotObserved`, for its caller to retry. Just short of the bound it is
/// still waiting.
///
/// ```text
/// alice ──ledger read──► waits ··· +4.999 s: waiting ··· +5 s: NotObserved
/// core: hold still standing throughout
/// ```
#[test]
fn a_ledger_read_stops_waiting_for_its_own_commit_after_its_bound() {
    let (net, _part) = Net::alices_note_above_a_hold();
    let start = net.now.get();
    let open = OpenTransactionId::new();
    block_on(net.alice.begin_serializable(open)).unwrap();
    let prepared = net.alice.prepare_query(&Query::from("notes")).unwrap();
    let tx = net.alice.tx_ref(open);
    let mut read = pin!(tx.ledger_read(&prepared));
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..ROUNDS {
        assert!(read.as_mut().poll(&mut context).is_pending());
        net.pump();
    }

    net.now.set(start + 4_999);
    for _ in 0..ROUNDS {
        assert!(
            read.as_mut().poll(&mut context).is_pending(),
            "still waiting just short of the bound"
        );
        net.pump();
    }

    net.now.set(start + 5_000);
    let mut answer = None;
    for _ in 0..ROUNDS {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            answer = Some(result);
            break;
        }
        net.pump();
    }
    let error = answer
        .expect("answers once the bound passes")
        .expect_err("refused below alice's note");
    assert_eq!(error.code, ErrorCode::NotObserved, "{error}");
    net.alice.abandon_transaction_handle(open).unwrap();
}

/// Polls `read` once per round, pumping the network between polls, until
/// it answers or `ROUNDS` pass.
fn answer<T>(net: &Net, mut read: std::pin::Pin<&mut impl Future<Output = T>>) -> Option<T> {
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..ROUNDS {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            return Some(result);
        }
        net.pump();
    }
    None
}

/// Contract: alice's device clock stepped back an hour while her ledger
/// read waits does not stretch the wait by the step: 5 s after the step,
/// on her clock, the read stops waiting and refuses with `NotObserved`.
///
/// ```text
/// alice ──ledger read──► waits ··· clock −1 h ··· +5 s: NotObserved
/// core: hold still standing throughout
/// ```
#[test]
fn a_ledger_read_waiting_for_its_own_commit_survives_a_clock_stepped_back() {
    let (net, _part) = Net::alices_note_above_a_hold();
    let start = net.now.get();
    let open = OpenTransactionId::new();
    block_on(net.alice.begin_serializable(open)).unwrap();
    let prepared = net.alice.prepare_query(&Query::from("notes")).unwrap();
    let tx = net.alice.tx_ref(open);
    let mut read = pin!(tx.ledger_read(&prepared));
    assert!(
        answer(&net, read.as_mut()).is_none(),
        "waits under the hold"
    );

    let stepped = start - 3_600_000;
    net.now.set(stepped);
    assert!(
        answer(&net, read.as_mut()).is_none(),
        "still waiting after the step"
    );
    net.now.set(stepped + 5_000);
    let error = answer(&net, read.as_mut())
        .expect("stops waiting 5 s after the step")
        .expect_err("refused below alice's note");
    assert_eq!(error.code, ErrorCode::NotObserved, "{error}");
    net.alice.abandon_transaction_handle(open).unwrap();
}

/// Contract: a host that ticks only when alice's store asks it to is
/// still woken at her waiting read's bound: the wait asks to be woken at
/// 5 s on her clock, and polled then, the read refuses with `NotObserved`.
/// White-box: the store's wakes reach its host deduplicated on the real
/// clock, so the test reads the deadline the wait asked for instead.
#[test]
fn a_ledger_read_waiting_for_its_own_commit_asks_to_be_woken_at_its_bound() {
    let (net, _part) = Net::alices_note_above_a_hold();
    let start = net.now.get();
    let open = OpenTransactionId::new();
    block_on(net.alice.begin_serializable(open)).unwrap();
    let prepared = net.alice.prepare_query(&Query::from("notes")).unwrap();
    let tx = net.alice.tx_ref(open);
    let mut read = pin!(tx.ledger_read(&prepared));
    assert!(
        answer(&net, read.as_mut()).is_none(),
        "waits under the hold"
    );

    let asked = net.alice.own_settle_wakes_for_test();
    assert!(!asked.is_empty(), "the wait asks to be woken");
    let wake = *asked.iter().min().unwrap();
    assert_eq!(wake, start + 5_000, "woken at the bound: {asked:?}");

    // The host wakes the store when asked, and polls the read then.
    net.now.set(wake);
    let error = answer(&net, read.as_mut())
        .expect("answers when woken at the bound")
        .expect_err("refused below alice's note");
    assert_eq!(error.code, ErrorCode::NotObserved, "{error}");
    net.alice.abandon_transaction_handle(open).unwrap();
}
