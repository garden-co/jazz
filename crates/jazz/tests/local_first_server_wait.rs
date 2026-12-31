//! Local first with a server-wait timeout (`FirstLoad::WaitForRemote`):
//! the opening, empty or not, waits a bounded time for the server's answer
//! while the remote could answer, and never waits when it cannot.
//!
//! Every client here is a core `Db` connected to a history-complete server
//! `Db` over an in-memory duplex transport, with ticks driven explicitly, so
//! "the server has not answered yet" is a deterministic state rather than a
//! race.

// Shared with jazz-testkit by path so Jazz needs no testkit dev-dependency.
use crate::common::duplex_transport;
use jazz_types::legacy_test_future::ResultFutureExt;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::common;

use duplex_transport::duplex;
use jazz::block_on;
use jazz::db::{
    Db, DbConfig, DbIdentity, FirstLoad, REMOTE_LINK_ATTEMPT_WINDOW, ReadOpts, RemoteLinkHint,
    SerializedReadResult, SubscriptionEvent, SubscriptionStream,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};

use common::{allow_all_policies, compile_schema};

const LABELS: [&str; 10] = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"];
/// Bound on owner turns for anything that only needs a server round trip.
const MAX_TURNS: usize = 200;

fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("items")
                    .column("label", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn config(node: u8, author: AuthorSubject) -> DbConfig {
    let schema = schema();
    DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn row(index: usize) -> RowUuid {
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&0x019e_0000_0000_7000u64.to_be_bytes());
    bytes[8..].copy_from_slice(&(index as u64 + 1).to_be_bytes());
    RowUuid::from_bytes(bytes)
}

/// A server holding rows `a..j` (`row(0)..row(9)`).
fn seeded_server() -> Db {
    let server = block_on(Db::open_history_complete(config(
        0x51,
        AuthorSubject::SYSTEM,
    )))
    .expect("open server");
    for (index, label) in LABELS.iter().enumerate() {
        jazz::db::block_on(server.insert(
            "items",
            BTreeMap::from([("label".to_owned(), Value::String((*label).to_owned()))]),
            jazz::db::InsertOptions {
                row_id: Some(row(index)),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .expect("seed server row");
    }
    server
}

/// A fresh client whose local store holds none of the server's rows.
fn fresh_client(node: u8) -> Db {
    block_on(Db::open(config(
        node,
        AuthorSubject::for_test_bytes([node; 16]),
    )))
    .expect("open client")
}

fn connect(client: &Db, server: &Db) {
    let (client_transport, server_transport) = duplex();
    let _upstream = block_on(client.connect_upstream(client_transport));
    let _subscriber = server
        .accept_subscriber(server_transport, AuthorSubject::SYSTEM)
        .unwrap();
}

fn turn(client: &Db, server: Option<&Db>) {
    block_on(client.tick()).expect("tick client");
    if let Some(server) = server {
        block_on(server.tick()).expect("tick server");
        block_on(client.tick()).expect("tick client after server");
    }
}

fn first_load_remote_wait(timeout: Duration) -> ReadOpts {
    ReadOpts {
        first_load: FirstLoad::WaitForRemote {
            timeout_ms: timeout.as_millis() as u64,
        },
        ..ReadOpts::for_read_tier(jazz::db::ReadTier::LocalFirst)
    }
}

/// Long enough that no test here reaches it by accident.
const LONG: Duration = Duration::from_secs(60);
/// Short enough to sleep through.
const SHORT: Duration = Duration::from_millis(200);

fn items() -> Query {
    Query::from("items")
}

fn subscribe(client: &Db, query: &Query, opts: ReadOpts) -> SubscriptionStream {
    let prepared = client.prepare_query(query).expect("prepare query");
    block_on(client.subscribe(&prepared, opts)).expect("subscribe")
}

/// The first event, driving owner turns until one is published.
fn first_event(
    stream: &mut SubscriptionStream,
    client: &Db,
    server: Option<&Db>,
) -> SubscriptionEvent {
    for _ in 0..MAX_TURNS {
        if let Some(event) = stream.try_next_event() {
            return event;
        }
        turn(client, server);
    }
    panic!("no subscription event within {MAX_TURNS} owner turns");
}

/// Drive owner turns and assert the stream publishes nothing.
fn assert_withheld(
    stream: &mut SubscriptionStream,
    client: &Db,
    server: Option<&Db>,
    turns: usize,
) {
    for _ in 0..turns {
        turn(client, server);
        if let Some(event) = stream.try_next_event() {
            panic!("the opening was published while it should be withheld: {event:?}");
        }
    }
}

/// `(reset, row ids in delivery order, settled)` of a delta.
fn opening(event: SubscriptionEvent) -> (bool, Vec<RowUuid>, bool) {
    match event {
        SubscriptionEvent::Delta {
            reset,
            added,
            settled,
            ..
        } => (
            reset,
            added.iter().map(|row| row.row_uuid()).collect(),
            settled,
        ),
        other => panic!("expected an opening delta, got {other:?}"),
    }
}

/// Run a host one-shot read to completion, driving owner turns between polls
/// the way bindings re-poll a pending native read.
fn one_shot(
    client: &Db,
    server: Option<&Db>,
    query: &Query,
    opts: ReadOpts,
    max_turns: usize,
) -> Vec<RowUuid> {
    let bytes = postcard::to_allocvec(query).expect("encode query");
    let read = client.all_serialized_query(&bytes, opts, None, None, None);
    let mut read = pin!(read);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..max_turns {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            return match result.expect("one-shot read") {
                SerializedReadResult::Rows(rows) => rows.iter().map(|row| row.row_uuid()).collect(),
                SerializedReadResult::Relation(snapshot) => snapshot
                    .rows
                    .iter()
                    .take(snapshot.root_count)
                    .map(|row| row.row_uuid())
                    .collect(),
            };
        }
        turn(client, server);
    }
    panic!("one-shot read did not complete within {max_turns} owner turns");
}

fn all_rows() -> Vec<RowUuid> {
    (0..LABELS.len()).map(row).collect()
}

/// A client whose cache holds `a..j`, still connected to the server.
fn warm_client(node: u8, server: &Db) -> Db {
    let client = fresh_client(node);
    connect(&client, server);
    jazz::db::block_on(client.set_remote_link_hint(RemoteLinkHint::Live));
    let remote = ReadOpts {
        tier: jazz::db::ReadTier::Remote,
        ..ReadOpts::default()
    };
    let mut warm = subscribe(&client, &items(), remote);
    let (_, mut rows, settled) = opening(first_event(&mut warm, &client, Some(server)));
    rows.sort();
    assert!(settled);
    assert_eq!(rows, all_rows(), "the cache holds every item");
    block_on(warm.close()).expect("close the warming read");
    client
}

fn seed(server: &Db, index: usize, label: &str) {
    jazz::db::block_on(server.insert(
        "items",
        BTreeMap::from([("label".to_owned(), Value::String(label.to_owned()))]),
        jazz::db::InsertOptions {
            row_id: Some(row(index)),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .expect("seed server row");
}

/// Run a one-shot read, sleeping between owner turns so a wall-clock
/// deadline can pass while the server stays silent.
fn slow_one_shot(client: &Db, query: &Query, opts: ReadOpts) -> Vec<RowUuid> {
    let bytes = postcard::to_allocvec(query).expect("encode query");
    let read = client.all_serialized_query(&bytes, opts, None, None, None);
    let mut read = pin!(read);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..MAX_TURNS {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            return match result.expect("one-shot read") {
                SerializedReadResult::Rows(rows) => rows.iter().map(|row| row.row_uuid()).collect(),
                SerializedReadResult::Relation(_) => panic!("items is a row query"),
            };
        }
        std::thread::sleep(Duration::from_millis(10));
        turn(client, None);
    }
    panic!("one-shot read did not complete within {MAX_TURNS} slow owner turns");
}

/// Unlike the deprecated unless-empty gate, a warm cache waits too: the
/// opening is the server's answer, including a row the cache has not seen.
///
/// ```text
/// alice (cache a..j) ══ server(a..j, k)
/// alice: subscribe (wait 60 s) ─ (withheld, server silent) ─ server answers ─► opening a..k, settled
/// alice: one-shot  (wait 60 s) ─────────────────────── server answers ─► a..l
/// ```
#[test]
fn a_warm_cache_waits_for_the_servers_answer() {
    let server = seeded_server();
    let alice = warm_client(0x71, &server);
    seed(&server, 10, "k");

    let mut stream = subscribe(&alice, &items(), first_load_remote_wait(LONG));
    assert_withheld(&mut stream, &alice, None, 5);
    let (reset, mut rows, settled) = opening(first_event(&mut stream, &alice, Some(&server)));
    rows.sort();
    assert!(reset, "the opening is a reset");
    assert!(settled, "the opening is the server's answer");
    assert_eq!(rows, (0..11).map(row).collect::<Vec<_>>());

    seed(&server, 11, "l");
    let mut rows = one_shot(
        &alice,
        Some(&server),
        &items(),
        first_load_remote_wait(LONG),
        MAX_TURNS,
    );
    rows.sort();
    assert_eq!(rows, (0..12).map(row).collect::<Vec<_>>());
}

/// A server that does not answer in time releases the local result at the
/// deadline; the stream then behaves like plain local-first.
///
/// ```text
/// alice (cache a..j) ══ server (never ticked)
/// alice: subscribe (wait 200 ms) ─ (withheld) ── 200 ms ──► opening a..j, unsettled
/// alice: one-shot  (wait 200 ms) ──────────────── 200 ms ──► a..j
/// ```
#[test]
fn the_timeout_releases_the_local_result() {
    let server = seeded_server();
    let alice = warm_client(0x72, &server);

    let mut stream = subscribe(&alice, &items(), first_load_remote_wait(SHORT));
    assert_withheld(&mut stream, &alice, None, 3);
    std::thread::sleep(SHORT + Duration::from_millis(50));
    let (reset, mut rows, settled) = opening(first_event(&mut stream, &alice, None));
    rows.sort();
    assert!(
        reset && !settled,
        "the local result, before the server answered"
    );
    assert_eq!(rows, all_rows());

    let mut rows = slow_one_shot(&alice, &items(), first_load_remote_wait(SHORT));
    rows.sort();
    assert_eq!(
        rows,
        all_rows(),
        "the one-shot falls back to the local result"
    );
}

/// Without a server that could answer, nothing waits, whatever the timeout.
/// A zero timeout is plain local-first even while the server could answer.
///
/// ```text
/// alice ══ server   hint Failed / NoServer ─► opening at once
/// bob   ══ server   hint Live, wait 0 ───────► opening at once
/// ```
#[test]
fn nothing_waits_when_the_server_cannot_answer_or_the_timeout_is_zero() {
    let server = seeded_server();
    for (node, hint) in [
        (0x73, RemoteLinkHint::Failed),
        (0x74, RemoteLinkHint::NoServer),
    ] {
        let alice = fresh_client(node);
        connect(&alice, &server);
        jazz::db::block_on(alice.set_remote_link_hint(hint));
        let mut stream = subscribe(&alice, &items(), first_load_remote_wait(LONG));
        let (reset, rows, settled) = opening(first_event(&mut stream, &alice, None));
        assert!(reset && rows.is_empty() && !settled, "{hint:?}");
        assert!(one_shot(&alice, None, &items(), first_load_remote_wait(LONG), 3).is_empty());
    }

    let bob = fresh_client(0x75);
    connect(&bob, &server);
    jazz::db::block_on(bob.set_remote_link_hint(RemoteLinkHint::Live));
    let mut stream = subscribe(&bob, &items(), first_load_remote_wait(Duration::ZERO));
    let (reset, rows, settled) = opening(first_event(&mut stream, &bob, None));
    assert!(reset && rows.is_empty() && !settled);
    assert!(
        one_shot(
            &bob,
            None,
            &items(),
            first_load_remote_wait(Duration::ZERO),
            3
        )
        .is_empty()
    );
}

/// A held opening is released as soon as the link fails, long before its
/// timeout.
///
/// ```text
/// alice (cache a..j): subscribe (wait 60 s) ─ (withheld) ─ hint Failed ─► opening a..j
/// ```
#[test]
fn a_failed_link_releases_a_held_opening_before_its_timeout() {
    let server = seeded_server();
    let alice = warm_client(0x76, &server);
    let mut stream = subscribe(&alice, &items(), first_load_remote_wait(LONG));
    assert_withheld(&mut stream, &alice, None, 3);
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Failed));
    let (reset, mut rows, settled) = opening(first_event(&mut stream, &alice, None));
    rows.sort();
    assert!(reset && !settled);
    assert_eq!(rows, all_rows());
}

/// A Remote read must be covered by the server: once the caller's budget is
/// spent with the server silent it fails with `NotObserved` rather than
/// waiting forever or answering from the cache. Within budget it answers.
///
/// ```text
/// alice (cache a..j) ══ server, silent ─ budget spent ─► NotObserved
/// alice (cache a..j) ══ server answers ─────────────────► a..j
/// ```
#[test]
fn a_remote_read_fails_once_its_coverage_budget_is_spent_unanswered() {
    let server = seeded_server();
    let alice = warm_client(0x76, &server);
    let remote = ReadOpts {
        tier: jazz::db::ReadTier::Remote,
        ..ReadOpts::default()
    };
    let bytes = postcard::to_allocvec(&items()).expect("encode query");
    let turns = std::cell::Cell::new(0);
    let expired = || turns.get() >= 5;
    let read = alice.all_serialized_query(&bytes, remote.clone(), None, None, Some(&expired));
    let mut read = pin!(read);
    let mut context = Context::from_waker(Waker::noop());
    let error = loop {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            break result.expect_err("an unanswered Remote read fails");
        }
        assert!(turns.get() < 10, "the read outlived its budget");
        turns.set(turns.get() + 1);
        turn(&alice, None);
    };
    assert_eq!(error.code, jazz::db::ErrorCode::NotObserved);
    assert!(
        error
            .message
            .contains("Timed out waiting for query coverage")
    );

    // With the server answering, the same budget is not reached.
    let expired = || false;
    let read = alice.all_serialized_query(&bytes, remote, None, None, Some(&expired));
    let mut read = pin!(read);
    let mut rows = loop {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            match result.expect("an answered Remote read") {
                SerializedReadResult::Rows(rows) => {
                    break rows.iter().map(|row| row.row_uuid()).collect::<Vec<_>>();
                }
                SerializedReadResult::Relation(_) => panic!("items is a row query"),
            }
        }
        turn(&alice, Some(&server));
    };
    rows.sort();
    assert_eq!(rows, all_rows());
}

/// A client on a schema version the server has not admitted is told so:
/// a Remote read that needs the server's coverage fails with the reason
/// at once instead of waiting out its budget.
#[test]
fn a_remote_read_on_an_unadmitted_schema_version_fails_with_the_reason() {
    let server = seeded_server();
    let draft = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("items")
                    .column("label", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("controls")
                    .column("value", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    );
    let client = block_on(Db::open(DbConfig::new(
        draft,
        DbIdentity {
            node: NodeUuid::from_bytes([0x77; 16]),
            author: AuthorSubject::for_test_bytes([0x77; 16]),
        },
    )))
    .expect("open client");
    connect(&client, &server);
    let bytes = postcard::to_allocvec(&items()).expect("encode query");
    let expired = || false;
    let read = client.all_serialized_query(
        &bytes,
        ReadOpts {
            tier: jazz::db::ReadTier::Remote,
            ..ReadOpts::default()
        },
        None,
        None,
        Some(&expired),
    );
    let mut read = pin!(read);
    let mut context = Context::from_waker(Waker::noop());
    let mut turns = 0;
    let error = loop {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            break result.expect_err("an unadmitted version cannot be served");
        }
        turns += 1;
        assert!(turns < MAX_TURNS, "the read waited instead of failing");
        turn(&client, Some(&server));
    };
    assert_eq!(error.code, jazz::db::ErrorCode::Schema);
    assert!(
        error
            .message
            .contains("awaiting published catalogue admission"),
        "{error:?}"
    );
}

/// A read asked while the first connection is still being attempted goes
/// out on that connection once it attaches: the request was never sent on
/// an earlier link, so nothing about it was lost.
///
/// ```text
/// alice (empty, attempting) ─ one-shot (wait 60 s) ─ connect ══ server(a..j) ─► a..j
/// ```
#[test]
fn a_read_asked_before_the_first_connection_waits_for_its_answer() {
    let server = seeded_server();
    let alice = fresh_client(0x75);
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Attempting));
    let bytes = postcard::to_allocvec(&items()).expect("encode query");
    let read = alice.all_serialized_query(&bytes, first_load_remote_wait(LONG), None, None, None);
    let mut read = pin!(read);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..3 {
        assert!(
            read.as_mut().poll(&mut context).is_pending(),
            "the read waits for the connection being attempted"
        );
        turn(&alice, None);
    }
    connect(&alice, &server);
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Live));
    for _ in 0..MAX_TURNS {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            let SerializedReadResult::Rows(rows) = result.expect("one-shot read") else {
                panic!("items is a row query");
            };
            let mut rows: Vec<RowUuid> = rows.iter().map(|row| row.row_uuid()).collect();
            rows.sort();
            assert_eq!(rows, all_rows(), "the answer of the server it connected to");
            return;
        }
        turn(&alice, Some(&server));
    }
    panic!("one-shot read did not complete within {MAX_TURNS} owner turns");
}

/// A backend's replica: its host reports no link hint, only that it is
/// connecting its upstream.
fn connecting_backend(node: u8) -> Db {
    let backend = fresh_client(node);
    block_on(backend.become_replica()).unwrap();
    backend.set_upstream_connecting(true);
    backend
}

/// A backend's first reads told to wait for the server wait while its
/// connection is still being made, and open on the server's answer.
///
/// ```text
/// alice (empty, connecting) ─ subscribe, one-shot (wait 60 s) ─ connect ══ server(a..j) ─► a..j
/// ```
#[test]
fn a_connecting_backends_first_loads_wait_for_the_servers_answer() {
    let server = seeded_server();
    let alice = connecting_backend(0x78);
    let mut stream = subscribe(&alice, &items(), first_load_remote_wait(LONG));
    let bytes = postcard::to_allocvec(&items()).expect("encode query");
    let read = alice.all_serialized_query(&bytes, first_load_remote_wait(LONG), None, None, None);
    let mut read = pin!(read);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..3 {
        assert!(read.as_mut().poll(&mut context).is_pending());
        assert_withheld(&mut stream, &alice, None, 1);
    }

    connect(&alice, &server);
    let (reset, mut rows, settled) = opening(first_event(&mut stream, &alice, Some(&server)));
    rows.sort();
    assert!(reset && settled, "the opening is the server's answer");
    assert_eq!(rows, all_rows());
    for _ in 0..MAX_TURNS {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            let SerializedReadResult::Rows(rows) = result.expect("one-shot read") else {
                panic!("items is a row query");
            };
            let mut rows: Vec<RowUuid> = rows.iter().map(|row| row.row_uuid()).collect();
            rows.sort();
            assert_eq!(rows, all_rows());
            return;
        }
        turn(&alice, Some(&server));
    }
    panic!("one-shot read did not complete within {MAX_TURNS} owner turns");
}

/// Reads waiting for a backend's connection answer locally as soon as the
/// attempt fails, and reads opened after it don't wait at all.
///
/// ```text
/// alice (empty, connecting) ─ subscribe, one-shot (wait 60 s) ─ attempt fails ─► empty, unsettled
/// ```
#[test]
fn a_backends_failed_connection_releases_its_waiting_first_loads() {
    let alice = connecting_backend(0x79);
    let mut stream = subscribe(&alice, &items(), first_load_remote_wait(LONG));
    let bytes = postcard::to_allocvec(&items()).expect("encode query");
    let read = alice.all_serialized_query(&bytes, first_load_remote_wait(LONG), None, None, None);
    let mut read = pin!(read);
    let mut context = Context::from_waker(Waker::noop());
    assert!(read.as_mut().poll(&mut context).is_pending());
    assert_withheld(&mut stream, &alice, None, 3);

    alice.set_upstream_connecting(false);
    let Poll::Ready(Ok(SerializedReadResult::Rows(rows))) = read.as_mut().poll(&mut context) else {
        panic!("the one-shot answers locally once the attempt failed");
    };
    assert!(rows.is_empty());
    let (reset, rows, settled) = opening(first_event(&mut stream, &alice, None));
    assert!(reset && rows.is_empty() && !settled);

    assert!(one_shot(&alice, None, &items(), first_load_remote_wait(LONG), 1).is_empty());
}

/// Only reads told to wait do: while a backend connects, a plain local-first
/// one-shot, subscription and serializable transaction read answer at once.
///
/// ```text
/// alice (empty, connecting) ─ one-shot, subscribe, serializable read ─► empty at once
/// ```
#[test]
fn a_connecting_backend_delays_no_read_that_did_not_ask_to_wait() {
    let alice = connecting_backend(0x7a);
    let plain = || ReadOpts::for_read_tier(jazz::db::ReadTier::LocalFirst);
    assert!(one_shot(&alice, None, &items(), plain(), 1).is_empty());
    let mut stream = subscribe(&alice, &items(), plain());
    let (_, rows, _) = opening(
        stream
            .try_next_event()
            .expect("the opening is not withheld"),
    );
    assert!(rows.is_empty());

    let tx = OpenTransactionId::new();
    block_on(alice.begin_serializable(tx)).expect("begin");
    let prepared = alice.prepare_query(&items()).expect("prepare query");
    let transaction = alice.tx_ref(tx);
    let mut read = pin!(transaction.all_prepared_with(&prepared, false));
    let mut context = Context::from_waker(Waker::noop());
    let Poll::Ready(rows) = read.as_mut().poll(&mut context) else {
        panic!("a serializable read waited for the connection without asking to");
    };
    assert!(rows.expect("serializable read").is_empty());
}

/// A connection that neither succeeds nor fails holds first loads only for
/// an attempt's window, whatever they were told to wait; a new attempt
/// starts a new one.
///
/// ```text
/// alice (empty, connecting) ─ subscribe, one-shot (wait 60 s) ─ 5 s ─► empty, unsettled
/// ```
#[test]
fn a_backends_stalled_connection_holds_first_loads_only_for_its_window() {
    let alice = connecting_backend(0x7b);
    let mut stream = subscribe(&alice, &items(), first_load_remote_wait(LONG));
    let bytes = postcard::to_allocvec(&items()).expect("encode query");
    let read = alice.all_serialized_query(&bytes, first_load_remote_wait(LONG), None, None, None);
    let mut read = pin!(read);
    let mut context = Context::from_waker(Waker::noop());
    assert!(read.as_mut().poll(&mut context).is_pending());
    assert_withheld(&mut stream, &alice, None, 1);

    std::thread::sleep(REMOTE_LINK_ATTEMPT_WINDOW + Duration::from_millis(100));
    let Poll::Ready(Ok(SerializedReadResult::Rows(rows))) = read.as_mut().poll(&mut context) else {
        panic!("the one-shot outlasted the attempt's window");
    };
    assert!(rows.is_empty());
    let (_, rows, settled) = opening(first_event(&mut stream, &alice, None));
    assert!(rows.is_empty() && !settled);
    assert!(one_shot(&alice, None, &items(), first_load_remote_wait(LONG), 1).is_empty());

    alice.set_upstream_connecting(true);
    let mut stream = subscribe(&alice, &items(), first_load_remote_wait(LONG));
    assert_withheld(&mut stream, &alice, None, 3);
}

/// Connecting the upstream ends the attempt: once that link is lost, a
/// first load has nothing to wait for until the host connects again.
///
/// ```text
/// alice (connecting) ─ connect ─ detach ─ one-shot (wait 60 s) ─► empty at once
/// ```
#[test]
fn a_backends_attempt_is_over_once_its_upstream_connects() {
    let server = seeded_server();
    let alice = connecting_backend(0x7c);
    let (transport, server_transport) = duplex();
    let upstream = block_on(alice.connect_upstream(transport));
    let _subscriber = server
        .accept_subscriber(server_transport, AuthorSubject::SYSTEM)
        .unwrap();
    assert!(alice.detach_connection(&upstream));
    turn(&alice, None);
    assert!(one_shot(&alice, None, &items(), first_load_remote_wait(LONG), 1).is_empty());
}

/// Losing a live link ends the waits armed on it, though the host connects
/// the next one before they look. A first load made after that waits for the
/// new link, and gets its answer.
///
/// ```text
/// alice ══ server ─ subscribe, one-shot ─ detach, connecting ─► both open locally
///                                         └ one-shot ─ connect ══ server ─► a..j
/// ```
#[test]
fn a_backends_waits_on_a_lost_link_end_though_it_connects_again() {
    let server = seeded_server();
    let alice = fresh_client(0x7d);
    block_on(alice.become_replica()).unwrap();
    let (transport, _unanswered) = duplex();
    let upstream = block_on(alice.connect_upstream(transport));
    let mut stream = subscribe(&alice, &items(), first_load_remote_wait(LONG));
    let bytes = postcard::to_allocvec(&items()).expect("encode query");
    let read =
        || alice.all_serialized_query(&bytes, first_load_remote_wait(LONG), None, None, None);
    let mut armed = pin!(read());
    let mut context = Context::from_waker(Waker::noop());
    assert!(armed.as_mut().poll(&mut context).is_pending());
    assert_withheld(&mut stream, &alice, None, 1);

    assert!(alice.detach_connection(&upstream));
    alice.set_upstream_connecting(true);
    turn(&alice, None);
    let Poll::Ready(Ok(SerializedReadResult::Rows(rows))) = armed.as_mut().poll(&mut context)
    else {
        panic!("the one-shot outlasted the link it waited on");
    };
    assert!(rows.is_empty());
    let (_, rows, settled) = opening(first_event(&mut stream, &alice, None));
    assert!(rows.is_empty() && !settled);

    let mut later = pin!(read());
    assert!(later.as_mut().poll(&mut context).is_pending());
    connect(&alice, &server);
    for _ in 0..MAX_TURNS {
        if let Poll::Ready(result) = later.as_mut().poll(&mut context) {
            let SerializedReadResult::Rows(rows) = result.expect("one-shot read") else {
                panic!("items is a row query");
            };
            assert_eq!(rows.len(), LABELS.len());
            return;
        }
        turn(&alice, Some(&server));
    }
    panic!("one-shot read did not complete within {MAX_TURNS} owner turns");
}

/// A first load made while the host connects a new link, before the last
/// one is detached, asks the new link: its request would be lost with the
/// last one, and the read would open on local data.
///
/// ```text
/// alice ══ old ─ connecting ─ one-shot ─ detach ─ connect ══ server ─► a..j
/// ```
#[test]
fn a_backends_first_load_made_before_the_old_link_detaches_asks_the_new_one() {
    let server = seeded_server();
    let alice = fresh_client(0x7e);
    block_on(alice.become_replica()).unwrap();
    let (transport, _unanswered) = duplex();
    let upstream = block_on(alice.connect_upstream(transport));
    alice.set_upstream_connecting(true);
    let bytes = postcard::to_allocvec(&items()).expect("encode query");
    let read = alice.all_serialized_query(&bytes, first_load_remote_wait(LONG), None, None, None);
    let mut read = pin!(read);
    let mut context = Context::from_waker(Waker::noop());
    assert!(read.as_mut().poll(&mut context).is_pending());
    turn(&alice, None);

    assert!(alice.detach_connection(&upstream));
    turn(&alice, None);
    assert!(read.as_mut().poll(&mut context).is_pending());
    connect(&alice, &server);
    for _ in 0..MAX_TURNS {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            let SerializedReadResult::Rows(rows) = result.expect("one-shot read") else {
                panic!("items is a row query");
            };
            assert_eq!(rows.len(), LABELS.len());
            return;
        }
        turn(&alice, Some(&server));
    }
    panic!("one-shot read did not complete within {MAX_TURNS} owner turns");
}
