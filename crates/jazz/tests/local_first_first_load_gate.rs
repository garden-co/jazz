//! The machinery behind the core `Db` first-load gate
//! (`FirstLoad::WaitForRemote`) and the host remote-link hint: link hints and
//! the attempt window, release on link failure or loss, strict remote offset
//! windows with their local fallback, and the non-durable foreground's
//! wait for the authority's answer through its storage owner.
//!
//! Most reads here use a long server wait to isolate link and answer behavior;
//! deadline tests use short waits and tick past them explicitly.
//!
//! Every client here is a core `Db` connected to a history-complete server
//! `Db` over an in-memory duplex transport, with ticks driven explicitly, so
//! "the server has not answered yet" is a deterministic state rather than a
//! race.

// Shared with jazz-testkit by path so Jazz needs no testkit dev-dependency.
use crate::common::duplex_transport;
use jazz_types::legacy_test_future::ResultFutureExt;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use crate::common;

use duplex_transport::duplex;
use jazz::block_on;
use jazz::db::{
    Db, DbConfig, DbIdentity, FirstLoad, REMOTE_LINK_ATTEMPT_WINDOW, ReadOpts, RemoteLinkHint,
    SerializedReadResult, SubscriptionEvent, SubscriptionStream,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{OrderDirection, Query};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};
use jazz::tx::DurabilityTier;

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

/// Long enough that no test here reaches it by accident.
const LONG: Duration = Duration::from_secs(60);
/// Short enough to sleep through.
const SHORT: Duration = Duration::from_millis(200);

fn wait_for_remote(timeout: Duration) -> ReadOpts {
    ReadOpts {
        first_load: FirstLoad::WaitForRemote {
            timeout_ms: timeout.as_millis() as u64,
        },
        ..ReadOpts::for_read_tier(jazz::db::ReadTier::LocalFirst)
    }
}

/// A read that waits for the server's answer while the remote could answer.
fn gated() -> ReadOpts {
    wait_for_remote(LONG)
}

fn items() -> Query {
    Query::from("items")
}

/// The reviewer's window: rows `e, f` of `a..j`.
fn window() -> Query {
    Query::from("items")
        .order_by("label", OrderDirection::Asc)
        .offset(4)
        .limit(2)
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

/// A released opening is not followed by a second one: whatever the stream
/// publishes next is an incremental delta.
fn assert_no_second_opening(stream: &mut SubscriptionStream) {
    while let Some(event) = stream.try_next_event() {
        if let SubscriptionEvent::Delta { reset: true, .. } = event {
            panic!("a released opening was published again: {event:?}");
        }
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

/// A host that reports an attempt, attaches its transport, and then reports
/// the link live gets the server's rows as the opening, never its unsettled
/// local one.
///
/// ```text
/// alice: hint Attempting ─ subscribe ─ (withheld) ─ connect ─ hint Live
///                                                        │
/// server ─────────────────────────── first view a..j ────┴─► alice: opening a..j
/// ```
#[test]
fn attempting_then_live_opening_waits_for_the_servers_rows() {
    let server = seeded_server();
    let alice = fresh_client(0x61);
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Attempting));
    let mut stream = subscribe(&alice, &items(), gated());
    assert_withheld(&mut stream, &alice, None, 5);

    connect(&alice, &server);
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Live));
    let (reset, mut rows, settled) = opening(first_event(&mut stream, &alice, Some(&server)));
    rows.sort();
    assert!(reset, "the opening is a reset");
    assert!(settled, "the opening carries the settled remote view");
    assert_eq!(rows, all_rows());

    // One-shot: a second fresh client reads the server's rows.
    let bob = fresh_client(0x62);
    jazz::db::block_on(bob.set_remote_link_hint(RemoteLinkHint::Attempting));
    connect(&bob, &server);
    jazz::db::block_on(bob.set_remote_link_hint(RemoteLinkHint::Live));
    let mut rows = one_shot(&bob, Some(&server), &items(), gated(), MAX_TURNS);
    rows.sort();
    assert_eq!(rows, all_rows());
}

/// An attempt that neither succeeds nor fails holds an opening only for
/// `REMOTE_LINK_ATTEMPT_WINDOW` from the attempt's start, however long the
/// read's own server wait. A read that starts after the window has elapsed
/// does not wait at all.
///
/// ```text
/// alice: hint Attempting ─ subscribe (wait 60 s) ─ (withheld) ── 5 s ──► local opening
///        subscribe / one-shot after the window ──────────────────────► local at once
/// ```
#[test]
fn an_attempt_that_outlives_its_window_releases_the_held_opening() {
    let alice = fresh_client(0x63);
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Attempting));
    let mut held = subscribe(&alice, &items(), gated());
    assert_withheld(&mut held, &alice, None, 3);

    std::thread::sleep(REMOTE_LINK_ATTEMPT_WINDOW + Duration::from_millis(100));
    let (reset, rows, settled) = opening(first_event(&mut held, &alice, None));
    assert!(
        reset && rows.is_empty() && !settled,
        "held opening released as the unsettled local result"
    );

    // The attempt is still reported, but its window is spent: no new wait.
    let mut late = subscribe(&alice, &items(), gated());
    let (reset, rows, settled) = opening(first_event(&mut late, &alice, None));
    assert!(reset && rows.is_empty() && !settled);
    assert!(one_shot(&alice, None, &items(), gated(), 3).is_empty());
}

/// Leaving `Live` for a new attempt is a link loss: an opening held on the
/// lost link is released at once and does not start waiting again on the new
/// attempt's window.
///
/// ```text
/// bob: hint Live ─ subscribe (wait 60 s) ─ (withheld) ─ hint Attempting (reconnect) ─► local opening
/// ```
#[test]
fn leaving_a_live_link_for_a_new_attempt_releases_a_held_opening() {
    let bob = fresh_client(0x6a);
    jazz::db::block_on(bob.set_remote_link_hint(RemoteLinkHint::Live));
    let mut stream = subscribe(&bob, &items(), gated());
    assert_withheld(&mut stream, &bob, None, 5);
    jazz::db::block_on(bob.set_remote_link_hint(RemoteLinkHint::Attempting));
    let (reset, rows, settled) = opening(
        stream
            .try_next_event()
            .expect("losing the live link publishes the opening"),
    );
    assert!(reset && rows.is_empty() && !settled);
}

/// Without any host report the core derives reachability from its own
/// upstream: a live link holds the opening, and losing that link releases
/// it. Detaching the own upstream is a loss even while the host
/// still reports the path live.
///
/// ```text
/// alice ══ upstream ══ server (never ticked)
/// alice: subscribe ─ (withheld) ─ detach upstream ─► local opening
/// bob (hint Live): same ─────────────────────────────► local opening
/// ```
#[test]
fn losing_the_own_upstream_releases_a_held_opening() {
    let server = seeded_server();
    let alice = fresh_client(0x67);
    let (client_transport, server_transport) = duplex();
    let upstream = block_on(alice.connect_upstream(client_transport));
    let _subscriber = server
        .accept_subscriber(server_transport, AuthorSubject::SYSTEM)
        .unwrap();
    let mut stream = subscribe(&alice, &items(), gated());
    assert_withheld(&mut stream, &alice, None, 5);

    assert!(alice.detach_connection(&upstream));
    let (reset, rows, settled) = opening(first_event(&mut stream, &alice, None));
    assert!(reset && rows.is_empty() && !settled);

    // A host that still reports the path live cannot keep a held opening
    // waiting on a link the core has lost.
    let bob = fresh_client(0x69);
    let (client_transport, server_transport) = duplex();
    let upstream = block_on(bob.connect_upstream(client_transport));
    let _subscriber = server
        .accept_subscriber(server_transport, AuthorSubject::SYSTEM)
        .unwrap();
    jazz::db::block_on(bob.set_remote_link_hint(RemoteLinkHint::Live));
    let mut stream = subscribe(&bob, &items(), gated());
    assert_withheld(&mut stream, &bob, None, 5);
    assert!(bob.detach_connection(&upstream));
    let (reset, rows, settled) = opening(first_event(&mut stream, &bob, None));
    assert!(reset && rows.is_empty() && !settled);
}

/// An offset window is read as the strict remote view while the server could
/// answer, so a partly synced cache cannot produce a wrong or empty page.
///
/// ```text
/// alice: remote read of window ─► [e, f]    (local cache now holds e, f only)
/// alice: subscribe window (wait 60 s) ─► first delivery [e, f]
/// alice: one-shot window (wait 60 s)  ─► [e, f]
/// ```
#[test]
fn an_offset_window_reads_the_remote_page_after_a_partial_sync() {
    let server = seeded_server();
    let alice = fresh_client(0x68);
    connect(&alice, &server);
    let expected = vec![row(4), row(5)];
    let remote = ReadOpts {
        tier: jazz::db::ReadTier::Remote,
        ..ReadOpts::default()
    };
    let bytes = postcard::to_allocvec(&window()).expect("encode window");
    let expired = || false;
    let remote_read = alice.all_serialized_query(&bytes, remote, None, None, Some(&expired));
    let mut remote_read = pin!(remote_read);
    let mut context = Context::from_waker(Waker::noop());
    let remote_rows = loop {
        if let Poll::Ready(result) = remote_read.as_mut().poll(&mut context) {
            match result.expect("remote window read") {
                SerializedReadResult::Rows(rows) => {
                    break rows.iter().map(|row| row.row_uuid()).collect::<Vec<_>>();
                }
                SerializedReadResult::Relation(_) => panic!("window is a row query"),
            }
        }
        turn(&alice, Some(&server));
    };
    assert_eq!(remote_rows, expected, "the server's window");

    let mut stream = subscribe(&alice, &window(), gated());
    let (reset, rows, settled) = opening(first_event(&mut stream, &alice, Some(&server)));
    assert!(reset && settled);
    assert_eq!(rows, expected, "the first delivery is the server's page");

    assert_eq!(
        one_shot(&alice, Some(&server), &window(), gated(), MAX_TURNS),
        expected
    );
}

/// A window whose remote stops being able to answer before it opens is
/// served by the plain local-first read of the same window, like the one-shot
/// read: a warm cache never shows an empty page because the link is down.
///
/// ```text
/// alice ══ upstream ══ server(a..j): remote read of all items (cache warm)
/// alice: detach, hint Attempting
/// alice: subscribe window (wait 60 s) ─ (withheld) ── 5 s ──► [e, f]
/// alice: subscribe window, then hint Failed ────────────────────► [e, f]
/// alice: one-shot window (wait 60 s) ────────────────────────► [e, f]
/// ```
#[test]
fn an_offset_window_falls_back_to_the_warm_cache_when_the_remote_cannot_answer() {
    let server = seeded_server();
    let alice = fresh_client(0x69);
    let (client_transport, server_transport) = duplex();
    let upstream = block_on(alice.connect_upstream(client_transport));
    let _subscriber = server
        .accept_subscriber(server_transport, AuthorSubject::SYSTEM)
        .unwrap();
    let remote = ReadOpts {
        tier: jazz::db::ReadTier::Remote,
        ..ReadOpts::default()
    };
    let mut warm = subscribe(&alice, &items(), remote);
    let (_, mut rows, settled) = opening(first_event(&mut warm, &alice, Some(&server)));
    rows.sort();
    assert!(settled);
    assert_eq!(rows, all_rows(), "the cache holds every item");
    let expected = vec![row(4), row(5)];

    assert!(alice.detach_connection(&upstream));
    // Delta `added` order is not the window order; compare row sets.
    let page = |event| {
        let (reset, mut rows, _) = opening(event);
        rows.sort();
        (reset, rows)
    };
    let mut plain = subscribe(&alice, &window(), ReadOpts::default());
    let (_, plain_page) = page(first_event(&mut plain, &alice, None));
    assert_eq!(plain_page, expected, "the plain local-first page is cached");

    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Attempting));
    let mut held = subscribe(&alice, &window(), gated());
    assert_withheld(&mut held, &alice, None, 3);
    std::thread::sleep(REMOTE_LINK_ATTEMPT_WINDOW + Duration::from_millis(100));
    let (reset, rows) = page(first_event(&mut held, &alice, None));
    assert!(reset, "the fallback opens with a reset");
    assert_eq!(rows, expected, "the cached page, not an empty one");

    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Attempting));
    let mut released = subscribe(&alice, &window(), gated());
    assert_withheld(&mut released, &alice, None, 3);
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Failed));
    let (reset, rows) = page(first_event(&mut released, &alice, None));
    assert!(reset);
    assert_eq!(rows, expected, "a failed link releases to the cached page");

    assert_eq!(one_shot(&alice, None, &window(), gated(), 10), expected);
    block_on(released.close()).expect("close the fallen-back window");
}

/// A fallen-back window keeps its remote window registered: once the
/// server can answer, the server's page replaces the local one, even though
/// the local-first read of a partly synced cache would never converge on it.
///
/// ```text
/// alice (empty): hint Attempting ─ subscribe window ── 5 s ──► reset []
/// alice ══ connect ══ server(a..j), hint Live ────────────────► [e, f]
/// ```
#[test]
fn a_fallen_back_window_switches_to_the_servers_page_once_it_answers() {
    let server = seeded_server();
    let alice = fresh_client(0x6a);
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Attempting));
    let mut stream = subscribe(&alice, &window(), gated());
    std::thread::sleep(REMOTE_LINK_ATTEMPT_WINDOW + Duration::from_millis(100));
    let (reset, rows, settled) = opening(first_event(&mut stream, &alice, None));
    assert!(reset && rows.is_empty() && !settled, "the empty local page");

    connect(&alice, &server);
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Live));
    // The page as a consumer applying each delta sees it; it may only ever
    // hold the server's page rows.
    let expected = vec![row(4), row(5)];
    let mut page = Vec::new();
    let mut settled = false;
    for _ in 0..MAX_TURNS {
        while let Some(event) = stream.try_next_event() {
            let SubscriptionEvent::Delta {
                reset,
                added,
                removed,
                settled: now_settled,
                ..
            } = event
            else {
                panic!("expected a window delta, got {event:?}");
            };
            if reset {
                page.clear();
            }
            page.retain(|row| !removed.iter().any(|gone| gone.row_uuid == *row));
            page.extend(added.iter().map(|row| row.row_uuid()));
            page.sort();
            page.dedup();
            settled = now_settled;
            assert!(
                page.iter().all(|row| expected.contains(row)),
                "the window never shows a row off the server's page: {page:?}"
            );
        }
        if page == expected && settled {
            break;
        }
        turn(&alice, Some(&server));
    }
    assert!(settled, "the window's page is the settled server view");
    assert_eq!(page, expected, "the server's page replaces the local one");
    block_on(stream.close()).expect("close the window");
}

/// A non-durable foreground (a browser tab or an RN foreground) over a
/// durable storage owner (its worker or relay) that is connected to `server`.
struct Foreground {
    tab: Db,
    worker: Db,
}

fn worker_connected_to(node: u8, server: &Db) -> Db {
    let worker = fresh_client(node);
    connect(&worker, server);
    worker
}

/// The tab is the worker's user, at its own node: a worker serves its own
/// identity's tabs only.
fn foreground_over(node: u8, worker_node: u8, worker: Db) -> Foreground {
    let author = AuthorSubject::for_test_bytes([worker_node; 16]);
    let tab = block_on(Db::open(config(node, author))).expect("open tab");
    jazz::db::block_on(tab.set_non_durable_client());
    let (tab_transport, worker_transport) = duplex();
    let _upstream = block_on(tab.connect_upstream(tab_transport));
    let _foreground = worker.accept_subscriber(worker_transport, author).unwrap();
    Foreground { tab, worker }
}

impl Foreground {
    /// One owner turn of the tab and its worker; the server takes part only
    /// when given.
    fn turn(&self, server: Option<&Db>) {
        block_on(self.tab.tick()).expect("tick tab");
        block_on(self.worker.tick()).expect("tick worker");
        if let Some(server) = server {
            block_on(server.tick()).expect("tick server");
            block_on(self.worker.tick()).expect("tick worker after server");
        }
        block_on(self.tab.tick()).expect("tick tab after worker");
    }

    fn first_event(
        &self,
        stream: &mut SubscriptionStream,
        server: Option<&Db>,
    ) -> SubscriptionEvent {
        for _ in 0..MAX_TURNS {
            if let Some(event) = stream.try_next_event() {
                return event;
            }
            self.turn(server);
        }
        panic!("no foreground subscription event within {MAX_TURNS} owner turns");
    }

    fn one_shot(&self, server: Option<&Db>, query: &Query) -> Vec<RowUuid> {
        let bytes = postcard::to_allocvec(query).expect("encode query");
        let read = self
            .tab
            .all_serialized_query(&bytes, gated(), None, None, None);
        let mut read = pin!(read);
        let mut context = Context::from_waker(Waker::noop());
        for _ in 0..MAX_TURNS {
            if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
                return match result.expect("foreground one-shot read") {
                    SerializedReadResult::Rows(rows) => {
                        rows.iter().map(|row| row.row_uuid()).collect()
                    }
                    SerializedReadResult::Relation(_) => panic!("items is a row query"),
                };
            }
            self.turn(server);
        }
        panic!("foreground one-shot read did not complete within {MAX_TURNS} owner turns");
    }
}

/// A foreground's own stream settles at its storage owner's local answer, so
/// the gate waits for the authority's answer relayed by the owner instead:
/// while the host reports the owner's server link live, a cold owner's empty
/// answer is not published, and the first delivery is the server's rows.
/// Once the gate releases, the stream stays open without a second opening.
///
/// ```text
/// server(a..j) ══ worker(cold) ══ tab (non-durable, hint Live)
/// tab: subscribe ─ worker answers empty (server silent) ─ (withheld)
/// server answers ─► worker ─► tab: opening a..j, no second opening
/// ```
#[test]
fn a_foreground_opening_waits_for_the_servers_rows_through_its_owner() {
    let server = seeded_server();
    let foreground = foreground_over(0x71, 0x70, worker_connected_to(0x70, &server));
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Live));

    let mut stream = subscribe(&foreground.tab, &items(), gated());
    for _ in 0..6 {
        foreground.turn(None);
        assert!(
            stream.try_next_event().is_none(),
            "the owner's empty local answer must not open the stream"
        );
    }
    let (reset, mut rows, settled) = opening(foreground.first_event(&mut stream, Some(&server)));
    rows.sort();
    assert!(reset && settled);
    assert_eq!(rows, all_rows(), "the first delivery is the server's rows");
    foreground.turn(Some(&server));
    assert_no_second_opening(&mut stream);

    // One-shot: a second foreground reads the server's rows through its
    // owner rather than the owner's empty local answer.
    let other = foreground_over(0x72, 0x73, worker_connected_to(0x73, &server));
    jazz::db::block_on(other.tab.set_remote_link_hint(RemoteLinkHint::Live));
    let mut rows = other.one_shot(Some(&server), &items());
    rows.sort();
    assert_eq!(rows, all_rows());
}

/// The authority answering "nothing matches" releases a held foreground
/// opening as an empty result; it does not wait for rows that will not come.
///
/// ```text
/// server(no rows) ══ worker ══ tab (hint Live)
/// tab: subscribe ─ (withheld) ─ server answers ─► tab: empty opening
/// ```
#[test]
fn an_empty_authority_answer_releases_a_foreground_opening() {
    let server = block_on(Db::open_history_complete(config(
        0x52,
        AuthorSubject::SYSTEM,
    )))
    .expect("open empty server");
    let foreground = foreground_over(0x75, 0x74, worker_connected_to(0x74, &server));
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Live));

    let mut stream = subscribe(&foreground.tab, &items(), gated());
    for _ in 0..6 {
        foreground.turn(None);
        assert!(stream.try_next_event().is_none());
    }
    let (reset, rows, _) = opening(foreground.first_event(&mut stream, Some(&server)));
    assert!(reset && rows.is_empty());
    foreground.turn(Some(&server));
    assert_no_second_opening(&mut stream);
}

/// When the owner's server link has failed and the host reports that, a
/// foreground opens with the owner's local answer at once.
///
/// ```text
/// server(a..j)    worker(cold, link failed) ══ tab (hint Failed)
/// tab: subscribe ─► the owner's (empty) local opening
/// ```
#[test]
fn a_foreground_whose_owner_link_failed_opens_at_once() {
    let foreground = foreground_over(0x77, 0x76, fresh_client(0x76));
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Failed));

    let mut stream = subscribe(&foreground.tab, &items(), gated());
    let (reset, rows, _) = opening(foreground.first_event(&mut stream, None));
    assert!(reset && rows.is_empty());
    assert!(foreground.one_shot(None, &items()).is_empty());
}

/// A storage owner connected to `server` whose cache holds `a..j`.
fn warm_worker(node: u8, server: &Db) -> Db {
    let worker = worker_connected_to(node, server);
    let remote = ReadOpts {
        tier: jazz::db::ReadTier::Remote,
        ..ReadOpts::default()
    };
    let mut cache = subscribe(&worker, &items(), remote);
    let (_, mut cached, settled) = opening(first_event(&mut cache, &worker, Some(server)));
    cached.sort();
    assert!(settled);
    assert_eq!(cached, all_rows(), "the worker cached a..j");
    block_on(cache.close()).expect("close the warming read");
    worker
}

/// A warm owner cache does not open a foreground early: unlike the removed
/// unless-empty gate, a non-empty owner answer is withheld too, and the first
/// delivery is the authority's answer relayed by the owner, including a row
/// the owner has not cached. The wait stays bounded by the read's timeout:
/// with the server silent, the owner's cached rows open the stream once it
/// elapses.
///
/// ```text
/// server(a..j, k) ══ worker(cache a..j) ══ tab (hint Live)
/// tab: subscribe (wait 60 s) ─ (withheld, server silent) ─ server answers ─► opening a..k
///
/// quiet(a..j, silent from here) ══ worker(cache a..j) ══ tab (hint Live)
/// tab: subscribe (wait 200 ms) ─ (withheld) ── 200 ms ──► opening a..j from the owner
/// ```
#[test]
fn a_warm_owner_cache_waits_for_the_authority_answer() {
    let server = seeded_server();
    let answered = foreground_over(0x79, 0x78, warm_worker(0x78, &server));
    seed(&server, 10, "k");
    jazz::db::block_on(answered.tab.set_remote_link_hint(RemoteLinkHint::Live));
    let mut stream = subscribe(&answered.tab, &items(), gated());
    for _ in 0..6 {
        answered.turn(None);
        assert!(
            stream.try_next_event().is_none(),
            "the owner's cached answer must not open the stream"
        );
    }
    let (reset, mut rows, _) = opening(answered.first_event(&mut stream, Some(&server)));
    rows.sort();
    assert!(reset);
    assert_eq!(
        rows,
        (0..11).map(row).collect::<Vec<_>>(),
        "the first delivery is the authority's answer"
    );
    answered.turn(Some(&server));
    assert_no_second_opening(&mut stream);

    // A second server stays silent once it has warmed its owner: the
    // foreground's timeout releases the owner's cached rows.
    let quiet_server = seeded_server();
    let silent = foreground_over(0x7e, 0x7d, warm_worker(0x7d, &quiet_server));
    jazz::db::block_on(silent.tab.set_remote_link_hint(RemoteLinkHint::Live));
    let mut stream = subscribe(&silent.tab, &items(), wait_for_remote(SHORT));
    for _ in 0..3 {
        silent.turn(None);
        assert!(stream.try_next_event().is_none());
    }
    std::thread::sleep(SHORT + Duration::from_millis(50));
    let (reset, mut rows, _) = opening(silent.first_event(&mut stream, None));
    rows.sort();
    assert!(reset);
    assert_eq!(rows, all_rows(), "the owner's cached rows");
    silent.turn(None);
    silent.turn(None);
    assert_no_second_opening(&mut stream);
}

/// A held foreground opening is released when the owner's server link
/// fails (the owner and its host both see it): the owner serves its cached
/// rows at once, and the opening is not repeated.
///
/// ```text
/// server(a..j, silent) ══ worker(cache a..j) ══ tab (hint Live)
/// tab: subscribe ─ (withheld) ─ link Failed ─► opening a..j from the owner
/// ```
#[test]
fn a_held_foreground_opening_is_released_when_its_owner_link_fails() {
    let server = seeded_server();
    let foreground = foreground_over(0x7b, 0x7a, warm_worker(0x7a, &server));
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Live));
    let mut stream = subscribe(&foreground.tab, &items(), gated());
    for _ in 0..6 {
        foreground.turn(None);
        assert!(stream.try_next_event().is_none());
    }

    jazz::db::block_on(
        foreground
            .worker
            .set_remote_link_hint(RemoteLinkHint::Failed),
    );
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Failed));
    let (reset, mut rows, _) = opening(foreground.first_event(&mut stream, None));
    rows.sort();
    assert!(reset);
    assert_eq!(
        rows,
        all_rows(),
        "the owner's cached rows, not the tab's empty store"
    );
    foreground.turn(None);
    foreground.turn(None);
    assert_no_second_opening(&mut stream);
}

/// Tick `db` once `deadline` has passed.
fn tick_after(db: &Db, deadline: Instant) {
    std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
    block_on(db.tick()).expect("tick past the deadline");
}

/// Alice's two held subscriptions each time out at their own deadline while
/// Bob stays silent: servicing the earlier deadline releases only the read it
/// belongs to, and the later one still releases when its own time comes.
///
/// ```text
/// alice ══ bob (never ticked)
/// subscribe short (200 ms), long (600 ms) ─ (both withheld)
/// tick after 200 ms ─► short opens, long withheld
/// tick after 600 ms ─► long opens
/// ```
#[test]
fn first_load_deadlines_release_each_held_read_at_its_own_time() {
    let bob = seeded_server();
    let alice = fresh_client(0x81);
    connect(&alice, &bob);
    let started = Instant::now();
    let long_wait = Duration::from_millis(600);
    let mut short = subscribe(&alice, &items(), wait_for_remote(SHORT));
    let mut long = subscribe(&alice, &items(), wait_for_remote(long_wait));
    assert_withheld(&mut short, &alice, None, 3);
    assert!(long.try_next_event().is_none());

    tick_after(&alice, started + SHORT + Duration::from_millis(50));
    let (reset, rows, _) = opening(
        short
            .try_next_event()
            .expect("the short read releases at its deadline"),
    );
    assert!(reset && rows.is_empty());
    // On a machine slow enough to pass the long deadline already, the long
    // read may be released by now too; otherwise it is still held.
    if started.elapsed() < long_wait {
        assert!(
            long.try_next_event().is_none(),
            "the long read is held until its own deadline"
        );
    }

    tick_after(&alice, started + long_wait + Duration::from_millis(50));
    let (reset, rows, _) = opening(
        long.try_next_event()
            .expect("the long read releases at its deadline"),
    );
    assert!(reset && rows.is_empty());
}

/// Alice's long first-load wait releases when her connection attempt
/// expires, even after an unrelated read's earlier deadline was serviced
/// first.
///
/// ```text
/// hint Attempting ─ subscribe held (60 s), early (200 ms)
/// tick after 200 ms ─► early opens, held withheld
/// tick after the attempt window ─► held opens with the local result
/// ```
#[test]
fn first_load_attempt_expiry_releases_after_an_earlier_deadline() {
    let alice = fresh_client(0x82);
    let started = Instant::now();
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Attempting));
    let mut held = subscribe(&alice, &items(), gated());
    let mut early = subscribe(&alice, &items(), wait_for_remote(SHORT));
    assert_withheld(&mut held, &alice, None, 3);

    tick_after(&alice, started + SHORT + Duration::from_millis(50));
    let (reset, rows, _) = opening(
        early
            .try_next_event()
            .expect("the early read releases at its deadline"),
    );
    assert!(reset && rows.is_empty());
    assert!(
        held.try_next_event().is_none(),
        "the attempt window has not expired yet"
    );

    tick_after(
        &alice,
        started + REMOTE_LINK_ATTEMPT_WINDOW + Duration::from_millis(100),
    );
    let (reset, rows, _) = opening(
        held.try_next_event()
            .expect("attempt expiry must release the local opening"),
    );
    assert!(reset && rows.is_empty());
}

/// The link reports a browser host sends over a client's life, ending in
/// shutdown, with an answered gated subscription, a held gated window, an
/// armed attempt window and a one-shot racing the remote. Every held read
/// is released, and closing the Db and then ticking it (as a host timer
/// firing late would) and reporting the link again are harmless.
///
/// ```text
/// hint Attempting ─ connect ─ hint Live ─ items opens a..j (answered)
///   window subscribed (held) ─ one-shot window (racing the remote)
/// shutdown: hint Attempting ─► window opens (link lost), one-shot falls back
///           to the local window [e, f] of the synced cache
///           hint Failed ─ detach ─ close ─ timer tick ─ hint Failed
/// ```
#[test]
fn a_host_shutdown_link_sequence_releases_held_reads_and_closes_cleanly() {
    let server = seeded_server();
    let alice = fresh_client(0x7c);
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Attempting));
    let (client_transport, server_transport) = duplex();
    let upstream = block_on(alice.connect_upstream(client_transport));
    let _subscriber = server
        .accept_subscriber(server_transport, AuthorSubject::SYSTEM)
        .unwrap();
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Live));

    let mut answered = subscribe(&alice, &items(), gated());
    let (_, mut rows, _) = opening(first_event(&mut answered, &alice, Some(&server)));
    rows.sort();
    assert_eq!(rows, all_rows());

    // The server stays silent from here on: both window reads are held.
    let mut held = subscribe(&alice, &window(), gated());
    let bytes = postcard::to_allocvec(&window()).expect("encode window");
    let one_shot = alice.all_serialized_query(&bytes, gated(), None, None, None);
    let mut one_shot = pin!(one_shot);
    let mut context = Context::from_waker(Waker::noop());
    assert!(one_shot.as_mut().poll(&mut context).is_pending());
    assert_withheld(&mut held, &alice, None, 3);
    assert!(one_shot.as_mut().poll(&mut context).is_pending());

    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Attempting));
    let (reset, _, settled) = opening(
        held.try_next_event()
            .expect("losing the live link releases the held window"),
    );
    assert!(reset && !settled);
    let Poll::Ready(result) = one_shot.as_mut().poll(&mut context) else {
        panic!("the one-shot falls back once the live link is lost");
    };
    let rows = match result.expect("fallback read") {
        SerializedReadResult::Rows(rows) => rows,
        SerializedReadResult::Relation(_) => panic!("window is a row query"),
    };
    assert_eq!(
        rows.iter().map(|row| row.row_uuid()).collect::<Vec<_>>(),
        vec![row(4), row(5)],
        "the local-first window over the synced cache"
    );

    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Failed));
    block_on(alice.tick()).expect("tick after the link failed");
    assert!(alice.detach_connection(&upstream));
    block_on(alice.tick()).expect("tick after detaching");
    block_on(alice.close()).expect("close");
    // A host timer fires after close, and the host reports the link once
    // more while shutting down: neither may disturb the closed Db.
    let _ = block_on(alice.tick());
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Failed));
    let _ = block_on(alice.tick());
    drop(held);
    drop(answered);
    let _ = block_on(alice.tick());
}

/// Alice's local-first subscription, opened with Bob's answer, keeps her
/// pending writes visible, while her Remote subscription to the same query
/// waits for Bob's confirmation.
///
/// ```text
/// bob ── settled rows ──► alice: local-first + Remote openings
/// alice ── pending insert ──► local-first delta
/// bob is not ticked: Remote has no confirmation and publishes nothing
/// ```
#[test]
fn remote_answer_coverage_preserves_local_first_pending_writes() {
    let bob = seeded_server();
    let alice = fresh_client(0x7e);
    connect(&alice, &bob);
    let mut local_first = subscribe(&alice, &items(), gated());
    let mut remote = subscribe(
        &alice,
        &items(),
        ReadOpts::for_read_tier(jazz::db::ReadTier::Remote),
    );
    let mut opened = opening(first_event(&mut local_first, &alice, Some(&bob))).1;
    opened.sort();
    assert_eq!(opened, all_rows());
    let mut opened = opening(first_event(&mut remote, &alice, Some(&bob))).1;
    opened.sort();
    assert_eq!(opened, all_rows());
    block_on(alice.insert(
        "items",
        BTreeMap::from([("label".to_owned(), Value::String("pending".to_owned()))]),
        jazz::db::InsertOptions {
            row_id: Some(row(20)),
            ..Default::default()
        },
    ))
    .expect("Alice's pending insert");
    let (reset, added, _) = opening(first_event(&mut local_first, &alice, None));
    assert!(!reset);
    assert_eq!(added, vec![row(20)]);
    assert_withheld(&mut remote, &alice, None, 8);
    block_on(local_first.close()).expect("close local-first read");
    block_on(remote.close()).expect("close remote read");
}

/// A foreground over a storage owner that has no server (a browser app
/// without `serverUrl`): its own write opens its subscription, and a
/// second foreground over the same owner sees it too.
#[test]
fn a_foreground_over_an_owner_without_a_server_reads_the_owners_store() {
    // A binding's store is a replica from the start, server or not.
    let worker = fresh_client(0x80);
    jazz::db::block_on(worker.become_replica()).unwrap();
    let foreground = foreground_over(0x81, 0x80, worker);
    block_on(foreground.tab.insert(
        "items",
        BTreeMap::from([("label".to_owned(), Value::String("local".to_owned()))]),
        jazz::db::InsertOptions {
            row_id: Some(row(30)),
            ..Default::default()
        },
    ))
    .expect("insert through the foreground");
    let mut stream = subscribe(&foreground.tab, &items(), ReadOpts::default());
    let (_, rows, _) = opening(foreground.first_event(&mut stream, None));
    assert_eq!(rows, vec![row(30)]);

    let owner = AuthorSubject::for_test_bytes([0x80; 16]);
    let other = block_on(Db::open(config(0x82, owner))).expect("open second tab");
    jazz::db::block_on(other.set_non_durable_client());
    let (tab_transport, worker_transport) = duplex();
    let _upstream = block_on(other.connect_upstream(tab_transport));
    let _foreground = foreground
        .worker
        .accept_subscriber(worker_transport, owner)
        .unwrap();
    let mut stream = subscribe(&other, &items(), ReadOpts::default());
    let rows = (0..MAX_TURNS)
        .find_map(|_| {
            let event = stream.try_next_event();
            if event.is_none() {
                block_on(other.tick()).expect("tick second tab");
                foreground.turn(None);
                block_on(other.tick()).expect("tick second tab after worker");
            }
            event
        })
        .map(|event| opening(event).1)
        .expect("the second tab's opening");
    assert_eq!(rows, vec![row(30)], "the second tab reads the owner's rows");
}

/// A foreground's one-shot read with a first-load wait, through a worker
/// whose live server does not answer: the worker serves its store once the
/// wait runs out, and the read completes with the rows held locally.
///
/// ```text
/// server (silent) ══ worker ══ tab (hint Live)
/// tab: all(wait 200ms) ─ worker relays ─ (no answer) ─ 200ms ─► worker's rows
/// ```
#[test]
fn a_foreground_one_shot_falls_back_to_its_owner_when_a_live_server_is_silent() {
    let server = seeded_server();
    let foreground = foreground_over(0x75, 0x74, worker_connected_to(0x74, &server));
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Live));
    jazz::db::block_on(foreground.worker.set_remote_link_hint(RemoteLinkHint::Live));

    // An open subscription to the same query, released by its own wait.
    let mut stream = subscribe(&foreground.tab, &items(), wait_for_remote(SHORT));
    let opened = Instant::now();
    while stream.try_next_event().is_none() {
        assert!(
            opened.elapsed() < Duration::from_secs(5),
            "the opening is released"
        );
        std::thread::sleep(Duration::from_millis(10));
        foreground.turn(None);
    }

    let bytes = postcard::to_allocvec(&items()).expect("encode query");
    let started = Instant::now();
    let read =
        foreground
            .tab
            .all_serialized_query(&bytes, wait_for_remote(SHORT), None, None, None);
    let mut read = pin!(read);
    let mut context = Context::from_waker(Waker::noop());
    let rows = loop {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            break match result.expect("foreground one-shot read") {
                SerializedReadResult::Rows(rows) => rows.len(),
                SerializedReadResult::Relation(_) => panic!("items is a row query"),
            };
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the read must not outlive its first-load wait"
        );
        std::thread::sleep(Duration::from_millis(10));
        foreground.turn(None);
    };
    assert!(started.elapsed() >= SHORT);
    assert_eq!(rows, 0, "the cold worker holds none of the server's rows");
}

/// A foreground read with no first-load wait (`FirstLoad::Deliver`, which a
/// client sends for `firstLoadRemoteWaitMs: 0`) opens with its owner's store
/// at once, whatever the owner's own server link is doing. A zero wait is
/// `Deliver` (see `FirstLoad`): it must not be held for the server's answer,
/// which a link that neither connects nor fails never gives. Measured on an
/// RN app: with the relay's connection hanging, such a read never answered.
///
/// ```text
/// server(a..j, silent) ══ worker(cache a..j, hint Attempting | Live) ══ tab (hint Live)
/// tab: subscribe (no wait) ─► opening a..j from the owner's store, no server turn
/// ```
fn assert_no_wait_read_opens_from_the_owner(node: u8, owner_hint: RemoteLinkHint) {
    let server = seeded_server();
    let foreground = foreground_over(node, node + 1, warm_worker(node + 1, &server));
    jazz::db::block_on(foreground.worker.set_remote_link_hint(owner_hint));
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Live));
    let deliver = || ReadOpts::for_read_tier(jazz::db::ReadTier::LocalFirst);

    let mut stream = subscribe(&foreground.tab, &items(), deliver());
    let (reset, mut rows, _) = opening(foreground.first_event(&mut stream, None));
    rows.sort();
    assert!(reset, "the first delivery opens the stream");
    assert_eq!(
        rows,
        all_rows(),
        "a no-wait read opens with the owner's cached rows, without the server"
    );

    let bytes = postcard::to_allocvec(&items()).expect("encode query");
    let read = foreground
        .tab
        .all_serialized_query(&bytes, deliver(), None, None, None);
    let mut read = pin!(read);
    let mut context = Context::from_waker(Waker::noop());
    let mut rows = 'read: {
        for _ in 0..MAX_TURNS {
            if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
                break 'read match result.expect("foreground one-shot read") {
                    SerializedReadResult::Rows(rows) => {
                        rows.iter().map(|row| row.row_uuid()).collect::<Vec<_>>()
                    }
                    SerializedReadResult::Relation(_) => panic!("items is a row query"),
                };
            }
            foreground.turn(None);
        }
        panic!("a no-wait one-shot read did not answer within {MAX_TURNS} owner turns");
    };
    rows.sort();
    assert_eq!(
        rows,
        all_rows(),
        "a no-wait one-shot read answers from the owner"
    );
}

#[test]
fn a_no_wait_foreground_read_opens_while_the_owner_link_attempts() {
    assert_no_wait_read_opens_from_the_owner(0x81, RemoteLinkHint::Attempting);
}

#[test]
fn a_no_wait_foreground_read_opens_while_the_owner_link_is_live() {
    assert_no_wait_read_opens_from_the_owner(0x83, RemoteLinkHint::Live);
}

/// A zero first-load wait is no wait (`FirstLoad` docs): a Rust caller's
/// `WaitForRemote { timeout_ms: 0 }` opens from the owner's store at once,
/// as `Deliver` does, while the owner's link is live and the server silent.
#[test]
fn a_zero_first_load_wait_opens_from_the_owner_like_no_wait() {
    let server = seeded_server();
    let foreground = foreground_over(0xc5, 0xc6, warm_worker(0xc6, &server));
    jazz::db::block_on(foreground.worker.set_remote_link_hint(RemoteLinkHint::Live));
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Live));
    let mut stream = subscribe(&foreground.tab, &items(), wait_for_remote(Duration::ZERO));
    let (reset, mut rows, _) = opening(foreground.first_event(&mut stream, None));
    rows.sort();
    assert!(reset, "the first delivery opens the stream");
    assert_eq!(
        rows,
        all_rows(),
        "a zero wait opens with the owner's cached rows"
    );
}

/// Apply what a stream publishes to the rows it lists, asserting no event
/// after the opening is a second one.
fn follow(stream: &mut SubscriptionStream, rows: &mut BTreeSet<RowUuid>) {
    while let Some(event) = stream.try_next_event() {
        match event {
            SubscriptionEvent::Delta { reset: true, .. } => {
                panic!("a no-wait opening was published again: {event:?}")
            }
            SubscriptionEvent::Delta { added, removed, .. } => {
                rows.extend(added.iter().map(|row| row.row_uuid()));
                for gone in removed {
                    rows.remove(&gone.row_uuid);
                }
            }
            other => panic!("expected a delta, got {other:?}"),
        }
    }
}

/// A no-wait opening served from the owner's store is followed by the
/// server's later rows as deltas, never a second opening: the owner keeps
/// its upstream subscription, which fills its store, and the opened member
/// re-settles on it. A window follows the server's rows the same way.
///
/// ```text
/// server(a..j) ══ worker(cache a..j, hint Live) ══ tab (hint Live)
/// tab: subscribe (no wait) ─► opening from the owner
/// server: + row k ("k", and "aa" for the window) ─► worker ─► tab: a delta
/// ```
fn assert_no_wait_opening_follows(
    node: u8,
    query: Query,
    label: &str,
    opened: &[usize],
    then: &[usize],
) {
    let server = seeded_server();
    let foreground = foreground_over(node, node + 1, warm_worker(node + 1, &server));
    jazz::db::block_on(foreground.worker.set_remote_link_hint(RemoteLinkHint::Live));
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Live));
    let deliver = ReadOpts::for_read_tier(jazz::db::ReadTier::LocalFirst);
    let mut stream = subscribe(&foreground.tab, &query, deliver);
    let (reset, first, _) = opening(foreground.first_event(&mut stream, None));
    assert!(reset, "the first delivery opens the stream");
    let mut rows: BTreeSet<RowUuid> = first.into_iter().collect();
    let rows_of = |indices: &[usize]| {
        indices
            .iter()
            .map(|&index| row(index))
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(rows, rows_of(opened), "the opening is the owner's store");

    seed(&server, LABELS.len(), label);
    for _ in 0..MAX_TURNS {
        foreground.turn(Some(&server));
        follow(&mut stream, &mut rows);
        if rows == rows_of(then) {
            // Nothing that lands after it reopens the stream either.
            for _ in 0..5 {
                foreground.turn(Some(&server));
                follow(&mut stream, &mut rows);
            }
            assert_eq!(rows, rows_of(then), "the stream stays on the server's rows");
            return;
        }
    }
    panic!("the stream did not follow the server's rows: {rows:?}");
}

#[test]
fn a_no_wait_opening_follows_the_servers_later_rows_as_deltas() {
    let every: Vec<usize> = (0..LABELS.len()).collect();
    let with_k: Vec<usize> = (0..=LABELS.len()).collect();
    assert_no_wait_opening_follows(0x85, items(), "k", &every, &with_k);
}

#[test]
fn a_no_wait_window_follows_the_servers_later_rows_as_deltas() {
    // `aa` sorts second, so the window `offset 4 limit 2` moves from e, f to d, e.
    assert_no_wait_opening_follows(0x87, window(), "aa", &[4, 5], &[3, 4]);
}

/// The no-wait release is a LocalFirst one: a Remote read without a wait
/// still waits for the authority's answer while the owner's link is live and
/// the server silent, and opens with it once the server answers.
#[test]
fn a_remote_foreground_read_still_waits_for_the_server_through_a_live_owner() {
    let server = seeded_server();
    let foreground = foreground_over(0x89, 0x8a, warm_worker(0x8a, &server));
    // Written after the owner cached a..j: only the authority's answer has k.
    seed(&server, LABELS.len(), "k");
    jazz::db::block_on(foreground.worker.set_remote_link_hint(RemoteLinkHint::Live));
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Live));
    let remote = ReadOpts::for_read_tier(jazz::db::ReadTier::Remote);
    let mut stream = subscribe(&foreground.tab, &items(), remote);
    for _ in 0..6 {
        foreground.turn(None);
        assert!(
            stream.try_next_event().is_none(),
            "a Remote read must not open from the owner's store"
        );
    }
    let (reset, mut rows, _) = opening(foreground.first_event(&mut stream, Some(&server)));
    rows.sort();
    assert!(reset);
    assert_eq!(
        rows,
        (0..=LABELS.len()).map(row).collect::<Vec<_>>(),
        "the first delivery is the authority's answer"
    );
}

/// Differential: no-wait subscriptions opened at random moments over a warm
/// owner whose link hint changes at random, while the server inserts and
/// relabels and deletes rows and answers only on some turns. Model: the
/// server's rows. Each stream must open within a few owner turns WITHOUT a
/// server turn (whatever the owner's hint), open exactly once, never list a
/// row the server never had (a window: never more than its two), and end and
/// stay on the server's rows (a window: the model's labels, offset 4
/// limit 2) once the link is live and the server answers.
#[test]
fn no_wait_subscriptions_follow_the_server_through_random_link_changes() {
    type Stream = (SubscriptionStream, BTreeSet<RowUuid>, bool);
    const OPEN_WITHIN: usize = 10;
    let hints = [
        RemoteLinkHint::Live,
        RemoteLinkHint::Attempting,
        RemoteLinkHint::Failed,
    ];
    // Openings by the owner's hint at the time, and window openings: the
    // defect lives under Live and Attempting.
    let mut opened_under = [0usize; 3];
    let mut windows_opened = 0usize;
    for seed_value in 1..=12u64 {
        let mut state = seed_value.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let node = 0x90 + 2 * seed_value as u8;
        let server = seeded_server();
        let foreground = foreground_over(node, node + 1, warm_worker(node + 1, &server));
        jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Live));
        let mut model: BTreeMap<usize, String> = LABELS
            .iter()
            .enumerate()
            .map(|(index, label)| (index, (*label).to_owned()))
            .collect();
        let window_of = |model: &BTreeMap<usize, String>| -> BTreeSet<RowUuid> {
            let mut by_label: Vec<(&String, usize)> =
                model.iter().map(|(index, label)| (label, *index)).collect();
            by_label.sort();
            by_label
                .iter()
                .skip(4)
                .take(2)
                .map(|(_, index)| row(*index))
                .collect()
        };
        let all_of = |model: &BTreeMap<usize, String>| -> BTreeSet<RowUuid> {
            model.keys().map(|&index| row(index)).collect()
        };
        let mut streams: Vec<Stream> = Vec::new();
        // Every row the server ever had: a stream may lag a delete, never
        // invent a row.
        let mut ever: BTreeSet<RowUuid> = all_of(&model);
        let mut next_index = LABELS.len();
        let mut hint_index = 0usize;
        jazz::db::block_on(foreground.worker.set_remote_link_hint(hints[hint_index]));
        for step in 0..60 {
            match next(5) {
                0 => {
                    hint_index = next(3) as usize;
                    jazz::db::block_on(foreground.worker.set_remote_link_hint(hints[hint_index]));
                }
                1 => {
                    let index = next_index;
                    next_index += 1;
                    let label = format!("{}{step}", (b'a' + next(10) as u8) as char);
                    seed(&server, index, &label);
                    ever.insert(row(index));
                    model.insert(index, label);
                }
                4 => {
                    // A relabel moves a row through the window and out of
                    // it; a delete takes it away.
                    let keys: Vec<usize> = model.keys().copied().collect();
                    let index = keys[next(keys.len() as u64) as usize];
                    if next(3) == 0 && model.len() > 6 {
                        block_on(server.delete("items", row(index), Default::default()))
                            .expect("delete server row");
                        model.remove(&index);
                    } else {
                        let label = format!("{}{step}", (b'a' + next(10) as u8) as char);
                        block_on(server.update(
                            "items",
                            row(index),
                            BTreeMap::from([("label".to_owned(), Value::String(label.clone()))]),
                            Default::default(),
                        ))
                        .expect("relabel server row");
                        model.insert(index, label);
                    }
                }
                2 if streams.len() < 4 => {
                    let windowed = next(2) == 0;
                    let query = if windowed { window() } else { items() };
                    let deliver = ReadOpts::for_read_tier(jazz::db::ReadTier::LocalFirst);
                    let mut stream = subscribe(&foreground.tab, &query, deliver);
                    let opened = (0..OPEN_WITHIN).find_map(|_| {
                        foreground.turn(None);
                        stream.try_next_event()
                    });
                    let Some(event) = opened else {
                        panic!(
                            "seed {seed_value} step {step}: a no-wait read did not open \
                             within {OPEN_WITHIN} owner turns without the server"
                        );
                    };
                    let (reset, rows, _) = opening(event);
                    assert!(
                        reset,
                        "seed {seed_value} step {step}: the first delivery opens"
                    );
                    opened_under[hint_index] += 1;
                    windows_opened += usize::from(windowed);
                    streams.push((stream, rows.into_iter().collect(), windowed));
                }
                _ => {
                    let server_turn = next(2) == 0;
                    foreground.turn(server_turn.then_some(&server));
                }
            }
            for (stream, rows, windowed) in &mut streams {
                follow(stream, rows);
                assert!(
                    rows.is_subset(&ever),
                    "seed {seed_value} step {step}: a stream lists a row the server never had"
                );
                assert!(
                    !*windowed || rows.len() <= 2,
                    "seed {seed_value} step {step}: a window lists {} rows",
                    rows.len()
                );
            }
        }
        assert!(
            !streams.is_empty(),
            "seed {seed_value}: no subscription was opened"
        );
        jazz::db::block_on(foreground.worker.set_remote_link_hint(RemoteLinkHint::Live));
        let on_model = |streams: &mut Vec<Stream>| {
            foreground.turn(Some(&server));
            streams.iter_mut().all(|(stream, rows, windowed)| {
                follow(stream, rows);
                *rows
                    == if *windowed {
                        window_of(&model)
                    } else {
                        all_of(&model)
                    }
            })
        };
        let converged = (0..MAX_TURNS).any(|_| on_model(&mut streams));
        assert!(
            converged,
            "seed {seed_value}: the streams did not end on the server's rows"
        );
        // Nothing that lands after it moves them off again.
        for _ in 0..5 {
            assert!(
                on_model(&mut streams),
                "seed {seed_value}: a stream left the server's rows after converging"
            );
        }
    }
    assert!(
        opened_under[0] > 0 && opened_under[1] > 0 && windows_opened > 0,
        "the run must open reads under Live and Attempting, and windows: \
         {opened_under:?} by hint, {windows_opened} windows"
    );
    eprintln!(
        "no-wait openings by hint (Live, Attempting, Failed): {opened_under:?}, windows: {windows_opened}"
    );
}

/// Follow a stream until the server's turns settle it at the global tier,
/// asserting it never reopens.
fn assert_settles_globally(foreground: &Foreground, server: &Db, stream: &mut SubscriptionStream) {
    for _ in 0..MAX_TURNS {
        foreground.turn(Some(server));
        while let Some(event) = stream.try_next_event() {
            match event {
                SubscriptionEvent::Delta { reset: true, .. } => {
                    panic!("a store-served opening was published again: {event:?}")
                }
                SubscriptionEvent::Delta {
                    settled: true,
                    tier: DurabilityTier::Global,
                    ..
                } => return,
                SubscriptionEvent::Delta { .. } => {}
                other => panic!("expected a delta, got {other:?}"),
            }
        }
    }
    panic!("the stream never learned the server settled its result");
}

/// A read its owner served from its store (a no-wait read, or one whose
/// first-load wait ran out) opens settled at the owner's tier, Local, and
/// is told once the server's answer settles it globally: the owner forwards
/// its upstream read's global settle, not the tier it opened at.
///
/// ```text
/// server(a..j, silent) ══ worker(cache a..j, hint Live) ══ tab (hint Live)
/// tab: subscribe (no wait | wait 200 ms, run out) ─► opening a..j, Local
/// server answers ─► worker ─► tab: settled, Global (no second opening)
/// ```
fn assert_store_served_read_settles_globally(node: u8, opts: ReadOpts, wait: Option<Duration>) {
    let server = seeded_server();
    let foreground = foreground_over(node, node + 1, warm_worker(node + 1, &server));
    jazz::db::block_on(foreground.worker.set_remote_link_hint(RemoteLinkHint::Live));
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Live));
    let mut stream = subscribe(&foreground.tab, &items(), opts);
    if let Some(wait) = wait {
        foreground.turn(None);
        std::thread::sleep(wait + Duration::from_millis(50));
    }
    let event = foreground.first_event(&mut stream, None);
    let SubscriptionEvent::Delta {
        reset: true,
        settled: true,
        tier,
        ..
    } = event
    else {
        panic!("expected a settled opening, got {event:?}");
    };
    assert_eq!(
        tier,
        DurabilityTier::Local,
        "the owner's store settles the opening locally"
    );
    assert_settles_globally(&foreground, &server, &mut stream);
}

#[test]
fn a_no_wait_store_served_read_learns_the_servers_global_settle() {
    assert_store_served_read_settles_globally(
        0xc1,
        ReadOpts::for_read_tier(jazz::db::ReadTier::LocalFirst),
        None,
    );
}

#[test]
fn a_timed_out_store_served_read_learns_the_servers_global_settle() {
    assert_store_served_read_settles_globally(0xc3, wait_for_remote(SHORT), Some(SHORT));
}

/// Alice's cold foreground reads Bob's durable worker while its server is
/// offline, inside the SAME mergeable handle and without a warming read.
/// Its own staging remains visible; a later server change does not turn the
/// mergeable commit into a serializable read-set conflict.
///
/// server(a..j) -> Bob(worker cache, offline upstream) -> Alice(cold tab)
/// Alice: begin mergeable -> stage own -> LocalFirst -> server changes -> commit
#[test]
fn cold_mergeable_localfirst_uses_the_offline_workers_store_without_upgrade() {
    for serialized in [false, true] {
        let server = seeded_server();
        let worker = warm_worker(0x82, &server);
        jazz::db::block_on(worker.set_remote_link_hint(RemoteLinkHint::Failed));
        let foreground = foreground_over(0x83, 0x82, worker);
        jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Failed));
        for _ in 0..3 {
            foreground.turn(None);
        }
        let id = jazz::tools::OpenTransactionId::new();
        block_on(foreground.tab.begin_mergeable(id)).unwrap();
        let own = block_on(foreground.tab.tx_ref(id).insert(
            "items",
            BTreeMap::from([("label".into(), Value::String("own-before".into()))]),
            Default::default(),
        ))
        .unwrap()
        .row_uuid();
        let query = items();
        let prepared = foreground.tab.prepare_query(&query).unwrap();
        let bytes = postcard::to_allocvec(&query).unwrap();
        let read = async {
            if serialized {
                let result = foreground
                    .tab
                    .all_serialized_query(
                        &bytes,
                        ReadOpts::for_read_tier(jazz::db::ReadTier::LocalFirst),
                        Some(id),
                        None,
                        None,
                    )
                    .await
                    .unwrap();
                let SerializedReadResult::Rows(rows) = result else {
                    panic!("row query")
                };
                rows
            } else {
                foreground
                    .tab
                    .tx_ref(id)
                    .all_prepared_at(&prepared, false, None, jazz::db::ReadTier::LocalFirst)
                    .await
                    .unwrap()
            }
        };
        let rows = drive_cold_mergeable(&foreground, None, read);
        let ids: Vec<_> = rows.iter().map(|r| r.row_uuid()).collect();
        assert_eq!(
            ids.len(),
            LABELS.len() + 1,
            "bound read must hydrate the worker's local rows"
        );
        assert!(ids.contains(&own));
        assert!(all_rows().iter().all(|id| ids.contains(id)));
        block_on(server.update(
            "items",
            row(0),
            BTreeMap::from([(
                "label".into(),
                Value::String("server-changed-after-read".into()),
            )]),
            Default::default(),
        ))
        .unwrap();
        let receipt = block_on(foreground.tab.commit_mergeable_handle(id)).unwrap();
        jazz::db::block_on(foreground.worker.set_remote_link_hint(RemoteLinkHint::Live));
        jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Live));
        drive_cold_mergeable(
            &foreground,
            Some(&server),
            foreground
                .tab
                .wait_for_transaction(receipt.0, jazz::tx::DurabilityTier::Global),
        )
        .unwrap();
    }
}

fn drive_cold_mergeable<T>(
    foreground: &Foreground,
    server: Option<&Db>,
    future: impl Future<Output = T>,
) -> T {
    let mut future = pin!(future);
    for _ in 0..MAX_TURNS {
        if let Poll::Ready(result) = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            return result;
        }
        foreground.turn(server);
    }
    panic!("cold mergeable read did not finish");
}

/// Alice admits a mergeable read before Bob's local worker answers, then stages
/// a second row. Hydration must preserve the read's captured earlier prefix.
#[test]
fn cold_mergeable_localfirst_keeps_its_admitted_staging_prefix() {
    let server = seeded_server();
    let worker = warm_worker(0x84, &server);
    jazz::db::block_on(worker.set_remote_link_hint(RemoteLinkHint::Failed));
    let foreground = foreground_over(0x85, 0x84, worker);
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Failed));
    for _ in 0..3 {
        foreground.turn(None);
    }
    let id = jazz::tools::OpenTransactionId::new();
    block_on(foreground.tab.begin_mergeable(id)).unwrap();
    let transaction = foreground.tab.tx_ref(id);
    let first = block_on(transaction.insert(
        "items",
        BTreeMap::from([("label".into(), Value::String("first".into()))]),
        Default::default(),
    ))
    .unwrap()
    .row_uuid();
    let prepared = foreground.tab.prepare_query(&items()).unwrap();
    let mut reading = Box::pin(transaction.all_prepared_at(
        &prepared,
        false,
        None,
        jazz::db::ReadTier::LocalFirst,
    ));
    assert!(
        reading
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending(),
        "the cold foreground must fetch its local worker"
    );
    let late = block_on(transaction.insert(
        "items",
        BTreeMap::from([("label".into(), Value::String("late".into()))]),
        Default::default(),
    ))
    .unwrap()
    .row_uuid();
    let rows = drive_cold_mergeable(&foreground, None, reading).unwrap();
    assert_eq!(rows.len(), LABELS.len() + 1);
    assert!(rows.iter().any(|r| r.row_uuid() == first));
    assert!(!rows.iter().any(|r| r.row_uuid() == late));
    foreground.tab.abandon_transaction_handle(id).unwrap();
}

/// Alice abandons a mergeable fetch while Bob has not answered. Reusing the
/// handle cannot revive the old read, and an unfinished read cannot commit.
#[test]
fn cold_mergeable_localfirst_refuses_abandonment_and_handle_reuse() {
    let server = seeded_server();
    let worker = warm_worker(0x86, &server);
    jazz::db::block_on(worker.set_remote_link_hint(RemoteLinkHint::Failed));
    let foreground = foreground_over(0x87, 0x86, worker);
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Failed));
    for _ in 0..3 {
        foreground.turn(None);
    }
    let id = jazz::tools::OpenTransactionId::new();
    block_on(foreground.tab.begin_mergeable(id)).unwrap();
    let prepared = foreground.tab.prepare_query(&items()).unwrap();
    let transaction = foreground.tab.tx_ref(id);
    let mut reading = Box::pin(transaction.all_prepared_at(
        &prepared,
        false,
        None,
        jazz::db::ReadTier::LocalFirst,
    ));
    assert!(
        reading
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    // A failed commit consumes its handle by the existing public contract.
    // Abandon this attempt directly, then test consuming commit on a new read.
    foreground.tab.abandon_transaction_handle(id).unwrap();
    block_on(foreground.tab.begin_mergeable(id)).unwrap();
    let Poll::Ready(Err(error)) = reading
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("old read survived handle reuse")
    };
    // The abandoned handle's reads end with it, as any read of a closed
    // transaction does; the reused handle has its own read queue.
    assert_eq!(error.code, jazz::db::ErrorCode::WriteRejected);
    assert!(error.message.contains("no longer open"), "{error:?}");
    drop(reading);
    foreground.tab.abandon_transaction_handle(id).unwrap();
    block_on(foreground.tab.begin_mergeable(id)).unwrap();
    let transaction = foreground.tab.tx_ref(id);
    let mut reading = Box::pin(transaction.all_prepared_at(
        &prepared,
        false,
        None,
        jazz::db::ReadTier::LocalFirst,
    ));
    assert!(
        reading
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(block_on(foreground.tab.commit_mergeable_handle(id)).is_err());
    assert!(matches!(
        reading
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Err(_))
    ));
}

/// The tier and wait of each read sent.
type ReadRequests = std::rc::Rc<std::cell::RefCell<Vec<(jazz::db::ReadTier, Option<u64>)>>>;

struct ColdMergeableReadPolicy {
    inner: Box<dyn jazz::db::Transport>,
    requests: ReadRequests,
}
impl jazz::db::Transport for ColdMergeableReadPolicy {
    fn send(&mut self, message: jazz::db::SyncMessage) -> Result<(), jazz::db::TransportError> {
        if let jazz::db::SyncMessage::Read { tier, wait, .. } = &message {
            self.requests.borrow_mut().push((*tier, *wait));
        }
        self.inner.send(message)
    }
    fn try_recv(&mut self) -> Option<jazz::db::SyncMessage> {
        self.inner.try_recv()
    }
}

/// Alice's binding entry point keeps LocalFirst and her exact first-load wait
/// when asking Bob's offline worker. Inspecting public transport is necessary:
/// returned rows alone cannot distinguish it from a stronger Remote request.
#[test]
fn cold_mergeable_localfirst_preserves_the_binding_first_load_policy() {
    let server = seeded_server();
    let worker = warm_worker(0x88, &server);
    jazz::db::block_on(worker.set_remote_link_hint(RemoteLinkHint::Failed));
    let author = AuthorSubject::for_test_bytes([0x88; 16]);
    let tab = block_on(Db::open(config(0x89, author))).unwrap();
    jazz::db::block_on(tab.set_non_durable_client());
    let requests = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let (up, down) = duplex();
    block_on(tab.connect_upstream(Box::new(ColdMergeableReadPolicy {
        inner: up,
        requests: requests.clone(),
    })));
    worker.accept_subscriber(down, author).unwrap();
    let foreground = Foreground { tab, worker };
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Failed));
    for _ in 0..3 {
        foreground.turn(None);
    }
    let id = jazz::tools::OpenTransactionId::new();
    block_on(foreground.tab.begin_mergeable(id)).unwrap();
    let query = postcard::to_allocvec(&items()).unwrap();
    let result = drive_cold_mergeable(
        &foreground,
        None,
        foreground.tab.all_serialized_query(
            &query,
            ReadOpts {
                tier: jazz::db::ReadTier::LocalFirst,
                first_load: FirstLoad::WaitForRemote { timeout_ms: 37 },
                ..ReadOpts::default()
            },
            Some(id),
            None,
            None,
        ),
    )
    .unwrap();
    let SerializedReadResult::Rows(rows) = result else {
        panic!("row query")
    };
    assert_eq!(rows.len(), LABELS.len());
    assert_eq!(
        *requests.borrow(),
        vec![(jazz::db::ReadTier::LocalFirst, Some(37))]
    );
    foreground.tab.abandon_transaction_handle(id).unwrap();
}

/// Alice's binding read carries a coverage budget into her cold mergeable
/// transaction. While Bob's worker has not answered, a spent budget fails the
/// read rather than answering from the empty foreground store; an unspent one
/// waits for Bob and then reads his rows.
#[test]
fn cold_mergeable_localfirst_honours_the_binding_coverage_budget() {
    for spent in [true, false] {
        let server = seeded_server();
        let worker = warm_worker(0x8b, &server);
        jazz::db::block_on(worker.set_remote_link_hint(RemoteLinkHint::Failed));
        let foreground = foreground_over(0x8c, 0x8b, worker);
        jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Failed));
        for _ in 0..3 {
            foreground.turn(None);
        }
        let id = jazz::tools::OpenTransactionId::new();
        block_on(foreground.tab.begin_mergeable(id)).unwrap();
        let query = postcard::to_allocvec(&items()).unwrap();
        let expired = move || spent;
        let read = foreground.tab.all_serialized_query(
            &query,
            ReadOpts::for_read_tier(jazz::db::ReadTier::LocalFirst),
            Some(id),
            None,
            Some(&expired),
        );
        let result = drive_cold_mergeable(&foreground, None, read);
        if spent {
            let error = result.expect_err("a spent budget fails the unanswered read");
            assert_eq!(error.code, jazz::db::ErrorCode::NotObserved);
            assert!(
                error
                    .message
                    .contains("Timed out waiting for query coverage")
            );
        } else {
            let SerializedReadResult::Rows(rows) = result.unwrap() else {
                panic!("row query")
            };
            assert_eq!(rows.len(), LABELS.len());
        }
        foreground.tab.abandon_transaction_handle(id).unwrap();
    }
}

/// Alice's cold tab reads at Remote inside a mergeable transaction while
/// Bob's worker cannot reach its server. The read waits rather than answering
/// from Bob's cache (or her empty store), and once the server is back it
/// answers with the server's rows, including `k`, which Bob never cached.
///
/// server(a..j, k) ══ worker(cache a..j, server offline) ══ tab(cold)
/// tab: begin mergeable ─ Remote read ─ (pending, server offline) ─ server back ─► a..k
#[test]
fn cold_mergeable_remote_read_waits_for_the_server() {
    let server = seeded_server();
    let worker = warm_worker(0x8d, &server);
    seed(&server, 10, "k");
    jazz::db::block_on(worker.set_remote_link_hint(RemoteLinkHint::Failed));
    let foreground = foreground_over(0x8e, 0x8d, worker);
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Failed));
    for _ in 0..3 {
        foreground.turn(None);
    }
    let id = jazz::tools::OpenTransactionId::new();
    block_on(foreground.tab.begin_mergeable(id)).unwrap();
    let prepared = foreground.tab.prepare_query(&items()).unwrap();
    let transaction = foreground.tab.tx_ref(id);
    let mut reading =
        Box::pin(transaction.all_prepared_at(&prepared, false, None, jazz::db::ReadTier::Remote));
    for _ in 0..20 {
        assert!(
            reading
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending(),
            "a Remote read must not answer while the server is offline"
        );
        foreground.turn(None);
    }
    jazz::db::block_on(foreground.worker.set_remote_link_hint(RemoteLinkHint::Live));
    jazz::db::block_on(foreground.tab.set_remote_link_hint(RemoteLinkHint::Live));
    let rows = drive_cold_mergeable(&foreground, Some(&server), reading).unwrap();
    let mut ids: Vec<_> = rows.iter().map(|r| r.row_uuid()).collect();
    ids.sort();
    let mut expected = all_rows();
    expected.push(row(10));
    expected.sort();
    assert_eq!(ids, expected, "the server's rows, k included");
    foreground.tab.abandon_transaction_handle(id).unwrap();
}

/// Alice's durable client holds none of the server's rows. A Remote read in
/// her mergeable transaction asks the server, as it does outside one, rather
/// than answering from her empty store.
#[test]
fn a_durable_mergeable_remote_read_fetches_from_the_server() {
    let server = seeded_server();
    let alice = fresh_client(0x8f);
    connect(&alice, &server);
    let id = jazz::tools::OpenTransactionId::new();
    block_on(alice.begin_mergeable(id)).unwrap();
    let prepared = alice.prepare_query(&items()).unwrap();
    let transaction = alice.tx_ref(id);
    let mut reading =
        pin!(transaction.all_prepared_at(&prepared, false, None, jazz::db::ReadTier::Remote,));
    let rows = 'answer: {
        for _ in 0..MAX_TURNS {
            if let Poll::Ready(rows) = reading
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
            {
                break 'answer rows.unwrap();
            }
            turn(&alice, Some(&server));
        }
        panic!("the Remote read did not finish");
    };
    let mut ids: Vec<_> = rows.iter().map(|r| r.row_uuid()).collect();
    ids.sort();
    assert_eq!(ids, all_rows());
    alice.abandon_transaction_handle(id).unwrap();
}
