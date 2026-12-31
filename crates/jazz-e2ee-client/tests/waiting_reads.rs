//! Reads that wait for the server acquire the keys of the rows they left
//! out before they answer (`E2EE_CORE_HOOKS.md`, "Waiting reads"): a
//! `Remote` read, a first load that waits for the server, and such a
//! subscription's opening, run through the binding entry point with the
//! runtime's waiting reader. Every other read answers at once, as before.

mod common;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use futures::FutureExt;
use jazz::binding_host::Binding;
use jazz::db::{Db, DbIdentity, SubscriptionEvent, SubscriptionStream, Upstream, block_on};
use jazz::e2ee::EncryptionSettings;
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz_e2ee::OsRandom;
use jazz_e2ee::registry::Registry;
use jazz_e2ee_client::testing::{StoreWithSaveHook, answer_memory_store};
use jazz_e2ee_client::{
    AccountStatus, ClientConfig, E2eeClient, MemoryStore, PrivateStore, REMOTE_WAIT_LIMIT,
};
use serde_json::json;

const MEMBERS: &str = "__e2ee_members";

/// Runs `test` on its own thread; a hang fails after a minute, saying so.
fn within(test: impl FnOnce() + Send + 'static) {
    let (done, finished) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    match finished.recv_timeout(Duration::from_secs(60)) {
        Ok(()) => thread.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => thread.join().unwrap(),
        Err(_) => panic!("the test did not finish in a minute: a waiting read hung"),
    }
}

/// Alice: holds the space's key and writes its notes.
struct Alice {
    client: E2eeClient,
    db: Db,
    _link: Upstream,
}

fn activate(server: &Db, client: &E2eeClient, db: &Db) {
    let status = drive(server, &[db], client.ensure_account(db));
    assert_eq!(status.unwrap(), AccountStatus::Active);
}

fn alice(server: &Db) -> Alice {
    let settings = EncryptionSettings::default();
    let client = open_account(
        Rc::new(MemoryStore::new()),
        account(0xa1),
        settings.clone(),
        None,
    );
    let (db, link) = session(&client, server, account(0xa1), &settings, 1, None);
    activate(server, &client, &db);
    Alice {
        client,
        db,
        _link: link,
    }
}

fn add_member(server: &Db, alice: &Alice, space: uuid::Uuid, who: AuthorSubject) {
    let scope = block_on(alice.db.table_identity("projects"))
        .unwrap()
        .unwrap()
        .0;
    let cells = BTreeMap::from([
        ("scopeId".to_owned(), Value::Uuid(scope)),
        ("identifier".to_owned(), Value::Uuid(space)),
        (
            "accountId".to_owned(),
            Value::Uuid(uuid::Uuid::parse_str(&account_id(who)).unwrap()),
        ),
    ]);
    block_on(alice.db.insert(MEMBERS, cells, Default::default())).unwrap();
    pump(server, &alice.db);
}

/// A project of alice's, with one note she sealed: its space and the note.
fn alices_note(server: &Db, alice: &Alice) -> (uuid::Uuid, RowUuid) {
    let space = project(&alice.db, "plans");
    pump(server, &alice.db);
    add_member(server, alice, space, account(0xa1));
    let row = drive(
        server,
        &[&alice.db],
        host_write(&alice.client, &alice.db, async || {
            alice
                .db
                .insert("notes", note(space, SECRET), Default::default())
                .await
        }),
    )
    .unwrap()
    .row_uuid();
    pump(server, &alice.db);
    (space, row)
}

/// Bob: a member of alice's space whose key was delivered to him, not yet
/// acquired. He reads through the binding entry point.
struct Bob {
    client: Rc<E2eeClient>,
    binding: Binding,
    link: Option<Upstream>,
}

const BOB_NODE: u8 = 2;

fn bob_identity() -> DbIdentity {
    DbIdentity {
        node: NodeUuid::from_bytes([BOB_NODE; 16]),
        author: account(0xb0),
    }
}

/// Bob's runtime on `store` and database (at `path`, or in memory), linked
/// to `server`, with the runtime's waiting reader registered when
/// `waiting`.
fn bob_on(server: &Db, store: Rc<dyn PrivateStore>, path: Option<&Path>, waiting: bool) -> Bob {
    let settings = EncryptionSettings::default();
    let client = Rc::new(open_account(store, account(0xb0), settings.clone(), None));
    let (db, link) = session(&client, server, account(0xb0), &settings, BOB_NODE, path);
    activate(server, &client, &db);
    let binding = block_on(Binding::new(db, bob_identity(), false)).unwrap();
    if waiting {
        binding.set_waiting_reader(Some(client.waiting_reader(&binding.db, None)));
    }
    Bob {
        client,
        binding,
        link: Some(link),
    }
}

/// Alice's note in a space bob is a member of, its key delivered to him.
fn shared_note(server: &Db, alice: &Alice, bob: &Bob) -> (uuid::Uuid, RowUuid) {
    let (space, row) = alices_note(server, alice);
    add_member(server, alice, space, account(0xb0));
    let scope = block_on(alice.db.table_identity("projects"))
        .unwrap()
        .unwrap()
        .0;
    let address = jazz::e2ee::SpaceAddress {
        scope_id: scope.to_string(),
        identifier: space.to_string(),
    };
    let delivered = drive(
        server,
        &[&alice.db, &bob.binding.db],
        deliver_for(&alice.client, &alice.db, &address),
    )
    .unwrap();
    assert_eq!(delivered, 1);
    (space, row)
}

fn notes_of(space: uuid::Uuid) -> Vec<u8> {
    let query = Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(space))));
    postcard::to_allocvec(&query).unwrap()
}

/// What a read answered: each row's id and body, and the rows it left
/// out with their codes.
type Answer = (Vec<(RowUuid, Option<Value>)>, Vec<(RowUuid, &'static str)>);

fn answer(bytes: &[u8], unreadable: &[jazz::db::UnreadableRow]) -> Answer {
    let rows = jazz::binding_codec::decode_rows(bytes)
        .unwrap()
        .into_iter()
        .flat_map(|batch| batch.rows)
        .map(|row| (row.row_id, row.cells.get("body").cloned()))
        .collect();
    let left_out = unreadable.iter().map(|row| (row.id, row.code)).collect();
    (rows, left_out)
}

/// Bob's one-shot read of `query` with `opts`, the server answering.
fn read(server: &Db, bob: &Bob, query: &[u8], opts: serde_json::Value) -> Answer {
    let read = bob
        .binding
        .all_reporting(query.to_vec(), &opts, None, None, None)
        .unwrap();
    let (bytes, unreadable, _) = drive(server, &[&bob.binding.db], read).unwrap();
    answer(&bytes, &unreadable)
}

/// Bob's one-shot read with no server to answer.
fn read_offline(bob: &Bob, query: &[u8], opts: serde_json::Value) -> Answer {
    let read = bob
        .binding
        .all_reporting(query.to_vec(), &opts, None, None, None)
        .unwrap();
    let mut read = std::pin::pin!(read);
    for _ in 0..200 {
        if let Some(result) = read.as_mut().now_or_never() {
            let (bytes, unreadable, _) = result.unwrap();
            return answer(&bytes, &unreadable);
        }
        block_on(bob.binding.db.tick()).unwrap();
    }
    panic!("an offline read did not answer");
}

fn waits(ms: u64) -> serde_json::Value {
    json!({ "tier": "local-first", "first_load_remote_wait_ms": ms })
}

/// The first event of `stream`, the server answering.
fn first_event(server: &Db, db: &Db, stream: &mut SubscriptionStream) -> SubscriptionEvent {
    for _ in 0..2_000 {
        if let Some(event) = stream.try_next_event() {
            return event;
        }
        block_on(db.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    panic!("the subscription never opened");
}

fn added(event: &SubscriptionEvent) -> Vec<RowUuid> {
    let SubscriptionEvent::Delta { added, .. } = event else {
        panic!("{event:?}");
    };
    added.iter().map(|row| row.row.row_uuid()).collect()
}

fn left_out(event: &SubscriptionEvent) -> Vec<(RowUuid, &'static str)> {
    let SubscriptionEvent::Delta { unreadable, .. } = event else {
        panic!("{event:?}");
    };
    unreadable
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(|row| (row.id, row.code))
        .collect()
}

/// A store whose saves wait for good while `blocked` is set.
fn store_blocking_saves(blocked: Rc<Cell<bool>>) -> Rc<dyn PrivateStore> {
    Rc::new(StoreWithSaveHook::new(
        MemoryStore::new(),
        move |_, _, _, _| {
            if blocked.get() {
                Box::pin(futures::future::pending())
            } else {
                Box::pin(async { Ok(()) })
            }
        },
    ))
}

/// Contract: bob's read that waits for the server (a first load that
/// waits, and a `Remote` read) answers alice's note although bob held no
/// key when it started: between its runs the runtime acquires the key
/// delivered to him, within the read's deadline.
///
/// ```text
/// alice ──note, delivery to bob──► server
/// bob ──read (waits 30 s)──► run: note left out (key-pending)
///        └─ acquire the key ──► run once more: [note], nothing left out
/// ```
#[test]
fn a_waiting_read_answers_the_rows_whose_key_arrives_in_time() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = alice(&server);
        let bob = bob_on(&server, Rc::new(MemoryStore::new()), None, true);
        let (space, row) = shared_note(&server, &alice, &bob);

        let (rows, unreadable) = read(&server, &bob, &notes_of(space), waits(30_000));
        assert_eq!(rows, [(row, Some(text(SECRET)))]);
        assert!(unreadable.is_empty(), "{unreadable:?}");
        let (rows, unreadable) = read(&server, &bob, &notes_of(space), json!({ "tier": "remote" }));
        assert_eq!(rows, [(row, Some(text(SECRET)))]);
        assert!(unreadable.is_empty());
    });
}

/// Contract: a read that waits for the server answers by its deadline even
/// when the key never arrives: the row is left out and named, and the key
/// is acquired later (the runtime's next settle).
///
/// ```text
/// bob ──read (waits 300 ms)──► run: note left out
///        └─ acquire: saving the key hangs ──✗ deadline ──► [] + note (key-pending)
/// ```
#[test]
fn a_waiting_read_answers_at_its_deadline_without_the_key() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = alice(&server);
        let blocked = Rc::new(Cell::new(false));
        let bob = bob_on(&server, store_blocking_saves(blocked.clone()), None, true);
        let (space, row) = shared_note(&server, &alice, &bob);

        blocked.set(true);
        let started = std::time::Instant::now();
        let read = bob
            .binding
            .all_reporting(notes_of(space), &waits(300), None, None, None)
            .unwrap();
        let mut read = std::pin::pin!(read);
        let (bytes, unreadable, _) = loop {
            if let Some(result) = read.as_mut().now_or_never() {
                break result.unwrap();
            }
            block_on(bob.binding.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
            std::thread::sleep(Duration::from_millis(1));
        };
        assert!(started.elapsed() >= Duration::from_millis(300));
        let (rows, unreadable) = answer(&bytes, &unreadable);
        assert!(rows.is_empty());
        assert_eq!(unreadable, [(row, "key-pending")]);

        // What the read took on to settle went back for the runtime.
        blocked.set(false);
        let settled = drive(
            &server,
            &[&bob.binding.db],
            bob.client.settle_reads(&bob.binding.db),
        );
        assert!(settled.unwrap(), "the read's entries are settled later");
    });
}

/// Contract: with no waiting reader registered (a backend, a keyless or
/// thin client), a read that waits for the server answers as before: the
/// row whose key bob does not hold is left out and named, and nothing
/// acquires it.
#[test]
fn without_a_waiting_reader_a_waiting_read_answers_as_before() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = alice(&server);
        let bob = bob_on(&server, Rc::new(MemoryStore::new()), None, false);
        let (space, row) = shared_note(&server, &alice, &bob);

        let (rows, unreadable) = read(&server, &bob, &notes_of(space), waits(30_000));
        assert!(rows.is_empty());
        assert_eq!(unreadable, [(row, "key-pending")]);
        let (rows, _) = read(&server, &bob, &notes_of(space), waits(30_000));
        assert!(rows.is_empty(), "no key was acquired");
    });
}

/// Contract: a `LocalOnly` read answers at once, as before, and acquires
/// nothing, with a waiting reader registered.
#[test]
fn a_local_only_read_answers_at_once() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = alice(&server);
        let bob = bob_on(&server, Rc::new(MemoryStore::new()), None, true);
        let (space, row) = shared_note(&server, &alice, &bob);
        // Bob's replica holds the note: a first load fetched it.
        let _live = bob
            .binding
            .subscribe(&notes_of(space), &json!({}), None, None)
            .unwrap();
        pump(&server, &bob.binding.db);

        let read = bob
            .binding
            .all_reporting(
                notes_of(space),
                &json!({ "tier": "local-only" }),
                None,
                None,
                None,
            )
            .unwrap();
        let (bytes, unreadable, _) = read
            .now_or_never()
            .expect("a local read answers in one poll")
            .unwrap();
        let (rows, unreadable) = answer(&bytes, &unreadable);
        assert!(rows.is_empty());
        assert_eq!(unreadable, [(row, "key-pending")]);
        let address = address(&bob.binding.db, space);
        assert!(
            bob.client.with_held(|held| held
                .roots_of(&address)
                .iter()
                .all(|root| root.held().count() == 0)),
            "no key was acquired"
        );
    });
}

/// Contract: a subscription whose opening waits for the server opens once
/// the key arrived, with the note in its opening, the first event it
/// emits; nothing tells the note again.
///
/// ```text
/// bob subscribes (waits 30 s) ──► server answers: note left out
///   └─ acquire the key, result re-runs ──► opening: [note], nothing left out
/// ```
#[test]
fn a_waiting_subscription_opens_with_the_rows_whose_key_arrives() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = alice(&server);
        let bob = bob_on(&server, Rc::new(MemoryStore::new()), None, true);
        let (space, row) = shared_note(&server, &alice, &bob);

        let mut stream = bob
            .binding
            .subscribe(&notes_of(space), &waits(30_000), None, None)
            .unwrap();
        let opening = first_event(&server, &bob.binding.db, &mut stream);
        let SubscriptionEvent::Delta { reset, .. } = &opening else {
            panic!("{opening:?}");
        };
        assert!(reset, "the first event is the opening");
        assert_eq!(added(&opening), [row]);
        assert!(left_out(&opening).is_empty());
        pump(&server, &bob.binding.db);
        while let Some(event) = stream.try_next_event() {
            assert!(added(&event).is_empty(), "told once: {event:?}");
        }
    });
}

/// Contract: a waiting subscription dropped while its opening waits for
/// the key ends the wait: what it took on to settle goes back, and the
/// runtime's next settle acquires the key.
#[test]
fn a_waiting_subscription_dropped_during_its_wait_loses_nothing() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = alice(&server);
        let blocked = Rc::new(Cell::new(false));
        let bob = bob_on(&server, store_blocking_saves(blocked.clone()), None, true);
        let (space, _) = shared_note(&server, &alice, &bob);

        blocked.set(true);
        let mut stream = bob
            .binding
            .subscribe(&notes_of(space), &waits(30_000), None, None)
            .unwrap();
        for _ in 0..200 {
            assert!(
                stream.try_next_event().is_none(),
                "held while the key is saved"
            );
            block_on(bob.binding.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        drop(stream);

        blocked.set(false);
        let settled = drive(
            &server,
            &[&bob.binding.db],
            bob.client.settle_reads(&bob.binding.db),
        );
        assert!(settled.unwrap(), "the dropped wait's entries are settled");
    });
}

/// Contract: a plain live subscription is unchanged: it opens at once with
/// the note left out, and the note arrives later as an addition once the
/// key is held.
#[test]
fn a_plain_subscription_opens_at_once_and_adds_the_row_later() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = alice(&server);
        let bob = bob_on(&server, Rc::new(MemoryStore::new()), None, true);
        let (space, row) = shared_note(&server, &alice, &bob);

        let mut stream = bob
            .binding
            .subscribe(&notes_of(space), &json!({}), None, None)
            .unwrap();
        let opening = stream.try_next_event().expect("it opens at once");
        assert!(added(&opening).is_empty());
        pump(&server, &bob.binding.db);
        let mut told = Vec::new();
        while let Some(event) = stream.try_next_event() {
            assert!(added(&event).is_empty(), "{event:?}");
            told = left_out(&event);
        }
        assert_eq!(told, [(row, "key-pending")], "the note arrives left out");

        assert!(
            drive(
                &server,
                &[&bob.binding.db],
                bob.client.settle_reads(&bob.binding.db)
            )
            .unwrap()
        );
        let later = stream.try_next_event().expect("the row arrives");
        assert_eq!(added(&later), [row]);
    });
}

/// Contract (the acceptance criterion): what a waiting read established is
/// kept, so the same read answers the same after the link drops, and
/// after a restart offline.
///
/// ```text
/// bob ──waiting read──► [note]        (key acquired, stored as held)
/// link drops ──same read──► [note]
/// restart offline ──same read──► [note]
/// ```
#[test]
fn a_waiting_read_reads_the_same_offline_and_after_an_offline_restart() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bob.sqlite");
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = alice(&server);
        let store = MemoryStore::new();
        let mut bob = bob_on(&server, Rc::new(store.clone()), Some(&path), true);
        let (space, row) = shared_note(&server, &alice, &bob);
        let query = notes_of(space);

        let online = read(&server, &bob, &query, waits(30_000));
        assert_eq!(online.0, [(row, Some(text(SECRET)))]);
        assert!(online.1.is_empty());

        let link = bob.link.take().unwrap();
        assert!(bob.binding.db.detach_connection(&link));
        bob.client.set_online(false);
        assert_eq!(read_offline(&bob, &query, waits(30_000)), online);
        drop(bob);

        let client = Rc::new(open_account(
            Rc::new(store),
            account(0xb0),
            EncryptionSettings::default(),
            None,
        ));
        client.set_online(false);
        let config = jazz::db::DbConfig::new(
            secure_schema_with(&EncryptionSettings::default()),
            bob_identity(),
        )
        .with_e2ee(client.hooks());
        let db = block_on(Db::open_at(config, &path, jazz::db::FileOptions::default())).unwrap();
        let binding = block_on(Binding::new(db, bob_identity(), false)).unwrap();
        assert!(block_on(client.prepare(&binding.db)).unwrap());
        binding.set_waiting_reader(Some(client.waiting_reader(&binding.db, None)));
        let restarted = Bob {
            client,
            binding,
            link: None,
        };
        assert_eq!(read_offline(&restarted, &query, waits(30_000)), online);
    });
}

/// Contract: a `Remote` read, which has no deadline of its own, waits for
/// the keys it lacks at most [`REMOTE_WAIT_LIMIT`]: a key fetch that never
/// ends (here, saving the key hangs) cannot hold it forever. It answers
/// then, with the row left out and named.
///
/// ```text
/// bob ──Remote read──► run: note left out
///        └─ acquire: saving the key hangs ──✗ REMOTE_WAIT_LIMIT ──► [] + note (key-pending)
/// ```
#[test]
fn a_remote_read_waits_for_keys_at_most_its_limit() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = alice(&server);
        let blocked = Rc::new(Cell::new(false));
        let bob = bob_on(&server, store_blocking_saves(blocked.clone()), None, true);
        let (space, row) = shared_note(&server, &alice, &bob);

        blocked.set(true);
        let started = std::time::Instant::now();
        let read = bob
            .binding
            .all_reporting(
                notes_of(space),
                &json!({ "tier": "remote" }),
                None,
                None,
                None,
            )
            .unwrap();
        let mut read = std::pin::pin!(read);
        let (bytes, unreadable, _) = loop {
            if let Some(result) = read.as_mut().now_or_never() {
                break result.unwrap();
            }
            assert!(
                started.elapsed() < REMOTE_WAIT_LIMIT + Duration::from_secs(10),
                "a Remote read outlived its bound"
            );
            block_on(bob.binding.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
            std::thread::sleep(Duration::from_millis(1));
        };
        assert!(started.elapsed() >= REMOTE_WAIT_LIMIT);
        let (rows, unreadable) = answer(&bytes, &unreadable);
        assert!(rows.is_empty());
        assert_eq!(unreadable, [(row, "key-pending")]);
    });
}

/// Contract: a waiting subscription whose rows' key the runtime's own
/// settle is already fetching (its loop settles at every turn, and may
/// take the entries before the stream is tried) waits for that settle,
/// and still opens with the row.
///
/// ```text
/// bob subscribes (waits 30 s) ──► server answers: note left out
/// runtime turn: settle_reads takes the note's entry, fetches the key
/// host tries the stream: held until that settle ends ──► opening: [note]
/// ```
#[test]
fn a_waiting_subscription_waits_for_a_settle_already_in_flight() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = alice(&server);
        let bob = bob_on(&server, Rc::new(MemoryStore::new()), None, true);
        let (space, row) = shared_note(&server, &alice, &bob);

        let mut stream = bob
            .binding
            .subscribe(&notes_of(space), &waits(30_000), None, None)
            .unwrap();
        let mut settle: Option<futures::future::LocalBoxFuture<'_, _>> = None;
        let mut opening = None;
        for _ in 0..4_000 {
            // The runtime's turn, before the host tries the stream.
            let settled = settle
                .get_or_insert_with(|| Box::pin(bob.client.settle_reads(&bob.binding.db)))
                .as_mut()
                .now_or_never();
            if settled.is_some() {
                settle = None;
            }
            if let Some(event) = stream.try_next_event() {
                opening = Some(event);
                break;
            }
            block_on(bob.binding.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        let opening = opening.expect("it opens");
        assert_eq!(added(&opening), [row], "the opening carries the note");
        assert!(left_out(&opening).is_empty());
    });
}

/// Contract: on a host that answers the private store between ticks, and
/// ticks only when frames arrive or the runtime asks (a browser tab, Node), a
/// waiting subscription opens once the last store answer it waits for is in,
/// with no timer: also when it learns that bob has no key to the row.
///
/// ```text
/// bob subscribes ──► server answers: note left out ──► is there a key?
///   └─ last step reads the private store ··answer··► tick ──► opening
/// ```
#[test]
fn a_store_answer_a_waiting_subscription_waits_for_brings_a_tick() {
    use jazz_e2ee_client::host::bridge::JsStore;
    use jazz_e2ee_client::host::runtime::{Built, Encryption};

    within(|| {
        let settings = EncryptionSettings::default();
        let server = secure_authority_with(&settings, None);
        let alice = alice(&server);
        let (space, row) = alices_note(&server, &alice);
        let memory = MemoryStore::new();
        // Bob's device is active before his app opens again.
        drop(bob_on(&server, Rc::new(memory.clone()), None, true));

        let store = Rc::new(JsStore::default());
        let asked = Rc::new(Cell::new(true));
        let ask = Rc::clone(&asked);
        store.set_wake(Box::new(move || ask.set(true)));
        // Answers the store's requests; whether there were any.
        let answer_store = || {
            let requests = store.take_requests();
            for request in &requests {
                let id: serde_json::Value = serde_json::from_str(request).unwrap();
                let id = id["id"].as_str().unwrap().parse().unwrap();
                let (ok, payload) = answer_memory_store(&memory, request.clone());
                store.reply(id, ok, &payload);
            }
            !requests.is_empty()
        };
        let who = account_id(account(0xb0));
        let client = {
            let mut opening = std::pin::pin!(E2eeClient::open(ClientConfig {
                store: store.clone(),
                declarations: declarations_with(settings.clone()),
                account_id: who,
                registry: Registry::builtin(),
                random: Box::new(OsRandom),
                device_account: None,
            }));
            loop {
                if let Some(client) = opening.as_mut().now_or_never() {
                    break Rc::new(client.unwrap());
                }
                assert!(answer_store(), "opening waits for the store only");
            }
        };
        let (db, _link, wire) =
            recorded_session(&client, &server, account(0xb0), &settings, 3, None);
        let binding = block_on(Binding::new(db, bob_identity(), false)).unwrap();
        let runtime = Encryption::new(
            Built {
                spaces: json!({}),
                client: Rc::clone(&client),
                reports: Rc::default(),
            },
            Rc::clone(&store),
            Rc::clone(&binding.db),
        );
        binding.set_waiting_reader(Some(runtime.waiting_reader()));
        runtime.set_online(true);

        let mut stream = None;
        let mut seen = 0;
        let mut opening = None;
        while opening.is_none() {
            block_on(server.tick()).unwrap();
            let arrived = wire.borrow().len() > seen;
            if asked.replace(false) || arrived {
                block_on(binding.db.tick()).unwrap();
                seen = wire.borrow().len();
                runtime.drive();
                opening = stream.as_mut().and_then(SubscriptionStream::try_next_event);
            } else if answer_store() {
                runtime.drive();
            } else {
                assert!(stream.is_none(), "nothing wakes the host any more");
                assert_eq!(runtime.state()["status"], "active");
                stream = Some(
                    binding
                        .subscribe(&notes_of(space), &waits(30_000), None, None)
                        .unwrap(),
                );
                asked.set(true);
            }
        }
        let opening = opening.unwrap();
        assert!(added(&opening).is_empty());
        assert_eq!(left_out(&opening), [(row, "key-unavailable")]);

        // Then the host rests, and with no read waiting a store answer asks
        // for no tick.
        while asked.replace(false) || answer_store() || wire.borrow().len() > seen {
            block_on(binding.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
            seen = wire.borrow().len();
            runtime.drive();
        }
        let mut load = std::pin::pin!(store.load("any", "document"));
        assert!(load.as_mut().now_or_never().is_none());
        assert!(asked.replace(false), "a request asks for a tick");
        assert!(answer_store());
        for _ in 0..20 {
            runtime.drive();
            assert!(!asked.get(), "no read waits for the answer");
        }
        assert!(load.as_mut().now_or_never().is_some());
        runtime.stop();
    });
}

/// Unix milliseconds now, with a millisecond on either side so the commits
/// before and after it fall in other milliseconds.
fn a_moment_between_commits() -> u64 {
    std::thread::sleep(Duration::from_millis(2));
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    std::thread::sleep(Duration::from_millis(2));
    now
}

/// [`bob_on`] in memory, over a link that negotiated reads of the past
/// (`FEATURE_HIDDEN_CURRENT`, which pinned reads need).
fn bob_reading_the_past(server: &Db, waiting: bool) -> Bob {
    let settings = EncryptionSettings::default();
    let client = Rc::new(open_account(
        Rc::new(MemoryStore::new()),
        account(0xb0),
        settings.clone(),
        None,
    ));
    let (db, link, _) = session_with_features(
        &client,
        server,
        account(0xb0),
        &settings,
        BOB_NODE,
        None,
        jazz::wire::FEATURE_HIDDEN_CURRENT,
    );
    activate(server, &client, &db);
    let binding = block_on(Binding::new(db, bob_identity(), false)).unwrap();
    if waiting {
        binding.set_waiting_reader(Some(client.waiting_reader(&binding.db, None)));
    }
    Bob {
        client,
        binding,
        link: Some(link),
    }
}

/// Alice rewrites her note's body.
fn rewrite(server: &Db, alice: &Alice, row: RowUuid, body: &str) {
    drive(
        server,
        &[&alice.db],
        host_write(&alice.client, &alice.db, async || {
            alice
                .db
                .update(
                    "notes",
                    row,
                    BTreeMap::from([("body".to_owned(), text(body))]),
                    Default::default(),
                )
                .await
        }),
    )
    .unwrap();
    pump(server, &alice.db);
}

/// Contract: bob's read of the past decrypts the version the server lists
/// as of the time, not the current one, with the key delivered to him.
///
/// ```text
/// alice ──note (SECRET), delivery to bob──► server ── t ── rewrite (LATER)
/// bob ──read as of t──► [note: SECRET], nothing left out
/// ```
#[test]
fn a_read_of_the_past_decrypts_the_version_it_lists() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = alice(&server);
        let bob = bob_reading_the_past(&server, true);
        let (space, row) = shared_note(&server, &alice, &bob);
        let then = a_moment_between_commits();
        rewrite(&server, &alice, row, "LATER-SECRET");

        let (rows, unreadable) = read(
            &server,
            &bob,
            &notes_of(space),
            json!({ "tier": "remote", "as_of_ms": then }),
        );
        assert_eq!(rows, [(row, Some(text(SECRET)))]);
        assert!(unreadable.is_empty(), "{unreadable:?}");
    });
}

/// Contract: a read of the past fails closed on a version bob can't
/// decrypt: the row is left out of the rows and named with its code, as a
/// read of the present names it, never returned undecrypted.
///
/// ```text
/// alice ──note, bob a member, no delivery──► server ── t ── rewrite
/// bob ──read as of t──► [] + note (left out, with its code)
/// ```
#[test]
fn a_read_of_the_past_leaves_out_and_names_a_version_it_cannot_decrypt() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = alice(&server);
        let bob = bob_reading_the_past(&server, false);
        let (space, row) = alices_note(&server, &alice);
        add_member(&server, &alice, space, account(0xb0));
        let then = a_moment_between_commits();
        rewrite(&server, &alice, row, "LATER-SECRET");

        let present = read(&server, &bob, &notes_of(space), json!({ "tier": "remote" }));
        let (rows, unreadable) = read(
            &server,
            &bob,
            &notes_of(space),
            json!({ "tier": "remote", "as_of_ms": then }),
        );
        assert!(rows.is_empty(), "{rows:?}");
        assert_eq!(unreadable.len(), 1, "{unreadable:?}");
        assert_eq!(unreadable[0].0, row);
        assert_eq!(
            unreadable, present.1,
            "named as a read of the present names it"
        );
    });
}
