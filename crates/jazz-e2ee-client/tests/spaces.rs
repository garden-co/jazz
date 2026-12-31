//! Spaces on a device against a real authority with the system tables
//! (`E2EE_PROTOCOL.md` §3.2, §3.3, §4.2, §4.3, §5.4): a space is created by
//! the first encrypted write, its keys are acquired from the rows the
//! server holds, never built by the test, and what a read cannot open is
//! settled into the reports of §4.3.

mod common;
#[allow(dead_code)]
#[path = "../../jazz-e2ee/tests/common/mechanisms.rs"]
mod mechanisms;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use common::*;
use jazz::db::{Db, block_on};
use jazz::e2ee::{EncryptionSettings, UnreadableCode};
use jazz::ids::AuthorSubject;
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz_e2ee::protocol::ProtocolError;
use jazz_e2ee::protocol::content::KeyMark;
use jazz_e2ee::protocol::error::RefusalCode;
use jazz_e2ee::protocol::space::members::DELIVERY_BATCH;
use jazz_e2ee_client::{
    AccountStatus, ClientError, E2eeClient, MEMBER_LIMIT, MemoryStore, PrivateStore, Report,
    SpaceKeyState,
};

const SPACES: &str = "__e2ee_spaces";

/// Each space a sync served, with its key state or error.
type Synced = Vec<(jazz::e2ee::SpaceAddress, Result<SpaceKeyState, ClientError>)>;
const MEMBERS: &str = "__e2ee_members";

/// Runs `test` on its own thread; a hang fails after a minute, saying so.
fn within(test: impl FnOnce() + Send + 'static) {
    let (done, finished) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    match finished.recv_timeout(std::time::Duration::from_secs(60)) {
        Ok(()) => thread.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            thread.join().unwrap();
        }
        Err(_) => panic!(
            "the test did not finish in a minute: something waited for the server or a store forever"
        ),
    }
}

/// Alice's active device on `server`: her runtime and her client database.
struct Device {
    who: AuthorSubject,
    client: E2eeClient,
    db: Db,
    _link: Option<jazz::db::Upstream>,
    live: RefCell<Vec<jazz::db::SubscriptionStream>>,
}

fn device(server: &Db, who: AuthorSubject, store: MemoryStore, node: u8) -> Device {
    device_with_wire(server, who, store, node).0
}

fn device_with_wire(
    server: &Db,
    who: AuthorSubject,
    store: MemoryStore,
    node: u8,
) -> (Device, Rc<RefCell<Vec<u8>>>) {
    let settings = EncryptionSettings::default();
    let client = open_account(Rc::new(store), who, settings.clone(), None);
    let (db, link, wire) = recorded_session(&client, server, who, &settings, node, None);
    let device = Device {
        who,
        client,
        db,
        _link: Some(link),
        live: Default::default(),
    };
    (device, wire)
}

fn bob_with_failing_store(server: &Db) -> (Device, FaultyStore) {
    let settings = EncryptionSettings::default();
    let store = FaultyStore::default();
    let client = open_account(store.store(), account(0xb0), settings.clone(), None);
    let (db, link) = session(&client, server, account(0xb0), &settings, 2, None);
    let bob = Device {
        who: account(0xb0),
        client,
        db,
        _link: Some(link),
        live: Default::default(),
    };
    bob.activate(server);
    (bob, store)
}

impl Device {
    /// Verifies (and, the first time, founds) the account.
    fn activate(&self, server: &Db) {
        let status = drive(server, &[&self.db], self.client.ensure_account(&self.db));
        assert_eq!(status.unwrap(), AccountStatus::Active);
    }

    /// Starts pulling the notes into this device's replica.
    fn follow_notes(&self, server: &Db) {
        let prepared = self.db.prepare_query(&Query::from("notes")).unwrap();
        let stream = block_on(self.db.subscribe(&prepared, Default::default())).unwrap();
        self.live.borrow_mut().push(stream);
        pump(server, &self.db);
    }

    fn id(&self) -> String {
        account_id(self.who)
    }

    fn rotate(
        &self,
        server: &Db,
        address: &jazz::e2ee::SpaceAddress,
    ) -> Result<usize, ClientError> {
        drive(server, &[&self.db], self.client.rotate(&self.db, address))
    }

    fn acquire(
        &self,
        server: &Db,
        address: &jazz::e2ee::SpaceAddress,
    ) -> Result<SpaceKeyState, ClientError> {
        drive(server, &[&self.db], self.client.acquire(&self.db, address))
    }

    fn sync_spaces(
        &self,
        server: &Db,
        watch: &mut jazz_e2ee_client::SpaceWatch,
    ) -> Result<Synced, ClientError> {
        drive(
            server,
            &[&self.db],
            self.client.sync_spaces(&self.db, watch),
        )
    }
}

/// A project row and the creator's member row, accepted.
fn new_project(server: &Db, creator: &Device, name: &str) -> uuid::Uuid {
    let space = project(&creator.db, name);
    pump(server, &creator.db);
    add_member(server, creator, space, &creator.id());
    space
}

fn add_member(server: &Db, by: &Device, space: uuid::Uuid, account: &str) {
    let scope = jazz::db::block_on(by.db.table_identity("projects"))
        .unwrap()
        .unwrap()
        .0;
    let cells = BTreeMap::from([
        ("scopeId".to_owned(), Value::Uuid(scope)),
        ("identifier".to_owned(), Value::Uuid(space)),
        (
            "accountId".to_owned(),
            Value::Uuid(uuid::Uuid::parse_str(account).unwrap()),
        ),
    ]);
    block_on(by.db.insert(MEMBERS, cells, Default::default())).unwrap();
    pump(server, &by.db);
}

/// A note written through the host write path.
fn write_note(
    server: &Db,
    device: &Device,
    space: uuid::Uuid,
    body: &str,
) -> Result<jazz::db::WriteHandle, ClientError> {
    drive(
        server,
        &[&device.db],
        host_write(&device.client, &device.db, async || {
            device
                .db
                .insert("notes", note(space, body), Default::default())
                .await
        }),
    )
}

/// The notes of `space`, read through the host read path.
fn read_notes(
    server: &Db,
    device: &Device,
    space: uuid::Uuid,
) -> Result<Vec<jazz::db::CurrentRow>, ClientError> {
    let query = Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(space))));
    drive(
        server,
        &[&device.db],
        host_read(&device.client, &device.db, async || {
            let prepared = device.db.prepare_query(&query)?;
            device.db.all(&prepared, local()).await
        }),
    )
}

fn space_address(device: &Device, space: uuid::Uuid) -> jazz::e2ee::SpaceAddress {
    let scope = jazz::db::block_on(device.db.table_identity("projects"))
        .unwrap()
        .unwrap()
        .0;
    jazz::e2ee::SpaceAddress {
        scope_id: scope.to_string(),
        identifier: space.to_string(),
    }
}

/// The marks of this device's keys of `space`.
fn marks(device: &Device, space: uuid::Uuid) -> Vec<KeyMark> {
    let address = address(&device.db, space);
    device.client.with_held(|held| {
        held.roots_of(&address)
            .into_iter()
            .flat_map(|root| root.held().map(|(_, mark)| mark.clone()))
            .collect()
    })
}

/// Contract: alice's first encrypted write to a space she can update
/// creates the space in the same transaction: the server holds one root of
/// the address and the encrypted row, the root's key is alice's held key,
/// and plaintext reaches neither the server nor the wire. Once the root is
/// accepted the key stops being `unpublished`.
///
/// ```text
/// alice ──insert note──► hooks: NeedsKey ──► runtime: no root, prepare
///       ──insert note + root (one transaction)──► server
///       ◄──accepted── reconcile: the mark is cleared
/// ```
#[test]
fn a_first_encrypted_write_creates_its_space() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, wire) = device_with_wire(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");

        wire.borrow_mut().clear();
        write_note(&server, &alice, space, SECRET).unwrap();
        assert!(matches!(
            marks(&alice, space)[..],
            [KeyMark::Unpublished { .. }]
        ));
        // A second write before the creation settles seals under the same
        // key and stages no second root.
        write_note(&server, &alice, space, "second").unwrap();
        pump(&server, &alice.db);

        assert_eq!(count(&server, SPACES), 1);
        assert_eq!(count(&server, "notes"), 2);
        let wire = wire.borrow();
        assert!(contains(&wire, SPACES.as_bytes()), "the space root went up");
        assert!(!contains(&wire, SECRET.as_bytes()), "plaintext on the wire");
        drop(wire);
        for row in all(&server, Query::from("notes")).unwrap() {
            let Some(Value::Bytes(body)) = row.cell("body") else {
                panic!("the authority must hold a sealed body");
            };
            assert!(body.starts_with(b"JE2E"));
            assert!(!contains(&body, SECRET.as_bytes()));
        }
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(marks(&alice, space), [KeyMark::Published]);
        let rows = read_notes(&server, &alice, space).unwrap();
        assert_eq!(rows.len(), 2);
        assert!(
            rows.iter()
                .any(|row| row.cell("body") == Some(text(SECRET)))
        );
    });
}

/// A copy of `store` without its held keys: the same device, a device that
/// lost its keys.
fn without_held_keys(store: &MemoryStore) -> MemoryStore {
    let copy = MemoryStore::new();
    for scope in store.scopes() {
        for doc in block_on(store.list(&scope)).unwrap() {
            if doc.starts_with("held-") {
                continue;
            }
            let stored = block_on(store.load(&scope, &doc)).unwrap().unwrap();
            copy.overwrite(&scope, &doc, stored.bytes);
        }
    }
    copy
}

/// A space alice created with one note, on `server`; her store.
fn alice_with_a_note(server: &Db) -> (uuid::Uuid, MemoryStore) {
    let store = MemoryStore::new();
    let alice = device(server, account(0xa1), store.clone(), 1);
    alice.activate(server);
    let space = new_project(server, &alice, "plans");
    write_note(server, &alice, space, SECRET).unwrap();
    pump(server, &alice.db);
    drive(server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
    (space, store)
}

/// Alice adds Bob after rotating each room. While he waits for a delivery,
/// each acquisition reads the current epoch and checks his older deliveries once.
/// The authority's plan must seek to Bob's deliveries in this room for that second read.
#[test]
fn a_keyless_members_delivery_queries_stay_constant_across_rotations() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        bob.activate(&server);
        let table = jazz::tools::deployment::artifact::system_tables::SPACE_DELIVERIES;
        let [scope, room, recipient, epoch] =
            ["scopeId", "identifier", "recipientAccountId", "keyEpochId"]
                .map(|column| server.stored_column_for_test(table, column).1);
        let fallback_seek = format!(
            "USING INDEX {table}__ix({scope},{room},{recipient},{epoch}) ({scope}=? AND {room}=? AND {recipient}=?)"
        );
        let mut counts = Vec::new();
        for rotations in [1, 6] {
            let space = new_project(&server, &alice, "plans");
            write_note(&server, &alice, space, SECRET).unwrap();
            pump(&server, &alice.db);
            let address = space_address(&alice, space);
            for _ in 0..rotations {
                alice.rotate(&server, &address).unwrap();
            }
            add_member(&server, &alice, space, &bob.id());
            bob.client.take_delivery_reads();
            server.take_slow_queries();
            server.set_slow_query_threshold(Some(std::time::Duration::ZERO));
            let state = bob.acquire(&server, &address).unwrap();
            assert_eq!(state, SpaceKeyState::KeyPending);
            server.set_slow_query_threshold(None);
            let plans: Vec<_> = server
                .take_slow_queries()
                .0
                .into_iter()
                .filter(|query| query.table == table)
                .map(|query| query.plan)
                .collect();
            assert!(
                plans.iter().any(|plan| plan.contains(&fallback_seek)),
                "{plans:#?}"
            );
            counts.push(bob.client.take_delivery_reads().2);
        }
        assert_eq!(counts, [2, 2]);
    });
}

/// Alice rotates a deep space after adding enough members to require a
/// follow-up batch. The first transaction reads only the deliveries of the
/// outgoing version, and the follow-up only her own of the new one.
#[test]
fn rotation_and_follow_up_read_only_current_deliveries() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let space = new_project(&server, &alice, "plans");
    let address = space_address(&alice, space);
    write_note(&server, &alice, space, SECRET).unwrap();

    let add_accounts = |accounts: std::ops::RangeInclusive<u8>| {
        for seed in accounts {
            let member = device(&server, account(seed), MemoryStore::new(), seed);
            member.activate(&server);
            server_member(&server, &alice, space, &member.id());
        }
        pump(&server, &alice.db);
    };
    add_accounts(1..=49);
    for _ in 0..6 {
        assert_eq!(alice.rotate(&server, &address).unwrap(), 49);
    }
    add_accounts(50..=101);

    alice.client.take_delivery_reads();
    assert_eq!(alice.rotate(&server, &address).unwrap(), 100);
    // One current-epoch read for selection and one for acquisition.
    // Alice wrote the successor, so her acquisition reads no delivery rows.
    assert_eq!(alice.client.take_delivery_reads(), (49, 0, 2));
    // The follow-up batch reads only Alice's own deliveries of the new
    // version, to acquire it: none.
    assert_eq!(
        drive(
            &server,
            &[&alice.db],
            alice.client.finish_rotation_for_test(&alice.db, &address)
        )
        .unwrap(),
        1
    );
    assert_eq!(alice.client.take_delivery_reads(), (0, 0, 1));
}

/// Alice rotates for 101 other members. The follow-up transaction reads
/// only Alice's history and that of its one remaining recipient.
#[test]
fn rotation_follow_up_reads_only_the_accounts_it_uses() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();

    for seed in 1..=101 {
        let member = device(&server, account(seed), MemoryStore::new(), seed);
        member.activate(&server);
        server_member(&server, &alice, space, &member.id());
    }
    pump(&server, &alice.db);

    let address = space_address(&alice, space);
    alice.client.take_public_account_reads();
    assert_eq!(alice.rotate(&server, &address).unwrap(), 100);
    // Everyone for selection, and Alice for acquisition.
    assert_eq!(alice.client.take_public_account_reads(), 102 + 1);
    assert_eq!(
        drive(
            &server,
            &[&alice.db],
            alice.client.finish_rotation_for_test(&alice.db, &address)
        )
        .unwrap(),
        1
    );
    // Alice and the final recipient for the follow-up.
    assert_eq!(alice.client.take_public_account_reads(), 2);
}

/// Alice rotates for 101 other members, and her first try at the rest
/// fails because she is offline. Back online, the retry waits 2 s, as
/// after a first failure online, and then reads only Alice's history and
/// that of its one remaining recipient, as the rotator's own batch does:
/// not every member's, as the pass would.
#[test]
fn a_rotation_retry_reads_only_the_accounts_its_batch_uses() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();

    for seed in 1..=101 {
        let member = device(&server, account(seed), MemoryStore::new(), seed);
        member.activate(&server);
        server_member(&server, &alice, space, &member.id());
    }
    pump(&server, &alice.db);
    // The pass Alice owes for adding herself in the setup is served first,
    // so that only the rotation's rest is owed below.
    let mut setup = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
    alice.sync_spaces(&server, &mut setup).unwrap();
    drop(setup);

    let address = space_address(&alice, space);
    assert_eq!(alice.rotate(&server, &address).unwrap(), 100);
    let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
    alice.client.advance_settle_clock(std::time::Duration::ZERO);
    alice.client.set_online(false);
    // The rotation's own rows, seen once by the watch: their pass fails
    // offline, and the rest of the rotation is not tried offline.
    alice.sync_spaces(&server, &mut watch).unwrap();
    assert!(
        drive(
            &server,
            &[&alice.db],
            alice.client.finish_rotation_for_test(&alice.db, &address)
        )
        .is_err()
    );
    alice.client.set_online(true);
    alice
        .client
        .advance_settle_clock(std::time::Duration::from_secs(1));
    let early = alice.sync_spaces(&server, &mut watch).unwrap();
    assert!(early.is_empty(), "retried before its wait: {early:?}");
    alice
        .client
        .advance_settle_clock(std::time::Duration::from_secs(1));
    alice.client.take_public_account_reads();
    let synced = alice.sync_spaces(&server, &mut watch).unwrap();
    assert!(
        matches!(synced.as_slice(), [(at, Ok(SpaceKeyState::Held))] if *at == address),
        "{synced:?}"
    );
    // Alice for the sync's acquisition, then Alice and the final recipient
    // for the batch: the pass would read all 102.
    assert_eq!(alice.client.take_public_account_reads(), 1 + 2);
    assert!(alice.sync_spaces(&server, &mut watch).unwrap().is_empty());
}

/// Alice rotates for 101 other members, and every acquisition that must
/// precede the rest of her rotation fails. Each failure counts as a failed
/// attempt, and the app is told `delivery-failed` each time: the rest is
/// tried again 2 s later, then 4, 8, 16 and 32 s, each time when its retry
/// comes due and with nothing else syncing in, and the sixth failure in a
/// row leaves it to the pass of any holder. A restart then delivers the
/// rest: the startup sweep rebuilds it from the server's rows, not from the
/// list the give-up dropped. The test hooks read the pending rest and the
/// runtime's next wake, which no public API shows; the failure is injected,
/// as no real server fails a read on cue.
///
/// ```text
/// t=0    acquire fails (1) ── delivery-failed, retry in 2 s
/// t=2    acquire fails (2) ── delivery-failed, retry in 4 s
/// ...
/// t=62   acquire fails (6) ── delivery-failed, given up: nothing pending
/// alice restarts ──startup sweep: 1 delivery──► authority
/// ```
#[test]
fn a_rotation_whose_acquisition_keeps_failing_retries_then_gives_up() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let store = MemoryStore::new();
    let alice = device(&server, account(0xa1), store.clone(), 0xa1);
    alice.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();

    for seed in 1..=101 {
        let member = device(&server, account(seed), MemoryStore::new(), seed);
        member.activate(&server);
        server_member(&server, &alice, space, &member.id());
    }
    pump(&server, &alice.db);

    let address = space_address(&alice, space);
    assert_eq!(alice.rotate(&server, &address).unwrap(), 100);
    assert_eq!(
        alice.client.pending_rotation_for_test(&address).unwrap(),
        Some((0, None))
    );
    let epoch = all(&server, Query::from("__e2ee_space_successors"))
        .unwrap()
        .remove(0)
        .cell("epochId")
        .unwrap();
    let alice_id = alice.id();
    let sent_by_alice = || {
        all(
            &server,
            Query::from("__e2ee_space_deliveries")
                .filter(eq(col("keyEpochId"), lit(epoch.clone())))
                .filter(eq(
                    col("senderAccountId"),
                    lit(Value::Uuid(uuid::Uuid::parse_str(&alice_id).unwrap())),
                )),
        )
        .unwrap()
        .len()
    };
    let rotated = sent_by_alice();
    let seen = reports_of(&alice);
    let delivery_failures = || {
        seen.borrow()
            .iter()
            .filter(|report| {
                matches!(report, Report::DeliveryFailed { space, .. } if *space == address)
            })
            .count()
    };
    let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
    alice.client.advance_settle_clock(std::time::Duration::ZERO);
    alice.client.fail_acquisitions_for_test(6);
    let second = std::time::Duration::from_secs(1);

    // The first attempt, with the rotation's own rows.
    let synced = alice.sync_spaces(&server, &mut watch).unwrap();
    assert!(
        matches!(synced.as_slice(), [(at, Err(_))] if *at == address),
        "{synced:?}"
    );
    assert_eq!(delivery_failures(), 1, "delivery-failed after failure 1");
    for (failures, wait) in [(1, 2), (2, 4), (3, 8), (4, 16), (5, 32)] {
        let wait = std::time::Duration::from_secs(wait);
        assert_eq!(
            alice.client.pending_rotation_for_test(&address).unwrap(),
            Some((failures, Some(wait))),
            "after failure {failures}"
        );
        // The runtime is woken for the retry.
        assert_eq!(alice.client.next_rotation_retry_for_test(), Some(wait));
        alice.client.advance_settle_clock(wait - second);
        let early = alice.sync_spaces(&server, &mut watch).unwrap();
        assert!(early.is_empty(), "retried before its wait: {early:?}");
        alice.client.advance_settle_clock(second);
        let synced = alice.sync_spaces(&server, &mut watch).unwrap();
        assert!(
            matches!(synced.as_slice(), [(at, Err(_))] if *at == address),
            "attempt {}: {synced:?}",
            failures + 1
        );
        // Every failure is told, the sixth that gives up included.
        assert_eq!(
            delivery_failures(),
            usize::try_from(failures).unwrap() + 1,
            "delivery-failed after failure {}",
            failures + 1
        );
    }
    // The sixth failure gave up: nothing pending, and no retry to wake for.
    assert_eq!(
        alice.client.pending_rotation_for_test(&address).unwrap(),
        None
    );
    assert_eq!(alice.client.next_rotation_retry_for_test(), None);
    alice
        .client
        .advance_settle_clock(std::time::Duration::from_secs(64));
    assert!(alice.sync_spaces(&server, &mut watch).unwrap().is_empty());
    assert_eq!(delivery_failures(), 6);
    assert_eq!(
        sent_by_alice(),
        rotated,
        "nothing delivered before the restart"
    );

    // A restart resumes the rest from the server's rows.
    drop(watch);
    drop(alice);
    let alice = device(&server, account(0xa1), store, 0xa2);
    alice.activate(&server);
    let db = Rc::new(alice.db);
    start_runtime(&server, alice.client, &db);
    assert_eq!(sent_by_alice(), rotated + 1, "the member left got the rest");
}

/// Mallory, a member who holds the space's key, gets the new version in
/// the first batch of Alice's rotation and writes deliveries that do not
/// open to the members left for the follow-up. Alice's background pass
/// still delivers to each of them, since a rotator delivers to every
/// remaining member whether or not a delivery to it exists (protocol §3.5),
/// and they read the space.
///
/// ```text
/// alice ──successor + 100 deliveries (mallory first)──► authority
/// mallory ──junk deliveries to the 2 left over──────► authority
/// alice's background pass ──2 deliveries anyway─────► authority
/// the 2 ──acquire──► held
/// ```
#[test]
fn a_rotators_follow_up_delivers_past_another_members_junk_delivery() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();
    let address = space_address(&alice, space);
    // Mallory holds the current version, so the rotation picks her first.
    let mallory = device(&server, account(0xb0), MemoryStore::new(), 0xb0);
    mallory.activate(&server);
    add_member(&server, &alice, space, &mallory.id());
    assert_eq!(deliver(&server, &alice, &[&mallory], space), 1);
    let mut others = Vec::new();
    for seed in 1..=u8::try_from(DELIVERY_BATCH).unwrap() {
        let member = device(&server, account(seed), MemoryStore::new(), seed);
        member.activate(&server);
        server_member(&server, &alice, space, &member.id());
        others.push(member);
    }
    pump(&server, &alice.db);

    assert_eq!(alice.rotate(&server, &address).unwrap(), DELIVERY_BATCH);
    let successor = all(&server, Query::from("__e2ee_space_successors"))
        .unwrap()
        .remove(0);
    let epoch = successor.cell("epochId").unwrap();
    let delivered: Vec<Value> = all(
        &server,
        Query::from("__e2ee_space_deliveries").filter(eq(col("keyEpochId"), lit(epoch.clone()))),
    )
    .unwrap()
    .iter()
    .map(|row| row.cell("recipientAccountId").unwrap())
    .collect();
    let mallory_id = Value::Uuid(uuid::Uuid::parse_str(&mallory.id()).unwrap());
    assert!(delivered.contains(&mallory_id));
    let left: Vec<&Device> = others
        .iter()
        .filter(|member| {
            !delivered.contains(&Value::Uuid(uuid::Uuid::parse_str(&member.id()).unwrap()))
        })
        .collect();
    assert_eq!(left.len(), 1);
    mallory.follow_notes(&server);
    assert_eq!(
        mallory.acquire(&server, &address).unwrap(),
        SpaceKeyState::Held
    );
    for member in &left {
        junk_delivery(&mallory, member, space, epoch.clone());
    }
    pump(&server, &mallory.db);
    pump(&server, &alice.db);

    let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
    let synced = alice.sync_spaces(&server, &mut watch).unwrap();
    assert!(
        matches!(synced.as_slice(), [(at, Ok(SpaceKeyState::Held))] if *at == address),
        "{synced:?}"
    );
    for member in left {
        let from_alice = all(
            &server,
            Query::from("__e2ee_space_deliveries")
                .filter(eq(col("keyEpochId"), lit(epoch.clone())))
                .filter(eq(
                    col("recipientAccountId"),
                    lit(Value::Uuid(uuid::Uuid::parse_str(&member.id()).unwrap())),
                ))
                .filter(eq(
                    col("senderAccountId"),
                    lit(Value::Uuid(uuid::Uuid::parse_str(&alice.id()).unwrap())),
                )),
        )
        .unwrap();
        assert_eq!(from_alice.len(), 1, "alice delivered to {}", member.id());
        member.follow_notes(&server);
        assert_eq!(
            member.acquire(&server, &address).unwrap(),
            SpaceKeyState::Held
        );
    }
}

/// Alice rotates and restarts before her background batches run, so the
/// list of members left is gone. Mallory, who got the new version in the
/// first batch, writes a delivery that does not open to the member left.
/// On startup Alice's device, the signer of the current version's successor,
/// delivers again to every member lacking a delivery from her, whatever
/// others sent (protocol §3.5), and the member left reads the space.
///
/// ```text
/// alice ──successor + 100 deliveries (mallory first)──► authority
/// alice restarts (the rest was never sent)
/// mallory ──junk delivery to the 1 left over──► authority
/// alice's startup ──1 delivery anyway──► authority
/// the 1 ──acquire──► held
/// ```
#[test]
fn a_rotator_delivers_the_rest_after_a_restart_past_a_junk_delivery() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let store = MemoryStore::new();
    let alice = device(&server, account(0xa1), store.clone(), 0xa1);
    alice.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();
    let address = space_address(&alice, space);
    let mallory = device(&server, account(0xb0), MemoryStore::new(), 0xb0);
    mallory.activate(&server);
    add_member(&server, &alice, space, &mallory.id());
    assert_eq!(deliver(&server, &alice, &[&mallory], space), 1);
    let mut others = Vec::new();
    for seed in 1..=u8::try_from(DELIVERY_BATCH).unwrap() {
        let member = device(&server, account(seed), MemoryStore::new(), seed);
        member.activate(&server);
        server_member(&server, &alice, space, &member.id());
        others.push(member);
    }
    pump(&server, &alice.db);

    assert_eq!(alice.rotate(&server, &address).unwrap(), DELIVERY_BATCH);
    drop(alice);
    let epoch = all(&server, Query::from("__e2ee_space_successors"))
        .unwrap()
        .remove(0)
        .cell("epochId")
        .unwrap();
    let to = |member: &Device| Value::Uuid(uuid::Uuid::parse_str(&member.id()).unwrap());
    let delivered: Vec<Value> = all(
        &server,
        Query::from("__e2ee_space_deliveries").filter(eq(col("keyEpochId"), lit(epoch.clone()))),
    )
    .unwrap()
    .iter()
    .map(|row| row.cell("recipientAccountId").unwrap())
    .collect();
    let left: Vec<&Device> = others
        .iter()
        .filter(|member| !delivered.contains(&to(member)))
        .collect();
    assert_eq!(left.len(), 1);
    mallory.follow_notes(&server);
    assert_eq!(
        mallory.acquire(&server, &address).unwrap(),
        SpaceKeyState::Held
    );
    junk_delivery(&mallory, left[0], space, epoch.clone());
    pump(&server, &mallory.db);
    let sent_by = |who: &str| {
        all(
            &server,
            Query::from("__e2ee_space_deliveries")
                .filter(eq(col("keyEpochId"), lit(epoch.clone())))
                .filter(eq(
                    col("senderAccountId"),
                    lit(Value::Uuid(uuid::Uuid::parse_str(who).unwrap())),
                )),
        )
        .unwrap()
        .len()
    };
    // Mallory's startup: she holds the new version but did not sign its
    // successor, so she sends nothing more than her junk delivery.
    let mallory_id = mallory.id();
    let mallory_db = Rc::new(mallory.db);
    start_runtime(&server, mallory.client, &mallory_db);
    assert_eq!(sent_by(&mallory_id), 1);

    let alice = device(&server, account(0xa1), store, 0xa2);
    alice.activate(&server);
    let alice_id = alice.id();
    let before = sent_by(&alice_id);
    let db = Rc::new(alice.db);
    start_runtime(&server, alice.client, &db);
    let from_alice = all(
        &server,
        Query::from("__e2ee_space_deliveries")
            .filter(eq(col("keyEpochId"), lit(epoch.clone())))
            .filter(eq(col("recipientAccountId"), lit(to(left[0]))))
            .filter(eq(
                col("senderAccountId"),
                lit(Value::Uuid(uuid::Uuid::parse_str(&alice_id).unwrap())),
            )),
    )
    .unwrap();
    assert_eq!(from_alice.len(), 1, "alice delivered to the member left");
    // Only to the member left: the first batch already has hers.
    assert_eq!(sent_by(&alice_id), before + 1);
    left[0].follow_notes(&server);
    assert_eq!(
        left[0].acquire(&server, &address).unwrap(),
        SpaceKeyState::Held
    );
}

/// Starts a runtime for `client` and drives it until its startup work is
/// done, then stops it.
fn start_runtime(server: &Db, client: E2eeClient, db: &Rc<Db>) {
    let runtime = jazz_e2ee_client::host::runtime::Encryption::new(
        jazz_e2ee_client::host::runtime::Built {
            spaces: serde_json::json!({}),
            client: Rc::new(client),
            reports: Rc::default(),
        },
        Rc::new(jazz_e2ee_client::host::bridge::JsStore::default()),
        Rc::clone(db),
    );
    let mut idle = 0;
    drive(server, &[db], async {
        loop {
            runtime.drive();
            let state = runtime.state();
            assert!(state["error"].is_null(), "{state}");
            if state["status"] == "active" && state["stage"] == "idle" {
                idle += 1;
                if idle > 50 {
                    break;
                }
            }
            futures::pending!();
        }
    });
    runtime.stop();
}

/// Contract: the app's explicit delivery pass (`keysDeliver`) answers,
/// for each held space whose pass failed, the space and the reason, and
/// tells it `delivery-failed` as a pass the runtime runs itself does. A
/// failure is not only a count the app cannot explain.
///
/// ```text
/// alice holds "plans" ──keysDeliver, its pass fails──► { failed: 1,
///   failures: [{ space: plans, reason }] } + delivery-failed(plans)
/// ```
#[test]
fn an_explicit_delivery_answers_each_failed_space_with_its_reason() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        let seen = reports_of(&alice);
        let client = Rc::new(alice.client);
        let db = Rc::new(alice.db);
        let runtime = jazz_e2ee_client::host::runtime::Encryption::new(
            jazz_e2ee_client::host::runtime::Built {
                spaces: serde_json::json!({}),
                client: Rc::clone(&client),
                reports: Rc::default(),
            },
            Rc::new(jazz_e2ee_client::host::bridge::JsStore::default()),
            Rc::clone(&db),
        );
        let mut idle = 0;
        drive(&server, &[&db], async {
            while idle <= 50 {
                runtime.drive();
                let state = runtime.state();
                if state["status"] == "active" && state["stage"] == "idle" {
                    idle += 1;
                }
                futures::pending!();
            }
        });
        let before = seen.borrow().len();

        client.fail_passes_for_test(1);
        let call = runtime.call("keysDeliver".to_owned(), serde_json::Value::Null);
        let answer = drive(&server, &[&db], async {
            let mut call = call;
            loop {
                runtime.drive();
                let waker = futures::task::noop_waker();
                let mut context = std::task::Context::from_waker(&waker);
                if let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context) {
                    break answer;
                }
                futures::pending!();
            }
        })
        .unwrap();
        runtime.stop();

        assert_eq!(answer["delivered"], 0, "{answer}");
        assert_eq!(answer["failed"], 1, "{answer}");
        let failures = answer["failures"].as_array().unwrap();
        assert_eq!(failures.len(), 1, "{answer}");
        assert_eq!(failures[0]["space"]["scopeId"], address.scope_id.as_str());
        assert_eq!(failures[0]["space"]["id"], address.identifier.as_str());
        let reason = failures[0]["reason"].as_str().unwrap();
        // `"<code>: <message>"`, in the answer and the report alike.
        assert!(
            reason.starts_with("store: ") && reason.contains("pass failed for the test"),
            "{reason}"
        );
        let told: Vec<_> = seen.borrow()[before..]
            .iter()
            .filter_map(|report| match report {
                Report::DeliveryFailed { space, reason } => Some((space.clone(), reason.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(told.len(), 1, "{told:?}");
        assert_eq!(told[0].0, address);
        assert_eq!(told[0].1, reason, "the report's reason is the answer's");
    });
}

/// Contract: an explicit delivery pass that started online and waits for
/// the authority's read ends as soon as the runtime is told the link went
/// away: the app's call answers the space's offline failure at once, as a
/// pass that started offline does, instead of waiting for the next
/// connection, which the core keeps the read for. Meanwhile the runtime's
/// stage names the pass, not an earlier step of its loop.
///
/// ```text
/// alice holds "plans" ──keysDeliver──► pass reads the authority ┐ server silent
///   stage: "running the delivery pass the app asked for"         │
/// runtime: offline ──────────────────► { failed: 1, reason: "…offline" } ┘
/// ```
#[test]
fn an_explicit_delivery_waiting_for_the_authority_ends_when_the_link_goes_away() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        let client = Rc::new(alice.client);
        let db = Rc::new(alice.db);
        let runtime = jazz_e2ee_client::host::runtime::Encryption::new(
            jazz_e2ee_client::host::runtime::Built {
                spaces: serde_json::json!({}),
                client: Rc::clone(&client),
                reports: Rc::default(),
            },
            Rc::new(jazz_e2ee_client::host::bridge::JsStore::default()),
            Rc::clone(&db),
        );
        runtime.set_online(true);
        let mut idle = 0;
        drive(&server, &[&db], async {
            while idle <= 50 {
                runtime.drive();
                let state = runtime.state();
                if state["status"] == "active" && state["stage"] == "idle" {
                    idle += 1;
                }
                futures::pending!();
            }
        });

        // The server stops answering: only Alice's store runs from here.
        let mut call = runtime.call("keysDeliver".to_owned(), serde_json::Value::Null);
        let waker = futures::task::noop_waker();
        let mut context = std::task::Context::from_waker(&waker);
        for _ in 0..200 {
            runtime.drive();
            assert!(
                call.as_mut().poll(&mut context).is_pending(),
                "the pass needs the authority's read"
            );
            block_on(db.tick()).unwrap();
        }
        assert_eq!(
            runtime.state()["stage"],
            "running the delivery pass the app asked for"
        );

        runtime.set_online(false);
        runtime.drive();
        let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context) else {
            panic!("the pass still waits offline: {}", runtime.state());
        };
        let answer = answer.unwrap();
        runtime.stop();

        assert_eq!(answer["delivered"], 0, "{answer}");
        assert_eq!(answer["failed"], 1, "{answer}");
        let failures = answer["failures"].as_array().unwrap();
        assert_eq!(failures[0]["space"]["id"], address.identifier.as_str());
        let reason = failures[0]["reason"].as_str().unwrap();
        assert!(reason.contains("this client is offline"), "{reason}");
    });
}

/// Contract: after a reconnect the runtime checks the account again; when
/// the server goes silent before it answers and the client goes offline,
/// an explicit delivery called meanwhile still settles at once with offline
/// failures, instead of waiting behind the check for the next connection.
///
/// ```text
/// online, idle ── offline ── online: account check (server silent)
/// app: keysDeliver ── offline ──► { failed: 1, reason: "…offline" }
/// ```
#[test]
fn an_explicit_delivery_after_a_reconnect_whose_account_check_waits_ends_offline() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        let client = Rc::new(alice.client);
        let db = Rc::new(alice.db);
        let runtime = jazz_e2ee_client::host::runtime::Encryption::new(
            jazz_e2ee_client::host::runtime::Built {
                spaces: serde_json::json!({}),
                client: Rc::clone(&client),
                reports: Rc::default(),
            },
            Rc::new(jazz_e2ee_client::host::bridge::JsStore::default()),
            Rc::clone(&db),
        );
        runtime.set_online(true);
        let mut idle = 0;
        drive(&server, &[&db], async {
            while idle <= 50 {
                runtime.drive();
                let state = runtime.state();
                if state["status"] == "active" && state["stage"] == "idle" {
                    idle += 1;
                }
                futures::pending!();
            }
        });

        // The server stops answering: only Alice's store runs from here.
        // A link flap: offline, then online again; the loop re-verifies the
        // account, whose read now waits for a server that is silent.
        runtime.set_online(false);
        runtime.drive();
        runtime.set_online(true);
        for _ in 0..50 {
            runtime.drive();
            block_on(db.tick()).unwrap();
        }
        assert_eq!(runtime.state()["stage"], "verifying the account");
        let mut call = runtime.call("keysDeliver".to_owned(), serde_json::Value::Null);
        let waker = futures::task::noop_waker();
        let mut context = std::task::Context::from_waker(&waker);
        for _ in 0..200 {
            runtime.drive();
            assert!(
                call.as_mut().poll(&mut context).is_pending(),
                "the pass needs the authority's read"
            );
            block_on(db.tick()).unwrap();
        }

        runtime.set_online(false);
        runtime.drive();
        let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context) else {
            panic!("the pass still waits offline: {}", runtime.state());
        };
        let answer = answer.unwrap();
        runtime.stop();

        assert_eq!(answer["delivered"], 0, "{answer}");
        assert_eq!(answer["failed"], 1, "{answer}");
        let failures = answer["failures"].as_array().unwrap();
        assert_eq!(failures[0]["space"]["id"], address.identifier.as_str());
        let reason = failures[0]["reason"].as_str().unwrap();
        assert!(reason.contains("this client is offline"), "{reason}");
    });
}

/// Contract: an account check that went offline is retried after its
/// back-off only once the connection is back: still offline when it comes
/// due, it is not started (its read would wait for the connection inside
/// the loop), and a delivery the app asks for meanwhile settles at once
/// with offline failures.
///
/// ```text
/// flap: account check (server silent) ── offline ──► retry due in 250 ms
/// 600 ms later, still offline: app: keysDeliver ──► { failed: 1, reason: "…offline" }
/// ```
#[test]
fn an_account_check_due_while_offline_waits_for_the_connection() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        let client = Rc::new(alice.client);
        let db = Rc::new(alice.db);
        let runtime = jazz_e2ee_client::host::runtime::Encryption::new(
            jazz_e2ee_client::host::runtime::Built {
                spaces: serde_json::json!({}),
                client: Rc::clone(&client),
                reports: Rc::default(),
            },
            Rc::new(jazz_e2ee_client::host::bridge::JsStore::default()),
            Rc::clone(&db),
        );
        runtime.set_online(true);
        let mut idle = 0;
        drive(&server, &[&db], async {
            while idle <= 50 {
                runtime.drive();
                let state = runtime.state();
                if state["status"] == "active" && state["stage"] == "idle" {
                    idle += 1;
                }
                futures::pending!();
            }
        });

        // The server stops answering: only Alice's store runs from here.
        // A link flap: offline, then online again; the loop re-verifies the
        // account, whose read now waits for a server that is silent.
        runtime.set_online(false);
        runtime.drive();
        runtime.set_online(true);
        for _ in 0..50 {
            runtime.drive();
            block_on(db.tick()).unwrap();
        }
        assert_eq!(runtime.state()["stage"], "verifying the account");
        let mut call = runtime.call("keysDeliver".to_owned(), serde_json::Value::Null);
        let waker = futures::task::noop_waker();
        let mut context = std::task::Context::from_waker(&waker);
        for _ in 0..200 {
            runtime.drive();
            assert!(
                call.as_mut().poll(&mut context).is_pending(),
                "the pass needs the authority's read"
            );
            block_on(db.tick()).unwrap();
        }

        // The retry waits on the runtime clock, held from here.
        client.advance_settle_clock(std::time::Duration::ZERO);
        runtime.set_online(false);
        runtime.drive();
        let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context) else {
            panic!("the pass still waits offline: {}", runtime.state());
        };
        let _first = answer.unwrap();
        // Still offline: the check's retry (RETRY_FIRST, 250 ms) comes due.
        client.advance_settle_clock(std::time::Duration::from_millis(600));
        for _ in 0..50 {
            runtime.drive();
            block_on(db.tick()).unwrap();
        }
        let mut call = runtime.call("keysDeliver".to_owned(), serde_json::Value::Null);
        let mut answered = None;
        for _ in 0..200 {
            runtime.drive();
            if let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context) {
                answered = Some(answer);
                break;
            }
            block_on(db.tick()).unwrap();
        }
        let Some(answer) = answered else {
            panic!("a deliver() made offline waits: {}", runtime.state());
        };
        let answer = answer.unwrap();
        runtime.stop();

        assert_eq!(answer["delivered"], 0, "{answer}");
        assert_eq!(answer["failed"], 1, "{answer}");
        let failures = answer["failures"].as_array().unwrap();
        assert_eq!(failures[0]["space"]["id"], address.identifier.as_str());
        let reason = failures[0]["reason"].as_str().unwrap();
        assert!(reason.contains("this client is offline"), "{reason}");
    });
}

/// Contract: a link that comes back and drops again before the runtime
/// loop runs leaves its account check for the next connection: the app's
/// delivery, called meanwhile, settles at once with offline failures.
///
/// ```text
/// online, idle ── offline ── online ── offline (before the loop runs)
/// app: keysDeliver ──► { failed: 1, reason: "…offline" }
/// ```
#[test]
fn a_quick_flap_leaves_the_account_check_for_the_connection() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        let client = Rc::new(alice.client);
        let db = Rc::new(alice.db);
        let runtime = jazz_e2ee_client::host::runtime::Encryption::new(
            jazz_e2ee_client::host::runtime::Built {
                spaces: serde_json::json!({}),
                client: Rc::clone(&client),
                reports: Rc::default(),
            },
            Rc::new(jazz_e2ee_client::host::bridge::JsStore::default()),
            Rc::clone(&db),
        );
        runtime.set_online(true);
        let mut idle = 0;
        drive(&server, &[&db], async {
            while idle <= 50 {
                runtime.drive();
                let state = runtime.state();
                if state["status"] == "active" && state["stage"] == "idle" {
                    idle += 1;
                }
                futures::pending!();
            }
        });

        // The server stops answering: only Alice's store runs from here.
        // A link flap: offline, then online again; the loop re-verifies the
        // account, whose read now waits for a server that is silent.
        runtime.set_online(false);
        runtime.drive();
        runtime.set_online(true);
        runtime.set_online(false);
        for _ in 0..50 {
            runtime.drive();
            block_on(db.tick()).unwrap();
        }
        let mut call = runtime.call("keysDeliver".to_owned(), serde_json::Value::Null);
        let waker = futures::task::noop_waker();
        let mut context = std::task::Context::from_waker(&waker);
        // The call starts when first polled.
        let mut answered = None;
        for _ in 0..50 {
            if let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context) {
                answered = Some(answer);
                break;
            }
            runtime.drive();
            block_on(db.tick()).unwrap();
        }
        let Some(answer) = answered else {
            panic!("the pass still waits offline: {}", runtime.state());
        };
        let answer = answer.unwrap();
        runtime.stop();

        assert_eq!(answer["delivered"], 0, "{answer}");
        assert_eq!(answer["failed"], 1, "{answer}");
        let failures = answer["failures"].as_array().unwrap();
        assert_eq!(failures[0]["space"]["id"], address.identifier.as_str());
        let reason = failures[0]["reason"].as_str().unwrap();
        assert!(reason.contains("this client is offline"), "{reason}");
    });
}

/// Polls `step` while only `device`'s store runs (the server answers
/// nothing), checks it waits for the authority, then tells the client it
/// is offline and returns what the step settles with on its next poll.
fn offline_while_waiting<T>(device: &Device, step: impl std::future::Future<Output = T>) -> T {
    let mut step = std::pin::pin!(step);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..200 {
        assert!(
            step.as_mut().poll(&mut context).is_pending(),
            "the step needs the authority"
        );
        block_on(device.db.tick()).unwrap();
    }
    device.client.set_online(false);
    let std::task::Poll::Ready(outcome) = step.as_mut().poll(&mut context) else {
        panic!("the step still waits offline");
    };
    outcome
}

/// The error of a step that went offline, with its reason.
fn assert_offline<T: std::fmt::Debug>(outcome: Result<T, ClientError>) -> String {
    match outcome {
        Err(ClientError::Database(error)) if error.code == jazz::db::ErrorCode::NotObserved => {
            error.to_string()
        }
        other => panic!("expected an offline failure, got {other:?}"),
    }
}

/// Contract: acquiring a space's key waits for the authority's read of
/// its deliveries; going offline ends that wait with an offline failure,
/// and the step leaves no waker behind.
///
/// ```text
/// bob ──acquire──► (server silent) ── offline ──► NotObserved
/// ```
#[test]
fn acquiring_a_key_ends_when_the_link_goes_away() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        pump(&server, &bob.db);
        let address = space_address(&bob, space);

        let outcome = offline_while_waiting(&bob, bob.client.acquire(&bob.db, &address));
        let reason = assert_offline(outcome);
        assert!(reason.contains("this client is offline"), "{reason}");
        assert_eq!(bob.client.offline_waiters_for_test(), 0);

        // Back online, the same acquisition succeeds.
        bob.client.set_online(true);
        assert_eq!(bob.acquire(&server, &address).unwrap(), SpaceKeyState::Held);
        assert_eq!(bob.client.offline_waiters_for_test(), 0);
    });
}

/// Contract: a step that finishes online takes its waker out of the
/// client's offline waiters, so they do not grow with every step.
#[test]
fn finished_steps_leave_no_offline_waiters() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        for _ in 0..3 {
            deliver(&server, &alice, &[&bob], space);
        }
        assert_eq!(alice.client.offline_waiters_for_test(), 0);
    });
}

/// Contract: a delivery committed but not seen accepted when the client
/// goes offline fails with its own reason (same code as an offline
/// failure), reaches the authority with the next connection, and the next
/// pass delivers to no member twice.
///
/// ```text
/// alice ──deliver: commit──► (acceptance held) ── offline ──► "committed, but …"
/// online: the delivery lands ──► next pass delivers 0; bob holds the key
/// ```
#[test]
fn a_delivery_committed_offline_is_told_apart_and_never_made_twice() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        let before = count(&server, "__e2ee_space_deliveries");

        alice.client.hold_confirmations_for_test(true);
        let pass = deliver_for(&alice.client, &alice.db, &address);
        let mut pass = std::pin::pin!(pass);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..2_000 {
            if alice.client.confirmation_held_for_test() {
                break;
            }
            assert!(pass.as_mut().poll(&mut context).is_pending());
            block_on(alice.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        assert!(
            alice.client.confirmation_held_for_test(),
            "the pass committed"
        );
        alice.client.set_online(false);
        let std::task::Poll::Ready(outcome) = pass.as_mut().poll(&mut context) else {
            panic!("the pass still waits offline");
        };
        let reason = assert_offline(outcome);
        assert!(
            reason.contains("committed, but the authority's acceptance needs the link"),
            "{reason}"
        );
        assert_eq!(alice.client.offline_waiters_for_test(), 0);

        // The link comes back: the commit lands, once.
        alice.client.hold_confirmations_for_test(false);
        alice.client.set_online(true);
        pump(&server, &alice.db);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), before + 1);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 0);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), before + 1);
        pump(&server, &bob.db);
        assert_eq!(
            bob.acquire(&server, &space_address(&bob, space)).unwrap(),
            SpaceKeyState::Held
        );
    });
}

/// Contract: a rotation waits for the authority's reads and acceptance;
/// going offline ends the wait with an offline failure.
#[test]
fn a_rotation_ends_when_the_link_goes_away() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, _bob, space) = two_members(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        let address = space_address(&alice, space);

        let outcome = offline_while_waiting(&alice, alice.client.rotate(&alice.db, &address));
        assert_offline(outcome);
        assert_eq!(alice.client.offline_waiters_for_test(), 0);
    });
}

/// Contract: a rotation's rest, the members past its first batch, waits
/// for the authority batch by batch; going offline ends that wait with an
/// offline failure, both in a recovery rotation (which delivers its rest
/// before returning) and in the background rest of an ordinary one.
///
/// ```text
/// alice ──recovery: successor + first batch──► authority; she holds it
/// (server silent) rest batch ── offline ──► NotObserved, rest not written
/// online: ordinary rotation, rest kept ──► (server silent) rest ── offline ──► NotObserved
/// ```
#[test]
fn a_rotations_rest_ends_when_the_link_goes_away() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, _bob, space) = two_members(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        for seed in [0xc0, 0xd0] {
            let member = device(&server, account(seed), MemoryStore::new(), seed);
            member.activate(&server);
            server_member(&server, &alice, space, &member.id());
        }
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        // One member in each rotation's first batch: the other two are its
        // rest.
        alice.client.limit_rotation_first_batch_for_test(1);
        let deliveries = || count(&server, "__e2ee_space_deliveries");
        let before = deliveries();

        // The server answers until alice holds the recovery's version: only
        // the rest is left.
        let versions = marks(&alice, space).len();
        let recovery = alice.client.recover_rotation(&alice.db, &address);
        let mut recovery = std::pin::pin!(recovery);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..2_000 {
            assert!(recovery.as_mut().poll(&mut context).is_pending());
            if marks(&alice, space).len() > versions {
                break;
            }
            block_on(alice.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        assert!(
            marks(&alice, space).len() > versions,
            "alice holds the new version"
        );
        assert_eq!(deliveries(), before + 1);
        assert_offline(offline_while_waiting(&alice, recovery));
        pump(&server, &alice.db);
        assert_eq!(deliveries(), before + 1, "the rest is not written");

        // An ordinary rotation leaves its rest to the background.
        alice.client.set_online(true);
        assert_eq!(alice.rotate(&server, &address).unwrap(), 1);
        let before = deliveries();
        assert_offline(offline_while_waiting(
            &alice,
            alice.client.finish_rotation_for_test(&alice.db, &address),
        ));
        pump(&server, &alice.db);
        assert_eq!(deliveries(), before, "the rest is not written");
        assert_eq!(alice.client.offline_waiters_for_test(), 0);
    });
}

/// Contract: settling a creation whose root this device's store no longer
/// has asks the authority; going offline ends that wait, the creation
/// stays undecided (its key `unpublished`, never refused offline), and a
/// later reconcile online settles it.
///
/// ```text
/// alice ──note + root──► accepted   (her database is lost; restart)
/// alice ──reconcile: root not in her store (server silent) ── offline ──► still unpublished
/// online ──reconcile──► published
/// ```
#[test]
fn settling_a_creation_at_the_authority_ends_when_the_link_goes_away() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let store = MemoryStore::new();
        let alice = device(&server, account(0xa1), store.clone(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drop(alice);

        let alice = device(&server, account(0xa1), store, 2);
        alice.activate(&server);
        assert!(matches!(
            marks(&alice, space)[..],
            [KeyMark::Unpublished { .. }]
        ));
        offline_while_waiting(&alice, alice.client.reconcile(&alice.db)).unwrap();
        assert!(matches!(
            marks(&alice, space)[..],
            [KeyMark::Unpublished { .. }]
        ));
        assert_eq!(alice.client.offline_waiters_for_test(), 0);

        alice.client.set_online(true);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(marks(&alice, space), [KeyMark::Published]);
    });
}

/// Contract: a write-version check that failed offline leaves the space
/// marked (fail closed) and unevaluated, so the next online write checks
/// it again: a read that shows no rotation is needed clears the mark, and
/// no rotation is made.
///
/// ```text
/// bob ──check before a write (server silent) ── offline ──► marked, undecided
/// online: write ──read: no removal──► mark cleared, no successor
/// ```
#[test]
fn a_check_that_failed_offline_is_read_again_instead_of_rotating() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        pump(&server, &bob.db);
        let address = space_address(&bob, space);
        drive(&server, &[&bob.db], bob.client.acquire(&bob.db, &address)).unwrap();
        offline_while_waiting(&bob, bob.client.prepare_host_write(&bob.db, &address, None))
            .unwrap();
        assert!(bob.client.needs_rotation(&address).unwrap(), "fail closed");

        bob.client.set_online(true);
        assert!(
            drive(
                &server,
                &[&bob.db],
                bob.client.prepare_host_write(&bob.db, &address, None)
            )
            .unwrap()
        );
        pump(&server, &bob.db);
        assert_eq!(count(&server, "__e2ee_space_successors"), 0);
        assert!(!bob.client.needs_rotation(&address).unwrap());
    });
}

/// Contract: a rotation that committed, but whose new version this device
/// did not hold before going offline, keeps the space marked (fail closed);
/// the next online write reads the space again and, finding the rotation
/// made, clears the mark instead of rotating a second time.
///
/// ```text
/// alice removes bob ──write: rotate, commit (acceptance held) ── offline ──► marked
/// online: the successor lands ──write──► read: rotated already ──► no second successor
/// ```
#[test]
fn a_rotation_committed_offline_is_not_made_again() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        assert_eq!(deliver(&server, &alice, &[&bob, &carol], space), 2);
        // A watched space: a pass's evaluation of its mark is kept.
        let address = space_address(&alice, space);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        watch.use_space(&address);
        alice.sync_spaces(&server, &mut watch).unwrap();
        let member = all(&server, Query::from(MEMBERS))
            .unwrap()
            .into_iter()
            .find(|row| {
                row.cell("accountId")
                    == Some(Value::Uuid(uuid::Uuid::parse_str(&bob.id()).unwrap()))
            })
            .unwrap()
            .row_uuid();
        block_on(alice.db.delete(MEMBERS, member, Default::default())).unwrap();
        pump(&server, &alice.db);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert!(alice.client.needs_rotation(&address).unwrap());

        // The write rotates; the rotation commits and its acceptance is
        // held, then the client goes offline.
        alice.client.hold_confirmations_for_test(true);
        let write = alice.client.prepare_host_write(&alice.db, &address, None);
        let mut write = std::pin::pin!(write);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..2_000 {
            if alice.client.confirmation_held_for_test() {
                break;
            }
            assert!(write.as_mut().poll(&mut context).is_pending());
            block_on(alice.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        assert!(
            alice.client.confirmation_held_for_test(),
            "the rotation committed"
        );
        alice.client.set_online(false);
        let std::task::Poll::Ready(outcome) = write.as_mut().poll(&mut context) else {
            panic!("the write still waits offline");
        };
        outcome.unwrap();
        assert!(
            alice.client.needs_rotation(&address).unwrap(),
            "fail closed"
        );

        // The link comes back: the successor lands, once.
        alice.client.hold_confirmations_for_test(false);
        alice.client.set_online(true);
        pump(&server, &alice.db);
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
        assert!(
            drive(
                &server,
                &[&alice.db],
                alice.client.prepare_host_write(&alice.db, &address, None)
            )
            .unwrap()
        );
        pump(&server, &alice.db);
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
        assert!(!alice.client.needs_rotation(&address).unwrap());
    });
}

/// Contract: a repair batch waits for the authority; going offline ends
/// the repair (the next natural moment repairs), and a later repair online
/// rewrites the row.
#[test]
fn a_repair_ends_when_the_link_goes_away() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        offline_creators(&server, &alice, &bob, space);
        drive(&server, &[&bob.db], bob.client.reconcile(&bob.db)).unwrap();
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(deliver(&server, &bob, &[&alice], space), 1);
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        drive(
            &server,
            &[&alice.db],
            alice.client.acquire(&alice.db, &address),
        )
        .unwrap();
        // The space's write version is evaluated first, so the wait below is
        // the repair batch's.
        drive(
            &server,
            &[&alice.db],
            alice.client.prepare_host_write(&alice.db, &address, None),
        )
        .unwrap();

        let outcome = offline_while_waiting(&alice, alice.client.repair_space(&alice.db, &address));
        assert_eq!(outcome.unwrap(), 0);
        assert_eq!(alice.client.offline_waiters_for_test(), 0);

        alice.client.set_online(true);
        pump(&server, &alice.db);
        let repaired = drive(
            &server,
            &[&alice.db],
            alice.client.repair_space(&alice.db, &address),
        )
        .unwrap();
        // The abandoned batch wrote nothing; this one rewrites the row.
        assert_eq!(repaired, 1);
    });
}

/// Contract: checking a space's write version before a write waits for
/// the authority; going offline ends the check, which is reported failed
/// offline, and the write goes ahead under the current version.
#[test]
fn checking_a_write_version_ends_when_the_link_goes_away() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        pump(&server, &bob.db);
        let address = space_address(&bob, space);
        drive(&server, &[&bob.db], bob.client.acquire(&bob.db, &address)).unwrap();

        let reports = observe_reports(&bob.client);
        let outcome =
            offline_while_waiting(&bob, bob.client.prepare_host_write(&bob.db, &address, None));
        // The write goes ahead under the current version (protocol §3.5),
        // and the check is reported failed, offline.
        assert!(outcome.unwrap());
        let failed: Vec<String> = reports
            .borrow()
            .iter()
            .filter_map(|report| match report {
                Report::RotationCheckFailed { reason, .. } => Some(reason.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(failed.len(), 1, "{failed:?}");
        assert!(failed[0].contains("this client is offline"), "{failed:?}");
        assert_eq!(bob.client.offline_waiters_for_test(), 0);
    });
}

/// Alice rotates for eight other members. Selection reads everyone's
/// public history in one batch, and acquiring the new key reads hers.
#[test]
fn rotation_batches_its_initial_account_history_queries() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();

    for seed in 1..=8 {
        let member = device(&server, account(seed), MemoryStore::new(), seed);
        member.activate(&server);
        server_member(&server, &alice, space, &member.id());
    }
    pump(&server, &alice.db);

    alice.client.take_public_account_reads();
    server.take_slow_queries();
    server.set_slow_query_threshold(Some(std::time::Duration::ZERO));
    assert_eq!(
        alice
            .rotate(&server, &space_address(&alice, space))
            .unwrap(),
        8
    );
    server.set_slow_query_threshold(None);
    let root_queries: u64 = server
        .take_slow_queries()
        .0
        .into_iter()
        .filter(|query| query.table == "__e2ee_account_roots")
        .map(|query| query.runs)
        .sum();
    // Selection and acquisition read roots. The authority also checks
    // the account-root read set when it commits the rotation. Acquisition
    // resumes from where Alice last read her own roots: the table gained
    // the members' roots since, so the authority reads her result as of
    // then once more, instead of shipping her roots again.
    assert_eq!(root_queries, 4);
    assert_eq!(alice.client.take_public_account_reads(), 9 + 1);
}

/// Bob received the root key but had not opened it when Alice removed him
/// and rotated. Rejoining lets him recover the first note from his old
/// delivery while he still waits for a delivery of the new key.
#[test]
fn a_rejoining_member_opens_an_older_delivery_while_waiting_for_the_current_key() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        assert_eq!(deliver(&server, &alice, &[], space), 1);
        block_on(server.delete(MEMBERS, member_row(&server, &bob.id()), Default::default()))
            .unwrap();
        let address = space_address(&alice, space);
        alice.rotate(&server, &address).unwrap();
        write_note(&server, &alice, space, "while Bob was away").unwrap();
        pump(&server, &alice.db);
        server_member(&server, &alice, space, &bob.id());
        pump(&server, &bob.db);

        assert!(marks(&bob, space).is_empty());
        assert_eq!(
            bob.acquire(&server, &address).unwrap(),
            SpaceKeyState::KeyPending
        );
        assert_eq!(marks(&bob, space), [KeyMark::Published]);
        let rows = read_notes(&server, &bob, space).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cell("body"), Some(text(SECRET)));
    });
}

/// Contract: a device that lost its held keys gets the space's key back
/// from the rows the server holds (its own account envelope in the root),
/// whichever way it first needs it: a read that left rows out, an equality
/// query on a space it holds nothing of, or a write; the write stages no
/// second root.
///
/// ```text
/// alice (keys lost) ──read / eq query / write──► NeedsKey or missing epoch
///       ──ledger read: root, account histories──► chain, K₀ from her envelope
///       ──retry──► plaintext
/// ```
#[test]
fn a_lost_key_is_acquired_from_the_roots_own_envelope() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (space, store) = alice_with_a_note(&server);

        let alice = device(&server, account(0xa1), without_held_keys(&store), 2);
        alice.activate(&server);
        alice.follow_notes(&server);
        let rows = read_notes(&server, &alice, space).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cell("body"), Some(text(SECRET)));
        assert_eq!(marks(&alice, space), [KeyMark::Published]);

        let alice = device(&server, account(0xa1), without_held_keys(&store), 3);
        alice.activate(&server);
        alice.follow_notes(&server);
        let query = Query::from("notes")
            .filter(eq(col("projectId"), lit(Value::Uuid(space))))
            .filter(eq(col("body"), lit(text(SECRET))));
        let address = space_address(&alice, space);
        assert_eq!(
            alice.acquire(&server, &address).unwrap(),
            SpaceKeyState::Held
        );
        let found = drive(
            &server,
            &[&alice.db],
            host_read(&alice.client, &alice.db, async || {
                let prepared = alice.db.prepare_query(&query)?;
                alice.db.all(&prepared, local()).await
            }),
        )
        .unwrap();
        assert_eq!(found.len(), 1);

        let alice = device(&server, account(0xa1), without_held_keys(&store), 4);
        alice.activate(&server);
        alice.follow_notes(&server);
        write_note(&server, &alice, space, "second").unwrap();
        pump(&server, &alice.db);
        assert_eq!(count(&server, SPACES), 1, "no second root");
        assert_eq!(count(&server, "notes"), 2);
    });
}

fn reports_of(device: &Device) -> Rc<RefCell<Vec<Report>>> {
    observe_reports(&device.client)
}

fn codes(seen: &Rc<RefCell<Vec<Report>>>) -> Vec<(UnreadableCode, bool)> {
    seen.borrow()
        .iter()
        .filter_map(|report| match report {
            Report::Unreadable(u) => Some((u.code, u.id.is_some())),
            _ => None,
        })
        .collect()
}

/// Contract: a member of a space whose delivery has not arrived reads no
/// encrypted rows and sees the space `key-pending` once, however often it
/// reads, and a listener registered later is told the same; an account that
/// is not a member sees each row it cannot open `key-unavailable`.
///
/// ```text
/// alice ──space, note──► server ◄──read── bob (member, no delivery): key-pending
///                               ◄──read── carol (not a member): key-unavailable
/// ```
#[test]
fn a_member_without_a_delivery_sees_key_pending_once() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (space, store) = alice_with_a_note(&server);
        let alice = device(&server, account(0xa1), store, 5);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 6);
        bob.activate(&server);
        add_member(&server, &alice, space, &bob.id());
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);

        let bob_seen = reports_of(&bob);
        bob.follow_notes(&server);
        assert!(read_notes(&server, &bob, space).unwrap().is_empty());
        assert!(read_notes(&server, &bob, space).unwrap().is_empty());
        assert_eq!(codes(&bob_seen), [(UnreadableCode::KeyPending, false)]);
        assert_eq!(
            codes(&reports_of(&bob)),
            [(UnreadableCode::KeyPending, false)]
        );
        assert_eq!(
            bob.acquire(&server, &space_address(&bob, space)).unwrap(),
            SpaceKeyState::KeyPending
        );

        let carol_seen = reports_of(&carol);
        carol.follow_notes(&server);
        assert!(read_notes(&server, &carol, space).unwrap().is_empty());
        // One report per encrypted column of the one row (protocol §4.3).
        assert_eq!(
            codes(&carol_seen),
            [(UnreadableCode::KeyUnavailable, true); 4]
        );
    });
}

/// Alice holds both space keys. Bob belongs only to the second space.
/// A note stored there with its original ciphertext is stale for Alice
/// and unreadable for Bob. Restoring its original space restores the read.
///
/// ```text
/// Stored space    Alice                         Bob
/// other           reads with stale-space        key-pending → invalid-ciphertext
/// original        finds and reads the note
/// ```
#[test]
fn readers_of_a_moved_note_before_and_after_its_space_is_restored() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        alice.activate(&server);
        bob.activate(&server);
        let original = new_project(&server, &alice, "original");
        let other = new_project(&server, &alice, "other");
        let moved = write_note(&server, &alice, original, SECRET)
            .unwrap()
            .row_uuid();
        let control = write_note(&server, &alice, other, SECRET)
            .unwrap()
            .row_uuid();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        add_member(&server, &alice, other, &bob.id());

        // Set the fixture's stored coordinate directly so the same ciphertext
        // and equality token are read before and after restoring the coordinate.
        let set_stored_space = |space| {
            let patch = BTreeMap::from([("projectId".to_owned(), Value::Uuid(space))]);
            block_on(server.update("notes", moved, patch, Default::default())).unwrap();
        };
        set_stored_space(other);
        let alice_seen = reports_of(&alice);
        alice.follow_notes(&server);
        bob.follow_notes(&server);
        let in_space =
            |space| Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(space))));
        let matching = |space| in_space(space).filter(eq(col("body"), lit(text(SECRET))));
        let rows = read_notes(&server, &alice, other).unwrap();
        let stale = rows.iter().find(|r| r.row_uuid() == moved).unwrap();
        assert_eq!(stale.cell("body"), Some(text(SECRET)));
        let original_address = space_address(&alice, original);
        let reports = alice_seen.borrow();
        assert!(
            reports.iter().any(|report| {
                matches!(report, Report::Unreadable(u) if u.id == Some(moved)
                && u.column.as_deref() == Some("body")
                && u.space.as_ref() == Some(&original_address)
                && u.code == UnreadableCode::StaleSpace)
            }),
            "{reports:?}"
        );
        drop(reports);

        // Both notes have the same body. Only the correctly indexed note matches.
        let found = all(&alice.db, matching(other)).unwrap();
        assert_eq!(
            found.iter().map(|r| r.row_uuid()).collect::<Vec<_>>(),
            [control]
        );

        let query = postcard::to_allocvec(&in_space(other)).unwrap();
        let bob_read = || {
            block_on(
                bob.db
                    .all_serialized_query_reporting(&query, local(), None, None, None),
            )
            .unwrap()
        };
        let (before, missing) = bob_read();
        assert!(matches!(before, jazz::db::SerializedReadResult::Rows(rows) if rows.is_empty()));
        assert!(
            missing
                .iter()
                .any(|r| r.id == moved && r.code == "key-pending"),
            "{missing:?}"
        );

        assert_eq!(deliver(&server, &alice, &[&bob], other), 1);
        let rows = read_notes(&server, &bob, other).unwrap();
        assert_eq!(
            rows.iter().map(|r| r.row_uuid()).collect::<Vec<_>>(),
            [control]
        );
        let (_, unreadable) = bob_read();
        assert_eq!(unreadable.len(), 1, "{unreadable:?}");
        assert_eq!(unreadable[0].id, moved);
        assert_eq!(unreadable[0].code, "invalid-ciphertext");

        set_stored_space(original);
        pump(&server, &alice.db);
        let prepared = alice.db.prepare_query(&matching(original)).unwrap();
        let repaired = block_on(alice.db.all_strict(&prepared, local())).unwrap();
        assert_eq!(repaired.len(), 1);
        assert_eq!(repaired[0].row_uuid(), moved);
        assert_eq!(repaired[0].cell("body"), Some(text(SECRET)));
    });
}

/// Contract: settling what reads left out settles every space, even when
/// acquiring one fails: the others are reported, the failed space's
/// entries are kept for the next settle, and its error is returned.
///
/// ```text
/// bob reads notes of `first` (member, delivered) and `second` (not a member)
/// settle: first ──acquire: key save fails──✗ kept    second ──► key-unavailable
/// settle again (store healthy): first ──► key held
/// ```
#[test]
fn one_failed_space_does_not_drop_the_others_reports() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let mut spaces = [
            new_project(&server, &alice, "one"),
            new_project(&server, &alice, "two"),
        ];
        spaces.sort();
        let [first, second] = spaces;
        for space in spaces {
            write_note(&server, &alice, space, SECRET).unwrap();
        }
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();

        let (bob, store) = bob_with_failing_store(&server);
        add_member(&server, &alice, first, &bob.id());
        assert_eq!(deliver(&server, &alice, &[&bob], first), 1);

        let seen = reports_of(&bob);
        bob.follow_notes(&server);
        let prepared = bob.db.prepare_query(&Query::from("notes")).unwrap();
        assert!(block_on(bob.db.all(&prepared, local())).unwrap().is_empty());

        store.failing.set(true);
        let failed = drive(&server, &[&bob.db], bob.client.settle_reads(&bob.db));
        assert!(
            matches!(failed, Err(ClientError::Store(_))),
            "the failed space's error is returned: {failed:?}"
        );
        let unreadable: Vec<_> = seen
            .borrow()
            .iter()
            .filter_map(|report| match report {
                Report::Unreadable(u) => Some((u.code, u.space.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(
            unreadable,
            vec![
                (
                    UnreadableCode::KeyUnavailable,
                    Some(space_address(&bob, second))
                );
                4
            ],
            "the other space is settled"
        );

        store.failing.set(false);
        assert!(
            drive(&server, &[&bob.db], bob.client.settle_reads(&bob.db)).unwrap(),
            "the kept entries are settled on the next call"
        );
        assert_eq!(read_notes(&server, &bob, first).unwrap().len(), 1);
    });
}

/// Contract: a space whose acquisition keeps failing is not read at every
/// settle (the host loop settles at every turn): after its first failure it
/// is retried at once, after the next it waits, longer each time, keeping
/// its entries. A success ends the wait.
///
/// ```text
/// bob reads notes of `first` (member, delivered); the key save keeps failing
/// settle ×10 at once ──► first read twice (fail, retry, fail), then waits
/// store healthy, wait over ──► settled, key held
/// ```
#[test]
fn a_failing_space_is_not_read_at_every_settle() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let first = new_project(&server, &alice, "one");
        write_note(&server, &alice, first, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();

        let (bob, store) = bob_with_failing_store(&server);
        add_member(&server, &alice, first, &bob.id());
        assert_eq!(deliver(&server, &alice, &[&bob], first), 1);

        bob.follow_notes(&server);
        let prepared = bob.db.prepare_query(&Query::from("notes")).unwrap();
        assert!(block_on(bob.db.all(&prepared, local())).unwrap().is_empty());

        bob.client.advance_settle_clock(std::time::Duration::ZERO);
        store.failing.set(true);
        let before = store.saves.get();
        let settle = || drive(&server, &[&bob.db], bob.client.settle_reads(&bob.db));
        for _ in 0..10 {
            let _ = settle();
        }
        assert_eq!(
            store.saves.get() - before,
            2,
            "read once, retried once, then left to wait"
        );

        store.failing.set(false);
        bob.client
            .advance_settle_clock(std::time::Duration::from_millis(300));
        assert!(settle().unwrap(), "settled once the wait is over");
        assert_eq!(read_notes(&server, &bob, first).unwrap().len(), 1);
    });
}

/// Contract: while a space waits out its back-off, its rows are unresolved,
/// not absent: a host read of them leaves them out and reports them
/// missing without failing, their entries are kept, and a read of another
/// space neither drops them nor ends the wait.
///
/// ```text
/// bob reads notes of `first` (member, delivered); the key save keeps failing
/// read first ×2 ──► error (fail, retry, fail: now waiting)
/// read first ──► no rows, reported missing; nothing read
/// read second (not a member) ──► settled; first still waits, entries kept
/// store healthy, wait over ──► the kept entries settle, key held
/// ```
#[test]
fn a_backed_off_space_is_unresolved_not_absent() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let first = new_project(&server, &alice, "one");
        let second = new_project(&server, &alice, "two");
        for space in [first, second] {
            write_note(&server, &alice, space, SECRET).unwrap();
        }
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();

        let (bob, store) = bob_with_failing_store(&server);
        add_member(&server, &alice, first, &bob.id());
        assert_eq!(deliver(&server, &alice, &[&bob], first), 1);
        bob.follow_notes(&server);

        bob.client.advance_settle_clock(std::time::Duration::ZERO);
        store.failing.set(true);
        for _ in 0..2 {
            let failed = read_notes(&server, &bob, first);
            assert!(matches!(failed, Err(ClientError::Store(_))), "{failed:?}");
        }
        let saves = store.saves.get();

        // Only this read's reports count, not an earlier read's.
        bob.client.take_reports();
        let waiting = read_notes(&server, &bob, first);
        assert!(
            waiting.as_ref().is_ok_and(Vec::is_empty),
            "a backed-off space fails no read: {waiting:?}"
        );
        assert!(
            missing_key_of(&bob.client.take_reports(), &bob, first),
            "a backed-off space's rows are not silently left out"
        );

        assert!(read_notes(&server, &bob, second).unwrap().is_empty());
        let settle = || drive(&server, &[&bob.db], bob.client.settle_reads(&bob.db));
        assert!(!settle().unwrap(), "first still waits");
        assert_eq!(
            store.saves.get(),
            saves,
            "another space's read does not end first's wait"
        );

        store.failing.set(false);
        bob.client
            .advance_settle_clock(std::time::Duration::from_millis(300));
        assert!(
            settle().unwrap(),
            "the kept entries settle once the wait is over"
        );
        assert_eq!(read_notes(&server, &bob, first).unwrap().len(), 1);
    });
}

/// Whether the reports since the last look include a row of `space` left
/// out for want of a key.
fn missing_key_of(reports: &[Report], device: &Device, space: uuid::Uuid) -> bool {
    let address = space_address(device, space);
    reports
        .iter()
        .any(|report| matches!(report, Report::MissingKey { space, .. } if *space == address))
}

/// Contract: one backed-off space does not fail a host read of several:
/// the read returns the healthy spaces' rows and leaves the backed-off
/// space's rows out, reported missing and kept for a later settle, and no
/// read during the wait (of all spaces or of the other one) ends it.
///
/// ```text
/// bob is a member of `first` and `second`, both delivered
/// read second ──► key held, 1 row
/// key save fails; read first ×2 ──► error (fail, retry, fail: now waiting)
/// read all ──► second's row; first's reported missing; first not read
/// read second, read first ──► second's row; none; first still not read
/// store healthy, wait over ──► read all ──► both rows
/// ```
#[test]
fn a_backed_off_space_does_not_fail_a_read_of_the_others() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let first = new_project(&server, &alice, "one");
        let second = new_project(&server, &alice, "two");
        for space in [first, second] {
            write_note(&server, &alice, space, SECRET).unwrap();
        }
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();

        let (bob, store) = bob_with_failing_store(&server);
        for space in [first, second] {
            add_member(&server, &alice, space, &bob.id());
            assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        }
        bob.follow_notes(&server);

        let healthy = space_address(&bob, second);
        assert_eq!(bob.acquire(&server, &healthy).unwrap(), SpaceKeyState::Held);
        let first_notes =
            Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(first))));
        assert!(all(&bob.db, first_notes).unwrap().is_empty());
        bob.client.advance_settle_clock(std::time::Duration::ZERO);
        store.failing.set(true);
        for _ in 0..2 {
            let failed = drive(&server, &[&bob.db], bob.client.settle_reads(&bob.db));
            assert!(matches!(failed, Err(ClientError::Store(_))), "{failed:?}");
        }
        let saves = store.saves.get();

        let read_all = || {
            drive(
                &server,
                &[&bob.db],
                host_read(&bob.client, &bob.db, async || {
                    let prepared = bob.db.prepare_query(&Query::from("notes"))?;
                    bob.db.all(&prepared, local()).await
                }),
            )
        };
        // Only this read's reports count, not an earlier read's.
        bob.client.take_reports();
        let all = read_all();
        assert_eq!(
            all.as_ref().map(Vec::len).ok(),
            Some(1),
            "the healthy space's row is returned: {all:?}"
        );
        assert!(
            missing_key_of(&bob.client.take_reports(), &bob, first),
            "the backed-off space's row is reported missing"
        );
        assert_eq!(read_notes(&server, &bob, second).unwrap().len(), 1);
        assert!(read_notes(&server, &bob, first).unwrap().is_empty());
        assert_eq!(store.saves.get(), saves, "no read during the wait ends it");

        store.failing.set(false);
        bob.client
            .advance_settle_clock(std::time::Duration::from_millis(300));
        assert_eq!(read_all().unwrap().len(), 2, "both once the wait is over");
    });
}

/// Contract: a device that enrols again after its account was reset
/// forgets what was reported to the device it was: the listener is told
/// the withdrawal of its `key-pending`, a listener registered later is
/// told nothing, and the space it waited on is no longer watched.
///
/// ```text
/// carol ──space, alice a member (no delivery)──► alice's device 1: key-pending
/// alice's device 2 ──request, reset──► server
/// device 1 ──verify──► re-enrolled: withdrawn; nothing held; nothing watched
/// ```
#[test]
fn reenrolment_forgets_the_old_devices_reports() {
    within(|| {
        let settings = EncryptionSettings {
            allow_account_reset: true,
            ..Default::default()
        };
        let server = secure_authority_with(&settings, None);
        // A device under the reset settings.
        let reset_device = |who, node| {
            let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
            let (db, link) = session(&client, &server, who, &settings, node, None);
            Device {
                who,
                client,
                db,
                _link: Some(link),
                live: Default::default(),
            }
        };
        let first = reset_device(account(0xa1), 1);
        first.activate(&server);
        let carol = reset_device(account(0xc0), 2);
        carol.activate(&server);
        let space = new_project(&server, &carol, "plans");
        add_member(&server, &carol, space, &first.id());
        write_note(&server, &carol, space, SECRET).unwrap();
        pump(&server, &carol.db);

        let seen = reports_of(&first);
        let mut watch = drive(&server, &[&first.db], first.client.watch_spaces(&first.db)).unwrap();
        first.follow_notes(&server);
        assert!(read_notes(&server, &first, space).unwrap().is_empty());
        assert_eq!(codes(&seen), [(UnreadableCode::KeyPending, false)]);

        let second = reset_device(first.who, 3);
        assert_eq!(
            drive(
                &server,
                &[&second.db],
                second.client.ensure_account(&second.db)
            )
            .unwrap(),
            AccountStatus::AwaitingApproval
        );
        assert_eq!(
            drive(
                &server,
                &[&second.db],
                second.client.reset_account(&second.db)
            )
            .unwrap(),
            AccountStatus::Active
        );
        pump(&server, &first.db);
        assert_eq!(
            drive(
                &server,
                &[&first.db],
                first.client.ensure_account(&first.db)
            )
            .unwrap(),
            AccountStatus::Reenrolled
        );
        first.client.flush_reports();
        assert!(
            seen.borrow().iter().any(|report| matches!(
                report,
                Report::Withdrawn {
                    code: UnreadableCode::KeyPending,
                    ..
                }
            )),
            "{:?}",
            seen.borrow()
        );
        assert!(reports_of(&first).borrow().is_empty());
        let synced = first.sync_spaces(&server, &mut watch).unwrap();
        assert!(synced.is_empty(), "{synced:?}");
    });
}

/// Alice's database at `path`, not linked to any server.
fn offline_db(client: &E2eeClient, who: AuthorSubject, node: u8, path: &std::path::Path) -> Db {
    let config = jazz::db::DbConfig::new(
        secure_schema_with(&EncryptionSettings::default()),
        jazz::db::DbIdentity {
            node: jazz::ids::NodeUuid::from_bytes([node; 16]),
            author: who,
        },
    )
    .with_e2ee(client.hooks());
    let db = block_on(Db::open_at(config, path, jazz::db::FileOptions::default())).unwrap();
    assert!(jazz::db::block_on(client.prepare(&db)).unwrap());
    db
}

/// Contract: a creation whose outcome is unknown when the device restarts
/// is reconciled by its root, never by staging another. The key stays
/// `unpublished` until the authority accepts the root.
///
/// ```text
/// alice ──note + root (not uploaded)──► her store      (restart)
/// alice ──reconcile: root pending──► key unpublished; no second root
/// alice ──upload──► server accepts ──reconcile──► key published, one root
/// ```
#[test]
fn an_unknown_outcome_is_reconciled_after_a_restart() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alice.sqlite");
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let who = account(0xa1);
        let store = MemoryStore::new();
        let settings = EncryptionSettings::default();
        let space = {
            let client = open_account(Rc::new(store.clone()), who, settings.clone(), None);
            let (db, _link) = session(&client, &server, who, &settings, 1, Some(&path));
            let alice = Device {
                who,
                client,
                db,
                _link: Some(_link),
                live: Default::default(),
            };
            alice.activate(&server);
            let space = new_project(&server, &alice, "plans");
            // Written offline, with no turn of the connection: the root is
            // staged, not uploaded.
            alice.client.set_online(false);
            block_on(host_write(&alice.client, &alice.db, async || {
                alice
                    .db
                    .insert("notes", note(space, SECRET), Default::default())
                    .await
            }))
            .unwrap();
            assert_eq!(count(&server, SPACES), 0);
            space
        };

        let client = open_account(Rc::new(store), who, settings.clone(), None);
        let db = offline_db(&client, who, 1, &path);
        block_on(client.reconcile(&db)).unwrap();
        let alice = Device {
            who,
            client,
            db,
            _link: None,
            live: Default::default(),
        };
        assert!(matches!(
            marks(&alice, space)[..],
            [KeyMark::Unpublished { .. }]
        ));
        // A write while the creation is pending seals under its key and
        // stages no second root.
        alice.client.set_online(false);
        block_on(host_write(&alice.client, &alice.db, async || {
            alice
                .db
                .insert("notes", note(space, "again"), Default::default())
                .await
        }))
        .unwrap();
        alice.client.set_online(true);
        let _link = link_as(&alice.db, &server, who);
        pump(&server, &alice.db);
        alice.activate(&server);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(count(&server, SPACES), 1, "one root, never a second");
        assert_eq!(marks(&alice, space), [KeyMark::Published]);
    });
}

/// Contract: a member whose key the authority accepted, and who is removed
/// before anyone else has it, keeps it over a restart while removed: the
/// authority shows a space's root to its members only, so its absence then
/// says nothing. Added back, she writes under it, everyone reads it, and she
/// goes on after another restart.
///
/// ```text
/// carol ──note + root──► accepted; alice removes carol; carol restarts
/// carol ──reconcile──► no root shown, and no member row ──► undecided
/// alice adds carol ──► published ──► carol writes, alice reads
/// ```
#[test]
fn a_removed_creators_key_is_not_taken_for_refused() {
    within(|| {
        for again in [false, true] {
            let server = secure_authority_with(&EncryptionSettings::default(), None);
            let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
            alice.activate(&server);
            alice.follow_notes(&server);
            let store = MemoryStore::new();
            let opened = |node| {
                let carol = device(&server, account(0xc0), store.clone(), node);
                carol.activate(&server);
                carol.follow_notes(&server);
                carol
            };
            let carol = opened(3);
            let space = new_project(&server, &alice, "plans");
            add_member(&server, &alice, space, &carol.id());
            pump(&server, &carol.db);
            write_note(&server, &carol, space, "first").unwrap();
            pump(&server, &carol.db);
            assert_eq!((count(&server, SPACES), count(&server, "notes")), (1, 1));

            let member = member_row(&server, &carol.id());
            block_on(alice.db.delete(MEMBERS, member, Default::default())).unwrap();
            pump(&server, &alice.db);
            drop(carol);
            let mut carol = opened(4);
            drive(&server, &[&carol.db], carol.client.reconcile(&carol.db)).unwrap();
            assert!(matches!(
                marks(&carol, space)[..],
                [KeyMark::Unpublished { .. }]
            ));

            add_member(&server, &alice, space, &carol.id());
            pump(&server, &carol.db);
            if again {
                drop(carol);
                carol = opened(5);
            }
            write_note(&server, &carol, space, "second").unwrap();
            pump(&server, &carol.db);
            assert_eq!(marks(&carol, space), [KeyMark::Published]);
            deliver(&server, &carol, &[&alice], space);
            pump(&server, &alice.db);
            assert_eq!(read_notes(&server, &alice, space).unwrap().len(), 2);
            assert_eq!(count(&server, SPACES), 1);
        }
    });
}

/// Contract: a key whose root the authority never accepted counts as refused
/// once the authority shows its maker as a member without it, also if she was
/// removed meanwhile. She never writes under it again.
///
/// ```text
/// carol ──note + root, offline (lost)──► restart; alice removes carol
/// carol ──reconcile──► not shown as a member ──► undecided
/// alice adds carol ──► a member, and no root ──► refused; a new root
/// ```
#[test]
fn a_removed_creators_lost_key_is_refused_once_she_is_back() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        alice.follow_notes(&server);
        let store = MemoryStore::new();
        let carol = device(&server, account(0xc0), store.clone(), 3);
        carol.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &carol.id());
        pump(&server, &carol.db);
        carol.client.set_online(false);
        block_on(host_write(&carol.client, &carol.db, async || {
            let cells = note(space, "lost");
            carol.db.insert("notes", cells, Default::default()).await
        }))
        .unwrap();
        let member = member_row(&server, &carol.id());
        block_on(alice.db.delete(MEMBERS, member, Default::default())).unwrap();
        pump(&server, &alice.db);
        drop(carol);

        let carol = device(&server, account(0xc0), store, 4);
        carol.activate(&server);
        drive(&server, &[&carol.db], carol.client.reconcile(&carol.db)).unwrap();
        assert!(matches!(
            marks(&carol, space)[..],
            [KeyMark::Unpublished { .. }]
        ));
        add_member(&server, &alice, space, &carol.id());
        pump(&server, &carol.db);
        drive(&server, &[&carol.db], carol.client.reconcile(&carol.db)).unwrap();
        assert_eq!(marks(&carol, space), [KeyMark::Refused]);

        write_note(&server, &carol, space, "second").unwrap();
        pump(&server, &carol.db);
        assert_eq!((count(&server, SPACES), count(&server, "notes")), (1, 1));
        deliver(&server, &carol, &[&alice], space);
        pump(&server, &alice.db);
        assert_eq!(read_notes(&server, &alice, space).unwrap().len(), 1);
        drive(&server, &[&carol.db], carol.client.reconcile(&carol.db)).unwrap();
        let mut now = marks(&carol, space);
        now.sort_by_key(|mark| format!("{mark:?}"));
        assert_eq!(now, [KeyMark::Published, KeyMark::Refused]);
    });
}

/// Contract: a write takes as many round trips however many keys the device
/// made in other spaces it cannot settle yet, right after it opened, with a
/// known key and later. Those keys stay undecided until their space is used.
///
/// ```text
/// carol ──n first notes, her keys──► accepted; alice removes her from each
/// carol reopens ──note elsewhere──► as many trips for n = 0, 1, 20
/// ```
#[test]
fn a_write_does_not_wait_for_undecided_keys_of_other_spaces() {
    let trips = |undecided: usize| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let store = MemoryStore::new();
        let carol = device(&server, account(0xc0), store.clone(), 3);
        carol.activate(&server);
        let new_space = |carol: &Device| {
            let space = new_project(&server, &alice, "plans");
            add_member(&server, &alice, space, &carol.id());
            pump(&server, &carol.db);
            space
        };
        let known = new_space(&carol);
        write_note(&server, &carol, known, "known").unwrap();
        pump(&server, &carol.db);
        drive(&server, &[&carol.db], carol.client.reconcile(&carol.db)).unwrap();
        let fresh = [new_space(&carol), new_space(&carol)];
        let left: Vec<uuid::Uuid> = (0..undecided)
            .map(|_| {
                let space = new_space(&carol);
                write_note(&server, &carol, space, "first").unwrap();
                pump(&server, &carol.db);
                let hers = Value::Uuid(uuid::Uuid::parse_str(&carol.id()).unwrap());
                let member = Query::from(MEMBERS)
                    .filter(eq(col("identifier"), lit(Value::Uuid(space))))
                    .filter(eq(col("accountId"), lit(hers)));
                let member = all(&server, member).unwrap()[0].row_uuid();
                block_on(alice.db.delete(MEMBERS, member, Default::default())).unwrap();
                pump(&server, &alice.db);
                space
            })
            .collect();
        drop(carol);

        let carol = device(&server, account(0xc0), store, 4);
        carol.activate(&server);
        let trips = [fresh[0], known, fresh[1]].map(|space| {
            let mut write = Box::pin(host_write(&carol.client, &carol.db, async || {
                let cells = note(space, "new");
                carol.db.insert("notes", cells, Default::default()).await
            }));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            for trips in 0..2_000 {
                if let std::task::Poll::Ready(written) = write.as_mut().poll(&mut context) {
                    written.unwrap();
                    return trips;
                }
                block_on(carol.db.tick()).unwrap();
                block_on(server.tick()).unwrap();
            }
            panic!("the write did not finish");
        });
        for space in left {
            assert!(matches!(
                marks(&carol, space)[..],
                [KeyMark::Unpublished { .. }]
            ));
        }
        trips
    };
    within(move || {
        let none = trips(0);
        assert!(none[0] > 0);
        assert_eq!(trips(1), none);
        assert_eq!(trips(20), none);
    });
}

/// The test app with `projects` that only their owner updates: a member
/// who is not the owner may not create the space (R15).
fn owned_schema() -> jazz::schema::JazzSchema {
    owned_schema_with(allow_all())
}

/// [`owned_schema`] with `notes` as the policies of the notes.
fn owned_schema_with(notes: jazz::tools::TablePolicies) -> jazz::schema::JazzSchema {
    use jazz::tools::deployment::artifact::system_tables::{
        derive_e2ee_policies, with_e2ee_fragment,
    };
    use jazz::tools::{
        CmpOp, ColumnType, PolicyExpr, PolicyValue, SchemaBuilder, TableSchemaBuilder,
    };
    let owner = || PolicyExpr::Cmp {
        column: "ownerId".to_owned(),
        op: CmpOp::Eq,
        value: PolicyValue::SessionRef(vec!["user".to_owned()]),
    };
    let builder = SchemaBuilder::new().table(
        TableSchemaBuilder::new("projects")
            .column("name", ColumnType::Text)
            .column("ownerId", ColumnType::Uuid)
            .policies(allow_all().with_update(Some(owner()), PolicyExpr::True)),
    );
    let builder = builder
        .table(
            TableSchemaBuilder::new("notes")
                .fk_column("projectId", "projects")
                .column("title", ColumnType::Text)
                .column("body", ColumnType::Bytea)
                .nullable_column("__e2ee_eq_body", ColumnType::Bytea)
                .nullable_column("__e2ee_eq_note", ColumnType::Bytea)
                .column("note", ColumnType::Bytea)
                .column("attachment", ColumnType::Bytea)
                .column("rank", ColumnType::Bytea)
                .nullable_column("plainNote", ColumnType::Text)
                .policies(notes),
        )
        .table(
            TableSchemaBuilder::new("vaults")
                .column("label", ColumnType::Text)
                .column("secret", ColumnType::Bytea)
                .policies(allow_all()),
        );
    let mut schema = with_e2ee_fragment(&builder.build());
    for (table, policies) in derive_e2ee_policies(
        &schema,
        &declarations().tables,
        &EncryptionSettings::default(),
    )
    .unwrap()
    {
        schema.get_mut(&table).unwrap().policies = policies;
    }
    jazz::schema::JazzSchema::new(&schema).unwrap()
}

fn owned_device(server: &Db, who: AuthorSubject, store: MemoryStore, node: u8) -> Device {
    let client = open_account(Rc::new(store), who, EncryptionSettings::default(), None);
    let config = jazz::db::DbConfig::new(
        owned_schema(),
        jazz::db::DbIdentity {
            node: jazz::ids::NodeUuid::from_bytes([node; 16]),
            author: who,
        },
    )
    .with_e2ee(client.hooks());
    let db = block_on(Db::open(config)).unwrap();
    let (link, _wire) = link_as(&db, server, who);
    pump(server, &db);
    assert!(jazz::db::block_on(client.prepare(&db)).unwrap());
    Device {
        who,
        client,
        db,
        _link: Some(link),
        live: Default::default(),
    }
}

/// Bob watches a shared room before he has its key. Once he acquires it
/// he can evaluate rotations until the authority refuses his first attempt.
#[test]
fn only_an_eligible_holder_checks_the_mark_and_watches_public_successors() {
    within(|| {
        let server = block_on(Db::open(jazz::db::DbConfig::new(
            owned_schema(),
            identity(0),
        )))
        .unwrap();
        jazz::db::block_on(server.set_authority()).unwrap();
        let alice = owned_device(&server, account(0xa1), MemoryStore::new(), 1);
        let bob = owned_device(&server, account(0xb0), MemoryStore::new(), 2);
        alice.activate(&server);
        bob.activate(&server);
        let space = block_on(alice.db.insert(
            "projects",
            BTreeMap::from([
                ("name".to_owned(), text("plans")),
                (
                    "ownerId".to_owned(),
                    Value::Uuid(uuid::Uuid::parse_str(&alice.id()).unwrap()),
                ),
            ]),
            Default::default(),
        ))
        .unwrap()
        .row_uuid()
        .0;
        pump(&server, &alice.db);
        add_member(&server, &alice, space, &alice.id());
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        add_member(&server, &alice, space, &bob.id());
        let address = space_address(&bob, space);
        let mut watch = block_on(bob.client.watch_spaces(&bob.db)).unwrap();
        watch.use_space(&address);
        let sync = |watch: &mut jazz_e2ee_client::SpaceWatch| {
            for _ in 0..2 {
                bob.sync_spaces(&server, watch).unwrap();
                pump(&server, &bob.db);
            }
        };
        let watched = || bob.client.watched_member_accounts(&address);
        let successors = ("__e2ee_public_account_successors", alice.id());
        sync(&mut watch);
        assert!(watched().contains(&("__e2ee_account_roots", alice.id())));
        let before = bob.client.delivery_mark_checks();
        let deliveries = drive(&server, &[&bob.db], bob.client.deliver_keys(&bob.db)).unwrap();
        assert!(deliveries.is_empty());
        sync(&mut watch);
        assert_eq!(bob.client.delivery_mark_checks(), before, "Bob has no key");
        assert!(!watched().contains(&successors));
        assert!(watched().contains(&("__e2ee_account_roots", alice.id())));
        deliver(&server, &alice, &[&bob], space);
        sync(&mut watch);
        assert!(bob.client.delivery_mark_checks() > before);
        assert!(watched().contains(&successors));
        assert!(!watched().contains(&("__e2ee_account_keys", alice.id())));
        let dave = owned_device(&server, account(0xd0), MemoryStore::new(), 3);
        server_member(&server, &alice, space, &dave.id());
        sync(&mut watch);
        let daves_keys = ("__e2ee_account_keys", dave.id());
        assert!(watched().contains(&daves_keys));
        dave.activate(&server);
        sync(&mut watch);
        assert!(!watched().contains(&daves_keys));
        bob.rotate(&server, &address).unwrap_err();
        let refused = bob.client.delivery_mark_checks();
        deliver(&server, &bob, &[], space);
        sync(&mut watch);
        assert_eq!(bob.client.delivery_mark_checks(), refused);
        assert!(!watched().contains(&successors));
        assert!(watched().contains(&("__e2ee_account_roots", alice.id())));
    });
}

fn rotation_refusal_members() -> (Db, Device, Device, Device, uuid::Uuid) {
    let authority = block_on(Db::open(jazz::db::DbConfig::new(
        owned_schema(),
        identity(0),
    )))
    .unwrap();
    jazz::db::block_on(authority.set_authority()).unwrap();
    let server = authority;
    let alice = owned_device(&server, account(0xa1), MemoryStore::new(), 1);
    alice.activate(&server);
    let bob = owned_device(&server, account(0xb0), MemoryStore::new(), 2);
    bob.activate(&server);
    let carol = owned_device(&server, account(0xc0), MemoryStore::new(), 3);
    carol.activate(&server);
    let owner = Value::Uuid(uuid::Uuid::parse_str(&alice.id()).unwrap());
    let space = block_on(alice.db.insert(
        "projects",
        BTreeMap::from([
            ("name".to_owned(), text("plans")),
            ("ownerId".to_owned(), owner),
        ]),
        Default::default(),
    ))
    .unwrap()
    .row_uuid()
    .0;
    pump(&server, &alice.db);
    for member in [&alice, &bob, &carol] {
        add_member(&server, &alice, space, &member.id());
    }
    (server, alice, bob, carol, space)
}

/// Alice and bob, both members of one new project, both active, each
/// following the notes.
fn two_members(server: &Db) -> (Device, Device, uuid::Uuid) {
    let alice = device(server, account(0xa1), MemoryStore::new(), 1);
    alice.activate(server);
    let bob = device(server, account(0xb0), MemoryStore::new(), 2);
    bob.activate(server);
    let space = new_project(server, &alice, "plans");
    add_member(server, &alice, space, &bob.id());
    alice.follow_notes(server);
    bob.follow_notes(server);
    pump(server, &bob.db);
    (alice, bob, space)
}

/// Contract: when the server shows alice no root of a space (it has not
/// reached her, or is withheld) and bob's root is accepted first, alice's
/// creation is a lost creation: her key is marked `refused` once she sees
/// the space's root, and no write is ever sealed under it, so her next
/// write waits for bob's key (`key-pending`) instead of leaving rows no
/// member can open.
///
/// ```text
/// bob ──note + root R_b──► server      (alice's replica does not see it)
/// alice ──note + root R_a──► server    (R_a is the later root)
/// alice ──acquire──► chain root R_b: her key refused; write: key-pending
/// ```
#[test]
fn a_lost_creation_is_refused_and_never_written_under() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        write_note(&server, &bob, space, "bob").unwrap();
        pump(&server, &bob.db);
        assert_eq!(count(&server, SPACES), 1);

        // Alice, offline, does not know bob's root: she stages her own.
        alice.client.set_online(false);
        block_on(host_write(&alice.client, &alice.db, async || {
            alice
                .db
                .insert("notes", note(space, "alice"), Default::default())
                .await
        }))
        .unwrap();
        alice.client.set_online(true);
        pump(&server, &alice.db);
        assert_eq!(count(&server, SPACES), 2);

        let state = drive(
            &server,
            &[&alice.db, &bob.db],
            alice
                .client
                .acquire(&alice.db, &space_address(&alice, space)),
        )
        .unwrap();
        assert_eq!(state, SpaceKeyState::KeyPending);
        assert_eq!(marks(&alice, space), [KeyMark::Refused]);
        let error = match write_note(&server, &alice, space, "again") {
            Err(ClientError::Database(error)) => error,
            other => panic!("{other:?}"),
        };
        assert_eq!(error.reason, Some(jazz::db::Reason::KeyPending));
        assert_eq!(count(&server, "notes"), 2, "nothing was written");
    });
}

/// Contract: a root the server inserts that no account's device signed
/// (an earlier position, an invalid signature) never blocks a valid later
/// root: alice's creation is the space's root and her key is published.
///
/// ```text
/// server ──forged root (first position)──► alice's replica
/// alice ──note + root──► accepted; chain root = hers, the forgery ignored
/// ```
#[test]
fn a_forged_earlier_root_does_not_block_a_valid_root() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        let scope = jazz::db::block_on(alice.db.table_identity("projects"))
            .unwrap()
            .unwrap()
            .0;
        let id = |n: u8| Value::Uuid(uuid::Uuid::from_bytes([n; 16]));
        let forged = BTreeMap::from([
            ("scopeId".to_owned(), Value::Uuid(scope)),
            ("identifier".to_owned(), Value::Uuid(space)),
            (
                "creatorAccountId".to_owned(),
                Value::Uuid(uuid::Uuid::parse_str(&alice.id()).unwrap()),
            ),
            ("deviceId".to_owned(), id(1)),
            ("accountEpochId".to_owned(), id(2)),
            ("epochId".to_owned(), id(3)),
            ("mechanism".to_owned(), text("forged")),
            ("version".to_owned(), Value::I64(1)),
            ("verification".to_owned(), Value::Bytes(vec![1; 8])),
            ("accountEnvelope".to_owned(), Value::Bytes(vec![2; 8])),
            ("signature".to_owned(), Value::Bytes(vec![3; 8])),
        ]);
        block_on(server.insert(SPACES, forged, Default::default())).unwrap();
        alice.follow_notes(&server);
        pump(&server, &alice.db);

        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(count(&server, SPACES), 2);
        assert_eq!(marks(&alice, space), [KeyMark::Published]);
        let rows = read_notes(&server, &alice, space).unwrap();
        assert_eq!(rows[0].cell("body"), Some(text(SECRET)));
    });
}

/// Contract: a server restored from an older copy cannot show alice's own
/// account at an earlier state when she reads a space: acquiring is
/// `stale-state`, so a key is never taken from a view in which a device she
/// removed is still active.
///
/// ```text
/// alice ──verify (cut c1)──► server (copy)   ──verify (cut c2)──► server
/// alice ──acquire──► restored copy (c1) ──✗ stale-state
/// ```
#[test]
fn acquiring_from_a_rolled_back_server_is_stale_state() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("server.sqlite");
        let old = dir.path().join("old.sqlite");
        let settings = EncryptionSettings::default();
        let who = account(0xa1);
        let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
        let (space, scope) = {
            let server = secure_authority_with(&settings, Some(&live));
            let (db, _link) = session(&client, &server, who, &settings, 1, None);
            drive(&server, &[&db], client.ensure_account(&db)).unwrap();
            (
                uuid::Uuid::new_v4(),
                jazz::db::block_on(db.table_identity("projects"))
                    .unwrap()
                    .unwrap()
                    .0,
            )
        };
        for suffix in ["", "-wal", "-shm"] {
            let source = format!("{}{suffix}", live.display());
            if std::path::Path::new(&source).exists() {
                std::fs::copy(&source, format!("{}{suffix}", old.display())).unwrap();
            }
        }
        {
            let server = secure_authority_with(&settings, Some(&live));
            let (db, _link) = session(&client, &server, who, &settings, 2, None);
            project(&db, "a later write");
            pump(&server, &db);
            drive(&server, &[&db], client.ensure_account(&db)).unwrap();
        }
        let restored = secure_authority_with(&settings, Some(&old));
        let (db, _link) = session(&client, &restored, who, &settings, 3, None);
        let address = jazz::e2ee::SpaceAddress {
            scope_id: scope.to_string(),
            identifier: space.to_string(),
        };
        let refused = drive(&restored, &[&db], client.acquire(&db, &address));
        assert!(
            matches!(
                refused,
                Err(ClientError::Protocol(
                    jazz_e2ee::protocol::ProtocolError::StaleState
                ))
            ),
            "{refused:?}"
        );
    });
}

/// Contract: a server restored from an older copy cannot show the author
/// of a space's root at an earlier state than this device verified (§6.3a):
/// once bob has read alice's account at a later cut, acquiring her space
/// from the restored copy is `stale-state`, so a key is never taken from a
/// view in which a device alice removed could still be active. Bob's own
/// account passes its floor on the same copy: his own space is acquired.
///
/// ```text
/// alice ──space A (root)──► server   bob ──space B (root)──► server (copy)
/// bob ──later write; acquire A (floor of alice at c2)──► server
/// bob ──acquire B──► restored copy: held
/// bob ──acquire A──► restored copy (alice at c1) ──✗ stale-state
/// ```
#[test]
fn acquiring_with_a_rolled_back_author_is_stale_state() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("server.sqlite");
        let old = dir.path().join("old.sqlite");
        let settings = EncryptionSettings::default();
        let (alice_id, bob) = {
            let server = secure_authority_with(&settings, Some(&live));
            let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
            alice.activate(&server);
            let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
            bob.activate(&server);
            let theirs = new_project(&server, &alice, "plans");
            add_member(&server, &alice, theirs, &bob.id());
            write_note(&server, &alice, theirs, SECRET).unwrap();
            pump(&server, &alice.db);
            let own = new_project(&server, &bob, "mine");
            write_note(&server, &bob, own, "bob's").unwrap();
            pump(&server, &bob.db);
            let theirs = space_address(&bob, theirs);
            let own = space_address(&bob, own);
            (alice.id(), (bob.who, bob.client, theirs, own))
        };
        let (who, client, theirs, own) = bob;
        for suffix in ["", "-wal", "-shm"] {
            let source = format!("{}{suffix}", live.display());
            if std::path::Path::new(&source).exists() {
                std::fs::copy(&source, format!("{}{suffix}", old.display())).unwrap();
            }
        }
        {
            let server = secure_authority_with(&settings, Some(&live));
            let (db, _link) = session(&client, &server, who, &settings, 3, None);
            project(&db, "a later write");
            pump(&server, &db);
            drive(&server, &[&db], client.acquire(&db, &theirs)).unwrap();
        }
        let floor = block_on(client.floor(&alice_id)).expect("alice's account is floored");

        let restored = secure_authority_with(&settings, Some(&old));
        let (db, _link) = session(&client, &restored, who, &settings, 4, None);
        let held = drive(&restored, &[&db], client.acquire(&db, &own));
        assert!(matches!(held, Ok(SpaceKeyState::Held)), "{held:?}");
        let refused = drive(&restored, &[&db], client.acquire(&db, &theirs));
        assert!(
            matches!(
                refused,
                Err(ClientError::Protocol(ProtocolError::StaleState))
            ),
            "{refused:?}"
        );
        assert_eq!(
            block_on(client.floor(&alice_id)),
            Some(floor),
            "the floor stays"
        );
    });
}

/// Bob's space watch picks up Alice's delivery and withdraws the report
/// left by his earlier read.
#[test]
fn watched_rows_acquire_and_withdraw_reports() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let events = reports_of(&bob);
        assert!(read_notes(&server, &bob, space).unwrap().is_empty());
        assert_eq!(codes(&events), [(UnreadableCode::KeyPending, false)]);

        let mut watch = block_on(bob.client.watch_spaces(&bob.db)).unwrap();
        bob.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        pump(&server, &bob.db);
        let results = bob.sync_spaces(&server, &mut watch).unwrap();
        assert!(
            results
                .iter()
                .any(|(_, state)| matches!(state, Ok(SpaceKeyState::Held))),
            "{results:?}"
        );
        assert!(events.borrow().iter().any(|report| matches!(
            report,
            Report::Withdrawn {
                code: UnreadableCode::KeyPending,
                ..
            }
        )));
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 1);
    });
}

/// Bob reads an encrypted note whose stored project has no root and sees
/// a space-pending report. His watch withdraws it when Alice creates the root.
///
/// ```text
/// bob ──read note in rootless project──► space-pending
/// alice ──write note + root──► server ──watch──► bob withdraws report
/// ```
#[test]
fn watching_a_new_space_withdraws_the_space_pending_report() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        let original = new_project(&server, &alice, "original");
        let note = write_note(&server, &alice, original, SECRET)
            .unwrap()
            .row_uuid();
        pump(&server, &alice.db);

        // Move the stored row without resealing so Bob sees ciphertext
        // in a project whose root has not been created yet.
        let patch = BTreeMap::from([("projectId".to_owned(), Value::Uuid(space))]);
        block_on(server.update("notes", note, patch, Default::default())).unwrap();
        pump(&server, &bob.db);

        let events = reports_of(&bob);
        assert!(read_notes(&server, &bob, space).unwrap().is_empty());
        let address = space_address(&bob, space);
        let reports = events.borrow();
        assert!(
            reports.iter().any(|report| matches!(
                report,
                Report::Unreadable(unreadable)
                    if unreadable.code == UnreadableCode::SpacePending
                        && unreadable.id.is_none()
                        && unreadable.space.as_ref() == Some(&address)
            )),
            "{reports:?}"
        );
        drop(reports);

        let mut watch = block_on(bob.client.watch_spaces(&bob.db)).unwrap();
        bob.sync_spaces(&server, &mut watch).unwrap();
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        let results = bob.sync_spaces(&server, &mut watch).unwrap();
        assert!(
            results
                .iter()
                .any(|(_, state)| matches!(state, Ok(SpaceKeyState::KeyPending))),
            "{results:?}"
        );
        assert!(events.borrow().iter().any(|report| matches!(
            report,
            Report::Withdrawn {
                code: UnreadableCode::SpacePending,
                ..
            }
        )));
    });
}

/// Contract: an equality-filtered read of a space that has no root yet is
/// refused, not answered with no rows: bob, a member, has no key to make
/// the value's token with, so the read fails `key-pending` for that space
/// (the refusal a binding acquires the key on).
///
/// ```text
/// bob ──notes where projectId = P and body = SECRET──► ✗ key-pending for P (no root yet)
/// ```
#[test]
fn an_equality_read_of_a_space_without_a_root_is_refused() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (_alice, bob, space) = two_members(&server);
        let query = Query::from("notes")
            .filter(eq(col("projectId"), lit(Value::Uuid(space))))
            .filter(eq(col("body"), lit(text(SECRET))));
        let refused = drive(
            &server,
            &[&bob.db],
            host_read(&bob.client, &bob.db, async || {
                let prepared = bob.db.prepare_query(&query)?;
                bob.db.all(&prepared, local()).await
            }),
        );
        match refused {
            Err(ClientError::Database(error)) => assert_eq!(
                jazz::e2ee::E2eeRefusal::of(&error),
                Some(jazz::e2ee::E2eeRefusal::NeedsKey {
                    space: space_address(&bob, space)
                }),
                "{error:?}"
            ),
            other => panic!("expected a key-pending refusal, got {other:?}"),
        }
    });
}

/// Contract: a creation the authority refused as a whole (root and note
/// together: neither exists on the server) is found refused after the
/// device restarts, from its own store: the key is `refused` and never
/// writes, and nothing stopped the next write from preparing a new root.
///
/// ```text
/// bob (not owner) ──note + root──► server ✗ refused, nothing stored
/// bob ──write──✗ space-pending      (restart) bob ──write──► reconciles, one new root
/// ```
#[test]
fn a_refused_creation_is_found_after_a_restart() {
    within(|| {
        let authority = block_on(Db::open(jazz::db::DbConfig::new(
            owned_schema(),
            identity(0),
        )))
        .unwrap();
        jazz::db::block_on(authority.set_authority()).unwrap();
        let server = authority;
        let alice = owned_device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let store = MemoryStore::new();
        let bob = owned_device(&server, account(0xb0), store.clone(), 2);
        bob.client.write_like_an_older_client_for_test();
        bob.activate(&server);
        let owner = Value::Uuid(uuid::Uuid::parse_str(&alice.id()).unwrap());
        let space = block_on(alice.db.insert(
            "projects",
            BTreeMap::from([
                ("name".to_owned(), text("plans")),
                ("ownerId".to_owned(), owner),
            ]),
            Default::default(),
        ))
        .unwrap()
        .row_uuid()
        .0;
        pump(&server, &alice.db);
        add_member(&server, &alice, space, &alice.id());
        add_member(&server, &alice, space, &bob.id());
        bob.follow_notes(&server);
        pump(&server, &bob.db);

        write_note(&server, &bob, space, SECRET).unwrap();
        pump(&server, &bob.db);
        pump(&server, &bob.db);
        assert_eq!((count(&server, SPACES), count(&server, "notes")), (0, 0));
        assert!(matches!(
            marks(&bob, space)[..],
            [KeyMark::Unpublished { .. }]
        ));
        // The refusal of the transaction that carried her root stops the
        // automatic path while the client runs: no second root is staged.
        let address = space_address(&bob, space);
        assert!(
            !drive(
                &server,
                &[&bob.db],
                bob.client.prepare_host_write(&bob.db, &address, None),
            )
            .unwrap()
        );
        let stopped = match write_note(&server, &bob, space, "again") {
            Err(ClientError::Database(error)) => error,
            other => panic!("{other:?}"),
        };
        assert_eq!(stopped.reason, Some(jazz::db::Reason::SpacePending));
        assert_eq!(marks(&bob, space), [KeyMark::Refused]);
        drop(bob);

        // After a restart no `reconcile` is called: the first write does it,
        // finds the old key refused, and makes one more attempt.
        let bob = owned_device(&server, account(0xb0), store, 3);
        bob.client.write_like_an_older_client_for_test();
        bob.activate(&server);
        bob.follow_notes(&server);
        write_note(&server, &bob, space, "again").unwrap();
        let mut now = marks(&bob, space);
        now.sort_by_key(|mark| format!("{mark:?}"));
        assert!(matches!(
            now[..],
            [KeyMark::Refused, KeyMark::Unpublished { .. }]
        ));
        // The authority refuses it too, and the automatic paths stop again.
        pump(&server, &bob.db);
        pump(&server, &bob.db);
        let address = space_address(&bob, space);
        assert!(
            !drive(
                &server,
                &[&bob.db],
                bob.client.prepare_host_write(&bob.db, &address, None),
            )
            .unwrap()
        );
        let stopped = match write_note(&server, &bob, space, "third") {
            Err(ClientError::Database(error)) => error,
            other => panic!("{other:?}"),
        };
        assert_eq!(stopped.reason, Some(jazz::db::Reason::SpacePending));
        assert_eq!((count(&server, SPACES), count(&server, "notes")), (0, 0));
    });
}

/// A root row of `space` that this client cannot decode: `version` is out
/// of its range (as a newer format's would be, or junk).
fn undecodable_root(server: &Db, by: &Device, space: uuid::Uuid, version: i64) {
    let scope = jazz::db::block_on(by.db.table_identity("projects"))
        .unwrap()
        .unwrap()
        .0;
    let id = |n: u8| Value::Uuid(uuid::Uuid::from_bytes([n; 16]));
    let cells = BTreeMap::from([
        ("scopeId".to_owned(), Value::Uuid(scope)),
        ("identifier".to_owned(), Value::Uuid(space)),
        (
            "creatorAccountId".to_owned(),
            Value::Uuid(uuid::Uuid::parse_str(&by.id()).unwrap()),
        ),
        ("deviceId".to_owned(), id(1)),
        ("accountEpochId".to_owned(), id(2)),
        ("epochId".to_owned(), id(3)),
        ("mechanism".to_owned(), text("newer")),
        ("version".to_owned(), Value::I64(version)),
        ("verification".to_owned(), Value::Bytes(vec![1; 8])),
        ("accountEnvelope".to_owned(), Value::Bytes(vec![2; 8])),
        ("signature".to_owned(), Value::Bytes(vec![3; 8])),
    ]);
    block_on(server.insert(SPACES, cells, Default::default())).unwrap();
}

/// Contract: a root this client cannot decode (junk, or a newer format's)
/// is not an absent root: the space reads `Incomplete`, no write creates a
/// competing root, and the space is reported unsupported, never
/// `space-pending`.
///
/// ```text
/// server ──root with an undecodable version──► alice (member)
/// alice ──write──✗ (no creation)    alice ──acquire──► Incomplete
/// ```
#[test]
fn rows_this_client_cannot_read_are_not_an_absent_root() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        undecodable_root(&server, &alice, space, -1);
        undecodable_root(&server, &alice, space, 1 << 40);
        alice.follow_notes(&server);
        let events = reports_of(&alice);

        assert!(write_note(&server, &alice, space, SECRET).is_err());
        pump(&server, &alice.db);
        assert_eq!(count(&server, SPACES), 2, "no root of hers");
        assert_eq!(count(&server, "notes"), 0);
        assert!(marks(&alice, space).is_empty());
        let state = drive(
            &server,
            &[&alice.db],
            alice
                .client
                .acquire(&alice.db, &space_address(&alice, space)),
        )
        .unwrap();
        assert_eq!(state, SpaceKeyState::Incomplete);
        assert!(
            codes(&events)
                .iter()
                .all(|(code, _)| *code != UnreadableCode::SpacePending)
        );
    });
}

/// Contract: a read that shows no root of a space whose key this device
/// holds (the server hides the root rows) never gets a second root when
/// alice attempts another encrypted write.
///
/// ```text
/// alice (holds K₀) ──write──► server has hidden the root ✗ no root staged
/// ```
#[test]
fn a_hidden_root_does_not_get_a_second_root() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("server.sqlite");
        let old = dir.path().join("old.sqlite");
        let settings = EncryptionSettings::default();
        let store = MemoryStore::new();
        let space = {
            let server = secure_authority_with(&settings, Some(&live));
            let alice = device(&server, account(0xa1), store.clone(), 1);
            alice.activate(&server);
            let space = new_project(&server, &alice, "plans");
            pump(&server, &alice.db);
            for suffix in ["", "-wal", "-shm"] {
                let source = format!("{}{suffix}", live.display());
                if std::path::Path::new(&source).exists() {
                    std::fs::copy(&source, format!("{}{suffix}", old.display())).unwrap();
                }
            }
            write_note(&server, &alice, space, SECRET).unwrap();
            pump(&server, &alice.db);
            drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
            assert_eq!(marks(&alice, space), [KeyMark::Published]);
            space
        };

        // The server she reaches now shows no root of the space.
        let hiding = secure_authority_with(&settings, Some(&old));
        assert_eq!(count(&hiding, SPACES), 0);
        let alice = device(&hiding, account(0xa1), store, 2);
        alice.activate(&hiding);
        let address = space_address(&alice, space);
        assert!(
            !drive(
                &hiding,
                &[&alice.db],
                alice.client.prepare_host_write(&alice.db, &address, None),
            )
            .unwrap()
        );
        pump(&hiding, &alice.db);
        assert_eq!(count(&hiding, SPACES), 0, "no second root");
        assert_eq!(marks(&alice, space), [KeyMark::Published]);
    });
}

/// Contract: a creation is settled `refused` only after the authority
/// shows its root absent, never because this device's own store has no
/// record of it: a store that lost the commit (a fresh database) must not
/// mark an accepted root's key refused for good, and a root that never
/// reached the authority is refused once the authority is asked.
///
/// ```text
/// alice ──note + root──► accepted   (her database is lost; restart)
/// alice ──reconcile: root not in her store, in the authority's──► published
/// alice ──note + root, offline (lost)──► reconcile: absent there ──► refused
/// ```
#[test]
fn a_creation_is_settled_from_the_authority_not_the_local_store() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let store = MemoryStore::new();
        let alice = device(&server, account(0xa1), store.clone(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        assert_eq!(count(&server, SPACES), 1);
        drop(alice);

        let alice = device(&server, account(0xa1), store.clone(), 2);
        alice.activate(&server);
        assert!(matches!(
            marks(&alice, space)[..],
            [KeyMark::Unpublished { .. }]
        ));
        // The first write of the run reconciles by itself.
        write_note(&server, &alice, space, "after").unwrap();
        assert_eq!(marks(&alice, space), [KeyMark::Published]);
        pump(&server, &alice.db);
        assert_eq!(count(&server, SPACES), 1);

        // A second space whose creation never reached the authority.
        let other = new_project(&server, &alice, "later");
        alice.client.set_online(false);
        block_on(host_write(&alice.client, &alice.db, async || {
            alice
                .db
                .insert("notes", note(other, "lost"), Default::default())
                .await
        }))
        .unwrap();
        alice.client.set_online(true);
        drop(alice);
        let alice = device(&server, account(0xa1), store, 3);
        alice.activate(&server);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(marks(&alice, other), [KeyMark::Refused]);
        assert_eq!(marks(&alice, space), [KeyMark::Published]);
    });
}

/// Contract: reports that no longer hold are withdrawn, per row too: when
/// carol, who was not a member and saw each row `key-unavailable`, becomes
/// a member, those reports are withdrawn (a late listener is not told
/// them) and the space is `key-pending`.
#[test]
fn per_row_reports_are_withdrawn_when_they_no_longer_hold() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (space, store) = alice_with_a_note(&server);
        let alice = device(&server, account(0xa1), store, 5);
        alice.activate(&server);
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        carol.follow_notes(&server);
        let seen = reports_of(&carol);
        assert!(read_notes(&server, &carol, space).unwrap().is_empty());
        assert_eq!(codes(&seen), [(UnreadableCode::KeyUnavailable, true); 4]);

        add_member(&server, &alice, space, &carol.id());
        pump(&server, &carol.db);
        assert!(read_notes(&server, &carol, space).unwrap().is_empty());
        let withdrawn = seen
            .borrow()
            .iter()
            .filter(|report| {
                matches!(
                    report,
                    Report::Withdrawn {
                        id: Some(_),
                        code: UnreadableCode::KeyUnavailable,
                        ..
                    }
                )
            })
            .count();
        assert_eq!(withdrawn, 4);
        assert_eq!(
            codes(&reports_of(&carol)),
            [(UnreadableCode::KeyPending, false)],
            "a late listener is told only what still holds"
        );
    });
}

/// Contract: through the host path (the database call alone, then
/// `prepare_host_write` after a key failure), a write the database fails after
/// it staged the space's root leaves no creation: the next write does not
/// seal under that root's key, but stages a fresh root with itself.
///
/// ```text
/// host insert ──NeedsKey──► prepare_host_write: root R prepared
/// host insert (bad cell) ──stages R, core fails──► R dropped
/// host insert ──NeedsKey (R's key held back)──► prepare_host_write: R refused, root R' ──► note + R'
/// ```
#[test]
fn a_host_write_that_fails_after_staging_its_root_gets_a_fresh_root() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        // The root is staged with the write.
        alice.client.write_like_an_older_client_for_test();
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        let mut bad = note(space, SECRET);
        bad.insert("title".to_owned(), Value::I32(1));
        let first = block_on(alice.db.insert("notes", bad.clone(), Default::default()))
            .map(|_| ())
            .unwrap_err();
        let Some(jazz::e2ee::E2eeRefusal::NeedsKey { space: at }) =
            jazz::e2ee::E2eeRefusal::of(&first)
        else {
            panic!("the first write needs the space's key: {first:?}");
        };
        assert!(
            drive(
                &server,
                &[&alice.db],
                alice.client.prepare_host_write(&alice.db, &at, None)
            )
            .unwrap()
        );
        let failed = block_on(alice.db.insert("notes", bad, Default::default()))
            .map(|_| ())
            .unwrap_err();
        assert!(
            jazz::e2ee::E2eeRefusal::of(&failed).is_none(),
            "the database refused the write itself: {failed:?}"
        );

        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        assert_eq!(
            (count(&server, SPACES), count(&server, "notes")),
            (1, 1),
            "the note came with a root"
        );
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        // Roots are listed by ID, which is random: compare the marks as a set.
        let mut held = marks(&alice, space);
        held.sort_by_key(|mark| format!("{mark:?}"));
        assert_eq!(held, [KeyMark::Published, KeyMark::Refused]);
        let rows = read_notes(&server, &alice, space).unwrap();
        assert_eq!(rows.len(), 1);
    });
}

/// Contract: rows of an account's history that this client cannot decode
/// make that account's history odd, not the space incomplete: bob, a
/// member awaiting a delivery, still sees the space `key-pending`, not
/// `unsupported-format`, when alice's history holds a junk row.
#[test]
fn junk_in_an_account_history_does_not_make_the_space_incomplete() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (space, store) = alice_with_a_note(&server);
        let alice = device(&server, account(0xa1), store, 5);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 6);
        bob.activate(&server);
        add_member(&server, &alice, space, &bob.id());
        block_on(server.insert(
            "__e2ee_account_roots",
            BTreeMap::from([
                ("ledgerVersion".to_owned(), Value::I64(-1)),
                ("generation".to_owned(), Value::I64(0)),
                (
                    "accountId".to_owned(),
                    Value::Uuid(uuid::Uuid::parse_str(&alice.id()).unwrap()),
                ),
                ("deviceId".to_owned(), Value::Uuid(uuid::Uuid::new_v4())),
                ("epochId".to_owned(), Value::Uuid(uuid::Uuid::new_v4())),
                ("kind".to_owned(), text("app")),
            ]),
            Default::default(),
        ))
        .unwrap();
        bob.follow_notes(&server);
        let state = bob.acquire(&server, &space_address(&bob, space)).unwrap();
        assert_eq!(state, SpaceKeyState::KeyPending);
    });
}

/// Alice's space with one note, bob a member of it who has no key yet; both
/// active and following the notes.
fn shared_space(server: &Db) -> (Device, Device, uuid::Uuid) {
    let (alice, bob, space) = two_members(server);
    write_note(server, &alice, space, SECRET).unwrap();
    pump(server, &alice.db);
    drive(server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
    pump(server, &bob.db);
    (alice, bob, space)
}

fn deliver(server: &Db, holder: &Device, other: &[&Device], space: uuid::Uuid) -> usize {
    let mut dbs: Vec<&Db> = vec![&holder.db];
    dbs.extend(other.iter().map(|device| &device.db));
    drive(
        server,
        &dbs,
        deliver_for(&holder.client, &holder.db, &space_address(holder, space)),
    )
    .unwrap()
}

/// Alice starts an attachment, rotates the space key, then publishes. Its
/// body, optional metadata and stream all carry the epoch chosen at begin.
///
/// ```text
/// begin (root epoch) ──► rotate ──► push and finish ──► inspect the stored row
/// ```
#[test]
fn stream_metadata_keeps_the_epoch_chosen_before_pulling() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, _bob, space) = shared_space(&server);
        let db = &alice.db;
        let row = jazz::ids::RowUuid(uuid::Uuid::now_v7());
        let mut cells = note(space, "caption");
        let mut upload = drive(
            &server,
            &[db],
            host_write(&alice.client, db, async || {
                db.begin_streaming_value_upload_for(
                    jazz::db::StreamingMutationKind::Insert,
                    "notes",
                    row,
                    &mut cells,
                    "attachment",
                    &jazz::db::WriteTarget::Root,
                )
                .await
            }),
        )
        .unwrap();
        drive(
            &server,
            &[db],
            alice.client.rotate(db, &space_address(&alice, space)),
        )
        .unwrap();
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
        block_on(db.push_streaming_value_upload(&mut upload, b"contents")).unwrap();
        block_on(db.finish_streaming_value_upload(
            upload,
            jazz::db::StreamingMutationKind::Insert,
            "notes",
            row,
            cells,
            "attachment",
            Default::default(),
            None,
            None,
            None,
        ))
        .unwrap();
        pump(&server, db);
        let stored = all(&server, Query::from("notes"))
            .unwrap()
            .into_iter()
            .find(|note| note.row_uuid() == row)
            .unwrap();
        let root_epoch = all(&server, Query::from(SPACES)).unwrap()[0].cell("epochId");
        for name in ["attachment", "body", "note", "rank"] {
            let Some(Value::Bytes(bytes)) = stored.cell(name) else {
                panic!("missing stored {name}");
            };
            let record = jazz_e2ee::records::read_stored_record(&bytes).unwrap();
            assert_eq!(
                Some(Value::Uuid(uuid::Uuid::parse_str(record.epoch_id).unwrap())),
                root_epoch,
                "{name}"
            );
        }
    });
}

/// Alice can rotate her new project before its first encrypted write.
#[test]
fn explicit_rotation_of_a_space_without_a_key_writes_nothing() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        assert_eq!(
            drive(
                &server,
                &[&alice.db],
                alice
                    .client
                    .rotate(&alice.db, &space_address(&alice, space))
            )
            .unwrap(),
            0
        );
        assert_eq!(count(&server, SPACES), 0);
        assert_eq!(count(&server, "__e2ee_space_successors"), 0);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 0);
    });
}

/// Alice refuses to rotate when the server hides a root whose key she holds;
/// Bob sees no evidence of the root and gets the same zero as a keyless space.
///
/// ```text
/// alice ──write──► server creates root
/// server (copy before the write) ──no root──► alice: rotation-needs-key
///                               └──no root──► bob: zero deliveries
/// ```
#[test]
fn explicit_rotation_of_a_hidden_root_depends_on_held_key_evidence() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("server.sqlite");
        let old = dir.path().join("old.sqlite");
        let settings = EncryptionSettings::default();
        let alice_store = MemoryStore::new();
        let bob_store = MemoryStore::new();
        let space = {
            let server = secure_authority_with(&settings, Some(&live));
            let alice = device(&server, account(0xa1), alice_store.clone(), 1);
            alice.activate(&server);
            let bob = device(&server, account(0xb0), bob_store.clone(), 2);
            bob.activate(&server);
            let space = new_project(&server, &alice, "plans");
            add_member(&server, &alice, space, &bob.id());
            for suffix in ["", "-wal", "-shm"] {
                let source = format!("{}{suffix}", live.display());
                if std::path::Path::new(&source).exists() {
                    std::fs::copy(&source, format!("{}{suffix}", old.display())).unwrap();
                }
            }
            write_note(&server, &alice, space, SECRET).unwrap();
            pump(&server, &alice.db);
            drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
            assert_eq!(count(&server, SPACES), 1);
            assert_eq!(marks(&alice, space), [KeyMark::Published]);
            space
        };

        let hiding = secure_authority_with(&settings, Some(&old));
        assert_eq!(count(&hiding, SPACES), 0);
        let alice = device(&hiding, account(0xa1), alice_store, 3);
        alice.activate(&hiding);
        let address = space_address(&alice, space);
        let error = drive(
            &hiding,
            &[&alice.db],
            alice.client.rotate(&alice.db, &address),
        )
        .expect_err("Alice holds the key of the hidden root");
        let ClientError::Protocol(ProtocolError::Refused(code)) = error else {
            panic!("unexpected rotation error: {error}");
        };
        assert_eq!(code.code(), "rotation-needs-key");

        let bob = device(&hiding, account(0xb0), bob_store, 4);
        bob.activate(&hiding);
        assert!(marks(&bob, space).is_empty());
        assert_eq!(
            drive(&hiding, &[&bob.db], bob.client.rotate(&bob.db, &address)).unwrap(),
            0
        );
        assert_eq!(count(&hiding, "__e2ee_space_successors"), 0);
    });
}

/// Alice refuses to rotate when the server shows a root row she cannot decode.
#[test]
fn explicit_rotation_refuses_when_a_root_row_is_skipped() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        undecodable_root(&server, &alice, space, -1);
        assert!(marks(&alice, space).is_empty());
        let address = space_address(&alice, space);
        let error = alice
            .rotate(&server, &address)
            .expect_err("the skipped row could be the root");
        let ClientError::Protocol(ProtocolError::Refused(code)) = error else {
            panic!("unexpected rotation error: {error}");
        };
        assert_eq!(code.code(), "rotation-needs-key");
        assert_eq!(count(&server, "__e2ee_space_successors"), 0);
    });
}

/// Alice still rotates when the authority returns a delivery with an
/// undecodable envelope column for the current epoch: the row is skipped,
/// as any unreadable row is. Deliveries only order the first batch, and one
/// malformed row must not stop the rotation that protects a removal.
#[test]
fn rotation_skips_an_undecodable_current_delivery() {
    within(|| {
        let table = "__e2ee_space_deliveries";
        let settings = EncryptionSettings::default();
        let mut schema = secure_schema_with(&settings).public_schema().clone();
        // The normal schema cannot accept this row. Use a test schema to
        // exercise the client against an authority that supplies it anyway.
        let envelope = schema
            .get_mut(&table.into())
            .unwrap()
            .columns
            .columns
            .iter_mut()
            .find(|column| column.name.as_str() == "envelope")
            .unwrap();
        *envelope = envelope.clone().nullable();
        let schema = jazz::schema::JazzSchema::new(&schema).unwrap();
        let server = block_on(Db::open(jazz::db::DbConfig::new(
            schema.clone(),
            identity(0),
        )))
        .unwrap();
        block_on(server.set_authority()).unwrap();

        let who = account(0xa1);
        let client = open_account(Rc::new(MemoryStore::new()), who, settings, None);
        let config = jazz::db::DbConfig::new(
            schema,
            jazz::db::DbIdentity {
                author: who,
                ..identity(1)
            },
        )
        .with_e2ee(client.hooks());
        let db = block_on(Db::open(config)).unwrap();
        let (link, _) = link_as(&db, &server, who);
        pump(&server, &db);
        assert!(block_on(client.prepare(&db)).unwrap());
        let alice = Device {
            who,
            client,
            db,
            _link: Some(link),
            live: Default::default(),
        };
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);

        let root = all(&server, Query::from(SPACES)).unwrap().remove(0);
        let mut cells = BTreeMap::from([
            ("keyEpochId".to_owned(), root.cell("epochId").unwrap()),
            (
                "senderAccountId".to_owned(),
                root.cell("creatorAccountId").unwrap(),
            ),
            (
                "recipientAccountId".to_owned(),
                root.cell("creatorAccountId").unwrap(),
            ),
            (
                "recipientAccountEpochId".to_owned(),
                root.cell("accountEpochId").unwrap(),
            ),
        ]);
        for name in ["scopeId", "identifier"] {
            cells.insert(name.to_owned(), root.cell(name).unwrap());
        }
        block_on(server.insert(table, cells, Default::default())).unwrap();
        assert_eq!(
            alice
                .rotate(&server, &space_address(&alice, space))
                .unwrap(),
            0
        );
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
    });
}

/// Bob is a member, but Alice has yet to deliver the project's key to him.
#[test]
fn explicit_rotation_tells_a_member_to_wait_for_the_key() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (_alice, bob, space) = shared_space(&server);
        let error = bob
            .rotate(&server, &space_address(&bob, space))
            .unwrap_err();
        assert!(matches!(
            error,
            ClientError::Protocol(ProtocolError::Refused(RefusalCode::RotationNeedsKey))
        ));
        assert_eq!(
            error.to_string(),
            "This device does not hold the space's current key yet"
        );
        assert_eq!(count(&server, "__e2ee_space_successors"), 0);
    });
}

/// Bob keeps the key Alice delivered, but losing his membership prevents him from rotating.
#[test]
fn explicit_rotation_refuses_a_removed_member_who_holds_the_key() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        let address = space_address(&bob, space);
        assert_eq!(bob.acquire(&server, &address).unwrap(), SpaceKeyState::Held);
        block_on(
            alice
                .db
                .delete(MEMBERS, member_row(&server, &bob.id()), Default::default()),
        )
        .unwrap();
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        assert_eq!(count(&server, MEMBERS), 1, "only Alice is a member");
        // A fresh replica sees the removal. Bob's original replica can
        // still show his former member row alongside an invisible root.
        let (fresh, _link) = session(
            &bob.client,
            &server,
            bob.who,
            &EncryptionSettings::default(),
            3,
            None,
        );
        let refusal = |db| {
            let error = drive(&server, &[db], bob.client.rotate(db, &address)).unwrap_err();
            let ClientError::Protocol(error) = error else {
                panic!("unexpected error: {error}")
            };
            (error.code(), error.to_string())
        };
        let removed = (
            Some("not-a-member"),
            "Your account is not a member of this space".to_owned(),
        );
        assert_eq!(refusal(&fresh), removed);
        let original = refusal(&bob.db);
        assert!(
            original == removed
                || original
                    == (
                        Some("rotation-needs-key"),
                        "This device cannot confirm the space's key state".to_owned()
                    ),
            "{original:?}"
        );
        assert_eq!(count(&server, "__e2ee_space_successors"), 0);
    });
}

/// Alice's second device must be approved even when her project has no key yet.
#[test]
fn explicit_rotation_on_a_device_awaiting_approval_explains_why() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        let second = device(&server, alice.who, MemoryStore::new(), 2);
        let db = Rc::new(second.db);
        let runtime = jazz_e2ee_client::host::runtime::Encryption::new(
            jazz_e2ee_client::host::runtime::Built {
                spaces: serde_json::json!({}),
                client: Rc::new(second.client),
                reports: Rc::default(),
            },
            Rc::new(jazz_e2ee_client::host::bridge::JsStore::default()),
            Rc::clone(&db),
        );
        assert_eq!(
            drive(
                &server,
                &[&db],
                runtime.call("ready".into(), serde_json::json!({}))
            )
            .unwrap(),
            "awaiting-approval"
        );
        let args = serde_json::json!({ "table": "projects", "id": space.to_string() });
        assert_eq!(
            drive(&server, &[&db], runtime.call("keysRotate".into(), args)).unwrap_err(),
            "no-account: This device is waiting for approval"
        );
        assert_eq!(count(&server, SPACES), 0);
    });
}

/// Contract: alice and bob share a space end to end: alice's pass delivers
/// the current version to bob, who acquires it from the delivery row and
/// reads what alice wrote; a second pass writes nothing.
///
/// ```text
/// alice (holder) ──pass: bob lacks the version──► delivery ──► server
/// bob ──acquire (his sealing key opens it)──► reads alice's note
/// ```
#[test]
fn a_holder_delivers_the_current_version_to_a_new_member() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        assert!(read_notes(&server, &bob, space).unwrap().is_empty());
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);
        pump(&server, &bob.db);
        let rows = read_notes(&server, &bob, space).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cell("body"), Some(text(SECRET)));
        assert_eq!(deliver(&server, &alice, &[&bob], space), 0);
    });
}

/// Contract: two holders racing to deliver to the same new member produce
/// exactly one delivery: the first to commit wins, and the other, whose read
/// of the space's deliveries changed, reads again and stops.
///
/// ```text
/// alice, bob (holders) ──pass──┬──► delivery to carol (first)
///                              └──► conflict ──re-read──► nothing to do
/// ```
#[test]
fn two_holders_racing_write_exactly_one_delivery() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        deliver(&server, &alice, &[&bob], space);
        pump(&server, &bob.db);
        bob.acquire(&server, &space_address(&bob, space)).unwrap();
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        pump(&server, &bob.db);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);

        let (a, b) = drive(
            &server,
            &[&alice.db, &bob.db],
            futures::future::join(
                deliver_for(&alice.client, &alice.db, &space_address(&alice, space)),
                deliver_for(&bob.client, &bob.db, &space_address(&bob, space)),
            ),
        );
        assert_eq!(a.unwrap() + b.unwrap(), 1);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 2);
    });
}

/// Alice's pass sends Bob the root key. A rotation commits before the
/// pass reads its next batch, so that read verifies the newer chain.
///
/// ```text
/// delivery pass ──send root key──► pause ─────────────► read again
/// alice ────────────────────────────────rotate──► authority
/// ```
#[test]
fn a_delivery_pass_replays_a_chain_that_advances_between_batches() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let dbs = [&alice.db, &bob.db];
        let address = space_address(&alice, space);
        let before = alice.client.delivery_chain_replays();
        let mut pass = std::pin::pin!(deliver_for(&alice.client, &alice.db, &address));
        drive(&server, &dbs, async {
            futures::future::poll_fn(|cx| {
                if count(&server, "__e2ee_space_deliveries") == 1 {
                    return std::task::Poll::Ready(());
                }
                assert!(pass.as_mut().poll(cx).is_pending());
                std::task::Poll::Pending
            })
            .await;
            assert_eq!(alice.client.delivery_chain_replays() - before, 1);
            assert_eq!(alice.client.rotate(&alice.db, &address).await.unwrap(), 1);
        });
        assert_eq!(drive(&server, &dbs, pass).unwrap(), 1);
        assert_eq!(alice.client.delivery_chain_replays() - before, 2);
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 2);
    });
}

/// Once Alice has seen the project tombstone she can still write retained
/// notes where policy allows, without attempting a rotation of the deleted project.
#[test]
fn a_deleted_project_skips_automatic_rotation() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        deliver(&server, &alice, &[&bob], space);
        block_on(
            alice
                .db
                .delete(MEMBERS, member_row(&server, &bob.id()), Default::default()),
        )
        .unwrap();
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        deliver(&server, &alice, &[], space);
        assert!(alice.client.needs_rotation(&address).unwrap());
        block_on(
            alice
                .db
                .delete("projects", jazz::ids::RowUuid(space), Default::default()),
        )
        .unwrap();
        pump(&server, &alice.db);
        let events = reports_of(&alice);
        write_note(&server, &alice, space, "retained note").unwrap();
        pump(&server, &alice.db);
        assert_eq!(count(&server, "__e2ee_space_successors"), 0);
        assert!(
            events
                .borrow()
                .iter()
                .all(|report| !matches!(report, Report::RotationFailed { .. }))
        );
        assert!(
            alice.client.needs_rotation(&address).unwrap(),
            "restoring the row can resume rotation"
        );
    });
}

/// Contract: after bob's member row is deleted, the space needs rotation;
/// alice's next encrypted write rotates it first (a successor and a delivery
/// to carol, none to bob), and carol reads what alice writes under the new
/// version while bob, who keeps the old key, reads only the old rows.
///
/// ```text
/// alice ──delete bob's member row──► pass: needs rotation
/// alice ──write──► rotate (successor + delivery to carol) ──► note under K'
/// carol reads both notes;  bob reads only the first
/// ```
#[test]
fn removing_a_member_rotates_the_space_before_the_next_write() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        carol.follow_notes(&server);
        assert_eq!(deliver(&server, &alice, &[&bob, &carol], space), 2);
        pump(&server, &bob.db);
        pump(&server, &carol.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 1);
        assert_eq!(read_notes(&server, &carol, space).unwrap().len(), 1);

        let member = all(&server, Query::from(MEMBERS))
            .unwrap()
            .into_iter()
            .find(|row| {
                row.cell("accountId")
                    == Some(Value::Uuid(uuid::Uuid::parse_str(&bob.id()).unwrap()))
            })
            .unwrap()
            .row_uuid();
        block_on(alice.db.delete(MEMBERS, member, Default::default())).unwrap();
        pump(&server, &alice.db);
        assert_eq!(deliver(&server, &alice, &[], space), 0);
        assert!(
            alice
                .client
                .needs_rotation(&space_address(&alice, space))
                .unwrap()
        );

        write_note(&server, &alice, space, "after").unwrap();
        pump(&server, &alice.db);
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 3);
        assert!(
            !alice
                .client
                .needs_rotation(&space_address(&alice, space))
                .unwrap()
        );

        pump(&server, &carol.db);
        assert_eq!(read_notes(&server, &carol, space).unwrap().len(), 2);
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 1);
    });
}

/// Contract: removing a member is enough for the next write to rotate:
/// with no pass and no `rotate` called by the app, the remover's next write,
/// wrapped or a host's, is sealed under a new version that the removed
/// member never receives, and the queue of removals is served.
///
/// ```text
/// alice deletes bob's member row ──write──► pass: marked ─► rotate ─► note
/// bob reads only the note from before
/// ```
#[test]
fn a_removal_alone_rotates_the_space_before_the_next_write() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 1);

        let member = member_row(&server, &bob.id());
        block_on(alice.db.delete(MEMBERS, member, Default::default())).unwrap();
        assert_eq!(alice.client.pending_member_removals(), 1);

        write_note(&server, &alice, space, "after").unwrap();
        pump(&server, &alice.db);
        assert_eq!(
            count(&server, "__e2ee_space_successors"),
            1,
            "the write rotated first"
        );
        assert_eq!(alice.client.pending_member_removals(), 0);
        assert!(
            !alice
                .client
                .needs_rotation(&space_address(&alice, space))
                .unwrap()
        );

        pump(&server, &bob.db);
        assert_eq!(
            read_notes(&server, &bob, space).unwrap().len(),
            1,
            "the note after the removal is not under bob's version"
        );
    });
}

/// The member row of `account` in the server's members table.
fn member_row(server: &Db, account: &str) -> jazz::ids::RowUuid {
    all(server, Query::from(MEMBERS))
        .unwrap()
        .into_iter()
        .find(|row| {
            row.cell("accountId") == Some(Value::Uuid(uuid::Uuid::parse_str(account).unwrap()))
        })
        .unwrap()
        .row_uuid()
}

/// Alice has observed that Bob, who held her project's key, was removed.
fn observed_removal(server: &Db) -> (Device, uuid::Uuid) {
    let (alice, bob, space) = shared_space(server);
    assert_eq!(deliver(server, &alice, &[&bob], space), 1);
    block_on(server.delete(MEMBERS, member_row(server, &bob.id()), Default::default())).unwrap();
    pump(server, &alice.db);
    deliver(server, &alice, &[], space);
    assert!(
        alice
            .client
            .needs_rotation(&space_address(&alice, space))
            .unwrap()
    );
    (alice, space)
}

/// Regression for main's session-narrowed sync support (jazz#6356): a
/// replica keeps every member row of a space it delivers keys for, not
/// only its reader's own, so alice sees bob's removal by another device and
/// marks the space for rotation. Narrowed to her own member row, she would
/// never hear of it, and bob would keep reading new writes.
///
/// ```text
/// alice ──delivers to──► bob
/// another device ──removes bob──► server ──bob's row deleted──► alice
/// alice: needs_rotation ✓
/// ```
#[test]
fn a_member_removed_elsewhere_marks_the_space_for_rotation() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        let at = space_address(&alice, space);
        assert!(!alice.client.needs_rotation(&at).unwrap());
        block_on(server.delete(MEMBERS, member_row(&server, &bob.id()), Default::default()))
            .unwrap();
        pump(&server, &alice.db);
        deliver(&server, &alice, &[], space);
        assert!(
            alice.client.needs_rotation(&at).unwrap(),
            "alice learned of bob's removal and marks the space for rotation"
        );
    });
}

/// Read the ciphertext header at the authority to distinguish the old key
/// from the successor even though Alice can decrypt both.
fn note_epoch(server: &Db, note: &jazz::db::WriteHandle) -> Value {
    let query = Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(note.row_uuid().0))));
    let rows = all(server, query).unwrap();
    let Some(Value::Bytes(bytes)) = rows[0].cell("body") else {
        panic!("expected sealed note")
    };
    let epoch = jazz_e2ee::records::read_stored_record(&bytes)
        .unwrap()
        .epoch_id;
    Value::Uuid(epoch.parse().unwrap())
}

/// Alice writes offline after observing Bob's removal. The stored note uses
/// the root key and the next online write uses the successor.
#[test]
fn an_offline_write_after_an_observed_removal_uses_the_current_key() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, space) = observed_removal(&server);
        let root = all(&server, Query::from(SPACES)).unwrap()[0]
            .cell("epochId")
            .unwrap();
        alice.client.set_online(false);
        let offline = block_on(alice.db.insert(
            "notes",
            note(space, "offline"),
            Default::default(),
        ))
        .unwrap();
        assert_eq!(count(&server, "notes"), 1);
        alice.client.set_online(true);
        pump(&server, &alice.db);
        assert_eq!(note_epoch(&server, &offline), root);
        assert_eq!(count(&server, "__e2ee_space_successors"), 0);
        let online = write_note(&server, &alice, space, "online").unwrap();
        pump(&server, &alice.db);
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
        assert_ne!(note_epoch(&server, &online), root);
    });
}

/// Contract: a write granted the key it holds without an acquisition, as
/// when the rotation its space needs fails first, notices that another
/// runtime wiped the store before the grant: it fails closed, drops the
/// device's secrets, seals nothing and recreates nothing.
///
/// ```text
/// alice observes bob's removal (rotation pending)
/// another runtime of alice's device: wipe
/// alice writes; the rotation is cut off ──► Closed, no note sealed
/// ```
#[test]
fn a_write_granted_the_held_key_notices_a_wipe() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let store = MemoryStore::new();
        let alice = device(&server, account(0xa1), store.clone(), 1);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        alice.follow_notes(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        block_on(server.delete(MEMBERS, member_row(&server, &bob.id()), Default::default()))
            .unwrap();
        pump(&server, &alice.db);
        deliver(&server, &alice, &[], space);
        let address = space_address(&alice, space);
        assert!(alice.client.needs_rotation(&address).unwrap());
        let notes = count(&server, "notes");

        let other = open_account(
            Rc::new(store.clone()),
            alice.who,
            EncryptionSettings::default(),
            None,
        );
        block_on(other.wipe()).unwrap();
        alice.client.expire_next_rotation_for_test();
        let written = write_note(&server, &alice, space, "after the wipe");
        assert!(matches!(written, Err(ClientError::Closed)), "{written:?}");
        pump(&server, &alice.db);
        assert_eq!(count(&server, "notes"), notes, "nothing sealed");
        assert_eq!(count(&server, "__e2ee_space_successors"), 0);
        assert!(matches!(alice.client.device(), Err(ClientError::Closed)));
        assert!(store.scopes().is_empty(), "recreated");
    });
}

/// Contract: a write whose check of the space finds the version current,
/// with no rotation pending, is granted the key the device holds without
/// an acquisition, and notices that another runtime wiped the store
/// before the grant: it fails closed, drops the device's secrets, seals
/// nothing and recreates nothing. The space is watched, so the check
/// confirms the version it cached instead of reading the chain again.
///
/// ```text
/// alice watches her space (version cached); bob is added as a member
/// another runtime of alice's device: wipe
/// alice writes; the check finds the version current ──► Closed, no note
/// ```
#[test]
fn a_write_whose_check_finds_the_version_current_notices_a_wipe() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let store = MemoryStore::new();
        let alice = device(&server, account(0xa1), store.clone(), 1);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        watch.use_space(&address);
        alice.sync_spaces(&server, &mut watch).unwrap();
        // A member change: the next write checks the space again.
        add_member(&server, &alice, space, &bob.id());
        assert!(!alice.client.needs_rotation(&address).unwrap());
        let notes = count(&server, "notes");
        let checks = Rc::new(RefCell::new(0));
        alice.client.on_report({
            let checks = checks.clone();
            move |report| {
                if matches!(report, Report::RotationCheckFailed { .. }) {
                    *checks.borrow_mut() += 1;
                }
            }
        });

        let other = open_account(
            Rc::new(store.clone()),
            alice.who,
            EncryptionSettings::default(),
            None,
        );
        block_on(other.wipe()).unwrap();
        let written = write_note(&server, &alice, space, "after the wipe");
        assert!(matches!(written, Err(ClientError::Closed)), "{written:?}");
        assert_eq!(*checks.borrow(), 0, "the check ran and passed");
        pump(&server, &alice.db);
        assert_eq!(count(&server, "notes"), notes, "nothing sealed");
        assert!(matches!(alice.client.device(), Err(ClientError::Closed)));
        assert!(store.scopes().is_empty(), "recreated");
    });
}

/// How a host write falls back to the current key when its preparation
/// does not grant a retry.
#[derive(Debug, Clone, Copy)]
enum Fallback {
    /// The preparation is still running at the write's deadline.
    Deadline,
    /// The host asks for the current key itself (`retryWithCurrentKey`).
    HostEntry,
}

/// Alice observes bob's removal (rotation pending), another runtime of her
/// device wipes the store, and her host write falls back to the current
/// key by `fallback`: the write fails closed, her secrets are dropped,
/// nothing is sealed and nothing is recreated.
fn a_write_falling_back_to_the_current_key_notices_a_wipe(fallback: Fallback) {
    within(move || {
        use jazz_e2ee_client::host::bridge::JsStore;
        use jazz_e2ee_client::host::runtime::{Built, Encryption, WriteRetry};

        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let store = MemoryStore::new();
        let alice = device(&server, account(0xa1), store.clone(), 1);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        alice.follow_notes(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        block_on(server.delete(MEMBERS, member_row(&server, &bob.id()), Default::default()))
            .unwrap();
        pump(&server, &alice.db);
        deliver(&server, &alice, &[], space);
        let address = space_address(&alice, space);
        assert!(alice.client.needs_rotation(&address).unwrap());
        let notes = count(&server, "notes");

        let other = open_account(
            Rc::new(store.clone()),
            alice.who,
            EncryptionSettings::default(),
            None,
        );
        block_on(other.wipe()).unwrap();

        let Device {
            client, db, _link, ..
        } = alice;
        let (client, db) = (Rc::new(client), Rc::new(db));
        let runtime = Encryption::new(
            Built {
                spaces: serde_json::json!({}),
                client: client.clone(),
                reports: Rc::default(),
            },
            Rc::new(JsStore::default()),
            db.clone(),
        );
        let deadline = web_time::Instant::now() + std::time::Duration::from_millis(50);
        let parked = RefCell::new(Vec::new());
        let answer = match fallback {
            Fallback::Deadline => block_on(runtime.retry_write_with(
                &address,
                deadline,
                false,
                |preparation| parked.borrow_mut().push(preparation),
            ))
            .map(|retry| serde_json::json!(retry == WriteRetry::Last)),
            Fallback::HostEntry => block_on(runtime.call(
                "retryWithCurrentKey".to_owned(),
                serde_json::json!({
                    "scopeId": address.scope_id,
                    "identifier": address.identifier,
                    "failure": "write timed out",
                }),
            )),
        };
        assert!(
            answer
                .as_ref()
                .is_err_and(|error| error.starts_with("closed")),
            "{fallback:?}: {answer:?}"
        );
        let written =
            block_on(db.insert("notes", note(space, "after the wipe"), Default::default()));
        assert!(written.is_err(), "{fallback:?}: sealed after the wipe");
        pump(&server, &db);
        assert_eq!(
            count(&server, "notes"),
            notes,
            "{fallback:?}: nothing sealed"
        );
        assert!(
            matches!(client.device(), Err(ClientError::Closed)),
            "{fallback:?}"
        );
        assert!(store.scopes().is_empty(), "{fallback:?}: recreated");
        runtime.stop();
        drop(parked);
    });
}

/// Contract: every path that grants a host's write retry the current key
/// without an acquisition reads the device document first. Here the
/// preparation is still running at the write's deadline.
///
/// ```text
/// alice observes bob's removal (rotation pending)
/// another runtime of alice's device: wipe
/// alice's write: preparation undecided at the deadline ──► closed, no note
/// ```
#[test]
fn a_write_past_its_deadline_notices_a_wipe_before_the_current_key() {
    a_write_falling_back_to_the_current_key_notices_a_wipe(Fallback::Deadline);
}

/// Contract: as above, when the host asks for the current key itself.
///
/// ```text
/// alice's host: retryWithCurrentKey ──► closed, no note
/// ```
#[test]
fn a_host_asking_for_the_current_key_notices_a_wipe() {
    a_write_falling_back_to_the_current_key_notices_a_wipe(Fallback::HostEntry);
}

/// A memory store whose loads never answer while `hang` is set.
#[derive(Clone, Default)]
struct HangingLoadStore {
    inner: MemoryStore,
    hang: Rc<std::cell::Cell<bool>>,
}

impl PrivateStore for HangingLoadStore {
    fn load<'a>(
        &'a self,
        scope: &'a str,
        doc: &'a str,
    ) -> futures::future::LocalBoxFuture<
        'a,
        Result<Option<jazz_e2ee_client::Stored>, jazz_e2ee_client::StoreError>,
    > {
        if self.hang.get() {
            return Box::pin(futures::future::pending());
        }
        self.inner.load(scope, doc)
    }

    fn open_scope<'a>(
        &'a self,
        scope: &'a str,
    ) -> futures::future::LocalBoxFuture<'a, Result<u64, jazz_e2ee_client::StoreError>> {
        self.inner.open_scope(scope)
    }

    fn save<'a>(
        &'a self,
        scope: &'a str,
        incarnation: u64,
        doc: &'a str,
        bytes: &'a [u8],
        expected: Option<u64>,
    ) -> futures::future::LocalBoxFuture<'a, Result<u64, jazz_e2ee_client::StoreError>> {
        self.inner.save(scope, incarnation, doc, bytes, expected)
    }

    fn list<'a>(
        &'a self,
        scope: &'a str,
    ) -> futures::future::LocalBoxFuture<'a, Result<Vec<String>, jazz_e2ee_client::StoreError>>
    {
        self.inner.list(scope)
    }

    fn delete<'a>(
        &'a self,
        scope: &'a str,
    ) -> futures::future::LocalBoxFuture<'a, Result<(), jazz_e2ee_client::StoreError>> {
        self.inner.delete(scope)
    }

    fn protect<'a>(
        &'a self,
        secret: &'a [u8],
    ) -> futures::future::LocalBoxFuture<'a, Result<Vec<u8>, jazz_e2ee_client::StoreError>> {
        self.inner.protect(secret)
    }

    fn unprotect<'a>(
        &'a self,
        blob: &'a [u8],
    ) -> futures::future::LocalBoxFuture<
        'a,
        Result<jazz_e2ee::Zeroizing<Vec<u8>>, jazz_e2ee_client::StoreError>,
    > {
        self.inner.unprotect(blob)
    }
}

/// Contract: a host write that falls back to the current key at its
/// deadline is granted it when its read of the device document does not
/// answer within that read's own bound, as without the read: the write is
/// tried once more and sealed under the current key. (A store that answers
/// that it was wiped fails the write closed: see
/// `a_write_past_its_deadline_notices_a_wipe_before_the_current_key`.)
///
/// ```text
/// alice observes bob's removal (rotation pending)
/// alice's write: preparation undecided at the deadline
///   ──► the device document read hangs ──► after its bound, last retry
///   ──► the note is sealed under the current key
/// ```
#[test]
fn a_write_past_its_deadline_whose_device_read_hangs_uses_the_current_key() {
    within(|| {
        use jazz_e2ee_client::host::bridge::JsStore;
        use jazz_e2ee_client::host::runtime::{Built, Encryption, WriteRetry};

        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let store = HangingLoadStore::default();
        let alice = device_on(&server, account(0xa1), Rc::new(store.clone()), 1);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        alice.follow_notes(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        block_on(server.delete(MEMBERS, member_row(&server, &bob.id()), Default::default()))
            .unwrap();
        pump(&server, &alice.db);
        deliver(&server, &alice, &[], space);
        let address = space_address(&alice, space);
        assert!(alice.client.needs_rotation(&address).unwrap());
        let notes = count(&server, "notes");

        let Device {
            client, db, _link, ..
        } = alice;
        let (client, db) = (Rc::new(client), Rc::new(db));
        let runtime = Encryption::new(
            Built {
                spaces: serde_json::json!({}),
                client: client.clone(),
                reports: Rc::default(),
            },
            Rc::new(JsStore::default()),
            db.clone(),
        );
        store.hang.set(true);
        let started = web_time::Instant::now();
        let deadline = started + std::time::Duration::from_millis(50);
        let parked = RefCell::new(Vec::new());
        let answer = block_on(
            runtime.retry_write_with(&address, deadline, false, |preparation| {
                parked.borrow_mut().push(preparation)
            }),
        );
        assert_eq!(answer, Ok(WriteRetry::Last));
        assert!(
            started.elapsed() >= std::time::Duration::from_secs(2),
            "the read had its bound"
        );
        store.hang.set(false);
        let written = block_on(db.insert("notes", note(space, "unchecked"), Default::default()));
        assert!(written.is_ok(), "the last retry is refused: {written:?}");
        pump(&server, &db);
        assert_eq!(
            count(&server, "notes"),
            notes + 1,
            "sealed under the current key"
        );
        assert_eq!(
            count(&server, "__e2ee_space_successors"),
            0,
            "no rotation before it"
        );
        assert!(client.device().is_ok(), "the runtime stays open");
        runtime.stop();
        drop(parked);
    });
}

/// Alice's host times out while the authority has yet to answer a rotation
/// read. Resuming that preparation after the write cannot publish a rotation.
///
/// Alice observes Bob's removal → prepare waits → write under old key
/// → authority answers → no successor → next write rotates first.
#[test]
fn a_write_whose_rotation_is_undecided_uses_the_current_key_once() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, space) = observed_removal(&server);
        let at = space_address(&alice, space);
        let root = all(&server, Query::from(SPACES)).unwrap()[0]
            .cell("epochId")
            .unwrap();
        let reports = reports_of(&alice);
        let insert = || {
            alice
                .db
                .insert("notes", note(space, "waiting"), Default::default())
        };
        assert!(block_on(insert()).is_err());
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(100);
        let mut prepare = std::pin::pin!(alice.client.prepare_host_write(
            &alice.db,
            &at,
            Some(deadline)
        ));
        assert!(
            prepare
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        std::thread::sleep(deadline.saturating_duration_since(std::time::Instant::now()));
        assert!(
            alice
                .client
                .retry_with_current_key(&at, "rotation undecided at the write deadline")
                .unwrap()
        );
        let written = block_on(insert()).unwrap();
        assert!(reports.borrow().iter().any(|report| matches!(report,
            Report::RotationFailed { space, reason } if space == &at && reason.contains("deadline"))));
        drive(&server, &[&alice.db], prepare).unwrap();
        pump(&server, &alice.db);
        assert_eq!(note_epoch(&server, &written), root);
        assert_eq!(
            count(&server, "__e2ee_space_successors"),
            0,
            "expired preparation submitted a rotation"
        );
        assert!(alice.client.needs_rotation(&at).unwrap());
        assert!(
            block_on(insert()).is_err(),
            "the late preparation left a retry mark"
        );
        let next = write_note(&server, &alice, space, "next").unwrap();
        pump(&server, &alice.db);
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
        assert_ne!(note_epoch(&server, &next), root);
    });
}

/// Contract: a host binding's writes, which `write` does not wrap, rotate
/// the space after every removal of the run, as wrapped writes do: the
/// first removal's rotation does not keep the second one's from happening.
///
/// ```text
/// alice removes bob ──host write──► NeedsKey ─ prepare_host_write: rotate ─► note
/// alice removes carol ──host write──► NeedsKey ─ prepare_host_write: rotate ─► note
/// ```
#[test]
fn a_host_write_rotates_after_each_removal_of_the_run() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        carol.follow_notes(&server);
        assert_eq!(deliver(&server, &alice, &[&bob, &carol], space), 2);
        let at = space_address(&alice, space);

        for (removed, successors) in [(&bob, 1), (&carol, 2)] {
            let member = member_row(&server, &removed.id());
            block_on(alice.db.delete(MEMBERS, member, Default::default())).unwrap();
            pump(&server, &alice.db);
            deliver(&server, &alice, &[], space);
            assert!(alice.client.needs_rotation(&at).unwrap());

            write_note(&server, &alice, space, "after").unwrap();
            pump(&server, &alice.db);
            assert_eq!(
                count(&server, "__e2ee_space_successors"),
                successors,
                "the write after removing {} rotated first",
                removed.id()
            );
            assert!(!alice.client.needs_rotation(&at).unwrap());
        }
    });
}

/// A delivery row from `by` to `to` of `epoch` with a junk envelope.
fn junk_delivery(by: &Device, to: &Device, space: uuid::Uuid, epoch: Value) {
    let scope = jazz::db::block_on(by.db.table_identity("projects"))
        .unwrap()
        .unwrap()
        .0;
    let account = |device: &Device| Value::Uuid(uuid::Uuid::parse_str(&device.id()).unwrap());
    let to_epoch = to
        .client
        .with_account(|account| account.state.epoch_id().to_owned())
        .unwrap();
    let cells = BTreeMap::from([
        ("scopeId".to_owned(), Value::Uuid(scope)),
        ("identifier".to_owned(), Value::Uuid(space)),
        ("keyEpochId".to_owned(), epoch),
        ("senderAccountId".to_owned(), account(by)),
        ("recipientAccountId".to_owned(), account(to)),
        (
            "recipientAccountEpochId".to_owned(),
            Value::Uuid(uuid::Uuid::parse_str(&to_epoch).unwrap()),
        ),
        ("envelope".to_owned(), Value::Bytes(vec![9; 40])),
    ]);
    block_on(
        by.db
            .insert("__e2ee_space_deliveries", cells, Default::default()),
    )
    .unwrap();
}

/// Contract: a member that receives a garbage delivery reports
/// `invalid-delivery` naming the sender, once, and writes nothing; the
/// holder's pass counts it as delivered and writes nothing either, so bob
/// stays `key-pending` until alice rotates, which also delivers to him.
///
/// ```text
/// alice ──junk delivery to bob──► bob: invalid-delivery (once), key-pending
/// alice ──pass──► nothing    alice ──rotate──► bob reads
/// ```
#[test]
fn a_garbage_delivery_is_reported_and_a_rotation_repairs_it() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let root = all(&server, Query::from(SPACES)).unwrap().remove(0);
        junk_delivery(&alice, &bob, space, root.cell("epochId").unwrap());
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        let events = reports_of(&bob);
        for _ in 0..2 {
            let state = bob.acquire(&server, &space_address(&bob, space)).unwrap();
            assert_eq!(state, SpaceKeyState::KeyPending);
        }
        let bad: Vec<_> = events
            .borrow()
            .iter()
            .filter(|report| matches!(report, Report::InvalidDelivery { .. }))
            .cloned()
            .collect();
        assert_eq!(bad.len(), 1, "once per delivery");
        assert!(matches!(
            &bad[0],
            Report::InvalidDelivery { sender, .. } if *sender == alice.id()
        ));
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);
        assert_eq!(
            deliver(&server, &alice, &[&bob], space),
            0,
            "counted as delivered"
        );

        drive(
            &server,
            &[&alice.db, &bob.db],
            alice
                .client
                .rotate(&alice.db, &space_address(&alice, space)),
        )
        .unwrap();
        pump(&server, &bob.db);
        let rows = read_notes(&server, &bob, space).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cell("body"), Some(text(SECRET)));
    });
}

/// Contract: a device that holds live keys of two roots of one address
/// (here a second root's key kept beside the real one) seals no write
/// before it has read the space's chain: the write reads it, and seals under
/// the key of the chain's root, never the other's. A device that lost its
/// keys reads both notes, so both were sealed under the real root.
///
/// ```text
/// alice holds K(real), K(other)  ──write──► NeedsChainRead ──read chain──► K(real)
/// ```
#[test]
fn competing_roots_make_the_write_read_the_chain_first() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (space, store) = alice_with_a_note(&server);
        let alice = device(&server, account(0xa1), store.clone(), 2);
        alice.activate(&server);
        alice.follow_notes(&server);
        let other = space_key_of_account(&alice.client, &alice.db, space);
        block_on(alice.client.keep(other)).unwrap();
        assert_eq!(marks(&alice, space).len(), 2);

        write_note(&server, &alice, space, "second").unwrap();
        pump(&server, &alice.db);
        assert_eq!(count(&server, SPACES), 1);

        let fresh = device(&server, account(0xa1), without_held_keys(&store), 3);
        fresh.activate(&server);
        fresh.follow_notes(&server);
        assert_eq!(read_notes(&server, &fresh, space).unwrap().len(), 2);
    });
}

/// Contract: a server that hides a delivery row from a holder (here: an
/// older copy of its data) costs a duplicate delivery at most: the holder
/// delivers again, the pass then finds nothing to do and never loops, and
/// the member's key still opens.
///
/// ```text
/// server (copy before the delivery) ──no delivery shown──► alice's pass
/// alice ──delivers again──► second pass: nothing
/// ```
#[test]
fn a_hidden_delivery_costs_a_duplicate_not_a_loop() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("server.sqlite");
        let old = dir.path().join("old.sqlite");
        let settings = EncryptionSettings::default();
        let store = MemoryStore::new();
        let bob_store = MemoryStore::new();
        let space = {
            let server = secure_authority_with(&settings, Some(&live));
            let alice = device(&server, account(0xa1), store.clone(), 1);
            alice.activate(&server);
            let bob = device(&server, account(0xb0), bob_store.clone(), 2);
            bob.activate(&server);
            let space = new_project(&server, &alice, "plans");
            add_member(&server, &alice, space, &bob.id());
            write_note(&server, &alice, space, SECRET).unwrap();
            pump(&server, &alice.db);
            drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
            for suffix in ["", "-wal", "-shm"] {
                let source = format!("{}{suffix}", live.display());
                if std::path::Path::new(&source).exists() {
                    std::fs::copy(&source, format!("{}{suffix}", old.display())).unwrap();
                }
            }
            assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
            space
        };
        let hiding = secure_authority_with(&settings, Some(&old));
        assert_eq!(count(&hiding, "__e2ee_space_deliveries"), 0);
        let alice = device(&hiding, account(0xa1), store, 3);
        alice.activate(&hiding);
        assert_eq!(deliver(&hiding, &alice, &[], space), 1);
        assert_eq!(deliver(&hiding, &alice, &[], space), 0);
        assert_eq!(count(&hiding, "__e2ee_space_deliveries"), 1);
    });
}

/// `count` member rows of `space` for accounts that have no history, as the
/// authority itself.
fn crowd(server: &Db, by: &Device, space: uuid::Uuid, count: usize) {
    let scope = jazz::db::block_on(by.db.table_identity("projects"))
        .unwrap()
        .unwrap()
        .0;
    for _ in 0..count {
        let cells = BTreeMap::from([
            ("scopeId".to_owned(), Value::Uuid(scope)),
            ("identifier".to_owned(), Value::Uuid(space)),
            ("accountId".to_owned(), Value::Uuid(uuid::Uuid::new_v4())),
        ]);
        block_on(server.insert(MEMBERS, cells, Default::default())).unwrap();
    }
}

/// Contract: a space with more than 1,000 member accounts is reported once,
/// `space-over-member-limit` with the member count, and the pass goes on.
#[test]
fn a_space_over_the_member_limit_is_reported_once() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, _bob, space) = shared_space(&server);
        crowd(&server, &alice, space, MEMBER_LIMIT);
        for _ in 0..20 {
            pump(&server, &alice.db);
        }
        let events = reports_of(&alice);
        let started = std::time::Instant::now();
        for _ in 0..2 {
            deliver(&server, &alice, &[], space);
        }
        eprintln!(
            "pass over one space of {} members, twice: {:?}",
            MEMBER_LIMIT + 2,
            started.elapsed()
        );
        let over: Vec<usize> = events
            .borrow()
            .iter()
            .filter_map(|report| match report {
                Report::SpaceOverMemberLimit { members, .. } => Some(*members),
                _ => None,
            })
            .collect();
        assert_eq!(over, [MEMBER_LIMIT + 2]);
    });
}

/// Alice delivers keys for two spaces to Bob. Only the space Alice watches
/// keeps the delivery pass's rotation evaluation for her next write.
///
/// ```text
/// alice watches one space ──delivers both keys──► bob
/// next-write retry: watched space is evaluated, unwatched space needs a read
/// ```
#[test]
fn a_delivery_only_caches_rotation_evaluation_for_watched_spaces() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let store = MemoryStore::new();
        let (watched, unwatched) = {
            let alice = device(&server, account(0xa1), store.clone(), 1);
            alice.activate(&server);
            let watched = new_project(&server, &alice, "watched");
            let unwatched = new_project(&server, &alice, "unwatched");
            for space in [watched, unwatched] {
                write_note(&server, &alice, space, SECRET).unwrap();
            }
            pump(&server, &alice.db);
            drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
            (watched, unwatched)
        };

        // Reopening clears the recent-write watches of both spaces.
        let alice = device(&server, account(0xa1), store, 2);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 3);
        bob.activate(&server);
        let watched_address = space_address(&alice, watched);
        let unwatched_address = space_address(&alice, unwatched);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        watch.use_space(&watched_address);
        alice.sync_spaces(&server, &mut watch).unwrap();

        for space in [watched, unwatched] {
            add_member(&server, &alice, space, &bob.id());
            pump(&server, &alice.db);
            assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        }
        assert!(
            !alice
                .client
                .retry_with_current_key(&watched_address, "write timed out")
                .unwrap()
        );
        assert!(
            alice
                .client
                .retry_with_current_key(&unwatched_address, "write timed out")
                .unwrap()
        );
    });
}

/// Contract: a space in use is watched, and a change of its members runs
/// the pass for it: after another writer adds a member, alice's next
/// `sync_spaces` delivers to him without any call of the pass; a space no subscription uses is not
/// watched, and one that stops being used leaves the watched set.
///
/// ```text
/// alice: use_space ──sync──► (watching)   add bob ──sync──► delivery written
/// ```
#[test]
fn a_member_change_in_a_watched_space_runs_the_pass() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let address = space_address(&alice, space);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        // Nothing uses the space: nothing is watched. Bob, whom alice added
        // herself, is served once that write committed.
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);

        watch.use_space(&address);
        watch.use_space(&address);
        alice.sync_spaces(&server, &mut watch).unwrap();
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        pump(&server, &alice.db);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(
            count(&server, "__e2ee_space_deliveries"),
            2,
            "bob and carol"
        );
        let _ = bob;

        // Two subscriptions used it: one ending leaves it watched.
        watch.release_space(&address);
        let dave = device(&server, account(0xd0), MemoryStore::new(), 8);
        dave.activate(&server);
        server_member(&server, &alice, space, &dave.id());
        pump(&server, &alice.db);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(
            count(&server, "__e2ee_space_deliveries"),
            3,
            "still used by the other"
        );

        watch.release_space(&address);
        let erin = device(&server, account(0xe0), MemoryStore::new(), 9);
        erin.activate(&server);
        server_member(&server, &alice, space, &erin.id());
        pump(&server, &alice.db);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(
            count(&server, "__e2ee_space_deliveries"),
            3,
            "no longer watched"
        );
    });
}

/// Contract: a member this client adds to a space that is not in use is
/// served by the next pass after the write commits, with no call of the pass
/// and no watch: the client's own change of a space's members is a natural
/// moment (protocol §3.4).
///
/// ```text
/// alice: adds carol to a space nothing uses ──sync──► delivery written to carol
/// ```
#[test]
fn a_member_this_client_adds_to_a_space_not_in_use_is_served() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);
    });
}

/// A member row of `space` for `account`, inserted by `by` locally, not
/// pumped to the authority.
fn local_member(by: &Device, space: uuid::Uuid, account: &str) {
    let scope = jazz::db::block_on(by.db.table_identity("projects"))
        .unwrap()
        .unwrap()
        .0;
    let cells = BTreeMap::from([
        ("scopeId".to_owned(), Value::Uuid(scope)),
        ("identifier".to_owned(), Value::Uuid(space)),
        (
            "accountId".to_owned(),
            Value::Uuid(uuid::Uuid::parse_str(account).unwrap()),
        ),
    ]);
    block_on(by.db.insert(MEMBERS, cells, Default::default())).unwrap();
}

/// Contract: a member this client adds in the transaction that creates the
/// space is served even though the pass that follows the change runs
/// before the authority accepted the space's root: the space stays due,
/// and the pass is tried again 2 s later with no other trigger, which
/// delivers (protocol §3.4). The runtime is woken for it.
///
/// ```text
/// alice: project + members alice, carol ──sync──► pass, no root yet: due in 2 s
/// alice: first write, root accepted
///   +1 s ──sync──► not yet       +1 s ──sync──► delivery written to carol
/// ```
#[test]
fn a_member_added_with_the_space_is_served_after_the_root_is_accepted() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        alice.client.advance_settle_clock(std::time::Duration::ZERO);

        // The project and both member rows, before any root exists.
        let space = project(&alice.db, "plans");
        local_member(&alice, space, &alice.id());
        local_member(&alice, space, &carol.id());
        let address = space_address(&alice, space);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 0);
        let wait = std::time::Duration::from_secs(2);
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            Some((1, Some(wait))),
            "a pass before the root is accepted leaves the space due"
        );
        assert_eq!(alice.client.next_member_pass_retry_for_test(), Some(wait));

        // The first write stages the root; the authority accepts it.
        pump(&server, &alice.db);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        let second = std::time::Duration::from_secs(1);
        alice.client.advance_settle_clock(wait - second);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(
            count(&server, "__e2ee_space_deliveries"),
            0,
            "retried before its wait"
        );
        alice.client.advance_settle_clock(second);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            None
        );
        assert_eq!(alice.client.next_member_pass_retry_for_test(), None);
    });
}

/// Contract: when the pass that follows this client's change of a space's
/// members fails, the space stays due and the pass is tried again 2 s
/// later with no other trigger, which delivers; the failure is told
/// `delivery-failed` (protocol §3.4).
///
/// ```text
/// alice: adds carol ──sync──► pass fails: due in 2 s, delivery-failed
///   +1 s ──sync──► not yet       +1 s ──sync──► delivery written to carol
/// ```
#[test]
fn a_failed_pass_after_a_member_change_is_tried_again() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        alice.sync_spaces(&server, &mut watch).unwrap();
        let address = space_address(&alice, space);
        let seen = reports_of(&alice);
        alice.client.advance_settle_clock(std::time::Duration::ZERO);

        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        alice.client.fail_passes_for_test(1);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 0);
        let wait = std::time::Duration::from_secs(2);
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            Some((1, Some(wait)))
        );
        assert_eq!(alice.client.next_member_pass_retry_for_test(), Some(wait));
        assert_eq!(
            seen.borrow()
                .iter()
                .filter(|report| matches!(
                    report,
                    Report::DeliveryFailed { space, .. } if *space == address
                ))
                .count(),
            1
        );

        let second = std::time::Duration::from_secs(1);
        alice.client.advance_settle_clock(wait - second);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(
            count(&server, "__e2ee_space_deliveries"),
            0,
            "retried before its wait"
        );
        alice.client.advance_settle_clock(second);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            None
        );
        assert_eq!(alice.client.next_member_pass_retry_for_test(), None);
    });
}

/// Contract: the pass that follows this client's change of a space's
/// members, run offline, fails without counting as a failure in a row: back
/// online, it is tried again after 2 s, as after a first failure, and
/// delivers (protocol §3.4).
///
/// ```text
/// alice, offline: adds carol ──sync──► pass fails offline: due in 2 s, 0 failures
/// alice, online: +1 s ──sync──► not yet       +1 s ──sync──► delivery written to carol
/// ```
#[test]
fn a_member_change_pass_run_offline_is_tried_again_online() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        alice.sync_spaces(&server, &mut watch).unwrap();
        let address = space_address(&alice, space);
        alice.client.advance_settle_clock(std::time::Duration::ZERO);

        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        alice.client.set_online(false);
        add_member(&server, &alice, space, &carol.id());
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 0);
        let wait = std::time::Duration::from_secs(2);
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            Some((0, Some(wait))),
            "an offline pass is not counted, and waits as a first failure"
        );

        alice.client.set_online(true);
        let second = std::time::Duration::from_secs(1);
        alice.client.advance_settle_clock(wait - second);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(
            count(&server, "__e2ee_space_deliveries"),
            0,
            "retried before its wait"
        );
        alice.client.advance_settle_clock(second);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            None
        );
    });
}

/// Contract: a pass after this client's change of a space's members that
/// stops at its most batches with members still lacking has not served the
/// space, and is not a failure: the space stays due at once, with no
/// failure counted, and the runtime is woken for it now, with no other
/// trigger. The passes that follow serve every member, however many it
/// takes, and then the space leaves the queue (protocol §3.4).
///
/// Here a pass writes one delivery, and eight members lack the key: eight
/// capped passes, more than the six failures in a row that give up.
///
/// ```text
/// alice: adds 8 members ──sync──► 1 delivery, partial: due now, 0 failures, wake now
///   ──sync──► 2 … ──sync──► 8 deliveries, partial ──sync──► none lacking: served
/// ```
#[test]
fn a_member_change_pass_at_its_batch_limit_is_continued_at_once() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        alice.sync_spaces(&server, &mut watch).unwrap();
        let address = space_address(&alice, space);
        alice.client.advance_settle_clock(std::time::Duration::ZERO);

        const MEMBERS: u8 = 8;
        for seed in 1..=MEMBERS {
            let member = device(&server, account(seed), MemoryStore::new(), 0x10 + seed);
            member.activate(&server);
            add_member(&server, &alice, space, &member.id());
        }
        alice.client.limit_passes_for_test(1, 1);

        for written in 1..=usize::from(MEMBERS) {
            alice.sync_spaces(&server, &mut watch).unwrap();
            assert_eq!(count(&server, "__e2ee_space_deliveries"), written);
            assert_eq!(
                alice.client.pending_member_pass_for_test(&address).unwrap(),
                Some((0, None)),
                "capped pass {written} leaves the space due at once, no failure counted"
            );
            assert_eq!(
                alice.client.next_member_pass_retry_for_test(),
                Some(std::time::Duration::ZERO),
                "capped pass {written} wakes the runtime now"
            );
        }
        // The clock has not moved: the last pass runs because the space is
        // due, finds no member lacking, and serves it.
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(
            count(&server, "__e2ee_space_deliveries"),
            usize::from(MEMBERS)
        );
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            None
        );
        assert_eq!(alice.client.next_member_pass_retry_for_test(), None);
    });
}

/// Contract: a pass that serves a space whose members this client changed
/// takes it off the queue whichever moment ran it: after a failed pass,
/// the app's call delivers, and no retry is left to run (protocol §3.4).
///
/// ```text
/// alice: adds carol ──sync──► pass fails: due in 2 s
/// alice: deliver() ──► delivery written to carol, nothing due
///   +2 s ──sync──► no pass
/// ```
#[test]
fn a_member_change_served_by_another_pass_is_not_passed_again() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        alice.sync_spaces(&server, &mut watch).unwrap();
        let address = space_address(&alice, space);
        alice.client.advance_settle_clock(std::time::Duration::ZERO);

        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        alice.client.fail_passes_for_test(1);
        alice.sync_spaces(&server, &mut watch).unwrap();
        let wait = std::time::Duration::from_secs(2);
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            Some((1, Some(wait)))
        );

        drive(&server, &[&alice.db], alice.client.deliver_keys(&alice.db)).unwrap();
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            None,
            "the app's pass served the space"
        );
        assert_eq!(alice.client.next_member_pass_retry_for_test(), None);

        alice.client.take_work_for_test();
        alice.client.advance_settle_clock(wait);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert!(
            !alice
                .client
                .take_work_for_test()
                .iter()
                .any(|(kind, at)| *kind == "pass" && *at == address),
            "no pass is left to run"
        );
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);
    });
}

/// Contract: a member change this client commits while a pass over its
/// space is already past its reads is not served by that pass, which read
/// the members before it: the pass leaves the change queued, and the
/// change's own retry delivers to the new member (protocol §3.4).
///
/// ```text
/// alice: adds carol ──sync──► pass fails: carol's change due in 2 s
/// alice: deliver() ── reads, delivers to carol ── held ┐
/// alice: adds dave ──sync──► pass fails: dave's change due in 2 s
///                                       deliver() ends ┘ dave's change still due
///   +2 s ──sync──► delivery written to dave
/// ```
#[test]
fn a_member_change_queued_during_a_serving_pass_keeps_its_own_pass() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        alice.sync_spaces(&server, &mut watch).unwrap();
        let address = space_address(&alice, space);
        alice.client.advance_settle_clock(std::time::Duration::ZERO);
        let wait = std::time::Duration::from_secs(2);

        // Carol's change is queued: its first pass fails.
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        alice.client.fail_passes_for_test(1);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            Some((1, Some(wait)))
        );

        // The app's pass reads the members, delivers to Carol, and is held
        // before it ends.
        alice.client.hold_passes_after_read_for_test(true);
        let mut pass = std::pin::pin!(deliver_for(&alice.client, &alice.db, &address));
        drive(
            &server,
            &[&alice.db],
            futures::future::poll_fn(|cx| {
                if alice.client.pass_held_for_test() {
                    return std::task::Poll::Ready(());
                }
                assert!(pass.as_mut().poll(cx).is_pending());
                std::task::Poll::Pending
            }),
        );
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);

        // Dave's change commits meanwhile and is queued: its pass fails.
        let dave = device(&server, account(0xd0), MemoryStore::new(), 8);
        dave.activate(&server);
        add_member(&server, &alice, space, &dave.id());
        alice.client.fail_passes_for_test(1);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            Some((1, Some(wait)))
        );

        // The held pass ends served, from reads made before Dave's row: Dave's
        // change stays queued.
        alice.client.hold_passes_after_read_for_test(false);
        assert_eq!(drive(&server, &[&alice.db], pass).unwrap(), 1);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            Some((1, Some(wait))),
            "a change queued during the pass keeps its own pass"
        );

        alice.client.advance_settle_clock(wait);
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 2);
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            None
        );
    });
}

/// Contract: a member row this client staged that never commits (its
/// transaction was abandoned or rejected) is waited for only a while, then
/// dropped from the queue, so it costs no query on later turns; while it is
/// waited for the queue holds it.
///
/// ```text
/// alice: stages a member row, abandons it ──sync──► waited for ──sync, after the wait──► dropped
/// ```
#[test]
fn a_member_write_that_never_commits_is_dropped_after_the_wait() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        // What the setup committed is served and off the queue.
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(alice.client.pending_member_changes(), 0);
        let scope = jazz::db::block_on(alice.db.table_identity("projects"))
            .unwrap()
            .unwrap()
            .0;
        alice.client.advance_settle_clock(std::time::Duration::ZERO);
        let id = jazz::tools::OpenTransactionId::new();
        block_on(alice.db.begin_serializable(id)).unwrap();
        block_on(alice.db.tx_ref(id).insert(
            MEMBERS,
            BTreeMap::from([
                ("scopeId".to_owned(), Value::Uuid(scope)),
                ("identifier".to_owned(), Value::Uuid(space)),
                (
                    "accountId".to_owned(),
                    Value::Uuid(uuid::Uuid::parse_str(&account_id(account(0xc0))).unwrap()),
                ),
            ]),
            Default::default(),
        ))
        .unwrap();
        alice.db.abandon_transaction_handle(id).unwrap();
        assert_eq!(alice.client.pending_member_changes(), 1);

        alice
            .client
            .advance_settle_clock(std::time::Duration::from_secs(29));
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(alice.client.pending_member_changes(), 1, "still waited for");

        alice
            .client
            .advance_settle_clock(std::time::Duration::from_secs(1));
        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(alice.client.pending_member_changes(), 0, "dropped");
    });
}

/// Contract: one space in use whose address is not a pair of UUIDs does not
/// fail the sync of the others: it is skipped and reported with its error,
/// and the other space is still acquired and served.
///
/// ```text
/// alice: use_space(bad address), use_space(plans) ──sync──► bad: error, plans: delivery to bob
/// ```
#[test]
fn one_bad_space_address_is_reported_and_the_others_still_sync() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, _bob, space) = two_members(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        let bad = jazz::e2ee::SpaceAddress {
            scope_id: "not a UUID".to_owned(),
            identifier: "nor this".to_owned(),
        };
        watch.use_space(&bad);
        watch.use_space(&space_address(&alice, space));
        let results = alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(results.len(), 2, "{results:?}");
        for (address, state) in &results {
            assert_eq!(state.is_err(), *address == bad, "{address:?}: {state:?}");
        }
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);
    });
}

/// Contract: `recoverRotation` writes a successor whose history wraps the
/// newest version alice holds, with a delivery to bob, who then holds the
/// new current version and reads old and new rows.
#[test]
fn a_recovery_rotation_extends_the_chain_and_delivers() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        deliver(&server, &alice, &[&bob], space);
        let written = drive(
            &server,
            &[&alice.db, &bob.db],
            alice
                .client
                .recover_rotation(&alice.db, &space_address(&alice, space)),
        )
        .unwrap();
        assert_eq!(written, 1);
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
        write_note(&server, &alice, space, "after").unwrap();
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 2);
    });
}

/// Contract: a member who may not update the space row has her rotation
/// refused, and her write still goes through under the key she holds (a
/// write is never gated on rotation): Jazz permissions alone decide.
///
/// ```text
/// alice (owner) removes carol ──► bob's pass: needs rotation
/// bob ──write──► rotation refused (not an updater) ──► note under the old key
/// ```
#[test]
fn a_refused_rotation_never_blocks_the_write() {
    within(|| {
        let (server, alice, bob, carol, space) = rotation_refusal_members();
        alice.follow_notes(&server);
        bob.follow_notes(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        deliver(&server, &alice, &[&bob, &carol], space);
        pump(&server, &bob.db);
        bob.acquire(&server, &space_address(&bob, space)).unwrap();

        let member = all(&server, Query::from(MEMBERS))
            .unwrap()
            .into_iter()
            .find(|row| {
                row.cell("accountId")
                    == Some(Value::Uuid(uuid::Uuid::parse_str(&carol.id()).unwrap()))
            })
            .unwrap()
            .row_uuid();
        block_on(alice.db.delete(MEMBERS, member, Default::default())).unwrap();
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        assert_eq!(deliver(&server, &bob, &[&alice], space), 0);
        assert!(
            bob.client
                .needs_rotation(&space_address(&bob, space))
                .unwrap()
        );
        write_note(&server, &bob, space, "from bob").unwrap();
        pump(&server, &bob.db);
        assert_eq!(count(&server, "notes"), 2, "the write went through");
        assert_eq!(
            count(&server, "__e2ee_space_successors"),
            0,
            "rotation refused"
        );
        assert!(
            !bob.client
                .needs_rotation(&space_address(&bob, space))
                .unwrap()
        );
        // Her explicit rotation attempts again (and is refused again).
        let again = bob.rotate(&server, &space_address(&bob, space));
        assert!(again.is_err());
        // The owner's rotation works.
        drive(
            &server,
            &[&alice.db, &bob.db],
            alice
                .client
                .rotate(&alice.db, &space_address(&alice, space)),
        )
        .unwrap();
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
    });
}

/// Contract: a write never seals under a rotation's key before the
/// authority accepts the rotation. Bob's rotation before his write is
/// refused (he may not update the space row): his note is sealed under the
/// last accepted version, the root's, and stays readable to the members,
/// Bob and Alice. No content exists under a key that never entered the
/// space's history (protocol §3.5).
///
/// ```text
/// alice removes carol ──► bob: needs rotation
/// bob ──write──► rotation refused ──► note under the root's version ──► alice and bob read it
/// ```
#[test]
fn a_write_while_a_rotation_is_refused_seals_under_the_accepted_version() {
    within(|| {
        let (server, alice, bob, carol, space) = rotation_refusal_members();
        alice.follow_notes(&server);
        bob.follow_notes(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        deliver(&server, &alice, &[&bob, &carol], space);
        pump(&server, &bob.db);
        bob.acquire(&server, &space_address(&bob, space)).unwrap();
        let root = all(&server, Query::from(SPACES)).unwrap()[0]
            .cell("epochId")
            .unwrap();

        block_on(alice.db.delete(
            MEMBERS,
            member_row(&server, &carol.id()),
            Default::default(),
        ))
        .unwrap();
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        deliver(&server, &bob, &[&alice], space);
        assert!(
            bob.client
                .needs_rotation(&space_address(&bob, space))
                .unwrap()
        );
        let note = write_note(&server, &bob, space, "from bob").unwrap();
        pump(&server, &bob.db);
        assert_eq!(count(&server, "__e2ee_space_successors"), 0, "refused");
        assert_eq!(note_epoch(&server, &note), root);
        pump(&server, &alice.db);
        for reader in [&alice, &bob] {
            let bodies: Vec<_> = read_notes(&server, reader, space)
                .unwrap()
                .iter()
                .filter_map(|row| row.cell("body"))
                .collect();
            assert!(bodies.contains(&text("from bob")), "{bodies:?}");
        }
    });
}

/// Contract: a rotation that fails before a write is reported with its
/// reason, and the write goes on under the current version as before
/// (protocol §3.5): the app learns that a removed member may still read it.
///
/// ```text
/// alice (owner) removes carol ──► bob's pass: needs rotation
/// bob ──write──► rotation refused ──► report `RotationFailed` ──► note
///                                     under the version carol holds
/// ```
#[test]
fn a_failed_rotation_before_a_write_is_reported_with_its_reason() {
    within(|| {
        let (server, alice, bob, carol, space) = rotation_refusal_members();
        alice.follow_notes(&server);
        bob.follow_notes(&server);
        carol.follow_notes(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        deliver(&server, &alice, &[&bob, &carol], space);
        pump(&server, &bob.db);
        pump(&server, &carol.db);
        bob.acquire(&server, &space_address(&bob, space)).unwrap();
        assert_eq!(read_notes(&server, &carol, space).unwrap().len(), 1);

        block_on(alice.db.delete(
            MEMBERS,
            member_row(&server, &carol.id()),
            Default::default(),
        ))
        .unwrap();
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        deliver(&server, &bob, &[&alice], space);
        assert!(
            bob.client
                .needs_rotation(&space_address(&bob, space))
                .unwrap()
        );
        let events = reports_of(&bob);
        write_note(&server, &bob, space, "from bob").unwrap();
        pump(&server, &bob.db);

        let failed: Vec<(jazz::e2ee::SpaceAddress, String)> = events
            .borrow()
            .iter()
            .filter_map(|report| match report {
                Report::RotationFailed { space, reason } => Some((space.clone(), reason.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(
            failed.len(),
            1,
            "one report for the one failed attempt: {failed:?}"
        );
        assert_eq!(failed[0].0, space_address(&bob, space));
        assert!(
            failed[0].1.contains("authorization_denied"),
            "the reason names the refusal: {}",
            failed[0].1
        );
        // What the write does is unchanged: it went through, under the
        // version carol, removed, still holds.
        assert_eq!(count(&server, "notes"), 2, "the write went through");
        assert_eq!(count(&server, "__e2ee_space_successors"), 0);
        pump(&server, &carol.db);
        assert_eq!(read_notes(&server, &carol, space).unwrap().len(), 2);
    });
}

/// A member row of `space` for `account`, written by the authority.
fn server_member(server: &Db, by: &Device, space: uuid::Uuid, account: &str) {
    let scope = jazz::db::block_on(by.db.table_identity("projects"))
        .unwrap()
        .unwrap()
        .0;
    let cells = BTreeMap::from([
        ("scopeId".to_owned(), Value::Uuid(scope)),
        ("identifier".to_owned(), Value::Uuid(space)),
        (
            "accountId".to_owned(),
            Value::Uuid(uuid::Uuid::parse_str(account).unwrap()),
        ),
    ]);
    block_on(server.insert(MEMBERS, cells, Default::default())).unwrap();
}

/// Contract: a writer may seal under a stale held key: after alice rotates,
/// bob, who has not acquired the new version, still writes with the newest
/// one he holds, nothing gates the write on his key state, and alice reads
/// his note (the new key opens the old version through its history).
#[test]
fn a_write_under_a_stale_key_is_not_gated() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        deliver(&server, &alice, &[&bob], space);
        pump(&server, &bob.db);
        bob.acquire(&server, &space_address(&bob, space)).unwrap();
        drive(
            &server,
            &[&alice.db],
            alice
                .client
                .rotate(&alice.db, &space_address(&alice, space)),
        )
        .unwrap();
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);

        write_note(&server, &bob, space, "stale").unwrap();
        pump(&server, &bob.db);
        pump(&server, &alice.db);
        assert_eq!(count(&server, "notes"), 2);
        assert_eq!(read_notes(&server, &alice, space).unwrap().len(), 2);
    });
}

/// Contract: the store serves the queries the runtime's shared watch really
/// subscribes to (one per system table) from its `(scopeId, identifier, …)`
/// indexes, with no scan of other spaces' rows.
#[test]
fn the_watch_queries_are_served_by_an_index_not_a_scan() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let scope = uuid::Uuid::new_v4().to_string();
        let spaces: Vec<jazz::e2ee::SpaceAddress> = (0..3)
            .map(|_| jazz::e2ee::SpaceAddress {
                scope_id: scope.clone(),
                identifier: uuid::Uuid::new_v4().to_string(),
            })
            .collect();
        let versions = vec![uuid::Uuid::new_v4().to_string()];
        let queries = jazz_e2ee_client::watch_queries(&spaces, &versions);
        assert_eq!(queries.len(), 4);
        let accounts: Vec<String> = (0..3).map(|_| uuid::Uuid::new_v4().to_string()).collect();
        let queries = queries
            .into_iter()
            .chain(jazz_e2ee_client::account_watch_queries(&accounts))
            .collect::<Vec<_>>();
        assert_eq!(queries.len(), 7);
        for (table, query) in queries {
            let (_, plan) = jazz::db::block_on(
                server.explain_query_plan(&server.prepare_query(&query).unwrap(), None),
            )
            .unwrap();
            eprintln!("{table}: {plan}");
            assert!(
                plan.contains("SEARCH") && plan.contains("USING INDEX"),
                "{table}: {plan}"
            );
            assert!(!plan.contains("SCAN"), "{table}: {plan}");
        }
    });
}

/// Contract: the shared watch covers only the deliveries of the current
/// version: after a rotation a delivery of the earlier version that syncs in
/// is not watched and runs no pass.
#[test]
fn deliveries_of_earlier_versions_are_not_watched() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let address = space_address(&alice, space);
        let root = all(&server, Query::from(SPACES)).unwrap().remove(0);
        let first_epoch = root.cell("epochId").unwrap();
        deliver(&server, &alice, &[&bob], space);
        alice.rotate(&server, &address).unwrap();
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        watch.use_space(&address);
        // Opens the watch, then settles on the new current version.
        for _ in 0..3 {
            alice.sync_spaces(&server, &mut watch).unwrap();
            pump(&server, &alice.db);
        }
        let quiet = alice.sync_spaces(&server, &mut watch).unwrap();
        assert!(quiet.is_empty(), "nothing changed");

        // A delivery of the first version, written by the server.
        let scope = jazz::db::block_on(alice.db.table_identity("projects"))
            .unwrap()
            .unwrap()
            .0;
        let account = |text: &str| Value::Uuid(uuid::Uuid::parse_str(text).unwrap());
        block_on(server.insert(
            "__e2ee_space_deliveries",
            BTreeMap::from([
                ("scopeId".to_owned(), Value::Uuid(scope)),
                ("identifier".to_owned(), Value::Uuid(space)),
                ("keyEpochId".to_owned(), first_epoch),
                ("senderAccountId".to_owned(), account(&bob.id())),
                ("recipientAccountId".to_owned(), account(&bob.id())),
                (
                    "recipientAccountEpochId".to_owned(),
                    Value::Uuid(uuid::Uuid::new_v4()),
                ),
                ("envelope".to_owned(), Value::Bytes(vec![1; 8])),
            ]),
            Default::default(),
        ))
        .unwrap();
        pump(&server, &alice.db);
        let after = alice.sync_spaces(&server, &mut watch).unwrap();
        assert!(
            after.is_empty(),
            "an earlier version's delivery is not watched"
        );
    });
}

/// Contract: a delivery pass serves a member added to a space
/// nothing watches, after a quiet pass: the pass reads the authority.
#[test]
fn an_explicit_pass_serves_a_member_the_store_has_not_seen() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let address = space_address(&alice, space);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        watch.use_space(&address);
        alice.sync_spaces(&server, &mut watch).unwrap();
        watch.release_space(&address);
        alice.sync_spaces(&server, &mut watch).unwrap();
        let _ = bob;
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        server_member(&server, &alice, space, &carol.id());
        assert_eq!(deliver(&server, &alice, &[], space), 1);
    });
}

/// Contract: the shared watch covers the member accounts' roots and
/// sealing keys, so a member whose account (and first sealing key) appears
/// after a quiet pass is delivered to at the next pass the watch runs.
///
/// ```text
/// dave (member, no account yet): pass finds him waiting (quiet)
/// dave founds his account ──► the account watch fires ──► delivery to dave
/// ```
#[test]
fn a_member_whose_sealing_key_appears_after_a_quiet_pass_is_served() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, _bob, space) = shared_space(&server);
        let address = space_address(&alice, space);
        let dave_id = account_id(account(0xd0));
        server_member(&server, &alice, space, &dave_id);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        watch.use_space(&address);
        for _ in 0..2 {
            alice.sync_spaces(&server, &mut watch).unwrap();
            pump(&server, &alice.db);
        }
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1, "bob only");

        let dave = device(&server, account(0xd0), MemoryStore::new(), 8);
        dave.activate(&server);
        pump(&server, &alice.db);
        let results = alice.sync_spaces(&server, &mut watch).unwrap();
        assert!(!results.is_empty(), "the account watch saw the new rows");
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 2, "and dave");
    });
}

/// Contract: a public account successor of a member (what a device removal
/// writes) is seen by the watch after a quiet pass: the pass runs again.
#[test]
fn a_members_public_successor_after_a_quiet_pass_runs_the_pass() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let address = space_address(&alice, space);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        watch.use_space(&address);
        for _ in 0..2 {
            alice.sync_spaces(&server, &mut watch).unwrap();
            pump(&server, &alice.db);
        }
        let quiet = alice.sync_spaces(&server, &mut watch).unwrap();
        assert!(quiet.is_empty());

        let id = |n: u8| Value::Uuid(uuid::Uuid::from_bytes([n; 16]));
        block_on(server.insert(
            "__e2ee_public_account_successors",
            BTreeMap::from([
                (
                    "accountId".to_owned(),
                    Value::Uuid(uuid::Uuid::parse_str(&bob.id()).unwrap()),
                ),
                ("predecessor".to_owned(), id(1)),
                ("epochId".to_owned(), id(2)),
                ("signerId".to_owned(), id(3)),
                ("action".to_owned(), text("remove-device")),
                ("removedDeviceId".to_owned(), id(4)),
                ("retiredRecoveryRootIds".to_owned(), Value::Bytes(vec![0])),
                ("membership".to_owned(), Value::Bytes(vec![0])),
                ("revision".to_owned(), Value::Bytes(vec![0])),
                ("signature".to_owned(), Value::Bytes(vec![0])),
            ]),
            Default::default(),
        ))
        .unwrap();
        pump(&server, &alice.db);
        let seen = alice.sync_spaces(&server, &mut watch).unwrap();
        assert!(!seen.is_empty(), "the successor row ran the pass");
    });
}

/// Contract: a lazy rotation that fails for a reason other than a refusal
/// (here the rotator is no longer a member, so the rotation cannot be made)
/// never blocks the write, and keeps the mark: once she can, the next write
/// rotates.
#[test]
fn a_lazy_rotation_that_could_not_be_made_is_retried_on_the_next_write() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        deliver(&server, &alice, &[&bob], space);
        let member_of = |who: &Device| {
            all(&server, Query::from(MEMBERS))
                .unwrap()
                .into_iter()
                .find(|row| {
                    row.cell("accountId")
                        == Some(Value::Uuid(uuid::Uuid::parse_str(&who.id()).unwrap()))
                })
                .unwrap()
                .row_uuid()
        };
        block_on(
            alice
                .db
                .delete(MEMBERS, member_of(&bob), Default::default()),
        )
        .unwrap();
        pump(&server, &alice.db);
        assert_eq!(deliver(&server, &alice, &[], space), 0);
        let address = space_address(&alice, space);
        assert!(alice.client.needs_rotation(&address).unwrap());

        // Her own member row goes (the authority removes it): a rotation by
        // her cannot be made, and fails without being a refusal.
        let own = member_of(&alice);
        block_on(server.delete(MEMBERS, own, Default::default())).unwrap();
        pump(&server, &alice.db);
        write_note(&server, &alice, space, "unrotated").unwrap();
        pump(&server, &alice.db);
        assert_eq!(count(&server, "__e2ee_space_successors"), 0);
        assert!(
            alice.client.needs_rotation(&address).unwrap(),
            "the mark stays"
        );

        // She is a member again: the next write rotates.
        server_member(&server, &alice, space, &alice.id());
        pump(&server, &alice.db);
        write_note(&server, &alice, space, "rotated").unwrap();
        pump(&server, &alice.db);
        assert_eq!(
            count(&server, "__e2ee_space_successors"),
            1,
            "retried and made"
        );
        assert!(!alice.client.needs_rotation(&address).unwrap());
    });
}

/// Consecutive host writes each get their own rotation after a removal.
#[test]
fn consecutive_host_writes_each_get_their_own_rotation() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        carol.follow_notes(&server);
        assert_eq!(deliver(&server, &alice, &[&bob, &carol], space), 2);
        pump(&server, &carol.db);
        assert_eq!(read_notes(&server, &carol, space).unwrap().len(), 1);

        for (removed, body) in [(&bob, "after bob"), (&carol, "after carol")] {
            let member = member_row(&server, &removed.id());
            block_on(alice.db.delete(MEMBERS, member, Default::default())).unwrap();
            write_note(&server, &alice, space, body).unwrap();
        }
        pump(&server, &alice.db);
        assert_eq!(
            count(&server, "__e2ee_space_successors"),
            2,
            "each removal's host write rotated first"
        );
        pump(&server, &carol.db);
        assert_eq!(
            read_notes(&server, &carol, space).unwrap().len(),
            1,
            "carol reads only the note from before"
        );
    });
}

/// Contract: a device whose account is no longer a member never delivers,
/// though it still holds the key: its pass writes nothing and fails nothing.
#[test]
fn a_holder_that_is_no_longer_a_member_delivers_nothing() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        deliver(&server, &alice, &[&bob], space);
        pump(&server, &bob.db);
        bob.acquire(&server, &space_address(&bob, space)).unwrap();
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        let member = all(&server, Query::from(MEMBERS))
            .unwrap()
            .into_iter()
            .find(|row| {
                row.cell("accountId")
                    == Some(Value::Uuid(uuid::Uuid::parse_str(&bob.id()).unwrap()))
            })
            .unwrap()
            .row_uuid();
        block_on(alice.db.delete(MEMBERS, member, Default::default())).unwrap();
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        let before = count(&server, "__e2ee_space_deliveries");
        assert_eq!(deliver(&server, &bob, &[&alice], space), 0);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), before);
    });
}

/// Contract: at its natural moment a device runs the pass over every space it
/// holds keys of, each reading the authority, so a member added to a space
/// nothing was watching is served by that pass.
///
/// ```text
/// alice: pass (both spaces quiet)     server: carol added to space 1
/// alice: deliver_keys ──real pass of each space──► carol served
/// ```
#[test]
fn a_member_added_to_an_unwatched_space_is_served_at_the_next_natural_moment() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        bob.activate(&server);
        let carol = device(&server, account(0xc0), MemoryStore::new(), 3);
        carol.activate(&server);
        let mut spaces = Vec::new();
        for name in ["one", "two"] {
            let space = new_project(&server, &alice, name);
            add_member(&server, &alice, space, &bob.id());
            write_note(&server, &alice, space, SECRET).unwrap();
            pump(&server, &alice.db);
            spaces.push(space);
        }
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let first = drive(&server, &[&alice.db], alice.client.deliver_keys(&alice.db)).unwrap();
        assert_eq!(first.into_iter().map(|(_, n)| n.unwrap()).sum::<usize>(), 2);
        let again = drive(&server, &[&alice.db], alice.client.deliver_keys(&alice.db)).unwrap();
        assert_eq!(again.into_iter().map(|(_, n)| n.unwrap()).sum::<usize>(), 0);

        // While nothing watches either space, the server learns of carol.
        server_member(&server, &alice, spaces[0], &carol.id());
        let served = drive(&server, &[&alice.db], alice.client.deliver_keys(&alice.db)).unwrap();
        assert_eq!(
            served.into_iter().map(|(_, n)| n.unwrap()).sum::<usize>(),
            1
        );
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 3);
    });
}

/// Contract: a member whose first sealing key appears after a quiet pass is
/// served by a delivery pass.
#[test]
fn deliver_space_sees_a_sealing_key_that_appeared_after_a_quiet_pass() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, _bob, space) = shared_space(&server);
        let dave_id = account_id(account(0xd0));
        server_member(&server, &alice, space, &dave_id);
        // Bob is served; dave, with no account yet, waits: a quiet pass.
        deliver(&server, &alice, &[], space);
        assert_eq!(deliver(&server, &alice, &[], space), 0);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 1);

        let dave = device(&server, account(0xd0), MemoryStore::new(), 8);
        dave.activate(&server);
        assert_eq!(deliver(&server, &alice, &[], space), 1, "and dave");
    });
}

/// Contract: a member that holds only an older version (it was removed,
/// the space was rotated, and it was added again) delivers nothing: the
/// version new members lack is one it does not hold. Not holding the
/// current version, its pass doesn't check the rotation mark either; a
/// holder's does.
#[test]
fn a_member_holding_only_an_older_version_does_not_deliver() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        deliver(&server, &alice, &[&bob, &carol], space);
        pump(&server, &bob.db);
        bob.acquire(&server, &space_address(&bob, space)).unwrap();
        let member_of = |who: &Device| {
            all(&server, Query::from(MEMBERS))
                .unwrap()
                .into_iter()
                .find(|row| {
                    row.cell("accountId")
                        == Some(Value::Uuid(uuid::Uuid::parse_str(&who.id()).unwrap()))
                })
                .unwrap()
                .row_uuid()
        };
        // Bob leaves, the space rotates (to carol only), bob returns.
        block_on(
            alice
                .db
                .delete(MEMBERS, member_of(&bob), Default::default()),
        )
        .unwrap();
        pump(&server, &alice.db);
        drive(
            &server,
            &[&alice.db],
            alice
                .client
                .rotate(&alice.db, &space_address(&alice, space)),
        )
        .unwrap();
        add_member(&server, &alice, space, &bob.id());
        pump(&server, &bob.db);
        let dave = device(&server, account(0xd0), MemoryStore::new(), 8);
        dave.activate(&server);
        server_member(&server, &alice, space, &dave.id());
        let before = count(&server, "__e2ee_space_deliveries");

        // Bob holds the first version only: he has nothing dave lacks.
        let checks = bob.client.delivery_mark_checks();
        assert_eq!(deliver(&server, &bob, &[&alice], space), 0);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), before);
        assert_eq!(
            bob.client.delivery_mark_checks(),
            checks,
            "bob lacks the current version"
        );
        let checks = alice.client.delivery_mark_checks();
        assert_eq!(
            deliver(&server, &alice, &[&bob], space),
            2,
            "alice serves dave and bob"
        );
        assert!(alice.client.delivery_mark_checks() > checks);
    });
}

/// Contract: after a recovery rotation a member that lacks a skipped
/// version gets it from a holder of that version that does not hold the
/// current one: carol, removed while bob (who holds only the first version)
/// made the recovery rotation and added again, holds the skipped version and
/// delivers it to dave and bob, though she lacks the current version.
///
/// ```text
/// K0 ── K1 (rotation, bob not a member) ── K2 (bob's recovery, history K0: K1 skipped)
/// carol holds K1, not K2 ──pass──► K1 to dave and bob
/// ```
#[test]
fn a_holder_of_a_skipped_version_delivers_it_without_the_current_one() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let carol = device(&server, account(0xc0), MemoryStore::new(), 7);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        deliver(&server, &alice, &[&bob, &carol], space);
        let member_of = |who: &Device| {
            all(&server, Query::from(MEMBERS))
                .unwrap()
                .into_iter()
                .find(|row| {
                    row.cell("accountId")
                        == Some(Value::Uuid(uuid::Uuid::parse_str(&who.id()).unwrap()))
                })
                .unwrap()
                .row_uuid()
        };
        let acquire = |who: &Device| {
            pump(&server, &who.db);
            who.acquire(&server, &space_address(who, space)).unwrap()
        };
        acquire(&bob);
        acquire(&carol);

        // K1: made while bob is not a member, so he never gets it.
        block_on(
            alice
                .db
                .delete(MEMBERS, member_of(&bob), Default::default()),
        )
        .unwrap();
        pump(&server, &alice.db);
        drive(
            &server,
            &[&alice.db],
            alice
                .client
                .rotate(&alice.db, &space_address(&alice, space)),
        )
        .unwrap();
        pump(&server, &carol.db);
        acquire(&carol);
        add_member(&server, &alice, space, &bob.id());

        // K2: bob, who holds K0 only, recovers; carol is out meanwhile, so
        // she does not get it, and K1 is skipped.
        block_on(
            alice
                .db
                .delete(MEMBERS, member_of(&carol), Default::default()),
        )
        .unwrap();
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        drive(
            &server,
            &[&bob.db, &alice.db],
            bob.client
                .recover_rotation(&bob.db, &space_address(&bob, space)),
        )
        .unwrap();
        add_member(&server, &alice, space, &carol.id());
        pump(&server, &carol.db);
        let dave = device(&server, account(0xd0), MemoryStore::new(), 8);
        dave.activate(&server);
        server_member(&server, &alice, space, &dave.id());
        let before = count(&server, "__e2ee_space_deliveries");

        // Carol holds the skipped K1 but not the current K2: she delivers
        // K1 to dave and to bob, who lack it.
        assert_eq!(deliver(&server, &carol, &[&alice, &bob], space), 2);
        assert_eq!(count(&server, "__e2ee_space_deliveries"), before + 2);
        pump(&server, &dave.db);
        dave.acquire(&server, &space_address(&dave, space)).unwrap();
        let depths: Vec<usize> = dave.client.with_held(|held| {
            held.roots_of(&address(&dave.db, space))
                .into_iter()
                .flat_map(|root| root.held().map(|(depth, _)| depth))
                .collect()
        });
        // The skipped K1 and, through its history, K0; not the current K2.
        assert_eq!(depths, [0, 1], "dave holds the skipped version");
    });
}

/// Bob, removed while Alice rotated the space two and then five times, is
/// added back and recovers. His recovery reads the newer versions' deliveries
/// to him in one query, however many versions he missed.
#[test]
fn recovery_reads_missed_versions_in_one_query() {
    within(|| {
        let mut counts = Vec::new();
        for rotations in [2, 5] {
            let server = secure_authority_with(&EncryptionSettings::default(), None);
            let (alice, bob, space) = shared_space(&server);
            assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
            block_on(server.delete(MEMBERS, member_row(&server, &bob.id()), Default::default()))
                .unwrap();
            for _ in 0..rotations {
                alice
                    .rotate(&server, &space_address(&alice, space))
                    .unwrap();
            }
            server_member(&server, &alice, space, &bob.id());
            pump(&server, &bob.db);
            bob.client.take_delivery_reads();
            drive(
                &server,
                &[&bob.db],
                bob.client
                    .recover_rotation(&bob.db, &space_address(&bob, space)),
            )
            .unwrap();
            counts.push(bob.client.take_delivery_reads().2);
        }
        assert_eq!(counts[0], counts[1], "{counts:?}");
    });
}

/// Carol's recovery wraps K1, even though Bob's recovery skipped it and Carol
/// never received K2.
///
/// ```text
/// K0 ── K1 (Alice, Bob out) ── K2 (Bob, history K0, Carol out)
///                            └── K3 (Carol, predecessor K2, history K1)
/// ```
#[test]
fn recovery_rotation_wraps_the_newest_key_in_skipped_history() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let carol = device(&server, account(0xc0), MemoryStore::new(), 3);
        carol.activate(&server);
        add_member(&server, &alice, space, &carol.id());
        assert_eq!(deliver(&server, &alice, &[&bob, &carol], space), 2);

        let successors = "__e2ee_space_successors";
        let remove = |device: &Device| {
            block_on(server.delete(
                MEMBERS,
                member_row(&server, &device.id()),
                Default::default(),
            ))
            .unwrap();
        };
        let recover = |device: &Device| {
            drive(
                &server,
                &[&device.db],
                device
                    .client
                    .recover_rotation(&device.db, &space_address(device, space)),
            )
            .unwrap()
        };
        remove(&bob);
        assert_eq!(
            alice
                .rotate(&server, &space_address(&alice, space))
                .unwrap(),
            1
        );
        let k1 = all(&server, Query::from(successors))
            .unwrap()
            .remove(0)
            .cell("epochId")
            .unwrap();

        remove(&carol);
        server_member(&server, &alice, space, &bob.id());
        assert_eq!(recover(&bob), 1);
        let row = all(
            &server,
            Query::from(successors).filter(eq(col("predecessor"), lit(k1.clone()))),
        )
        .unwrap()
        .remove(0);
        let k2 = row.cell("epochId").unwrap();
        assert_ne!(row.cell("historyEpochId"), Some(k1.clone()));

        server_member(&server, &alice, space, &carol.id());
        assert_eq!(recover(&carol), 2);
        let row = all(
            &server,
            Query::from(successors).filter(eq(col("predecessor"), lit(k2))),
        )
        .unwrap()
        .remove(0);
        assert_eq!(row.cell("historyEpochId"), Some(k1));
        let deliveries = all(
            &server,
            Query::from("__e2ee_space_deliveries")
                .filter(eq(col("keyEpochId"), lit(row.cell("epochId").unwrap()))),
        )
        .unwrap();
        let mut recipients: Vec<_> = deliveries
            .iter()
            .map(|row| match row.cell("recipientAccountId").unwrap() {
                Value::Uuid(id) => id.to_string(),
                value => panic!("expected a recipient account: {value:?}"),
            })
            .collect();
        recipients.sort();
        assert_eq!(recipients, [alice.id(), bob.id()]);
    });
}

/// Alice and bob, both members of one project, each writing a note offline:
/// each creates the space, bob's root reaches the authority first, so
/// alice's creation is lost. Returns the project.
fn offline_creators(
    server: &Db,
    alice: &Device,
    bob: &Device,
    space: uuid::Uuid,
) -> jazz::ids::RowUuid {
    let mut alices = None;
    for (device, body) in [(alice, "alice's note"), (bob, "bob's note")] {
        device.client.set_online(false);
        let handle = block_on(host_write(&device.client, &device.db, async || {
            device
                .db
                .insert("notes", note(space, body), Default::default())
                .await
        }))
        .unwrap();
        if body.starts_with("alice") {
            alices = Some(handle.row_uuid());
        }
        device.client.set_online(true);
    }
    // Bob's root is accepted first, then alice's.
    pump(server, &bob.db);
    pump(server, &alice.db);
    alices.expect("alice wrote a note")
}

/// Contract: two offline creators race; the loser's rows, which every other
/// member reports `invalid-ciphertext`, are repaired once she holds the real
/// key (by delivery) and are then readable by both.
///
/// ```text
/// alice, bob offline: each creates the space and writes a note
/// bob's root first ──► alice's key refused; alice's note unreadable to bob
/// bob delivers K ──► alice repairs (rewrites her note under K) ──► both read both
/// ```
#[test]
fn a_lost_creations_rows_are_repaired_and_readable_by_both() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        offline_creators(&server, &alice, &bob, space);
        assert_eq!(count(&server, SPACES), 2);
        drive(&server, &[&bob.db], bob.client.reconcile(&bob.db)).unwrap();
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(marks(&alice, space), [KeyMark::Refused]);
        // Bob reads only his own note: alice's is under a key he cannot
        // verify.
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 1);

        // Alice waits for the real key: nothing to repair with yet.
        assert_eq!(
            drive(
                &server,
                &[&alice.db],
                alice
                    .client
                    .repair_space(&alice.db, &space_address(&alice, space))
            )
            .unwrap(),
            0
        );
        assert_eq!(deliver(&server, &bob, &[&alice], space), 1);
        pump(&server, &alice.db);
        drive(
            &server,
            &[&alice.db],
            alice
                .client
                .acquire(&alice.db, &space_address(&alice, space)),
        )
        .unwrap();
        let repaired = drive(
            &server,
            &[&alice.db],
            alice
                .client
                .repair_space(&alice.db, &space_address(&alice, space)),
        )
        .unwrap();
        assert_eq!(repaired, 1);
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 2);
        assert_eq!(read_notes(&server, &alice, space).unwrap().len(), 2);
        // Nothing left to repair.
        assert_eq!(
            drive(
                &server,
                &[&alice.db],
                alice
                    .client
                    .repair_space(&alice.db, &space_address(&alice, space))
            )
            .unwrap(),
            0
        );
    });
}

/// Contract: a second repairer never overwrites the first: two repairs of
/// one space run at once (as two tabs of one device would), both read the
/// row, the first commits, the second's read changed, so it conflicts, reads
/// again and finds nothing left under the losing key; the rows are rewritten
/// once. A concurrent edit of a cell is left alone the same way, since the
/// repair rewrites only cells still under the losing key.
#[test]
fn a_second_repairer_conflicts_and_overwrites_nothing() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        let alices_note = offline_creators(&server, &alice, &bob, space);
        drive(&server, &[&bob.db], bob.client.reconcile(&bob.db)).unwrap();
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        deliver(&server, &bob, &[&alice], space);
        pump(&server, &alice.db);
        drive(
            &server,
            &[&alice.db],
            alice
                .client
                .acquire(&alice.db, &space_address(&alice, space)),
        )
        .unwrap();

        // Bob rewrites the body of her note first; the repair leaves it.
        write_update(&server, &bob, alices_note, "bob's edit");
        pump(&server, &bob.db);
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        let (first, second) = drive(
            &server,
            &[&alice.db],
            futures::future::join(
                alice.client.repair_space(&alice.db, &address),
                alice.client.repair_space(&alice.db, &address),
            ),
        );
        assert_eq!(first.unwrap() + second.unwrap(), 1, "rewritten once");
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        let bodies = |device: &Device| {
            let mut bodies: Vec<_> = read_notes(&server, device, space)
                .unwrap()
                .iter()
                .map(|row| row.cell("body"))
                .collect();
            bodies.sort_by_key(|body| format!("{body:?}"));
            bodies
        };
        let expected = vec![Some(text("bob's edit")), Some(text("bob's note"))];
        assert_eq!(bodies(&bob), expected);
        assert_eq!(bodies(&alice), expected);
    });
}

/// Contract: a repair interrupted between batches keeps the losing key and
/// finishes after a restart (protocol §3.2): alice lost the creation race
/// with more rows than one batch rewrites; her repair is stopped once the
/// first batch has committed (the second batch's transaction never
/// commits), her runtime and store are opened again, and the repair
/// rewrites the rest; bob reads every row.
///
/// ```text
/// alice, bob offline: each creates the space; alice writes 120 notes
/// bob's root first ──► alice's key refused; bob delivers K
/// alice repairs: batch 1 (100 rows) commits ──✗ interrupted
/// alice restarts ──► key still held `refused` ──► repair: the other 20
/// ```
#[test]
fn a_repair_interrupted_between_batches_finishes_after_a_restart() {
    const ROWS: usize = 120;
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alice.sqlite");
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let who = account(0xa1);
        let store = MemoryStore::new();
        let settings = EncryptionSettings::default();
        let open_alice = |store: &MemoryStore| {
            let client = open_account(Rc::new(store.clone()), who, settings.clone(), None);
            let (db, link) = session(&client, &server, who, &settings, 1, Some(&path));
            let alice = Device {
                who,
                client,
                db,
                _link: Some(link),
                live: Default::default(),
            };
            alice.activate(&server);
            alice.follow_notes(&server);
            alice
        };
        let alice = open_alice(&store);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        bob.follow_notes(&server);
        pump(&server, &bob.db);

        // Both create the space offline; bob's root reaches the authority
        // first, so alice's creation, and her rows, are lost.
        for (device, rows) in [(&alice, ROWS), (&bob, 1)] {
            device.client.set_online(false);
            for n in 0..rows {
                block_on(host_write(&device.client, &device.db, async || {
                    device
                        .db
                        .insert(
                            "notes",
                            note(space, &format!("note {n}")),
                            Default::default(),
                        )
                        .await
                }))
                .unwrap();
            }
            device.client.set_online(true);
        }
        pump(&server, &bob.db);
        pump(&server, &alice.db);
        drive(&server, &[&bob.db], bob.client.reconcile(&bob.db)).unwrap();
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(marks(&alice, space), [KeyMark::Refused]);
        assert_eq!(deliver(&server, &bob, &[&alice], space), 1);
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        alice.acquire(&server, &address).unwrap();

        // What bob's store shows him: his note, and alice's rows once they
        // are under the real key.
        let readable = || {
            let query = Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(space))));
            all(&bob.db, query).unwrap().len()
        };
        assert_eq!(readable(), 1);

        // The repair runs until bob sees its first batch, and is then
        // dropped, as a closed tab or a killed process stops it.
        {
            let repair = alice.client.repair_space(&alice.db, &address);
            let mut repair = std::pin::pin!(repair);
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            let mut interrupted = false;
            for _ in 0..2_000 {
                if let std::task::Poll::Ready(done) = repair.as_mut().poll(&mut cx) {
                    panic!("the repair finished before it was interrupted: {done:?}");
                }
                block_on(alice.db.tick()).unwrap();
                block_on(server.tick()).unwrap();
                block_on(bob.db.tick()).unwrap();
                if readable() > 1 {
                    interrupted = true;
                    break;
                }
            }
            assert!(interrupted, "the first batch committed");
        }
        assert_eq!(readable(), 1 + 100, "one batch of the repair committed");

        // A restart: the runtime and the store are opened again.
        drop(alice);
        let alice = open_alice(&store);
        assert!(
            marks(&alice, space).contains(&KeyMark::Refused),
            "the losing key is kept: it still opens the rows not yet repaired"
        );
        let rest = drive(
            &server,
            &[&alice.db],
            alice.client.repair_space(&alice.db, &address),
        )
        .unwrap();
        assert_eq!(rest, ROWS - 100);
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        assert_eq!(readable(), 1 + ROWS, "bob reads every row");
        assert_eq!(read_notes(&server, &alice, space).unwrap().len(), 1 + ROWS);
    });
}

/// An update of a note's body through the host write path.
fn write_update(server: &Db, device: &Device, row: jazz::ids::RowUuid, body: &str) {
    drive(
        server,
        &[&device.db],
        host_write(&device.client, &device.db, async || {
            device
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
}

fn reset_settings() -> EncryptionSettings {
    EncryptionSettings {
        allow_account_reset: true,
        ..Default::default()
    }
}

/// [`device`] under `settings`.
fn device_with(
    server: &Db,
    who: AuthorSubject,
    store: MemoryStore,
    node: u8,
    settings: &EncryptionSettings,
) -> Device {
    let client = open_account(Rc::new(store), who, settings.clone(), None);
    let (db, link) = session(&client, server, who, settings, node, None);
    Device {
        who,
        client,
        db,
        _link: Some(link),
        live: Default::default(),
    }
}

/// Bob's second device resets his account (his first device is lost): the
/// account is on a new generation and holds nothing.
fn reset_account_on(server: &Db, device: &Device) {
    assert_eq!(
        drive(
            server,
            &[&device.db],
            device.client.ensure_account(&device.db)
        )
        .unwrap(),
        AccountStatus::AwaitingApproval
    );
    assert_eq!(
        drive(
            server,
            &[&device.db],
            device.client.reset_account(&device.db)
        )
        .unwrap(),
        AccountStatus::Active
    );
}

fn resets(events: &Rc<RefCell<Vec<Report>>>) -> Vec<(String, u64)> {
    events
        .borrow()
        .iter()
        .filter_map(|report| match report {
            Report::AccountReset {
                account,
                generation,
                ..
            } => Some((account.clone(), *generation)),
            _ => None,
        })
        .collect()
}

/// Bob resets after Alice starts watching their space. Until its first
/// encrypted write there is no space root, but Alice still hears the reset once.
#[test]
fn a_watched_rootless_space_reports_a_members_reset() {
    within(|| {
        let settings = reset_settings();
        let server = secure_authority_with(&settings, None);
        let alice = device_with(&server, account(0xa1), MemoryStore::new(), 1, &settings);
        let bob = device_with(&server, account(0xb0), MemoryStore::new(), 2, &settings);
        alice.activate(&server);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        let address = space_address(&alice, space);
        let other = new_project(&server, &alice, "notes");
        add_member(&server, &alice, other, &bob.id());
        let other_address = space_address(&alice, other);
        let events = reports_of(&alice);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        watch.use_space(&address);
        watch.use_space(&other_address);
        let mut sync = || {
            pump(&server, &alice.db);
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap();
        };
        sync();
        sync();
        assert!(resets(&events).is_empty());
        let bob2 = device_with(&server, bob.who, MemoryStore::new(), 3, &settings);
        reset_account_on(&server, &bob2);
        sync();
        sync();
        let events = events.borrow();
        assert_eq!(events.len(), 2);
        for space in [address, other_address] {
            assert!(events.contains(&Report::AccountReset {
                account: bob.id(),
                space,
                generation: 1
            }));
        }
        assert_eq!(count(&server, SPACES), 0);
    });
}

/// Alice skips Carol's unsupported account ledger and still delivers the
/// space key to Bob, who can then read Alice's note.
#[test]
fn an_unsupported_member_does_not_block_delivery_to_another_member() {
    within(|| {
        let settings = EncryptionSettings::default();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.sqlite");
        let carol = account(0xc0);
        {
            let server = secure_authority_with(&settings, Some(&path));
            device(&server, carol, MemoryStore::new(), 3).activate(&server);
        }
        tamper(&path, "__e2ee_account_roots", "ledgerVersion", 2i64);

        let server = secure_authority_with(&settings, Some(&path));
        let (alice, bob, space) = shared_space(&server);
        add_member(&server, &alice, space, &account_id(carol));
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        pump(&server, &bob.db);
        let rows = read_notes(&server, &bob, space).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cell("body"), Some(text(SECRET)));
    });
}

/// Alice skips Carol's account because its root has no device keys and still
/// delivers the space key to Bob, who can then read Alice's note.
#[test]
fn a_member_missing_root_device_keys_does_not_block_delivery_to_another_member() {
    within(|| {
        let settings = EncryptionSettings::default();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.sqlite");
        let carol = account(0xc0);
        {
            let server = secure_authority_with(&settings, Some(&path));
            device(&server, carol, MemoryStore::new(), 3).activate(&server);
        }
        let deleted = rusqlite::Connection::open(&path)
            .unwrap()
            .execute("DELETE FROM __e2ee_device_keys", [])
            .unwrap();
        assert!(deleted > 0);

        let server = secure_authority_with(&settings, Some(&path));
        let (alice, bob, space) = shared_space(&server);
        add_member(&server, &alice, space, &account_id(carol));
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        pump(&server, &bob.db);
        let rows = read_notes(&server, &bob, space).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cell("body"), Some(text(SECRET)));
    });
}

/// A space Alice and Bob share, with two more members this client cannot
/// evaluate: Carol, whose account history needs a capability it lacks, and
/// Dave, whose history contradicts itself. Returns the server, Alice, Bob,
/// the space, Carol's and Dave's account IDs, and the reports Alice makes.
#[allow(clippy::type_complexity)]
fn space_with_unevaluable_members(
    dir: &std::path::Path,
) -> (
    Db,
    Device,
    Device,
    uuid::Uuid,
    String,
    String,
    Rc<RefCell<Vec<Report>>>,
) {
    let settings = EncryptionSettings::default();
    let path = dir.join("server.sqlite");
    let carol = account(0xc0);
    {
        let server = secure_authority_with(&settings, Some(&path));
        device(&server, carol, MemoryStore::new(), 3).activate(&server);
    }
    tamper(&path, "__e2ee_account_roots", "ledgerVersion", 2i64);
    let server = secure_authority_with(&settings, Some(&path));
    let dave = device(&server, account(0xd0), MemoryStore::new(), 4);
    dave.activate(&server);
    let (alice, bob, space) = shared_space(&server);
    add_member(&server, &alice, space, &account_id(carol));
    add_member(&server, &alice, space, &dave.id());
    contradict_history(&server, &dave.id());
    let seen = reports_of(&alice);
    (
        server,
        alice,
        bob,
        space,
        account_id(carol),
        dave.id(),
        seen,
    )
}

/// Whether `seen` tells `undeliverable-member` for `account` in `space`.
fn told_undeliverable(
    seen: &Rc<RefCell<Vec<Report>>>,
    space: &jazz::e2ee::SpaceAddress,
    account: &str,
) -> bool {
    seen.borrow().iter().any(|report| {
        matches!(
            report,
            Report::UndeliverableMember { space: at, account: skipped, .. }
                if at == space && skipped == account
        )
    })
}

/// Contract: a pass that skips members it cannot evaluate tells the app
/// `undeliverable-member` for each, as the rest of a rotation does, and
/// still serves the others: Carol (a capability this client lacks) and Dave
/// (a contradiction) are told, and Bob gets his delivery (protocol §3.4).
///
/// ```text
/// alice ──pass──► bob: delivery      undeliverable-member: carol, dave
/// ```
#[test]
fn a_pass_tells_each_member_it_cannot_evaluate() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let (server, alice, bob, space, carol, dave, seen) =
            space_with_unevaluable_members(dir.path());
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        let at = space_address(&alice, space);
        assert!(
            told_undeliverable(&seen, &at, &carol),
            "{:?}",
            seen.borrow()
        );
        assert!(told_undeliverable(&seen, &at, &dave), "{:?}", seen.borrow());
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 1);
    });
}

/// Contract: a rotation's own batch that skips members it cannot evaluate
/// tells the app `undeliverable-member` for each, and still delivers the new
/// version to the others: Carol and Dave are told, and Bob reads a note
/// written after the rotation (protocol §3.5).
///
/// ```text
/// alice ──rotate──► successor + bob's delivery      undeliverable-member: carol, dave
/// ```
#[test]
fn a_rotation_batch_tells_each_member_it_cannot_evaluate() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let (server, alice, bob, space, carol, dave, seen) =
            space_with_unevaluable_members(dir.path());
        let at = space_address(&alice, space);
        assert_eq!(alice.rotate(&server, &at).unwrap(), 1);
        assert!(
            told_undeliverable(&seen, &at, &carol),
            "{:?}",
            seen.borrow()
        );
        assert!(told_undeliverable(&seen, &at, &dave), "{:?}", seen.borrow());
        write_note(&server, &alice, space, "after").unwrap();
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 2);
    });
}

/// When Alice's provider cannot verify Bob's device approval, delivery in
/// their rootless space returns the provider error. A retry after the provider
/// recovers finds that the space still has no root.
///
/// ```text
/// bob ──approves──► second device
/// alice ──deliver──► provider failure ──retry──► zero deliveries
/// ```
#[test]
fn a_rootless_delivery_pass_preserves_a_members_replay_failure() {
    use jazz_e2ee::OsRandom;
    use jazz_e2ee::registry::Registry;
    use jazz_e2ee_client::ClientConfig;
    use mechanisms::{FLAKY_SIGN, FlakySigner};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    within(|| {
        let signing = serde_json::json!({ "id": FLAKY_SIGN.id, "version": FLAKY_SIGN.version });
        let settings = EncryptionSettings {
            mechanisms: Some(serde_json::json!({
                "selected": { "signature": signing }, "allowed": { "signature": [signing] }
            })),
            ..Default::default()
        };
        let server = secure_authority_with(&settings, None);
        let make_device = |who, node, fails| {
            let mut registry = Registry::builtin();
            registry
                .register_signer(Arc::new(FlakySigner {
                    fails,
                    record_marker: Some(b"jazz.e2ee.public-device-approval.v1"),
                }))
                .unwrap();
            let client = block_on(E2eeClient::open(ClientConfig {
                store: Rc::new(MemoryStore::new()),
                declarations: declarations_with(settings.clone()),
                account_id: account_id(who),
                registry,
                random: Box::new(OsRandom),
                device_account: None,
            }))
            .unwrap();
            let (db, link) = session(&client, &server, who, &settings, node, None);
            Device {
                who,
                client,
                db,
                _link: Some(link),
                live: Default::default(),
            }
        };
        let alice_fails = Arc::new(AtomicBool::new(false));
        let alice = make_device(account(0xa1), 1, alice_fails.clone());
        let bob_fails = Arc::new(AtomicBool::new(false));
        let bob = make_device(account(0xb0), 2, bob_fails.clone());
        let second = make_device(bob.who, 3, bob_fails);
        alice.activate(&server);
        bob.activate(&server);

        let bob_dbs = [&bob.db, &second.db];
        assert_eq!(
            drive(&server, &bob_dbs, second.client.ensure_account(&second.db)).unwrap(),
            AccountStatus::AwaitingApproval
        );
        let pending = drive(
            &server,
            &bob_dbs,
            bob.client
                .challenge_device(&bob.db, &second.client.device().unwrap().id),
        )
        .unwrap();
        let code = drive(
            &server,
            &bob_dbs,
            second.client.answer_challenge(&second.db),
        )
        .unwrap();
        drive(
            &server,
            &bob_dbs,
            bob.client.approve_device(&bob.db, &pending, &code),
        )
        .unwrap();

        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        let address = space_address(&alice, space);
        let sync = || {
            let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
            watch.use_space(&address);
            alice
                .sync_spaces(&server, &mut watch)
                .unwrap()
                .into_iter()
                .find(|(space, _)| space == &address)
                .unwrap()
                .1
        };
        alice_fails.store(true, Ordering::SeqCst);
        assert!(matches!(
            sync(),
            Err(ClientError::Protocol(ProtocolError::ProviderFailure))
        ));
        alice_fails.store(false, Ordering::SeqCst);
        assert_eq!(sync().unwrap(), SpaceKeyState::NoRoot);
        assert_eq!(count(&server, SPACES), 0);
    });
}

/// Alice delivers to Bob's signed sealing record. Bob's first space read
/// finds the record conflicts with his epoch key. Later space and account
/// reads report neither a duplicate nor a faulty delivery by Alice.
#[test]
fn a_space_read_reports_the_conflicting_sealing_record_once() {
    use jazz_e2ee::mechanisms::key_seal;
    use jazz_e2ee::protocol::derive::account_sealing_key_pair;
    use jazz_e2ee::protocol::domain::AppDomain;
    use jazz_e2ee::registry::Registry;

    within(|| {
        let settings = EncryptionSettings::default();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.sqlite");
        let who = account(0xb0);
        let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
        {
            let server = secure_authority_with(&settings, Some(&path));
            let (db, _link) = session(&client, &server, who, &settings, 1, None);
            drive(&server, &[&db], client.ensure_account(&db)).unwrap();
        }
        let mut record = client
            .with_account(|a| a.public.account_keys[0].row.clone())
            .unwrap();
        let domain = AppDomain::new(
            &app_id().as_object_id().uuid().to_string(),
            Some(ENVIRONMENT),
        )
        .unwrap()
        .account(client.account_id())
        .unwrap();
        let signing_device = client.device().unwrap().clone();
        let registry = Registry::builtin();
        let signer = registry
            .signer(signing_device.signing.public.mechanism.as_mechanism())
            .unwrap();
        record.public_key = account_sealing_key_pair(&key_seal::Builtin, &[9; 32])
            .unwrap()
            .public
            .bytes;
        record.signature = signer
            .sign(
                &signing_device.signing,
                &record.signed_bytes(&domain).unwrap(),
            )
            .unwrap();
        // Model a co-published, correctly signed record with the wrong public key.
        tamper(
            &path,
            "__e2ee_account_keys",
            "publicKey",
            &record.public_key,
        );
        tamper(&path, "__e2ee_account_keys", "signature", &record.signature);
        let server = secure_authority_with(&settings, Some(&path));
        let (db, link) = session(&client, &server, who, &settings, 2, None);
        let bob = Device {
            who,
            client,
            db,
            _link: Some(link),
            live: Default::default(),
        };
        let alice = device(&server, account(0xa1), MemoryStore::new(), 3);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        let events = reports_of(&bob);
        let expected = [Report::ConflictingAccountKey {
            record_id: record.id,
            signer_id: record.signer_id,
            epoch_id: record.epoch_id,
        }];
        let address = space_address(&bob, space);
        for _ in 0..2 {
            assert_eq!(
                drive(&server, &[&bob.db], bob.client.acquire(&bob.db, &address)).unwrap(),
                SpaceKeyState::KeyPending
            );
            assert_eq!(&*events.borrow(), &expected);
        }
        bob.activate(&server);
        assert_eq!(&*events.borrow(), &expected);
    });
}

/// Contract: a reset account reads again after re-delivery, and the other
/// members see `account-reset`, once: bob's account is reset on a second
/// device (his first is lost); alice, a holder, finds him lacking the
/// version for his new generation, delivers it by her pass, and reports the
/// reset once per space, account and generation; bob's new device then
/// reads what alice wrote.
///
/// ```text
/// bob (generation 0) holds K ──reset on a new device──► generation 1, no key
/// alice: pass ──account-reset {bob, 1} (once)──► delivery to bob's new key
/// bob's new device ──acquire──► reads alice's note
/// ```
#[test]
fn a_reset_account_reads_again_after_redelivery_and_members_see_the_reset() {
    within(|| {
        let settings = reset_settings();
        let server = secure_authority_with(&settings, None);
        let alice = device_with(&server, account(0xa1), MemoryStore::new(), 1, &settings);
        alice.activate(&server);
        let bob = device_with(&server, account(0xb0), MemoryStore::new(), 2, &settings);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        let events = reports_of(&alice);
        assert!(resets(&events).is_empty());

        let bob2 = device_with(&server, account(0xb0), MemoryStore::new(), 3, &settings);
        reset_account_on(&server, &bob2);
        pump(&server, &alice.db);
        assert_eq!(
            deliver(&server, &alice, &[&bob2], space),
            1,
            "to his new generation"
        );
        assert_eq!(resets(&events), [(bob2.id(), 1)]);
        assert_eq!(deliver(&server, &alice, &[&bob2], space), 0);
        assert_eq!(resets(&events).len(), 1, "once");

        bob2.follow_notes(&server);
        let rows = read_notes(&server, &bob2, space).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cell("body"), Some(text(SECRET)));
    });
}

/// Contract: a server that hides the reset from a holder (an older copy)
/// costs nothing: the holder sees bob's old generation with its delivery,
/// delivers and reports nothing; once the holder reaches the real state it
/// delivers to the new generation and reports the reset.
#[test]
fn a_hidden_reset_is_seen_once_the_holder_reaches_the_real_state() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("server.sqlite");
        let old = dir.path().join("old.sqlite");
        let settings = reset_settings();
        let alice_store = MemoryStore::new();
        let (space, bob2) = {
            let server = secure_authority_with(&settings, Some(&live));
            let alice = device_with(&server, account(0xa1), alice_store.clone(), 1, &settings);
            alice.activate(&server);
            let bob = device_with(&server, account(0xb0), MemoryStore::new(), 2, &settings);
            bob.activate(&server);
            let space = new_project(&server, &alice, "plans");
            add_member(&server, &alice, space, &bob.id());
            write_note(&server, &alice, space, SECRET).unwrap();
            pump(&server, &alice.db);
            drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
            assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
            for suffix in ["", "-wal", "-shm"] {
                let source = format!("{}{suffix}", live.display());
                if std::path::Path::new(&source).exists() {
                    std::fs::copy(&source, format!("{}{suffix}", old.display())).unwrap();
                }
            }
            let bob2 = device_with(&server, account(0xb0), MemoryStore::new(), 3, &settings);
            reset_account_on(&server, &bob2);
            (space, bob2.id())
        };
        // The older copy knows no reset.
        let hiding = secure_authority_with(&settings, Some(&old));
        let alice = device_with(&hiding, account(0xa1), alice_store.clone(), 4, &settings);
        alice.activate(&hiding);
        let events = reports_of(&alice);
        assert_eq!(deliver(&hiding, &alice, &[], space), 0);
        assert!(resets(&events).is_empty());
        drop(alice);

        let server = secure_authority_with(&settings, Some(&live));
        let alice = device_with(&server, account(0xa1), alice_store, 5, &settings);
        alice.activate(&server);
        let events = reports_of(&alice);
        assert_eq!(deliver(&server, &alice, &[], space), 1);
        assert_eq!(resets(&events), [(bob2, 1)]);
    });
}

/// Contract: the natural-moment call repairs by itself: once bob has
/// delivered the real key, alice's `deliver_keys` (start, reconnect or the
/// app's trigger) acquires it and rewrites her lost creation's rows, with no
/// call of the repair.
#[test]
fn the_natural_moment_repairs_a_lost_creations_rows() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        offline_creators(&server, &alice, &bob, space);
        drive(&server, &[&bob.db], bob.client.reconcile(&bob.db)).unwrap();
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(deliver(&server, &bob, &[&alice], space), 1);
        pump(&server, &alice.db);
        drive(
            &server,
            &[&alice.db],
            alice
                .client
                .acquire(&alice.db, &space_address(&alice, space)),
        )
        .unwrap();
        drive(&server, &[&alice.db], alice.client.deliver_keys(&alice.db)).unwrap();
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 2);
    });
}

/// Contract: a server that hides bob's delivery from alice (an older copy)
/// only delays the repair: she has no real key, so her repair waits and
/// writes nothing, her rows stay unreadable to bob; once she reaches the
/// real state she repairs them.
#[test]
fn a_hidden_delivery_makes_the_repair_wait() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("server.sqlite");
        let old = dir.path().join("old.sqlite");
        let settings = EncryptionSettings::default();
        let alice_store = MemoryStore::new();
        let bob_store = MemoryStore::new();
        let space = {
            let server = secure_authority_with(&settings, Some(&live));
            let alice = device(&server, account(0xa1), alice_store.clone(), 1);
            alice.activate(&server);
            let bob = device(&server, account(0xb0), bob_store.clone(), 2);
            bob.activate(&server);
            let space = new_project(&server, &alice, "plans");
            add_member(&server, &alice, space, &bob.id());
            alice.follow_notes(&server);
            bob.follow_notes(&server);
            pump(&server, &bob.db);
            offline_creators(&server, &alice, &bob, space);
            drive(&server, &[&bob.db], bob.client.reconcile(&bob.db)).unwrap();
            drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
            for suffix in ["", "-wal", "-shm"] {
                let source = format!("{}{suffix}", live.display());
                if std::path::Path::new(&source).exists() {
                    std::fs::copy(&source, format!("{}{suffix}", old.display())).unwrap();
                }
            }
            assert_eq!(deliver(&server, &bob, &[&alice], space), 1);
            space
        };

        let hiding = secure_authority_with(&settings, Some(&old));
        let alice = device(&hiding, account(0xa1), alice_store.clone(), 3);
        alice.activate(&hiding);
        let address = space_address(&alice, space);
        drive(
            &hiding,
            &[&alice.db],
            alice.client.acquire(&alice.db, &address),
        )
        .unwrap();
        assert_eq!(
            drive(
                &hiding,
                &[&alice.db],
                alice.client.repair_space(&alice.db, &address)
            )
            .unwrap(),
            0,
            "no real key: the repair waits"
        );
        drop(alice);

        let server = secure_authority_with(&settings, Some(&live));
        let alice = device(&server, account(0xa1), alice_store, 4);
        alice.activate(&server);
        alice.follow_notes(&server);
        alice.acquire(&server, &address).unwrap();
        assert_eq!(
            drive(
                &server,
                &[&alice.db],
                alice.client.repair_space(&alice.db, &address)
            )
            .unwrap(),
            1
        );
        let bob = device(&server, account(0xb0), bob_store, 5);
        bob.activate(&server);
        bob.follow_notes(&server);
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 2);
    });
}

/// Contract: the watch-run pass repairs too: a watched space whose real key
/// arrives has its lost creation's rows rewritten by `sync_spaces`, with no
/// call of the repair.
#[test]
fn a_watched_space_is_repaired_when_its_real_key_arrives() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        offline_creators(&server, &alice, &bob, space);
        drive(&server, &[&bob.db], bob.client.reconcile(&bob.db)).unwrap();
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let address = space_address(&alice, space);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        watch.use_space(&address);
        alice.sync_spaces(&server, &mut watch).unwrap();
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 1);

        // Bob delivers; alice's watch sees it and repairs.
        assert_eq!(deliver(&server, &bob, &[&alice], space), 1);
        pump(&server, &alice.db);
        let results = alice.sync_spaces(&server, &mut watch).unwrap();
        assert!(
            results.iter().all(|(_, state)| state.is_ok()),
            "{results:?}"
        );
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 2);
    });
}

/// The test app where notes can be written and read but never updated:
/// whoever wrote a note may not rewrite it, so a repair is refused.
fn locked_notes_schema() -> jazz::schema::JazzSchema {
    use jazz::tools::deployment::artifact::system_tables::{
        derive_e2ee_policies, with_e2ee_fragment,
    };
    use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TableSchemaBuilder};
    let locked = allow_all().with_update(Some(PolicyExpr::False), PolicyExpr::False);
    let builder = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("projects")
                .column("name", ColumnType::Text)
                .policies(allow_all()),
        )
        .table(
            TableSchemaBuilder::new("notes")
                .fk_column("projectId", "projects")
                .column("title", ColumnType::Text)
                .column("body", ColumnType::Bytea)
                .nullable_column("__e2ee_eq_body", ColumnType::Bytea)
                .nullable_column("__e2ee_eq_note", ColumnType::Bytea)
                .column("note", ColumnType::Bytea)
                .column("attachment", ColumnType::Bytea)
                .column("rank", ColumnType::Bytea)
                .nullable_column("plainNote", ColumnType::Text)
                .policies(locked),
        )
        .table(
            TableSchemaBuilder::new("vaults")
                .column("label", ColumnType::Text)
                .column("secret", ColumnType::Bytea)
                .policies(allow_all()),
        );
    let mut schema = with_e2ee_fragment(&builder.build());
    for (table, policies) in derive_e2ee_policies(
        &schema,
        &declarations().tables,
        &EncryptionSettings::default(),
    )
    .unwrap()
    {
        schema.get_mut(&table).unwrap().policies = policies;
    }
    jazz::schema::JazzSchema::new(&schema).unwrap()
}

fn locked_device(server: &Db, who: AuthorSubject, node: u8) -> Device {
    let client = open_account(
        Rc::new(MemoryStore::new()),
        who,
        EncryptionSettings::default(),
        None,
    );
    let config = jazz::db::DbConfig::new(
        locked_notes_schema(),
        jazz::db::DbIdentity {
            node: jazz::ids::NodeUuid::from_bytes([node; 16]),
            author: who,
        },
    )
    .with_e2ee(client.hooks());
    let db = block_on(Db::open(config)).unwrap();
    let (link, _wire) = link_as(&db, server, who);
    pump(server, &db);
    assert!(jazz::db::block_on(client.prepare(&db)).unwrap());
    Device {
        who,
        client,
        db,
        _link: Some(link),
        live: Default::default(),
    }
}

/// Contract: a creator that may not update the rows it wrote has its repair
/// refused (the application's own rules decide), and the natural moments
/// stop repairing the space for the rest of the run: the first
/// `deliver_keys` reports the refusal, the next does not try again, and the
/// rows stay unreadable to the other member.
#[test]
fn a_refused_repair_stops_at_the_natural_moments() {
    within(|| {
        let authority = block_on(Db::open(jazz::db::DbConfig::new(
            locked_notes_schema(),
            identity(0),
        )))
        .unwrap();
        jazz::db::block_on(authority.set_authority()).unwrap();
        let server = authority;
        let alice = locked_device(&server, account(0xa1), 1);
        alice.activate(&server);
        let bob = locked_device(&server, account(0xb0), 2);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        alice.follow_notes(&server);
        bob.follow_notes(&server);
        pump(&server, &bob.db);
        offline_creators(&server, &alice, &bob, space);
        drive(&server, &[&bob.db], bob.client.reconcile(&bob.db)).unwrap();
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(deliver(&server, &bob, &[&alice], space), 1);
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        alice.acquire(&server, &address).unwrap();

        let first = drive(&server, &[&alice.db], alice.client.deliver_keys(&alice.db)).unwrap();
        assert!(
            matches!(
                &first[..],
                [(_, Err(ClientError::Database(error)))]
                    if error.reason == Some(jazz::db::Reason::AuthorizationDenied)
            ),
            "{first:?}"
        );
        let second = drive(&server, &[&alice.db], alice.client.deliver_keys(&alice.db)).unwrap();
        assert!(matches!(&second[..], [(_, Ok(0))]), "{second:?}");
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 1);

        // An explicit call always attempts, and is refused again.
        let explicit = drive(
            &server,
            &[&alice.db],
            alice.client.repair_space(&alice.db, &address),
        );
        assert!(explicit.is_err());
    });
}

/// Contract: reads running while a repair reads cannot drop or add what the
/// repair finds: with app reads of the same rows in flight, the repair
/// still rewrites its one row exactly once.
#[test]
fn concurrent_reads_do_not_disturb_a_repair() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = two_members(&server);
        offline_creators(&server, &alice, &bob, space);
        drive(&server, &[&bob.db], bob.client.reconcile(&bob.db)).unwrap();
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(deliver(&server, &bob, &[&alice], space), 1);
        pump(&server, &alice.db);
        let address = space_address(&alice, space);
        alice.acquire(&server, &address).unwrap();

        let query = Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(space))));
        let app_read = async || {
            let prepared = alice.db.prepare_query(&query).unwrap();
            alice.db.all(&prepared, local()).await.unwrap().len()
        };
        let (repaired, first, second) = drive(
            &server,
            &[&alice.db],
            futures::future::join3(
                alice.client.repair_space(&alice.db, &address),
                app_read(),
                app_read(),
            ),
        );
        assert_eq!(repaired.unwrap(), 1);
        assert_eq!((first, second), (2, 2));
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 2);
    });
}

/// Contract: a first read of a space whose key the runtime then obtains
/// files no missing-key report: nothing is told while the key is fetched.
///
/// ```text
/// alice ──space, note, delivery to bob
/// bob   ──reads: rows left out ──► settle acquires ──► read again: the note,
///          no missing-key report
/// ```
#[test]
fn a_first_read_of_a_space_whose_key_arrives_reports_no_missing_key() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.deliver_keys(&alice.db)).unwrap();
        pump(&server, &alice.db);

        let heard = observe_reports(&bob.client);
        bob.follow_notes(&server);
        bob.client.take_reports();
        assert_eq!(read_notes(&server, &bob, space).unwrap().len(), 1);
        assert!(!missing_key_of(&bob.client.take_reports(), &bob, space));
        assert!(!missing_key_of(&heard.borrow(), &bob, space));
    });
}

/// Contract: a space whose key cannot be obtained (no delivery to bob) is
/// reported missing once its fetch has finished without the key, and once
/// only across reads.
#[test]
fn a_space_whose_key_cannot_be_obtained_reports_missing_once() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);

        let heard = observe_reports(&bob.client);
        bob.follow_notes(&server);
        for _ in 0..2 {
            assert!(read_notes(&server, &bob, space).unwrap().is_empty());
        }
        let address = space_address(&bob, space);
        let told = heard
            .borrow()
            .iter()
            .filter(
                |report| matches!(report, Report::MissingKey { space, .. } if *space == address),
            )
            .count();
        assert_eq!(told, 1, "the listeners hear it once");
    });
}

// ---------------------------------------------------------------------------
// One app's clients share one E2EE domain. A browser builds its encryption
// runtime with the app id its backend tells it, as Node and native clients
// do; it once used its endpoint URL (`AppId::from_text(endpoint)`), a domain
// no other client of the app shares, and nothing it encrypted reached them,
// nor theirs it, with no error on either side.
// ---------------------------------------------------------------------------

const BROWSER_ENDPOINT: &str = "https://app.example.com/jazz";

/// A device on `app`'s E2EE domain. A device account (`secret`) is founded in
/// `app`'s namespace, as its client founds it.
fn domain_device(
    server: &Db,
    app: jazz::app_id::AppId,
    who: Option<AuthorSubject>,
    secret_seed: Option<u8>,
    node: u8,
) -> Device {
    use jazz_e2ee::protocol::derive::RecoverySecret;
    use jazz_e2ee::protocol::device_account::DeviceAccountIdentity;
    let settings = EncryptionSettings::default();
    let secret = secret_seed.map(|seed| RecoverySecret::from_bytes([seed; 32]));
    let who = match (&secret, who) {
        (Some(secret), _) => {
            let subject = DeviceAccountIdentity::from_secret(secret)
                .unwrap()
                .subject();
            AuthorSubject::reserved(jazz::identity::DEVICE_ACCOUNT_ISSUER, &subject)
                .unwrap()
                .with_account(jazz::account_registry::device_account_id(
                    *app.as_object_id().uuid(),
                    &subject,
                ))
        }
        (None, Some(who)) => who,
        (None, None) => unreachable!(),
    };
    let mut declarations = declarations_with(settings.clone());
    declarations.app_id = app;
    let client = block_on(E2eeClient::open(jazz_e2ee_client::ClientConfig {
        store: Rc::new(MemoryStore::new()),
        declarations,
        account_id: account_id(who),
        registry: jazz_e2ee::registry::Registry::builtin(),
        random: Box::new(jazz_e2ee::OsRandom),
        device_account: secret.as_ref(),
    }))
    .unwrap();
    let (db, link, _) = recorded_session(&client, server, who, &settings, node, None);
    Device {
        who,
        client,
        db,
        _link: Some(link),
        live: Default::default(),
    }
}

/// What a reader got of a note a writer encrypted in a space it made and
/// added both to: the keys the writer's delivery pass delivered to the
/// space, the reader's key state, and whether it read the plaintext.
#[derive(Debug)]
struct CrossRead {
    delivered: Result<usize, ClientError>,
    acquired: Result<SpaceKeyState, ClientError>,
    readable: bool,
}

fn cross_read(label: &str, writer: &Device, reader: &Device, server: &Db) -> CrossRead {
    let space = project(&writer.db, &format!("{label}-space"));
    pump(server, &writer.db);
    add_member(server, writer, space, &writer.id());
    add_member(server, writer, space, &reader.id());
    write_note(server, writer, space, SECRET).expect("the writer encrypts its note");
    pump(server, &writer.db);
    let _ = drive(server, &[&writer.db], writer.client.reconcile(&writer.db));
    pump(server, &reader.db);
    let delivered = drive(
        server,
        &[&writer.db, &reader.db],
        deliver_for(&writer.client, &writer.db, &space_address(writer, space)),
    );
    pump(server, &reader.db);
    reader.follow_notes(server);
    pump(server, &reader.db);
    let acquired = reader.acquire(server, &space_address(reader, space));
    let readable = read_notes(server, reader, space)
        .map(|rows| {
            rows.iter()
                .any(|row| row.cell("body") == Some(text(SECRET)))
        })
        .unwrap_or(false);
    let writes_own = read_notes(server, writer, space)
        .map(|rows| {
            rows.iter()
                .any(|row| row.cell("body") == Some(text(SECRET)))
        })
        .unwrap_or(false);
    assert!(writes_own, "{label}: the writer reads its own note");
    CrossRead {
        delivered,
        acquired,
        readable,
    }
}

fn assert_shared(label: &str, read: &CrossRead) {
    assert!(
        matches!(read.delivered, Ok(n) if n >= 1)
            && matches!(read.acquired, Ok(SpaceKeyState::Held))
            && read.readable,
        "{label}: the reader gets the key and reads the note: {read:?}"
    );
}

/// A "browser" and a "Node" client of one app, each on `browser_app` and the
/// app's id, with device accounts when given secrets, read each other's
/// notes both ways (`shared`), or neither way.
fn browser_and_node(
    browser_app: jazz::app_id::AppId,
    browser_secret: Option<u8>,
    node_secret: Option<u8>,
    shared: bool,
) {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let browser = domain_device(
        &server,
        browser_app,
        Some(account(0xbb)),
        browser_secret,
        11,
    );
    let node = domain_device(&server, app_id(), Some(account(0xdd)), node_secret, 12);
    drive(
        &server,
        &[&browser.db],
        browser.client.ensure_account(&browser.db),
    )
    .expect("the browser's account");
    drive(&server, &[&node.db], node.client.ensure_account(&node.db)).expect("the node account");
    for (label, writer, reader) in [
        ("node->browser", &node, &browser),
        ("browser->node", &browser, &node),
    ] {
        let read = cross_read(label, writer, reader, &server);
        if shared {
            assert_shared(label, &read);
        } else {
            assert!(
                matches!(read.delivered, Ok(0)) && !read.readable,
                "{label}: another domain's member gets nothing: {read:?}"
            );
        }
    }
}

#[test]
fn a_browser_on_the_app_id_shares_spaces_with_a_node_client() {
    within(|| browser_and_node(app_id(), None, None, true));
}

#[test]
fn a_browser_device_account_on_the_app_id_shares_spaces_with_a_node_device_account() {
    within(|| browser_and_node(app_id(), Some(0x51), Some(0x52), true));
}

/// Why the browser's domain is the app id: an endpoint domain shares nothing
/// with the app's other clients, and says so nowhere.
#[test]
fn a_client_on_its_endpoint_domain_shares_nothing_with_the_app_id_domain() {
    within(|| {
        browser_and_node(
            jazz::app_id::AppId::from_text(BROWSER_ENDPOINT),
            None,
            None,
            false,
        );
        browser_and_node(
            jazz::app_id::AppId::from_text(BROWSER_ENDPOINT),
            Some(0x53),
            Some(0x54),
            false,
        );
    });
}

/// The built-in key sealing without its recipient key check, as a
/// mechanism that checks only its ID would be: a record with a key no seal
/// can succeed with stays valid to it, and its sealing fails.
struct UncheckedSealer;

impl jazz_e2ee::agility::MechanismImpl for UncheckedSealer {
    fn mechanism(&self) -> jazz_e2ee::envelope::Mechanism<'static> {
        jazz_e2ee::mechanisms::key_seal::MECHANISM
    }
}

impl jazz_e2ee::agility::KeySealer for UncheckedSealer {
    fn derive_key_pair(&self, ikm: &[u8]) -> jazz_e2ee::Result<jazz_e2ee::agility::KeyPair> {
        jazz_e2ee::mechanisms::key_seal::Builtin.derive_key_pair(ikm)
    }

    fn seal(
        &self,
        recipient: &jazz_e2ee::agility::PublicKey,
        context: &[u8],
        key: &[u8; 32],
        rng: &mut dyn jazz_e2ee::RandomSource,
    ) -> jazz_e2ee::Result<Vec<u8>> {
        jazz_e2ee::mechanisms::key_seal::Builtin.seal(recipient, context, key, rng)
    }

    fn open(
        &self,
        recipient: &jazz_e2ee::agility::KeyPair,
        context: &[u8],
        envelope: &[u8],
    ) -> jazz_e2ee::Result<jazz_e2ee::Zeroizing<[u8; 32]>> {
        jazz_e2ee::mechanisms::key_seal::Builtin.open(recipient, context, envelope)
    }
}

/// A key sealer of the built-in mechanism that does not support a recipient
/// key of another length than its own: its seal fails as unsupported, as a
/// third-party sealer's can for a key it cannot take.
struct NarrowSealer;

impl jazz_e2ee::agility::MechanismImpl for NarrowSealer {
    fn mechanism(&self) -> jazz_e2ee::envelope::Mechanism<'static> {
        jazz_e2ee::mechanisms::key_seal::MECHANISM
    }
}

impl jazz_e2ee::agility::KeySealer for NarrowSealer {
    fn derive_key_pair(&self, ikm: &[u8]) -> jazz_e2ee::Result<jazz_e2ee::agility::KeyPair> {
        jazz_e2ee::mechanisms::key_seal::Builtin.derive_key_pair(ikm)
    }

    fn seal(
        &self,
        recipient: &jazz_e2ee::agility::PublicKey,
        context: &[u8],
        key: &[u8; 32],
        rng: &mut dyn jazz_e2ee::RandomSource,
    ) -> jazz_e2ee::Result<Vec<u8>> {
        if recipient.bytes.len() != 32 {
            return Err(jazz_e2ee::Error::RecipientUnsupported);
        }
        jazz_e2ee::mechanisms::key_seal::Builtin.seal(recipient, context, key, rng)
    }

    fn open(
        &self,
        recipient: &jazz_e2ee::agility::KeyPair,
        context: &[u8],
        envelope: &[u8],
    ) -> jazz_e2ee::Result<jazz_e2ee::Zeroizing<[u8; 32]>> {
        jazz_e2ee::mechanisms::key_seal::Builtin.open(recipient, context, envelope)
    }
}

/// Contract: a member whose key the sealer does not support (its seal
/// fails as unsupported, which the protocol's seal returns as the refusal
/// `unsupported-recipient`) is skipped and told `undeliverable-member`, as
/// one whose key no seal succeeds with is; the pass still delivers to the
/// others.
///
/// ```text
/// bob ──record with a 31-byte key──► authority
/// alice's pass (sealer: unsupported for bob) ──carol's delivery──► authority
///              ──undeliverable-member: bob──► app
/// ```
#[test]
fn a_member_whose_key_the_sealer_does_not_support_is_skipped() {
    within(|| {
        let settings = EncryptionSettings::default();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.sqlite");
        let bob = account(0xb0);
        {
            let server = secure_authority_with(&settings, Some(&path));
            let client = open_account(Rc::new(MemoryStore::new()), bob, settings.clone(), None);
            let (db, _link) = session(&client, &server, bob, &settings, 2, None);
            drive(&server, &[&db], client.ensure_account(&db)).unwrap();
            drop((db, _link));
            publish_unsealable_key(&path, &client, vec![7; 31]);
        }
        let server = secure_authority_with(&settings, Some(&path));
        let mut registry = jazz_e2ee::registry::Registry::builtin();
        registry
            .replace_key_sealer(std::sync::Arc::new(NarrowSealer))
            .unwrap();
        let client = block_on(E2eeClient::open(jazz_e2ee_client::ClientConfig {
            store: Rc::new(MemoryStore::new()),
            declarations: declarations_with(settings.clone()),
            account_id: account_id(account(0xa1)),
            registry,
            random: Box::new(jazz_e2ee::OsRandom),
            device_account: None,
        }))
        .unwrap();
        let (db, link) = session(&client, &server, account(0xa1), &settings, 0xa1, None);
        let alice = Device {
            who: account(0xa1),
            client,
            db,
            _link: Some(link),
            live: Default::default(),
        };
        alice.activate(&server);
        let carol = device(&server, account(0xc0), MemoryStore::new(), 0xc0);
        carol.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        add_member(&server, &alice, space, &account_id(bob));
        add_member(&server, &alice, space, &carol.id());
        let seen = reports_of(&alice);
        assert_eq!(deliver(&server, &alice, &[&carol], space), 1);
        assert!(
            seen.borrow().iter().any(|report| matches!(
                report,
                Report::UndeliverableMember { account, .. } if *account == account_id(bob)
            )),
            "{:?}",
            seen.borrow()
        );
        carol.follow_notes(&server);
        assert_eq!(read_notes(&server, &carol, space).unwrap().len(), 1);
    });
}

/// Replaces the stored public key `from` of `who`'s sealing key record with
/// `to`, signed again by `who`'s device: a record its own device signed,
/// with a key no seal can succeed with.
fn publish_unsealable_key(path: &std::path::Path, who: &E2eeClient, to: Vec<u8>) {
    use jazz_e2ee::protocol::domain::AppDomain;
    use jazz_e2ee::registry::Registry;

    let mut record = who
        .with_account(|account| account.public.account_keys[0].row.clone())
        .unwrap();
    let from = record.public_key.clone();
    let domain = AppDomain::new(
        &app_id().as_object_id().uuid().to_string(),
        Some(ENVIRONMENT),
    )
    .unwrap()
    .account(who.account_id())
    .unwrap();
    let device = who.device().unwrap().clone();
    let signer = Registry::builtin();
    let signer = signer
        .signer(device.signing.public.mechanism.as_mechanism())
        .unwrap();
    record.public_key = to;
    record.signature = signer
        .sign(&device.signing, &record.signed_bytes(&domain).unwrap())
        .unwrap();
    let conn = rusqlite::Connection::open(path).unwrap();
    let column = |name: &str| -> String {
        conn.prepare("SELECT name FROM pragma_table_info('__e2ee_account_keys')")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .map(Result::unwrap)
            .find(|stored| stored == name || stored.starts_with(&format!("{name}~")))
            .unwrap()
    };
    let (key, signature) = (column("publicKey"), column("signature"));
    let changed = conn
        .execute(
            &format!(
                "UPDATE \"__e2ee_account_keys\" SET \"{key}\" = ?1, \"{signature}\" = ?2 \
                 WHERE \"{key}\" = ?3"
            ),
            rusqlite::params![record.public_key, record.signature, from],
        )
        .unwrap();
    assert_eq!(changed, 1);
}

/// Bob's sealing key record carries a 31-byte key, and Dave's a
/// small-order point, each signed by their own device. Alice's pass still
/// delivers to Carol and Erin and tells the app that Bob and Dave were
/// skipped; after Alice removes Erin, her rotation succeeds and Carol reads
/// the note written after it. With `unchecked`, Alice's sealer accepts both
/// records as valid, and each seal fails: the delivery and the rotation
/// skip that member instead of failing.
///
/// ```text
/// bob, dave ──signed records with unsealable keys──► authority
/// alice's pass ──deliveries to carol and erin──► authority
///              ──undeliverable-member: bob, dave──► app
/// alice removes erin ──rotate (carol only)──► authority
/// carol reads both notes; erin only the first
/// ```
fn unsealable_members_do_not_block_the_space(unchecked: bool) {
    let settings = EncryptionSettings::default();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server.sqlite");
    let small_order: Vec<u8> = (0..32)
        .map(|at| {
            u8::from_str_radix(
                &"e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800"
                    [at * 2..at * 2 + 2],
                16,
            )
            .unwrap()
        })
        .collect();
    let (bob, dave) = (account(0xb0), account(0xd0));
    {
        let server = secure_authority_with(&settings, Some(&path));
        for (node, (who, bad)) in [(bob, vec![7; 31]), (dave, small_order)]
            .into_iter()
            .enumerate()
        {
            let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
            let (db, _link) = session(&client, &server, who, &settings, 1 + node as u8, None);
            drive(&server, &[&db], client.ensure_account(&db)).unwrap();
            drop((db, _link));
            publish_unsealable_key(&path, &client, bad);
        }
    }
    let server = secure_authority_with(&settings, Some(&path));
    let mut registry = jazz_e2ee::registry::Registry::builtin();
    if unchecked {
        registry
            .replace_key_sealer(std::sync::Arc::new(UncheckedSealer))
            .unwrap();
    }
    let client = block_on(E2eeClient::open(jazz_e2ee_client::ClientConfig {
        store: Rc::new(MemoryStore::new()),
        declarations: declarations_with(settings.clone()),
        account_id: account_id(account(0xa1)),
        registry,
        random: Box::new(jazz_e2ee::OsRandom),
        device_account: None,
    }))
    .unwrap();
    let (db, link) = session(&client, &server, account(0xa1), &settings, 0xa1, None);
    let alice = Device {
        who: account(0xa1),
        client,
        db,
        _link: Some(link),
        live: Default::default(),
    };
    alice.activate(&server);
    let carol = device(&server, account(0xc0), MemoryStore::new(), 0xc0);
    carol.activate(&server);
    let erin = device(&server, account(0xe0), MemoryStore::new(), 0xe0);
    erin.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();
    pump(&server, &alice.db);
    for member in [account_id(bob), account_id(dave), carol.id(), erin.id()] {
        add_member(&server, &alice, space, &member);
    }
    let seen = reports_of(&alice);
    assert_eq!(deliver(&server, &alice, &[&carol, &erin], space), 2);
    let skipped = || -> BTreeSet<String> {
        seen.borrow()
            .iter()
            .filter_map(|report| match report {
                Report::UndeliverableMember { account, .. } => Some(account.clone()),
                _ => None,
            })
            .collect()
    };
    assert_eq!(
        skipped(),
        BTreeSet::from([account_id(bob), account_id(dave)])
    );
    carol.follow_notes(&server);
    erin.follow_notes(&server);
    assert_eq!(read_notes(&server, &carol, space).unwrap().len(), 1);
    assert_eq!(read_notes(&server, &erin, space).unwrap().len(), 1);

    block_on(
        alice
            .db
            .delete(MEMBERS, member_row(&server, &erin.id()), Default::default()),
    )
    .unwrap();
    pump(&server, &alice.db);
    let address = space_address(&alice, space);
    assert_eq!(alice.rotate(&server, &address).unwrap(), 1, "carol only");
    write_note(&server, &alice, space, "after").unwrap();
    pump(&server, &alice.db);
    assert_eq!(count(&server, "__e2ee_space_successors"), 1);
    pump(&server, &carol.db);
    assert_eq!(read_notes(&server, &carol, space).unwrap().len(), 2);
    pump(&server, &erin.db);
    assert_eq!(read_notes(&server, &erin, space).unwrap().len(), 1);
}

/// Contract: a later batch of a rotation's rest skips a member whose seal
/// fails, as the rotation's own batch and the pass do, and still delivers
/// to the others. Bob's and Dave's records carry keys no seal succeeds with
/// and Alice's sealer accepts them; her rotation's own batch is capped at
/// one member, so the other of Carol and Erin is left to the rest with Bob
/// and Dave. The rest's batch delivers to that member alone and ends.
///
/// ```text
/// alice ──rotate (own batch: 1)──► rest: [carol or erin, bob, dave]
/// alice ──rest batch──► 1 delivery; bob and dave skipped; nothing left
/// ```
#[test]
fn a_later_rotation_batch_skips_a_member_whose_seal_fails() {
    within(|| {
        let settings = EncryptionSettings::default();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.sqlite");
        let (bob, dave) = (account(0xb0), account(0xd0));
        {
            let server = secure_authority_with(&settings, Some(&path));
            for (node, who) in [bob, dave].into_iter().enumerate() {
                let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
                let (db, _link) = session(&client, &server, who, &settings, 1 + node as u8, None);
                drive(&server, &[&db], client.ensure_account(&db)).unwrap();
                drop((db, _link));
                publish_unsealable_key(&path, &client, vec![7; 31]);
            }
        }
        let server = secure_authority_with(&settings, Some(&path));
        let mut registry = jazz_e2ee::registry::Registry::builtin();
        registry
            .replace_key_sealer(std::sync::Arc::new(UncheckedSealer))
            .unwrap();
        let client = block_on(E2eeClient::open(jazz_e2ee_client::ClientConfig {
            store: Rc::new(MemoryStore::new()),
            declarations: declarations_with(settings.clone()),
            account_id: account_id(account(0xa1)),
            registry,
            random: Box::new(jazz_e2ee::OsRandom),
            device_account: None,
        }))
        .unwrap();
        let (db, link) = session(&client, &server, account(0xa1), &settings, 0xa1, None);
        let alice = Device {
            who: account(0xa1),
            client,
            db,
            _link: Some(link),
            live: Default::default(),
        };
        alice.activate(&server);
        let carol = device(&server, account(0xc0), MemoryStore::new(), 0xc0);
        carol.activate(&server);
        let erin = device(&server, account(0xe0), MemoryStore::new(), 0xe0);
        erin.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        for member in [account_id(bob), account_id(dave), carol.id(), erin.id()] {
            add_member(&server, &alice, space, &member);
        }
        assert_eq!(deliver(&server, &alice, &[&carol, &erin], space), 2);

        let address = space_address(&alice, space);
        alice.client.limit_rotation_first_batch_for_test(1);
        assert_eq!(alice.rotate(&server, &address).unwrap(), 1);
        let rest: BTreeSet<String> = alice
            .client
            .rotation_rest_for_test(&address)
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(rest.len(), 3, "{rest:?}");
        assert!(rest.contains(&account_id(bob)) && rest.contains(&account_id(dave)));
        let written = drive(
            &server,
            &[&alice.db],
            alice.client.finish_rotation_for_test(&alice.db, &address),
        )
        .unwrap();
        assert_eq!(written, 1);
        assert_eq!(
            alice.client.pending_rotation_for_test(&address).unwrap(),
            None
        );
        write_note(&server, &alice, space, "after").unwrap();
        pump(&server, &alice.db);
        for reader in [&carol, &erin] {
            reader.follow_notes(&server);
            assert_eq!(read_notes(&server, reader, space).unwrap().len(), 2);
        }
    });
}

#[test]
fn members_whose_keys_cannot_be_sealed_to_do_not_block_the_space() {
    within(|| unsealable_members_do_not_block_the_space(false));
}

#[test]
fn a_member_whose_seal_fails_is_skipped_not_fatal() {
    within(|| unsealable_members_do_not_block_the_space(true));
}

/// Gives `account`'s history a contradiction on the authority: a second
/// keys row of its root device with another signing key. This client
/// cannot evaluate the account any more (protocol §3.4, "A member this
/// client cannot evaluate").
fn contradict_history(server: &Db, account: &str) {
    let account = Value::Uuid(uuid::Uuid::parse_str(account).unwrap());
    let device = all(
        server,
        Query::from("__e2ee_account_roots").filter(eq(col("accountId"), lit(account))),
    )
    .unwrap()
    .remove(0)
    .cell("deviceId")
    .unwrap();
    let keys = all(
        server,
        Query::from("__e2ee_device_keys").filter(eq(col("deviceId"), lit(device))),
    )
    .unwrap()
    .remove(0);
    let mut cells: BTreeMap<String, Value> = keys
        .cells()
        .filter_map(|(column, value)| Some((column.to_owned(), value?.clone())))
        .collect();
    cells.insert("signingPublicKey".to_owned(), Value::Bytes(vec![8; 32]));
    block_on(server.insert("__e2ee_device_keys", cells, Default::default())).unwrap();
}

/// Alice rotates for 102 other members, which leaves two for the rest of
/// her rotation. One of them, X, then gets a contradiction in its account
/// history, so this client cannot evaluate it. The rest's batch still
/// delivers to the other, Y, tells the app X was skipped, and ends the
/// rest: one member nobody can evaluate never fails the batch for the
/// others, as it does not in the pass or the rotation's own batch.
///
/// ```text
/// alice ──rotate: successor + 100──► authority     rest: [X, Y]
/// X's history ──a second keys row of its device──► contradiction
/// alice ──rest batch: Y only──► authority      undeliverable-member: X
/// ```
#[test]
fn a_member_nobody_can_evaluate_does_not_fail_a_rotation_batch() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();
    for seed in 1..=102 {
        let member = device(&server, account(seed), MemoryStore::new(), seed);
        member.activate(&server);
        server_member(&server, &alice, space, &member.id());
    }
    pump(&server, &alice.db);
    let address = space_address(&alice, space);
    assert_eq!(alice.rotate(&server, &address).unwrap(), 100);
    let rest = alice.client.rotation_rest_for_test(&address).unwrap();
    let [x, y] = <[String; 2]>::try_from(rest).unwrap();
    contradict_history(&server, &x);
    let epoch = all(&server, Query::from("__e2ee_space_successors"))
        .unwrap()
        .remove(0)
        .cell("epochId")
        .unwrap();
    let delivered_to = |account: &str| {
        all(
            &server,
            Query::from("__e2ee_space_deliveries")
                .filter(eq(col("keyEpochId"), lit(epoch.clone())))
                .filter(eq(
                    col("recipientAccountId"),
                    lit(Value::Uuid(uuid::Uuid::parse_str(account).unwrap())),
                )),
        )
        .unwrap()
        .len()
    };
    let seen = reports_of(&alice);

    let written = drive(
        &server,
        &[&alice.db],
        alice.client.finish_rotation_for_test(&alice.db, &address),
    )
    .unwrap();
    assert_eq!(written, 1);
    assert_eq!((delivered_to(&x), delivered_to(&y)), (0, 1));
    assert!(
        seen.borrow().iter().any(|report| matches!(
            report,
            Report::UndeliverableMember { account, .. } if *account == x
        )),
        "{:?}",
        seen.borrow()
    );
    assert_eq!(
        alice.client.pending_rotation_for_test(&address).unwrap(),
        None
    );
}

/// Alice's rotation v1 leaves Bob for its rest. Its batch to Bob commits
/// on the authority, but before Alice sees that, she rotates again: v2's
/// rest is Bob too. When v1's batch then finishes, it is not v2's: Bob
/// stays in v2's rest, and the loop delivers v2 to him.
///
/// ```text
/// alice ──rotate v1──► authority                  rest: [bob] (v1)
/// alice ──v1 batch: bob──► authority      (alice has not seen it commit)
/// alice ──rotate v2──► authority                  rest: [bob] (v2)
/// v1 batch done: v2's rest kept ──v2 batch: bob──► authority
/// ```
#[test]
fn an_older_rotations_batch_does_not_drain_a_newer_rest() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let bob = device(&server, account(0xb0), MemoryStore::new(), 0xb0);
    bob.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();
    add_member(&server, &alice, space, &bob.id());
    let address = space_address(&alice, space);
    let epochs = || -> Vec<Value> {
        all(&server, Query::from("__e2ee_space_successors"))
            .unwrap()
            .iter()
            .map(|row| row.cell("epochId").unwrap())
            .collect()
    };
    let delivered = |epoch: &Value| {
        all(
            &server,
            Query::from("__e2ee_space_deliveries")
                .filter(eq(col("keyEpochId"), lit(epoch.clone())))
                .filter(eq(
                    col("recipientAccountId"),
                    lit(Value::Uuid(uuid::Uuid::parse_str(&bob.id()).unwrap())),
                )),
        )
        .unwrap()
        .len()
    };

    // Every member is left for the rest.
    alice.client.limit_rotation_first_batch_for_test(0);
    assert_eq!(alice.rotate(&server, &address).unwrap(), 0);
    let [v1] = <[Value; 1]>::try_from(epochs()).unwrap();
    assert_eq!(
        alice.client.rotation_rest_for_test(&address).unwrap(),
        [bob.id()]
    );

    // v1's batch runs until the authority holds its delivery to Bob, and is
    // not polled again: Alice has not seen it commit.
    let mut v1_rest = std::pin::pin!(alice.client.finish_rotation_for_test(&alice.db, &address));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut turns = 0;
    while delivered(&v1) == 0 {
        assert!(
            v1_rest.as_mut().poll(&mut cx).is_pending(),
            "v1's rest finished before its batch committed"
        );
        block_on(alice.db.tick()).unwrap();
        block_on(server.tick()).unwrap();
        turns += 1;
        assert!(turns < 2_000, "v1's batch never reached the authority");
    }

    let before = epochs();
    assert_eq!(alice.rotate(&server, &address).unwrap(), 0);
    let mut after = epochs();
    after.retain(|epoch| !before.contains(epoch));
    let [v2] = <[Value; 1]>::try_from(after).unwrap();
    assert_eq!(
        alice.client.rotation_rest_for_test(&address).unwrap(),
        [bob.id()]
    );
    assert_eq!(delivered(&v2), 0);

    // v1's batch finishes, then v2's rest is delivered.
    let written = drive(&server, &[&alice.db], v1_rest).unwrap();
    assert_eq!(delivered(&v2), 1, "Bob has no delivery of v2");
    assert_eq!(written, 2);
    assert_eq!(
        alice.client.pending_rotation_for_test(&address).unwrap(),
        None
    );
    assert_eq!(
        bob.acquire(&server, &space_address(&bob, space)).unwrap(),
        SpaceKeyState::Held
    );
}

/// Alice's rotation v1 leaves Bob for its rest. Its batch to Bob starts,
/// Alice rotates again (v2's rest is Bob too), and then v1's batch fails.
/// The failure is v1's: v2's rest counts no failure and waits for no
/// retry, and its batch then delivers v2 to Bob.
///
/// ```text
/// alice ──rotate v1──► authority                  rest: [bob] (v1)
/// alice ──v1 batch: bob, reading…
/// alice ──rotate v2──► authority                  rest: [bob] (v2)
/// v1 batch ✗  ──► v2's rest: 0 failures, no wait ──v2 batch: bob──► authority
/// ```
#[test]
fn an_older_rotations_failed_batch_does_not_count_against_a_newer_rest() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let bob = device(&server, account(0xb0), MemoryStore::new(), 0xb0);
    bob.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();
    add_member(&server, &alice, space, &bob.id());
    let address = space_address(&alice, space);
    alice.client.limit_rotation_first_batch_for_test(0);
    assert_eq!(alice.rotate(&server, &address).unwrap(), 0);

    // v1's batch starts its read, and is not polled again until v2 is in.
    alice.client.fail_rotation_batches_for_test(1);
    let mut v1_rest = std::pin::pin!(alice.client.finish_rotation_for_test(&alice.db, &address));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(v1_rest.as_mut().poll(&mut cx).is_pending());
    assert_eq!(alice.rotate(&server, &address).unwrap(), 0);
    assert_eq!(
        alice.client.rotation_rest_for_test(&address).unwrap(),
        [bob.id()]
    );

    assert!(drive(&server, &[&alice.db], v1_rest).is_err());
    assert_eq!(
        alice.client.pending_rotation_for_test(&address).unwrap(),
        Some((0, None)),
        "v1's failure was counted against v2's rest"
    );
    assert_eq!(
        drive(
            &server,
            &[&alice.db],
            alice.client.finish_rotation_for_test(&alice.db, &address)
        )
        .unwrap(),
        1
    );
    assert_eq!(
        bob.acquire(&server, &space_address(&bob, space)).unwrap(),
        SpaceKeyState::Held
    );
}

/// Alice's rotation v1 commits, but before it stores its rest (Carol),
/// Bob joins and Alice's rotation v2 commits and stores its own: Bob and
/// Carol. v1's rest, stored last, does not replace v2's, and v2's rest
/// delivers v2 to Bob.
///
/// ```text
/// alice ──rotate v1──► authority   (v1 has not seen its commit)
/// bob joins; alice ──rotate v2──► authority       rest: [bob, carol] (v2)
/// v1 done: rest [carol] (v1) dropped ──v2 batch: bob, carol──► authority
/// ```
#[test]
fn an_older_rotations_rest_does_not_replace_a_newer_one() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let bob = device(&server, account(0xb0), MemoryStore::new(), 0xb0);
    bob.activate(&server);
    let carol = device(&server, account(0xc0), MemoryStore::new(), 0xc0);
    carol.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();
    add_member(&server, &alice, space, &carol.id());
    let address = space_address(&alice, space);
    let successors = || all(&server, Query::from("__e2ee_space_successors")).unwrap();
    alice.client.limit_rotation_first_batch_for_test(0);

    // v1 runs until the authority holds its successor, and is not polled
    // again: it has not stored its rest.
    let mut v1 = std::pin::pin!(alice.client.rotate(&alice.db, &address));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut turns = 0;
    while successors().is_empty() {
        assert!(
            v1.as_mut().poll(&mut cx).is_pending(),
            "v1 finished before its commit reached the authority"
        );
        block_on(alice.db.tick()).unwrap();
        block_on(server.tick()).unwrap();
        turns += 1;
        assert!(turns < 2_000, "v1 never reached the authority");
    }
    assert!(
        alice
            .client
            .rotation_rest_for_test(&address)
            .unwrap()
            .is_empty()
    );

    add_member(&server, &alice, space, &bob.id());
    assert_eq!(alice.rotate(&server, &address).unwrap(), 0);
    let v2: BTreeSet<String> = [bob.id(), carol.id()].into();
    let rest = |alice: &Device| -> BTreeSet<String> {
        alice
            .client
            .rotation_rest_for_test(&address)
            .unwrap()
            .into_iter()
            .collect()
    };
    assert_eq!(rest(&alice), v2);

    assert_eq!(drive(&server, &[&alice.db], v1).unwrap(), 0);
    assert_eq!(rest(&alice), v2, "v1's rest replaced v2's");
    assert_eq!(
        drive(
            &server,
            &[&alice.db],
            alice.client.finish_rotation_for_test(&alice.db, &address)
        )
        .unwrap(),
        2
    );
    for member in [&bob, &carol] {
        assert_eq!(
            member
                .acquire(&server, &space_address(member, space))
                .unwrap(),
            SpaceKeyState::Held
        );
    }
}

/// Alice rotates for 101 other members, so the rest of her rotation, one
/// member, is due. Her next sync fails before it serves anything (here, a
/// failed read of her local store); it still delivers that rest, since
/// nothing else would run it and a retry already due wakes nothing.
///
/// ```text
/// alice ──rotate: successor + 100──► authority     rest: 1 member, due
/// alice ──sync ✗ early──► the rest's batch still runs ──1 delivery──► authority
/// ```
#[test]
fn a_sync_that_fails_early_still_runs_a_due_rotation_rest() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();
    for seed in 1..=101 {
        let member = device(&server, account(seed), MemoryStore::new(), seed);
        member.activate(&server);
        server_member(&server, &alice, space, &member.id());
    }
    pump(&server, &alice.db);
    let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
    alice.sync_spaces(&server, &mut watch).unwrap();
    let address = space_address(&alice, space);
    assert_eq!(alice.rotate(&server, &address).unwrap(), 100);
    let [left] =
        <[String; 1]>::try_from(alice.client.rotation_rest_for_test(&address).unwrap()).unwrap();
    let delivered = || {
        all(
            &server,
            Query::from("__e2ee_space_deliveries").filter(eq(
                col("recipientAccountId"),
                lit(Value::Uuid(uuid::Uuid::parse_str(&left).unwrap())),
            )),
        )
        .unwrap()
        .len()
    };
    let before = delivered();

    alice.client.fail_next_sync_for_test();
    assert!(alice.sync_spaces(&server, &mut watch).is_err());
    assert_eq!(delivered(), before + 1);
    assert_eq!(
        alice.client.pending_rotation_for_test(&address).unwrap(),
        None
    );
}

/// Alice and Bob share a space, delivered to Bob; Alice removes Bob, and her
/// next pass is made to fail as a failed read of the space would. Returns
/// Alice, the space, the root epoch and the reports she makes from then on.
fn removal_whose_pass_fails(server: &Db) -> (Device, uuid::Uuid, Value, Rc<RefCell<Vec<Report>>>) {
    let (alice, bob, space) = shared_space(server);
    assert_eq!(deliver(server, &alice, &[&bob], space), 1);
    let root = all(server, Query::from(SPACES)).unwrap()[0]
        .cell("epochId")
        .unwrap();
    block_on(
        alice
            .db
            .delete(MEMBERS, member_row(server, &bob.id()), Default::default()),
    )
    .unwrap();
    pump(server, &alice.db);
    let seen = reports_of(&alice);
    alice.client.fail_passes_for_test(1);
    (alice, space, root, seen)
}

/// Contract: a member removal marks its space for rotation whatever its
/// pass's outcome, as a device removal does: when the pass that follows
/// Alice's removal of Bob fails, the space is marked anyway, the failure is
/// told (`delivery-failed`), and her next write rotates first, so the
/// removal is followed by a rotation (protocol §3.5).
///
/// ```text
/// alice removes bob ──write──► pass ✗ (told, marked) ──► rotate ──► note under K'
/// ```
#[test]
fn a_failed_pass_after_a_removal_still_rotates_before_the_write() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, space, root, seen) = removal_whose_pass_fails(&server);
        let at = space_address(&alice, space);
        let note = write_note(&server, &alice, space, "after").unwrap();
        pump(&server, &alice.db);
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
        assert_ne!(note_epoch(&server, &note), root, "no rotation came first");
        assert!(
            seen.borrow().iter().any(|report| matches!(
                report,
                Report::DeliveryFailed { space, .. } if *space == at
            )),
            "{:?}",
            seen.borrow()
        );
        assert_eq!(alice.client.pending_member_removals(), 0);
    });
}

/// Alice's device on `store`, as `device` makes one.
fn device_on(
    server: &Db,
    who: AuthorSubject,
    store: Rc<dyn jazz_e2ee_client::PrivateStore>,
    node: u8,
) -> Device {
    let settings = EncryptionSettings::default();
    let client = open_account(store, who, settings.clone(), None);
    let (db, link) = session(&client, server, who, &settings, node, None);
    Device {
        who,
        client,
        db,
        _link: Some(link),
        live: Default::default(),
    }
}

/// Contract: a restart after a removal does not lose its rotation. Alice
/// removes Bob and her runtime restarts before any pass: the queued
/// removal and any mark lived only in memory. Her first write's check of
/// the space fails (the server hides the space's root from that read),
/// which marks the space for
/// rotation all the same, and the write rotates first (protocol §3.5).
///
/// ```text
/// alice removes bob    (restart)
/// alice ──write──► check ✗ (marked) ──► rotate ──► note under K'
/// ```
#[test]
fn after_a_restart_a_failed_check_still_rotates_before_the_write() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let store = FaultyStore::default();
        let alice = device_on(&server, account(0xa1), store.store(), 1);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        let root = all(&server, Query::from(SPACES)).unwrap()[0]
            .cell("epochId")
            .unwrap();
        block_on(
            alice
                .db
                .delete(MEMBERS, member_row(&server, &bob.id()), Default::default()),
        )
        .unwrap();
        pump(&server, &alice.db);
        drop(alice);

        let alice = device_on(&server, account(0xa1), store.store(), 3);
        alice.activate(&server);
        let checks = Rc::new(RefCell::new(0));
        // The check's read is shown the root twice, which fails it, until
        // the check has failed. (A failing store no longer fails it: the
        // check saves nothing when the held keys are unchanged.)
        let hidden = Rc::new(std::cell::Cell::new(true));
        alice.client.set_server_view_for_test(Some(Rc::new({
            let hidden = hidden.clone();
            move |roots: &mut Vec<_>, _: &mut Vec<_>| {
                if hidden.get() {
                    roots.extend(roots.clone());
                }
            }
        })));
        alice.client.on_report({
            let checks = checks.clone();
            move |report| {
                if matches!(report, Report::RotationCheckFailed { .. }) {
                    *checks.borrow_mut() += 1;
                    hidden.set(false);
                }
            }
        });
        let note = write_note(&server, &alice, space, "after").unwrap();
        pump(&server, &alice.db);
        assert_eq!(*checks.borrow(), 1, "the check failed once");
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
        assert_ne!(note_epoch(&server, &note), root, "no rotation came first");
    });
}

/// Contract: as `after_a_restart_a_failed_check_still_rotates_before_the_write`,
/// when the check fails because her store does: a failed store call marks
/// the space for rotation all the same, and the write rotates first
/// (protocol §3.5). After her restart another runtime of her device
/// rotates to K1, so her check has a key to store; her store fails that
/// save, until the check has failed.
///
/// ```text
/// alice removes bob    (restart)    other runtime ──rotate──► K1
/// alice ──write──► check ✗ (storing K1 fails; marked) ──► rotate ──► note under K2
/// ```
#[test]
fn after_a_restart_a_check_failed_by_the_store_still_rotates_before_the_write() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let store = FaultyStore::default();
        let alice = device_on(&server, account(0xa1), store.store(), 1);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        let root = all(&server, Query::from(SPACES)).unwrap()[0]
            .cell("epochId")
            .unwrap();
        block_on(
            alice
                .db
                .delete(MEMBERS, member_row(&server, &bob.id()), Default::default()),
        )
        .unwrap();
        pump(&server, &alice.db);
        drop(alice);

        let alice = device_on(&server, account(0xa1), store.store(), 3);
        alice.activate(&server);
        let other = device_on(&server, account(0xa1), store.store(), 4);
        other.activate(&server);
        other
            .rotate(&server, &space_address(&other, space))
            .unwrap();
        let first = all(&server, Query::from("__e2ee_space_successors")).unwrap()[0]
            .cell("epochId")
            .unwrap();
        let checks = Rc::new(RefCell::new(0));
        alice.client.on_report({
            let checks = checks.clone();
            let failing = store.failing.clone();
            move |report| {
                if matches!(report, Report::RotationCheckFailed { .. }) {
                    *checks.borrow_mut() += 1;
                    failing.set(false);
                }
            }
        });
        store.failing.set(true);
        let note = write_note(&server, &alice, space, "after").unwrap();
        pump(&server, &alice.db);
        assert_eq!(*checks.borrow(), 1, "the check failed once");
        assert_eq!(count(&server, "__e2ee_space_successors"), 2);
        let epoch = note_epoch(&server, &note);
        assert!(epoch != root && epoch != first, "no rotation came first");
    });
}

/// Contract: a rotation before a write that is cut off by the write's
/// deadline, after staging its rows and before publishing them, is a
/// failure the app is told of (`rotation-failed`, timed out), not "no key
/// to rotate". The write goes on under the current version, as after any
/// rotation that failed (protocol §3.5), and the space still needs
/// rotation.
///
/// ```text
/// alice removes bob ──write (deadline)──► rotation staged, deadline passes
///   ──► rotation-failed (timed out); the write is granted the current key
/// ```
#[test]
fn a_rotation_cut_off_by_its_deadline_is_a_timed_out_failure() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        block_on(
            alice
                .db
                .delete(MEMBERS, member_row(&server, &bob.id()), Default::default()),
        )
        .unwrap();
        pump(&server, &alice.db);
        let seen = reports_of(&alice);
        let address = space_address(&alice, space);
        alice.client.expire_next_rotation_for_test();
        let deadline = web_time::Instant::now() + std::time::Duration::from_secs(60);
        let ready = drive(
            &server,
            &[&alice.db],
            alice
                .client
                .prepare_host_write(&alice.db, &address, Some(deadline)),
        )
        .unwrap();
        assert!(
            ready,
            "out of time, the write goes on under the current key"
        );
        let timed_out = ClientError::RotationTimedOut.to_string();
        assert!(
            seen.borrow().iter().any(|report| matches!(
                report,
                Report::RotationFailed { space, reason } if *space == address && *reason == timed_out
            )),
            "{:?}",
            seen.borrow()
        );
        assert_eq!(count(&server, "__e2ee_space_successors"), 0);
        assert!(alice.client.needs_rotation(&address).unwrap());
    });
}

/// Contract: a rotation that cannot run because a read's failure dropped the
/// verified account is reported with that failure, not as if the device had
/// never verified its account. Its code stays `no-account`.
///
/// ```text
/// alice removes bob; a read is refused as stale ──► her account is dropped
/// alice ──write──► rotation-failed: checked again because …older than…
/// ```
#[test]
fn a_rotation_without_its_dropped_account_names_the_read_that_failed() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        block_on(
            alice
                .db
                .delete(MEMBERS, member_row(&server, &bob.id()), Default::default()),
        )
        .unwrap();
        pump(&server, &alice.db);
        let seen = reports_of(&alice);
        let address = space_address(&alice, space);
        alice.client.contradict_account_for_test();
        let _ = drive(
            &server,
            &[&alice.db],
            alice.client.prepare_host_write(&alice.db, &address, None),
        );
        let stale = ProtocolError::StaleState.to_string();
        let reasons: Vec<_> = seen
            .borrow()
            .iter()
            .filter_map(|report| match report {
                Report::RotationFailed { reason, .. } => Some(reason.clone()),
                _ => None,
            })
            .collect();
        assert!(
            !reasons.is_empty() && reasons.iter().all(|reason| reason.contains(&stale)),
            "{reasons:?}"
        );
        let refused = drive(
            &server,
            &[&alice.db],
            alice.client.rotate(&alice.db, &address),
        )
        .unwrap_err()
        .describe();
        assert!(
            refused.starts_with("no-account: ") && refused.contains(&stale),
            "{refused}"
        );
        // Verified again, she rotates.
        drive(
            &server,
            &[&alice.db],
            alice.client.ensure_account(&alice.db),
        )
        .unwrap();
        drive(
            &server,
            &[&alice.db],
            alice.client.rotate(&alice.db, &address),
        )
        .unwrap();
        assert!(!alice.client.needs_rotation(&address).unwrap());
    });
}

/// Contract: the queue of member removals this client wrote drops none of
/// them, however many wait (here one more than the member queues' bound,
/// lowered to 10 for the test): the first, Bob's, is still served, so the
/// space is marked and Alice's next write rotates first.
///
/// ```text
/// alice removes bob, then 10 other member rows ──► 11 queued
/// alice ──write──► bob's removal served: rotate first, then the note
/// ```
#[test]
fn no_member_removal_is_dropped_from_its_queue() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        let bound = 10;
        alice.client.bound_member_queue_for_test(bound);
        block_on(
            alice
                .db
                .delete(MEMBERS, member_row(&server, &bob.id()), Default::default()),
        )
        .unwrap();
        let scope = block_on(alice.db.table_identity("projects"))
            .unwrap()
            .unwrap()
            .0;
        let elsewhere = uuid::Uuid::new_v4();
        for _ in 0..bound {
            let row = block_on(alice.db.insert(
                MEMBERS,
                BTreeMap::from([
                    ("scopeId".to_owned(), Value::Uuid(scope)),
                    ("identifier".to_owned(), Value::Uuid(elsewhere)),
                    ("accountId".to_owned(), Value::Uuid(uuid::Uuid::new_v4())),
                ]),
                Default::default(),
            ))
            .unwrap();
            block_on(alice.db.delete(MEMBERS, row.row_uuid(), Default::default())).unwrap();
        }
        assert_eq!(alice.client.pending_member_removals(), bound + 1);

        write_note(&server, &alice, space, "after").unwrap();
        pump(&server, &alice.db);
        assert_eq!(count(&server, "__e2ee_space_successors"), 1);
        assert!(
            !alice
                .client
                .needs_rotation(&space_address(&alice, space))
                .unwrap()
        );
    });
}

/// Contract: a pass after this client's change of a space's members that
/// stops at its most batches goes on at once only while passes make net
/// progress. When a server (or read) keeps showing the same members
/// lacking, the second capped pass finds as many as the first: it counts as
/// a failed pass, waits 2 s, and no wake is owed now; the passes then give
/// up after the usual six failures instead of repeating back to back.
///
/// ```text
/// alice adds 3 members; every pass's deliveries are hidden
///   sync ──► partial, 3 lacking: due at once
///   sync ──► partial, 3 lacking again: failure 1, retry in 2 s
///   … 2, 4, 8, 16, 32 s ──► given up
/// ```
#[test]
fn a_capped_pass_with_no_net_progress_backs_off() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        alice.sync_spaces(&server, &mut watch).unwrap();
        let address = space_address(&alice, space);
        alice.client.advance_settle_clock(std::time::Duration::ZERO);
        for seed in 1..=3 {
            let member = device(&server, account(seed), MemoryStore::new(), 0x10 + seed);
            member.activate(&server);
            add_member(&server, &alice, space, &member.id());
        }
        alice.client.limit_passes_for_test(1, 1);
        alice.client.hide_pass_writes_for_test(true);

        alice.sync_spaces(&server, &mut watch).unwrap();
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            Some((0, None)),
            "the first capped pass goes on at once"
        );
        alice.sync_spaces(&server, &mut watch).unwrap();
        let wait = std::time::Duration::from_secs(2);
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            Some((1, Some(wait))),
            "no net progress: a failed pass"
        );
        assert_eq!(alice.client.next_member_pass_retry_for_test(), Some(wait));
        for wait in [2, 4, 8, 16, 32] {
            alice
                .client
                .advance_settle_clock(std::time::Duration::from_secs(wait));
            alice.sync_spaces(&server, &mut watch).unwrap();
        }
        assert_eq!(
            alice.client.pending_member_pass_for_test(&address).unwrap(),
            None,
            "given up after six failures"
        );
        assert_eq!(count(&server, "__e2ee_space_deliveries"), 0);
    });
}

/// Contract: two finishers of one rotation's rest that overlap send each
/// of its members one delivery. Alice rotates a space with Bob, leaving Bob
/// to the rest, and two finishers of the rest run at once: the first sends
/// Bob's batch, and the second, finding that batch in flight, leaves the
/// rest to it.
///
/// ```text
/// alice ──successor v2, no deliveries──► server     (rest: bob)
/// finisher 1 ──v2→bob──► server
/// finisher 2 ── batch in flight: nothing sent
/// ```
#[test]
fn two_finishers_of_one_rest_deliver_once() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let bob = device(&server, account(0xb0), MemoryStore::new(), 0xb0);
    bob.activate(&server);
    let space = new_project(&server, &alice, "plans");
    let address = space_address(&alice, space);
    write_note(&server, &alice, space, SECRET).unwrap();
    server_member(&server, &alice, space, &bob.id());
    pump(&server, &alice.db);
    assert_eq!(alice.rotate(&server, &address).unwrap(), 1);
    alice.client.limit_rotation_first_batch_for_test(0);
    assert_eq!(alice.rotate(&server, &address).unwrap(), 0);
    assert_eq!(
        alice.client.rotation_rest_for_test(&address).unwrap(),
        [bob.id()]
    );
    let deliveries = || {
        all(&server, Query::from("__e2ee_space_deliveries"))
            .unwrap()
            .len()
    };
    let before = deliveries();
    let (first, second) = drive(&server, &[&alice.db], async {
        futures::join!(
            alice.client.finish_rotation_for_test(&alice.db, &address),
            alice.client.finish_rotation_for_test(&alice.db, &address),
        )
    });
    assert_eq!((first.unwrap(), second.unwrap()), (1, 0));
    assert_eq!(
        deliveries() - before,
        1,
        "bob got two deliveries of the new version"
    );
    assert!(
        alice
            .client
            .rotation_rest_for_test(&address)
            .unwrap()
            .is_empty()
    );
}

/// Alice's rotation v1 leaves Bob for its rest. Its batch to Bob starts,
/// Alice rotates again (v2's rest is Bob too), and then v1's batch finds it
/// can no longer serve its rest. That outcome is v1's: v2's rest stays
/// queued, and the loop delivers v2 to Bob.
///
/// ```text
/// alice ──rotate v1──► authority                  rest: [bob] (v1)
/// alice ──v1 batch: bob, reading…
/// alice ──rotate v2──► authority                  rest: [bob] (v2)
/// v1 batch: cannot serve ──► v2's rest kept ──v2 batch: bob──► authority
/// ```
#[test]
fn an_older_rotations_batch_that_cannot_serve_does_not_end_a_newer_rest() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let bob = device(&server, account(0xb0), MemoryStore::new(), 0xb0);
    bob.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();
    add_member(&server, &alice, space, &bob.id());
    let address = space_address(&alice, space);
    alice.client.limit_rotation_first_batch_for_test(0);
    assert_eq!(alice.rotate(&server, &address).unwrap(), 0);

    // v1's batch starts its read, and is not polled again until v2 is in.
    alice.client.leave_rotation_batches_for_test(1);
    let mut v1_rest = std::pin::pin!(alice.client.finish_rotation_for_test(&alice.db, &address));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(v1_rest.as_mut().poll(&mut cx).is_pending());
    assert_eq!(alice.rotate(&server, &address).unwrap(), 0);
    assert_eq!(
        alice.client.rotation_rest_for_test(&address).unwrap(),
        [bob.id()]
    );

    assert_eq!(
        drive(&server, &[&alice.db], v1_rest).unwrap(),
        1,
        "v1's batch ended v2's rest"
    );
    assert_eq!(
        alice.client.pending_rotation_for_test(&address).unwrap(),
        None
    );
    assert_eq!(
        bob.acquire(&server, &space_address(&bob, space)).unwrap(),
        SpaceKeyState::Held
    );
}

/// Alice's rotation v1 delivers to every member itself, so it has no rest,
/// but before it records that, Bob joins and Alice's rotation v2 commits
/// and stores its rest: Bob and Carol. v1's empty rest, recorded last, does
/// not end v2's, and v2's rest delivers v2 to both.
///
/// ```text
/// alice ──rotate v1, v1→carol──► authority   (v1 has not seen its commit)
/// bob joins; alice ──rotate v2──► authority       rest: [bob, carol] (v2)
/// v1 done: no rest of its own, v2's kept ──v2 batch: bob, carol──► authority
/// ```
#[test]
fn an_older_rotation_with_no_rest_does_not_end_a_newer_one() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let bob = device(&server, account(0xb0), MemoryStore::new(), 0xb0);
    bob.activate(&server);
    let carol = device(&server, account(0xc0), MemoryStore::new(), 0xc0);
    carol.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();
    add_member(&server, &alice, space, &carol.id());
    let address = space_address(&alice, space);
    let successors = || all(&server, Query::from("__e2ee_space_successors")).unwrap();

    // v1 runs until the authority holds its successor, and is not polled
    // again: it has not recorded its rest.
    let mut v1 = std::pin::pin!(alice.client.rotate(&alice.db, &address));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut turns = 0;
    while successors().is_empty() {
        assert!(
            v1.as_mut().poll(&mut cx).is_pending(),
            "v1 finished before its commit reached the authority"
        );
        block_on(alice.db.tick()).unwrap();
        block_on(server.tick()).unwrap();
        turns += 1;
        assert!(turns < 2_000, "v1 never reached the authority");
    }

    add_member(&server, &alice, space, &bob.id());
    alice.client.limit_rotation_first_batch_for_test(0);
    assert_eq!(alice.rotate(&server, &address).unwrap(), 0);
    let v2: BTreeSet<String> = [bob.id(), carol.id()].into();
    let rest = |alice: &Device| -> BTreeSet<String> {
        alice
            .client
            .rotation_rest_for_test(&address)
            .unwrap()
            .into_iter()
            .collect()
    };
    assert_eq!(rest(&alice), v2);

    assert_eq!(drive(&server, &[&alice.db], v1).unwrap(), 1);
    assert_eq!(rest(&alice), v2, "v1's empty rest ended v2's");
    assert_eq!(
        drive(
            &server,
            &[&alice.db],
            alice.client.finish_rotation_for_test(&alice.db, &address)
        )
        .unwrap(),
        2
    );
    for member in [&bob, &carol] {
        assert_eq!(
            member
                .acquire(&server, &space_address(member, space))
                .unwrap(),
            SpaceKeyState::Held
        );
    }
}

/// Alice's rotation v1 commits, delivering v1 to Bob, but before it has
/// acquired v1, Bob is removed and Alice's pass marks the space: Bob holds
/// v1. v1, finishing after that pass, does not clear the mark, so Alice's
/// next write rotates again and is sealed under a version Bob never gets.
///
/// ```text
/// alice ──rotate v1, v1→bob──► authority   (v1 has not acquired v1)
/// bob removed; alice pass: bob holds v1 ──► needs rotation
/// v1 done: mark kept ──write──► rotate v2 ──► note under v2
/// ```
#[test]
fn an_older_rotation_keeps_a_mark_set_while_it_ran() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
        let address = space_address(&alice, space);
        let successors = || count(&server, "__e2ee_space_successors");

        // v1 runs until the authority holds its successor, and is not
        // polled again: it has not acquired v1.
        let mut v1 = std::pin::pin!(alice.client.rotate(&alice.db, &address));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut turns = 0;
        while successors() == 0 {
            assert!(
                v1.as_mut().poll(&mut cx).is_pending(),
                "v1 finished before its commit reached the authority"
            );
            block_on(alice.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
            turns += 1;
            assert!(turns < 2_000, "v1 never reached the authority");
        }

        block_on(server.delete(MEMBERS, member_row(&server, &bob.id()), Default::default()))
            .unwrap();
        pump(&server, &alice.db);
        deliver(&server, &alice, &[], space);
        assert!(alice.client.needs_rotation(&address).unwrap());

        assert_eq!(drive(&server, &[&alice.db], v1).unwrap(), 1);
        assert!(
            alice.client.needs_rotation(&address).unwrap(),
            "v1 cleared the mark set after Bob's removal"
        );
        write_note(&server, &alice, space, "after").unwrap();
        pump(&server, &alice.db);
        assert_eq!(
            successors(),
            2,
            "the write was sealed under v1, which Bob holds"
        );
    });
}

/// Contract: a finisher of a rotation's rest that is dropped while its
/// batch is in flight gives up its claim on the rest, so a later finisher
/// serves the rest's members. Alice rotates a space with Bob, leaving Bob
/// to the rest; a finisher starts Bob's batch and is dropped (cancelled)
/// before it commits, and the next finisher delivers to Bob.
///
/// ```text
/// alice ──successor v2, no deliveries──► server     (rest: bob)
/// finisher 1 ──v2→bob, in flight── dropped
/// finisher 2 ──v2→bob──► server
/// ```
#[test]
fn a_dropped_finisher_leaves_the_rest_to_the_next() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = device(&server, account(0xa1), MemoryStore::new(), 0xa1);
    alice.activate(&server);
    let bob = device(&server, account(0xb0), MemoryStore::new(), 0xb0);
    bob.activate(&server);
    let space = new_project(&server, &alice, "plans");
    let address = space_address(&alice, space);
    write_note(&server, &alice, space, SECRET).unwrap();
    add_member(&server, &alice, space, &bob.id());
    alice.client.limit_rotation_first_batch_for_test(0);
    assert_eq!(alice.rotate(&server, &address).unwrap(), 0);
    assert_eq!(
        alice.client.rotation_rest_for_test(&address).unwrap(),
        [bob.id()]
    );
    let deliveries = || {
        all(&server, Query::from("__e2ee_space_deliveries"))
            .unwrap()
            .len()
    };
    let before = deliveries();

    // Finisher 1 starts Bob's batch and is dropped before it commits.
    {
        let mut first = std::pin::pin!(alice.client.finish_rotation_for_test(&alice.db, &address));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
    }
    pump(&server, &alice.db);
    assert_eq!(deliveries(), before, "the dropped batch committed");
    assert_eq!(
        alice.client.rotation_rest_for_test(&address).unwrap(),
        [bob.id()]
    );

    assert_eq!(
        drive(
            &server,
            &[&alice.db],
            alice.client.finish_rotation_for_test(&alice.db, &address)
        )
        .unwrap(),
        1,
        "the dropped finisher still holds the rest"
    );
    assert_eq!(deliveries() - before, 1);
    assert_eq!(
        bob.acquire(&server, &space_address(&bob, space)).unwrap(),
        SpaceKeyState::Held
    );
}

/// The key records of every held-key document in `store`, by depth.
fn held_records(
    store: &MemoryStore,
) -> Vec<(u64, jazz_e2ee::protocol::content::store::HeldKeyRecord)> {
    let mut records = Vec::new();
    for scope in store.scopes() {
        for name in block_on(store.list(&scope)).unwrap() {
            if !name.starts_with("held-") {
                continue;
            }
            let stored = block_on(store.load(&scope, &name)).unwrap().unwrap();
            let document =
                jazz_e2ee::protocol::content::store::decode_document(&stored.bytes).unwrap();
            records.extend(document.keys.into_iter().map(|record| {
                let record = record.unwrap();
                (record.depth, record)
            }));
        }
    }
    records
}

/// The depths of the keys this device holds of `space`.
fn held_depths(client: &E2eeClient, db: &Db, space: uuid::Uuid) -> Vec<usize> {
    let address = address(db, space);
    client.with_held(|held| {
        held.roots_of(&address)
            .into_iter()
            .flat_map(|root| root.held().map(|(depth, _)| depth))
            .collect()
    })
}

/// Contract (§6.2): a key that no `history` link reaches keeps its stored
/// record. Bob's recovery rotation skips K1, so alice's device stores K1's
/// record beside the newest key's. Her later rotations keep that record
/// byte for byte (sealing is randomised, so a resealed record would
/// differ), and after a restart her device holds every key again from the
/// store alone, then keeps the record through its next save.
///
/// ```text
/// K0 ── K1 (alice; bob removed) ── K2 (bob's recovery, history K0: K1 skipped) ── K3 (alice)
/// alice's store: [1, 2] ──rotate──► [1, 3]   (restart: holds 0..=3) ──rotate──► [1, 4]
/// ```
#[test]
fn a_skipped_versions_record_survives_saves_and_a_restart() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let store = MemoryStore::new();
        let alice = device(&server, account(0xa1), store.clone(), 1);
        alice.activate(&server);
        let bob = device(&server, account(0xb0), MemoryStore::new(), 2);
        bob.activate(&server);
        let space = new_project(&server, &alice, "plans");
        add_member(&server, &alice, space, &bob.id());
        alice.follow_notes(&server);
        bob.follow_notes(&server);
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        pump(&server, &bob.db);
        deliver(&server, &alice, &[&bob], space);
        pump(&server, &bob.db);
        bob.acquire(&server, &space_address(&bob, space)).unwrap();
        let bobs_member_row = all(&server, Query::from(MEMBERS))
            .unwrap()
            .into_iter()
            .find(|row| {
                row.cell("accountId")
                    == Some(Value::Uuid(uuid::Uuid::parse_str(&bob.id()).unwrap()))
            })
            .unwrap()
            .row_uuid();

        // K1: made while bob is not a member, so he never gets it.
        block_on(
            alice
                .db
                .delete(MEMBERS, bobs_member_row, Default::default()),
        )
        .unwrap();
        pump(&server, &alice.db);
        alice
            .rotate(&server, &space_address(&alice, space))
            .unwrap();
        add_member(&server, &alice, space, &bob.id());

        // K2: bob, who holds K0 only, recovers; its history wraps K0.
        pump(&server, &bob.db);
        drive(
            &server,
            &[&bob.db, &alice.db],
            bob.client
                .recover_rotation(&bob.db, &space_address(&bob, space)),
        )
        .unwrap();
        pump(&server, &alice.db);
        alice
            .acquire(&server, &space_address(&alice, space))
            .unwrap();
        assert_eq!(held_depths(&alice.client, &alice.db, space), [0, 1, 2]);
        let first = held_records(&store);
        assert_eq!(
            first.iter().map(|(depth, _)| *depth).collect::<Vec<_>>(),
            [1, 2],
            "K0 is derived from K2's history; nothing reaches K1"
        );
        let skipped = first[0].1.clone();

        // K3: the rewrite keeps K1's record as it was.
        alice
            .rotate(&server, &space_address(&alice, space))
            .unwrap();
        let second = held_records(&store);
        assert_eq!(
            second.iter().map(|(depth, _)| *depth).collect::<Vec<_>>(),
            [1, 3]
        );
        assert_eq!(second[0].1, skipped, "K1's record was sealed again");
        let address = space_address(&alice, space);
        drop(alice);

        // A restart: the store alone gives back every key, K1 included.
        let alice = device(&server, account(0xa1), store.clone(), 3);
        assert_eq!(held_depths(&alice.client, &alice.db, space), [0, 1, 2, 3]);
        alice.activate(&server);
        alice.rotate(&server, &address).unwrap();
        let third = held_records(&store);
        assert_eq!(
            third.iter().map(|(depth, _)| *depth).collect::<Vec<_>>(),
            [1, 4]
        );
        assert_eq!(third[0].1, skipped, "K1's record was sealed again");
    });
}

/// [`within`] for a test whose setup takes longer than a minute.
fn within_for(limit: std::time::Duration, test: impl FnOnce() + Send + 'static) {
    let (done, finished) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    match finished.recv_timeout(limit) {
        Ok(()) => thread.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => thread.join().unwrap(),
        Err(_) => panic!("the test did not finish in {limit:?}"),
    }
}

/// Alice's runtime, started and driven until its startup work is done
/// (account active, stage idle). The caller drives or stops it.
fn started_runtime(
    server: &Db,
    client: &Rc<E2eeClient>,
    db: &Rc<Db>,
) -> Rc<jazz_e2ee_client::host::runtime::Encryption> {
    let runtime = jazz_e2ee_client::host::runtime::Encryption::new(
        jazz_e2ee_client::host::runtime::Built {
            spaces: serde_json::json!({}),
            client: Rc::clone(client),
            reports: Rc::default(),
        },
        Rc::new(jazz_e2ee_client::host::bridge::JsStore::default()),
        Rc::clone(db),
    );
    // The host tells the runtime it is connected, as a linked host does.
    runtime.set_online(true);
    let mut idle = 0;
    drive(server, &[db], async {
        while idle <= 50 {
            runtime.drive();
            let state = runtime.state();
            assert!(state["error"].is_null(), "{state}");
            if state["status"] == "active" && state["stage"] == "idle" {
                idle += 1;
            }
            futures::pending!();
        }
    });
    runtime
}

/// Alice, active, with her runtime idle; `others` active accounts made
/// from the seeds, not members of anything.
fn alice_runtime_and(
    server: &Db,
    store: MemoryStore,
    seeds: impl IntoIterator<Item = u8>,
) -> (
    Rc<E2eeClient>,
    Rc<Db>,
    Rc<jazz_e2ee_client::host::runtime::Encryption>,
    Vec<Device>,
) {
    let alice = device(server, account(0xa1), store, 0xa1);
    alice.activate(server);
    let others = seeds
        .into_iter()
        .map(|seed| {
            let other = device(server, account(seed), MemoryStore::new(), seed);
            other.activate(server);
            other
        })
        .collect();
    let Device {
        client, db, _link, ..
    } = alice;
    std::mem::forget(_link);
    let (client, db) = (Rc::new(client), Rc::new(db));
    let runtime = started_runtime(server, &client, &db);
    (client, db, runtime, others)
}

/// A space alice created and wrote a note to, accepted.
fn alices_space(server: &Db, client: &E2eeClient, db: &Db, alice: &str) -> uuid::Uuid {
    let space = project(db, "plans");
    stage_members(db, space, [alice]);
    pump(server, db);
    drive(
        server,
        &[db],
        host_write(client, db, async || {
            db.insert("notes", note(space, SECRET), Default::default())
                .await
        }),
    )
    .unwrap();
    pump(server, db);
    space
}

/// Inserts a member row of `space` for each account, in one transaction,
/// committed locally only. Their row IDs.
fn stage_members<'a>(
    db: &Db,
    space: uuid::Uuid,
    accounts: impl IntoIterator<Item = &'a str>,
) -> Vec<uuid::Uuid> {
    let scope = block_on(db.table_identity("projects")).unwrap().unwrap().0;
    let id = jazz::tools::OpenTransactionId::new();
    block_on(db.begin_serializable(id)).unwrap();
    let mut rows = Vec::new();
    for account in accounts {
        let cells = BTreeMap::from([
            ("scopeId".to_owned(), Value::Uuid(scope)),
            ("identifier".to_owned(), Value::Uuid(space)),
            (
                "accountId".to_owned(),
                Value::Uuid(uuid::Uuid::parse_str(account).unwrap()),
            ),
        ]);
        let row = block_on(db.tx_ref(id).insert(MEMBERS, cells, Default::default())).unwrap();
        rows.push(row.row_uuid().0);
    }
    block_on(db.commit_serializable_handle(id)).unwrap();
    rows
}

/// What the host's `membersDelivered` answers for `rows`, the runtime
/// driven until it does: the wait at the global tier after the rows
/// reached the server.
fn members_delivered(
    server: &Db,
    db: &Db,
    runtime: &Rc<jazz_e2ee_client::host::runtime::Encryption>,
    rows: &[uuid::Uuid],
) -> serde_json::Value {
    let rows: Vec<_> = rows.iter().map(uuid::Uuid::to_string).collect();
    let call = runtime.call(
        "membersDelivered".to_owned(),
        serde_json::json!({ "rows": rows }),
    );
    drive(server, &[db], async {
        let mut call = call;
        loop {
            runtime.drive();
            let waker = futures::task::noop_waker();
            let mut context = std::task::Context::from_waker(&waker);
            if let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context) {
                break answer;
            }
            futures::pending!();
        }
    })
    .unwrap()
}

/// The deliveries to `account` on the server.
fn deliveries_to_account(server: &Db, account: &str) -> usize {
    all(server, Query::from("__e2ee_space_deliveries"))
        .unwrap()
        .iter()
        .filter(|row| {
            matches!(row.cell("recipientAccountId"), Some(Value::Uuid(id)) if id.to_string() == account)
        })
        .count()
}

fn statuses(answer: &serde_json::Value) -> Vec<&str> {
    answer["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|member| member["status"].as_str().unwrap())
        .collect()
}

/// The portable ID of alice's commit `tx`, as a write handle's `txId`
/// names it (her device's node is `0xa1` repeated).
fn alices_tx(tx: u64) -> String {
    jazz::model::transaction::TransactionId::from_committed_tx(jazz::tx::TxId::new(
        jazz::time::TxTime(tx),
        jazz::ids::NodeUuid::from_bytes([0xa1; 16]),
    ))
    .to_string()
}

/// `membersDelivered` for `rows`, written in alice's commit `tx`.
fn members_delivered_in(
    server: &Db,
    db: &Db,
    runtime: &Rc<jazz_e2ee_client::host::runtime::Encryption>,
    rows: &[uuid::Uuid],
    tx: u64,
) -> serde_json::Value {
    let rows: Vec<_> = rows.iter().map(uuid::Uuid::to_string).collect();
    let call = runtime.call(
        "membersDelivered".to_owned(),
        serde_json::json!({ "rows": rows, "tx": alices_tx(tx) }),
    );
    drive(server, &[db], async {
        let mut call = call;
        loop {
            runtime.drive();
            let waker = futures::task::noop_waker();
            let mut context = std::task::Context::from_waker(&waker);
            if let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context) {
                break answer;
            }
            futures::pending!();
        }
    })
    .unwrap()
}

/// Bob reads `space`'s key.
fn bob_holds_the_key(server: &Db, bob: &Device, space: uuid::Uuid) {
    bob.follow_notes(server);
    let address = space_address(bob, space);
    assert_eq!(bob.acquire(server, &address).unwrap(), SpaceKeyState::Held);
}

/// Contract: the wait for a member alice adds to an existing space,
/// outside its creation, at the global tier (`members.add(..).wait({ tier:
/// "global" })`) covers the key delivery to the account: once the server
/// acknowledged the row, the host's `membersDelivered` answers `delivered`
/// only after the authority accepted bob's delivery, so alice's client can
/// close right after and bob still reads.
///
/// ```text
/// alice: add bob ──acked──► membersDelivered: delivered ──► close
/// bob:   acquire ──► Held
/// ```
#[test]
fn a_member_added_after_creation_gets_the_key_when_the_adder_closes_after_the_global_wait() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, others) = alice_runtime_and(&server, MemoryStore::new(), [0xb0]);
        let space = alices_space(&server, &client, &db, &account_id(account(0xa1)));
        let rows = stage_members(&db, space, [others[0].id().as_str()]);
        pump(&server, &db);
        assert_eq!(deliveries_to_account(&server, &others[0].id()), 0);

        let answer = members_delivered(&server, &db, &runtime, &rows);
        assert_eq!(statuses(&answer), ["delivered"], "{answer}");
        // The tab closes at once.
        runtime.stop();
        drop(runtime);
        drop(client);

        assert_eq!(deliveries_to_account(&server, &others[0].id()), 1);
        bob_holds_the_key(&server, &others[0], space);
    });
}

/// Contract: the wait for the member rows of a space's creation covers
/// their key delivery: the pass that ran before the authority accepted the
/// root does not make the app wait for its retry once the rows reached the
/// server.
///
/// ```text
/// alice: project + members alice, bob + first note (root) ──acked──►
///        membersDelivered: delivered, delivered ──► close
/// bob:   acquire ──► Held
/// ```
#[test]
fn a_member_added_with_the_space_gets_the_key_when_the_creator_closes_after_the_global_wait() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, others) = alice_runtime_and(&server, MemoryStore::new(), [0xb0]);
        let alice = account_id(account(0xa1));
        let space = project(&db, "plans");
        let rows = stage_members(&db, space, [alice.as_str(), others[0].id().as_str()]);
        // A runtime turn before the root exists: the pass is premature.
        drive(&server, &[&db], async {
            for _ in 0..20 {
                runtime.drive();
                futures::pending!();
            }
        });
        drive(
            &server,
            &[&db],
            host_write(&client, &db, async || {
                db.insert("notes", note(space, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(&server, &db);
        assert_eq!(deliveries_to_account(&server, &others[0].id()), 0);

        let answer = members_delivered(&server, &db, &runtime, &rows);
        assert_eq!(statuses(&answer), ["delivered", "delivered"], "{answer}");
        runtime.stop();
        drop(runtime);
        drop(client);

        assert_eq!(deliveries_to_account(&server, &others[0].id()), 1);
        bob_holds_the_key(&server, &others[0], space);
    });
}

/// Contract: a wait that begins while the pass after the member change
/// is already running is answered: that pass served the space and took
/// its change off the queue, but the rows now waited for get their
/// targeted pass at the next sync.
///
/// ```text
/// alice: member bob ──acked──► pass reads (held)
///        membersDelivered ──► pass ends served ──► next sync: delivered
/// ```
#[test]
fn a_wait_that_begins_during_the_member_change_pass_is_answered() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, others) = alice_runtime_and(&server, MemoryStore::new(), [0xb0]);
        let space = alices_space(&server, &client, &db, &account_id(account(0xa1)));
        let rows = stage_members(&db, space, [others[0].id().as_str()]);
        pump(&server, &db);

        // The runtime's pass after the change reads the members and is held.
        client.hold_passes_after_read_for_test(true);
        drive(&server, &[&db], async {
            while !client.pass_held_for_test() {
                runtime.drive();
                futures::pending!();
            }
        });
        // The app's wait begins now; then the pass ends.
        let rows: Vec<_> = rows.iter().map(uuid::Uuid::to_string).collect();
        let mut call = runtime.call(
            "membersDelivered".to_owned(),
            serde_json::json!({ "rows": rows }),
        );
        let waker = futures::task::noop_waker();
        let mut context = std::task::Context::from_waker(&waker);
        assert!(call.as_mut().poll(&mut context).is_pending());
        client.hold_passes_after_read_for_test(false);

        let answer = drive(&server, &[&db], async {
            loop {
                runtime.drive();
                if let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context) {
                    break answer;
                }
                futures::pending!();
            }
        })
        .unwrap();
        assert_eq!(statuses(&answer), ["delivered"], "{answer}");
        assert_eq!(deliveries_to_account(&server, &others[0].id()), 1);
        runtime.stop();
    });
}

/// Contract: a wait for a member added to a space no write has created a
/// root for answers at once that there is nothing to deliver yet: the
/// space has no key, and the wait does not sit out the premature passes'
/// retries.
///
/// ```text
/// alice: project + members alice, bob (no root) ──acked──►
///        membersDelivered: nothing to deliver yet (both)
/// ```
#[test]
fn a_wait_for_a_member_added_to_a_space_without_a_root_answers_at_once() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, others) = alice_runtime_and(&server, MemoryStore::new(), [0xb0]);
        let alice = account_id(account(0xa1));
        let space = project(&db, "plans");
        let rows = stage_members(&db, space, [alice.as_str(), others[0].id().as_str()]);
        pump(&server, &db);

        let answer = members_delivered(&server, &db, &runtime, &rows);
        assert_eq!(
            statuses(&answer),
            ["nothing-to-deliver-yet", "nothing-to-deliver-yet"],
            "{answer}"
        );
        assert_eq!(deliveries_to_account(&server, &others[0].id()), 0);
        runtime.stop();
        drop(runtime);
        drop(client);
    });
}

/// Contract: members added to a space before its first encrypted write get
/// the key when the app closes right after that write's wait at the global
/// tier: the write staged the space's root, so its wait waits for the key
/// delivery to the space's members.
///
/// ```text
/// alice: project + members alice, bob (no root) ──acked──►
///        membersDelivered: nothing to deliver yet
///        first note (root) ──acked──► membersDelivered(note): delivered ──► close
/// bob:   acquire ──► Held
/// ```
fn members_added_before_the_first_write_get_the_key(rewritten: bool) {
    within(move || {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, others) = alice_runtime_and(&server, MemoryStore::new(), [0xb0]);
        let alice = account_id(account(0xa1));
        let space = project(&db, "plans");
        let rows = stage_members(&db, space, [alice.as_str(), others[0].id().as_str()]);
        pump(&server, &db);
        let answer = members_delivered(&server, &db, &runtime, &rows);
        assert_eq!(
            statuses(&answer),
            ["nothing-to-deliver-yet", "nothing-to-deliver-yet"],
            "{answer}"
        );

        let written = drive(
            &server,
            &[&db],
            host_write(&client, &db, async || {
                db.insert("notes", note(space, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(&server, &db);
        if rewritten {
            // The row is written again before the first write's wait runs.
            drive(
                &server,
                &[&db],
                db.update(
                    "notes",
                    written.row_uuid(),
                    note(space, "edited"),
                    Default::default(),
                ),
            )
            .unwrap();
            pump(&server, &db);
        }
        assert_eq!(deliveries_to_account(&server, &others[0].id()), 0);
        let answer = members_delivered_in(
            &server,
            &db,
            &runtime,
            &[written.row_uuid().0],
            written.mergeable_tx_id(),
        );
        assert_eq!(statuses(&answer), ["delivered"], "{answer}");
        // The tab closes at once.
        runtime.stop();
        drop(runtime);
        drop(client);

        assert_eq!(deliveries_to_account(&server, &others[0].id()), 1);
        bob_holds_the_key(&server, &others[0], space);
    });
}

#[test]
fn members_added_before_the_first_write_get_the_key_when_the_writer_closes_after_it() {
    members_added_before_the_first_write_get_the_key(false);
}

/// Contract: the first write's wait still waits for the deliveries when
/// the row is written again (create, then patch) before that wait runs.
#[test]
fn members_added_before_the_first_write_get_the_key_though_the_row_was_written_again() {
    members_added_before_the_first_write_get_the_key(true);
}

/// `membersDelivered` for `rows`, written in alice's commit `tx`, with the
/// server silent: only the call is polled, neither store ticks nor the
/// runtime's loop runs. `None` if it is not answered within 2,000 polls.
fn members_delivered_with_the_server_silent(
    runtime: &Rc<jazz_e2ee_client::host::runtime::Encryption>,
    rows: &[uuid::Uuid],
    tx: u64,
) -> Option<serde_json::Value> {
    let rows: Vec<_> = rows.iter().map(uuid::Uuid::to_string).collect();
    let mut call = runtime.call(
        "membersDelivered".to_owned(),
        serde_json::json!({ "rows": rows, "tx": alices_tx(tx) }),
    );
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..2_000 {
        if let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context) {
            return Some(answer.unwrap());
        }
    }
    None
}

/// Contract: the wait for a key-creating write reads whether its
/// transaction stored the root from the local store: with the server
/// silent, it still answers, delivered for that write (its member's
/// delivery was made) and nothing to wait for with another transaction.
#[test]
fn a_root_writes_wait_answers_from_the_local_store_with_the_server_silent() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, others) = alice_runtime_and(&server, MemoryStore::new(), [0xb0]);
        let alice = account_id(account(0xa1));
        let space = project(&db, "plans");
        stage_members(&db, space, [alice.as_str(), others[0].id().as_str()]);
        pump(&server, &db);
        let written = drive(
            &server,
            &[&db],
            host_write(&client, &db, async || {
                db.insert("notes", note(space, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(&server, &db);
        let row = written.row_uuid().0;
        let tx = written.mergeable_tx_id();

        // The server is silent: the first wait, naming another transaction,
        // reads the root's history for the first time from the local store.
        let answer = members_delivered_with_the_server_silent(&runtime, &[row], tx + 1_000)
            .expect("answered without the server");
        assert_eq!(statuses(&answer), ["none"], "{answer}");

        // The server answers: the member's delivery is made.
        let answer = members_delivered_in(&server, &db, &runtime, &[row], tx);
        assert_eq!(statuses(&answer), ["delivered"], "{answer}");

        // Silent again: the write's wait answers from what this client holds.
        let answer = members_delivered_with_the_server_silent(&runtime, &[row], tx)
            .expect("answered without the server");
        assert_eq!(statuses(&answer), ["delivered"], "{answer}");
        runtime.stop();
    });
}

/// Contract: a write to a space whose root exists stages none: a wait for
/// it has no deliveries to wait for, as before.
#[test]
fn a_wait_for_a_write_that_stages_no_root_has_nothing_to_wait_for() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, others) = alice_runtime_and(&server, MemoryStore::new(), [0xb0]);
        let space = alices_space(&server, &client, &db, &account_id(account(0xa1)));
        stage_members(&db, space, [others[0].id().as_str()]);
        pump(&server, &db);
        let written = drive(
            &server,
            &[&db],
            host_write(&client, &db, async || {
                db.insert("notes", note(space, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(&server, &db);

        let answer = members_delivered_in(
            &server,
            &db,
            &runtime,
            &[written.row_uuid().0],
            written.mergeable_tx_id(),
        );
        assert_eq!(statuses(&answer), ["none"], "{answer}");
        assert!(!client.member_deliveries_waited_for_test());
        runtime.stop();
    });
}

/// Contract: a wait for the write that staged a space's root, whose member
/// has no sealing key, is answered pending with that member's row.
#[test]
fn a_wait_for_a_root_write_names_each_member_left_to_later() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, _) = alice_runtime_and(&server, MemoryStore::new(), []);
        let alice = account_id(account(0xa1));
        let nobody = uuid::Uuid::new_v4().to_string();
        let space = project(&db, "plans");
        let rows = stage_members(&db, space, [alice.as_str(), nobody.as_str()]);
        pump(&server, &db);
        let written = drive(
            &server,
            &[&db],
            host_write(&client, &db, async || {
                db.insert("notes", note(space, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(&server, &db);

        let answer = members_delivered_in(
            &server,
            &db,
            &runtime,
            &[written.row_uuid().0],
            written.mergeable_tx_id(),
        );
        assert_eq!(statuses(&answer), ["pending"], "{answer}");
        let left = &answer["members"][0]["pending"];
        assert_eq!(left.as_array().unwrap().len(), 1, "{answer}");
        assert_eq!(left[0]["row"]["id"], rows[1].to_string(), "{answer}");
        assert_eq!(left[0]["row"]["accountId"], nobody, "{answer}");
        assert!(
            left[0]["reason"]
                .as_str()
                .unwrap()
                .starts_with("no-sealing-key"),
            "{answer}"
        );
        runtime.stop();
    });
}

/// Contract: a transaction that staged a space's root and rolled back
/// stored no root: the mark of its write is dropped with the root.
#[test]
fn a_root_write_rolled_back_leaves_no_mark() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, _) = alice_runtime_and(&server, MemoryStore::new(), []);
        // A root of the transaction's own, as of a space it creates.
        client.write_like_an_older_client_for_test();
        let space = project(&db, "plans");
        pump(&server, &db);
        let open = jazz::tools::OpenTransactionId::new();
        drive(&server, &[&db], db.begin_mergeable(open)).unwrap();
        let written = drive(
            &server,
            &[&db],
            host_write(&client, &db, async || {
                db.tx_ref(open)
                    .insert("notes", note(space, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        let row = written.row_uuid();
        assert!(client.root_write_marked_for_test(row));

        db.abandon_transaction_handle(open).unwrap();
        assert!(!client.root_write_marked_for_test(row));
        runtime.stop();
    });
}

/// How a later write rewrites the row whose write stored its space's root.
#[derive(Clone, Copy)]
enum LaterWrite {
    Update,
    Upsert,
    Transaction,
}

/// Contract: only the write that stored a space's root waits for the
/// deliveries to its members. A later write of that row, in a transaction
/// of its own (an update, an upsert, or a transaction that updates it),
/// creates no key: a wait for it has nothing to wait for, as for any write
/// that creates no key, though a member's delivery is still pending.
fn a_later_write_of_a_root_writes_row_has_nothing_to_wait_for(later: LaterWrite) {
    within(move || {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, _) = alice_runtime_and(&server, MemoryStore::new(), []);
        let alice = account_id(account(0xa1));
        let nobody = uuid::Uuid::new_v4().to_string();
        let space = project(&db, "plans");
        stage_members(&db, space, [alice.as_str(), nobody.as_str()]);
        pump(&server, &db);
        let written = drive(
            &server,
            &[&db],
            host_write(&client, &db, async || {
                db.insert("notes", note(space, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(&server, &db);
        let row = written.row_uuid();

        let later_tx = drive(
            &server,
            &[&db],
            host_write(&client, &db, async || match later {
                LaterWrite::Update => db
                    .update("notes", row, note(space, "edited"), Default::default())
                    .await
                    .map(|written| written.mergeable_tx_id()),
                LaterWrite::Upsert => db
                    .upsert("notes", row, note(space, "edited"), Default::default())
                    .await
                    .map(|written| written.mergeable_tx_id()),
                LaterWrite::Transaction => {
                    let open = jazz::tools::OpenTransactionId::new();
                    db.begin_mergeable(open).await?;
                    db.tx_ref(open)
                        .update("notes", row, note(space, "edited"), Default::default())
                        .await?;
                    db.commit_mergeable_handle(open)
                        .await
                        .map(|receipt| receipt.0)
                }
            }),
        )
        .unwrap();
        pump(&server, &db);

        let answer = members_delivered_in(&server, &db, &runtime, &[row.0], later_tx);
        assert_eq!(statuses(&answer), ["none"], "{answer}");
        assert!(!client.member_deliveries_waited_for_test());
        // The first write's wait still waits for the member left to later.
        let answer =
            members_delivered_in(&server, &db, &runtime, &[row.0], written.mergeable_tx_id());
        assert_eq!(statuses(&answer), ["pending"], "{answer}");
        runtime.stop();
    });
}

#[test]
fn an_update_of_a_root_writes_row_has_nothing_to_wait_for() {
    a_later_write_of_a_root_writes_row_has_nothing_to_wait_for(LaterWrite::Update);
}

#[test]
fn an_upsert_of_a_root_writes_row_has_nothing_to_wait_for() {
    a_later_write_of_a_root_writes_row_has_nothing_to_wait_for(LaterWrite::Upsert);
}

#[test]
fn a_later_transaction_writing_a_root_writes_row_has_nothing_to_wait_for() {
    a_later_write_of_a_root_writes_row_has_nothing_to_wait_for(LaterWrite::Transaction);
}

/// Contract: a wait for added members covers every account the write
/// added, in batches of at most [`DELIVERY_BATCH`] deliveries, whatever
/// else the space lacks: 1 and 100 added accounts take one batch, 101 take
/// two, and each account has its delivery when the wait answers.
fn added_members_are_delivered_in_batches(added: u8, batches: &[usize]) {
    // Up to 101 accounts are founded first, each its own account history.
    within_for(std::time::Duration::from_secs(600), {
        let batches = batches.to_vec();
        move || {
            let server = secure_authority_with(&EncryptionSettings::default(), None);
            let (client, db, runtime, others) =
                alice_runtime_and(&server, MemoryStore::new(), 1..=added);
            let space = alices_space(&server, &client, &db, &account_id(account(0xa1)));
            client.take_targeted_batches_for_test();
            let ids: Vec<String> = others.iter().map(Device::id).collect();
            let rows = stage_members(&db, space, ids.iter().map(String::as_str));
            pump(&server, &db);

            let answer = members_delivered(&server, &db, &runtime, &rows);
            assert!(
                statuses(&answer)
                    .iter()
                    .all(|status| *status == "delivered"),
                "{answer}"
            );
            assert_eq!(statuses(&answer).len(), usize::from(added));
            let written: Vec<usize> = client
                .take_targeted_batches_for_test()
                .into_iter()
                .filter(|written| *written > 0)
                .collect();
            assert_eq!(written, batches);
            runtime.stop();
            for other in &ids {
                assert_eq!(deliveries_to_account(&server, other), 1, "{other}");
            }
        }
    });
}

#[test]
fn one_added_member_is_delivered_in_one_batch() {
    added_members_are_delivered_in_batches(1, &[1]);
}

#[test]
fn a_hundred_added_members_are_delivered_in_one_batch() {
    added_members_are_delivered_in_batches(100, &[DELIVERY_BATCH]);
}

#[test]
fn a_hundred_and_one_added_members_are_delivered_in_two_batches() {
    added_members_are_delivered_in_batches(101, &[DELIVERY_BATCH, 1]);
}

/// Contract: the wait settles, never hangs, when the delivery cannot be
/// made now: offline, the added member is answered `pending` with the
/// offline reason, and the delivery stays queued for the next pass.
///
/// ```text
/// alice: add bob ──acked──► offline ──► membersDelivered: pending (offline)
/// ```
#[test]
fn a_wait_for_an_added_member_settles_offline_with_the_reason() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, others) = alice_runtime_and(&server, MemoryStore::new(), [0xb0]);
        let space = alices_space(&server, &client, &db, &account_id(account(0xa1)));
        let rows = stage_members(&db, space, [others[0].id().as_str()]);
        pump(&server, &db);
        runtime.set_online(false);

        let answer = members_delivered(&server, &db, &runtime, &rows);
        assert_eq!(statuses(&answer), ["pending"], "{answer}");
        let reason = answer["members"][0]["reason"].as_str().unwrap();
        assert!(reason.contains("offline"), "{reason}");
        runtime.stop();
        assert_eq!(deliveries_to_account(&server, &others[0].id()), 0);
    });
}

/// Contract: a wait for a row this client never wrote (or whose outcome
/// was taken already) answers `none` at once: there is nothing to wait for.
#[test]
fn a_wait_for_rows_this_client_did_not_add_answers_none() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (_client, db, runtime, _) = alice_runtime_and(&server, MemoryStore::new(), []);
        let answer = members_delivered(&server, &db, &runtime, &[uuid::Uuid::new_v4()]);
        assert_eq!(statuses(&answer), ["none"], "{answer}");
        runtime.stop();
    });
}

/// Without a wait: a member left without a delivery (the
/// adder closed before waiting) gets it once the adder's device starts a
/// new session, from its startup pass over every held space.
///
/// ```text
/// alice: add bob ──acked──► close (no wait) ··· reopen ──startup pass──► delivery to bob
/// ```
#[test]
fn a_member_left_without_a_delivery_gets_it_when_the_adder_starts_again() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let store = MemoryStore::new();
        let (client, db, runtime, others) = alice_runtime_and(&server, store.clone(), [0xb0]);
        let space = alices_space(&server, &client, &db, &account_id(account(0xa1)));
        stage_members(&db, space, [others[0].id().as_str()]);
        pump(&server, &db);
        runtime.stop();
        drop(runtime);
        drop(client);
        assert_eq!(
            deliveries_to_account(&server, &others[0].id()),
            0,
            "not yet"
        );

        let alice = device(&server, account(0xa1), store, 0xa2);
        let reopened = Rc::new(alice.db);
        start_runtime(&server, alice.client, &reopened);
        pump(&server, &reopened);

        assert_eq!(deliveries_to_account(&server, &others[0].id()), 1);
        bob_holds_the_key(&server, &others[0], space);
    });
}

/// The host's `membersDelivered` call for `rows`, with `args` added.
fn members_delivered_call(
    runtime: &Rc<jazz_e2ee_client::host::runtime::Encryption>,
    rows: &[uuid::Uuid],
    mut args: serde_json::Value,
) -> futures::future::LocalBoxFuture<'static, Result<serde_json::Value, String>> {
    let rows: Vec<_> = rows.iter().map(uuid::Uuid::to_string).collect();
    args["rows"] = serde_json::json!(rows);
    runtime.call("membersDelivered".to_owned(), args)
}

/// Whether `call` is answered when polled once, the waits it begins begun.
fn poll_once(
    call: &mut futures::future::LocalBoxFuture<'static, Result<serde_json::Value, String>>,
) -> bool {
    let waker = futures::task::noop_waker();
    let mut context = std::task::Context::from_waker(&waker);
    call.as_mut().poll(&mut context).is_ready()
}

/// Drives the runtime until every call is answered: their answers.
fn answers(
    server: &Db,
    db: &Db,
    runtime: &Rc<jazz_e2ee_client::host::runtime::Encryption>,
    calls: Vec<futures::future::LocalBoxFuture<'static, Result<serde_json::Value, String>>>,
) -> Vec<serde_json::Value> {
    let mut calls: Vec<_> = calls.into_iter().map(|call| (call, None)).collect();
    drive(server, &[db], async {
        loop {
            runtime.drive();
            let waker = futures::task::noop_waker();
            let mut context = std::task::Context::from_waker(&waker);
            for (call, answer) in &mut calls {
                if answer.is_none()
                    && let std::task::Poll::Ready(done) = call.as_mut().poll(&mut context)
                {
                    *answer = Some(done.unwrap());
                }
            }
            if calls.iter().all(|(_, answer)| answer.is_some()) {
                break;
            }
            futures::pending!();
        }
    });
    calls
        .into_iter()
        .map(|(_, answer)| answer.unwrap())
        .collect()
}

/// Contract: a wait for a member of a space that begins while another
/// wait's targeted pass over that space is running is answered by a pass
/// of its own: that pass settles only the rows it began with.
///
/// ```text
/// alice: members bob, carol ──acked──►
///        wait bob ──► targeted pass (bob) held ──► wait carol
///        ──► bob: delivered ──► targeted pass (carol) ──► carol: delivered
/// ```
#[test]
fn a_wait_begun_during_another_waits_targeted_pass_gets_its_own() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, others) =
            alice_runtime_and(&server, MemoryStore::new(), [0xb0, 0xc0]);
        let space = alices_space(&server, &client, &db, &account_id(account(0xa1)));
        let bob = stage_members(&db, space, [others[0].id().as_str()]);
        let carol = stage_members(&db, space, [others[1].id().as_str()]);
        pump(&server, &db);

        client.hold_targeted_passes_for_test(true);
        let mut first = members_delivered_call(&runtime, &bob, serde_json::json!({}));
        assert!(!poll_once(&mut first));
        drive(&server, &[&db], async {
            while !client.targeted_pass_held_for_test() {
                runtime.drive();
                futures::pending!();
            }
        });
        let mut second = members_delivered_call(&runtime, &carol, serde_json::json!({}));
        assert!(!poll_once(&mut second));
        client.hold_targeted_passes_for_test(false);

        let answered = answers(&server, &db, &runtime, vec![first, second]);
        assert_eq!(statuses(&answered[0]), ["delivered"], "{}", answered[0]);
        assert_eq!(statuses(&answered[1]), ["delivered"], "{}", answered[1]);
        assert_eq!(deliveries_to_account(&server, &others[1].id()), 1);
        runtime.stop();
    });
}

/// Contract: a wait again for a row whose last wait was answered pending
/// waits for its delivery: the outcome is not used up, and a pending row
/// gets a targeted pass again.
///
/// ```text
/// alice: member bob ──acked──► offline: wait ──► pending (offline)
///        online: wait again ──► delivered
/// ```
#[test]
fn a_wait_again_after_a_pending_answer_waits_for_the_delivery() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, others) = alice_runtime_and(&server, MemoryStore::new(), [0xb0]);
        let space = alices_space(&server, &client, &db, &account_id(account(0xa1)));
        let rows = stage_members(&db, space, [others[0].id().as_str()]);
        pump(&server, &db);

        runtime.set_online(false);
        let first = members_delivered(&server, &db, &runtime, &rows);
        assert_eq!(statuses(&first), ["pending"], "{first}");
        runtime.set_online(true);
        let second = members_delivered(&server, &db, &runtime, &rows);
        assert_eq!(statuses(&second), ["delivered"], "{second}");
        assert_eq!(deliveries_to_account(&server, &others[0].id()), 1);
        // A third wait reads the same outcome.
        let third = members_delivered(&server, &db, &runtime, &rows);
        assert_eq!(statuses(&third), ["delivered"], "{third}");
        runtime.stop();
    });
}

/// Contract: two waits for the same rows both read their outcome.
#[test]
fn two_waits_for_the_same_rows_both_read_the_outcome() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, others) = alice_runtime_and(&server, MemoryStore::new(), [0xb0]);
        let space = alices_space(&server, &client, &db, &account_id(account(0xa1)));
        let rows = stage_members(&db, space, [others[0].id().as_str()]);
        pump(&server, &db);

        let mut first = members_delivered_call(&runtime, &rows, serde_json::json!({}));
        let mut second = members_delivered_call(&runtime, &rows, serde_json::json!({}));
        assert!(!poll_once(&mut first));
        assert!(!poll_once(&mut second));
        let answered = answers(&server, &db, &runtime, vec![first, second]);
        assert_eq!(statuses(&answered[0]), ["delivered"], "{}", answered[0]);
        assert_eq!(statuses(&answered[1]), ["delivered"], "{}", answered[1]);
        assert_eq!(deliveries_to_account(&server, &others[0].id()), 1);
        runtime.stop();
    });
}

/// Contract: a wait past its time limit is answered timed out and stops
/// waiting for its rows; a later wait for them waits for their delivery.
#[test]
fn a_wait_that_timed_out_leaves_its_rows_and_a_later_wait_is_answered() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (client, db, runtime, others) = alice_runtime_and(&server, MemoryStore::new(), [0xb0]);
        let space = alices_space(&server, &client, &db, &account_id(account(0xa1)));
        let rows = stage_members(&db, space, [others[0].id().as_str()]);
        pump(&server, &db);

        let timed = members_delivered_call(&runtime, &rows, serde_json::json!({ "timeoutMs": 0 }));
        let answered = answers(&server, &db, &runtime, vec![timed]);
        assert_eq!(answered[0], serde_json::json!({ "timedOut": true }));
        assert!(!client.member_deliveries_waited_for_test());

        let later = members_delivered(&server, &db, &runtime, &rows);
        assert_eq!(statuses(&later), ["delivered"], "{later}");
        runtime.stop();
    });
}

/// Which part of Alice's client hears of the cut first, in
/// [`deliver_after_a_cut`].
#[derive(Clone, Copy, Debug)]
enum CutOrder {
    /// The runtime is told offline (the store still linked, the server
    /// silent), then the app calls `keysDeliver`.
    RuntimeFirst,
    /// The store drops its link while the runtime still counts as online,
    /// then the app calls `keysDeliver`.
    StoreFirst,
    /// The app calls `keysDeliver` online and its pass waits for the silent
    /// server; then the store drops its link, the runtime still online.
    StoreFirstDuringTheCall,
}

/// How Alice's host told her runtime about the link before the cut, in
/// [`deliver_after_a_cut`].
#[derive(Clone, Copy, Debug)]
enum HostStart {
    /// Told online (`set_online(true)`), as the browser and Node hosts do.
    ToldOnline,
    /// Told nothing, the first live link only noted (`note_link_live`): a
    /// Rust-client host, whose runtime takes the connection for up and is
    /// told only when it goes down.
    FirstLiveNoted,
}

/// Alice's owner-only space "plans", every delivery done, with her runtime
/// online and idle, its host started as `start`; then the link is lost,
/// heard of in `order`, and the app calls `keysDeliver`. Its answer, once
/// the runtime and the store both know if it did not answer before.
fn deliver_after_a_cut(start: HostStart, order: CutOrder) -> serde_json::Value {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let mut alice = device(&server, account(0xa1), MemoryStore::new(), 1);
    alice.activate(&server);
    let space = new_project(&server, &alice, "plans");
    write_note(&server, &alice, space, SECRET).unwrap();
    pump(&server, &alice.db);
    let link = alice._link.take().unwrap();
    let client = Rc::new(alice.client);
    let db = Rc::new(alice.db);
    let runtime = jazz_e2ee_client::host::runtime::Encryption::new(
        jazz_e2ee_client::host::runtime::Built {
            spaces: serde_json::json!({}),
            client: Rc::clone(&client),
            reports: Rc::default(),
        },
        Rc::new(jazz_e2ee_client::host::bridge::JsStore::default()),
        Rc::clone(&db),
    );
    match start {
        HostStart::ToldOnline => runtime.set_online(true),
        HostStart::FirstLiveNoted => runtime.note_link_live(),
    }
    let mut idle = 0;
    drive(&server, &[&db], async {
        while idle <= 50 {
            runtime.drive();
            let state = runtime.state();
            if state["status"] == "active" && state["stage"] == "idle" {
                idle += 1;
            }
            futures::pending!();
        }
    });

    // From here the server never runs again.
    let waker = futures::task::noop_waker();
    let mut context = std::task::Context::from_waker(&waker);
    let mut store_linked = true;
    let mut runtime_online = true;
    let mut call = match order {
        CutOrder::RuntimeFirst => {
            runtime.set_online(false);
            runtime_online = false;
            runtime.call("keysDeliver".to_owned(), serde_json::Value::Null)
        }
        CutOrder::StoreFirst => {
            assert!(db.detach_connection(&link));
            store_linked = false;
            runtime.call("keysDeliver".to_owned(), serde_json::Value::Null)
        }
        CutOrder::StoreFirstDuringTheCall => {
            let mut call = runtime.call("keysDeliver".to_owned(), serde_json::Value::Null);
            for _ in 0..200 {
                runtime.drive();
                assert!(
                    call.as_mut().poll(&mut context).is_pending(),
                    "the pass needs the authority's read"
                );
                block_on(db.tick()).unwrap();
            }
            assert!(db.detach_connection(&link));
            store_linked = false;
            call
        }
    };
    for _ in 0..200 {
        runtime.drive();
        if let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context) {
            runtime.stop();
            return answer.unwrap();
        }
        block_on(db.tick()).unwrap();
    }
    // Still waiting: the other side hears of the cut too, as it does soon
    // after in an app.
    if runtime_online {
        runtime.set_online(false);
    }
    if store_linked {
        assert!(db.detach_connection(&link));
    }
    runtime.drive();
    let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context) else {
        panic!("the call still waits once both know: {}", runtime.state());
    };
    runtime.stop();
    answer.unwrap()
}

/// Contract: an explicit delivery made offline over a space whose
/// deliveries are all done answers the same whichever part of the client
/// hears of the cut first: the store dropping its link (before the call,
/// or while the call's pass waits for the server), or the runtime being
/// told it is offline. In an app the two arrive by separate paths (in the
/// browser, the worker relays its link), so either may come first. The
/// answer is the offline failure: what the space lacks is the authority's
/// to say, and the replica the store keeps offline may not show a member
/// added on another device.
///
/// ```text
/// alice: "plans", nothing lacking ── link lost ──► keysDeliver
///   runtime told offline first              ──► { failed: 1, reason: "…offline" }
///   store's link dropped first              ──► the same
///   store's link dropped during the call    ──► the same
/// ```
#[test]
fn an_offline_delivery_answers_the_same_whichever_side_hears_of_the_cut_first() {
    within(|| {
        for order in [
            CutOrder::RuntimeFirst,
            CutOrder::StoreFirst,
            CutOrder::StoreFirstDuringTheCall,
        ] {
            let answer = deliver_after_a_cut(HostStart::ToldOnline, order);
            assert_eq!(answer["delivered"], 0, "{order:?}: {answer}");
            assert_eq!(answer["failed"], 1, "{order:?}: {answer}");
            let reason = answer["failures"][0]["reason"].as_str().unwrap();
            assert!(
                reason.contains("this client is offline"),
                "{order:?}: {reason}"
            );
        }
    });
}

/// Contract: a host that never tells its runtime the link is up (a
/// Rust-client host: the runtime takes the connection for up, the first
/// live link is only noted) gets the same offline answer on the session's
/// first drop, whichever side hears of it first: once noted, the delivery
/// pass's reads wait for the server, and the host's offline notice ends
/// them.
///
/// ```text
/// alice: never told online, first live link noted ── link lost ──► keysDeliver
///   runtime told offline first              ──► { failed: 1, reason: "…offline" }
///   store's link dropped first              ──► the same
///   store's link dropped during the call    ──► the same
/// ```
#[test]
fn an_offline_delivery_on_the_first_drop_after_a_noted_live_link_fails_offline() {
    within(|| {
        for order in [
            CutOrder::RuntimeFirst,
            CutOrder::StoreFirst,
            CutOrder::StoreFirstDuringTheCall,
        ] {
            let answer = deliver_after_a_cut(HostStart::FirstLiveNoted, order);
            assert_eq!(answer["delivered"], 0, "{order:?}: {answer}");
            assert_eq!(answer["failed"], 1, "{order:?}: {answer}");
            let reason = answer["failures"][0]["reason"].as_str().unwrap();
            assert!(
                reason.contains("this client is offline"),
                "{order:?}: {reason}"
            );
        }
    });
}

/// Bob's runtime on a host that, like the real ones, ticks and drives only
/// when frames arrive or the runtime asks.
struct QuietHost {
    runtime: Rc<jazz_e2ee_client::host::runtime::Encryption>,
    device: Rc<E2eeClient>,
    db: Rc<Db>,
    wire: Rc<RefCell<Vec<u8>>>,
    /// How much of `wire` its last tick had seen.
    seen: std::cell::Cell<usize>,
    asked: Rc<std::cell::Cell<bool>>,
    _link: Option<jazz::db::Upstream>,
    _live: Vec<jazz::db::SubscriptionStream>,
}

impl QuietHost {
    fn new((device, wire): Wired) -> Self {
        let store = Rc::new(jazz_e2ee_client::host::bridge::JsStore::default());
        let asked = Rc::new(std::cell::Cell::new(true));
        let ask = Rc::clone(&asked);
        store.set_wake(Box::new(move || ask.set(true)));
        let (client, db) = (Rc::new(device.client), Rc::new(device.db));
        let runtime = jazz_e2ee_client::host::runtime::Encryption::new(
            jazz_e2ee_client::host::runtime::Built {
                spaces: serde_json::json!({}),
                client: Rc::clone(&client),
                reports: Rc::default(),
            },
            store,
            Rc::clone(&db),
        );
        runtime.set_online(true);
        let seen = std::cell::Cell::new(wire.borrow().len());
        Self {
            runtime,
            device: client,
            db,
            wire,
            seen,
            asked,
            _link: device._link,
            _live: device.live.into_inner(),
        }
    }

    /// One round of the server and this host; `false` when neither had
    /// anything to do.
    fn step(&self, server: &Db) -> bool {
        block_on(server.tick()).unwrap();
        let arrived = self.wire.borrow().len() > self.seen.get();
        if !self.asked.replace(false) && !arrived {
            return false;
        }
        block_on(self.db.tick()).unwrap();
        self.seen.set(self.wire.borrow().len());
        self.runtime.drive();
        true
    }

    /// Steps until nothing is left to do.
    fn settle(&self, server: &Db) {
        let mut steps = 0;
        while self.step(server) {
            steps += 1;
            assert!(steps < 5_000, "it never rests: {}", self.runtime.state());
        }
        assert_eq!(self.runtime.state()["stage"], "idle");
    }

    /// The connection drops, and another one takes its place.
    fn reconnect(&mut self, server: &Db, who: AuthorSubject) {
        self.runtime.set_online(false);
        drop(self._link.take());
        self.runtime.drive();
        let (link, wire) = link_as(&self.db, server, who);
        (self._link, self.wire) = (Some(link), wire);
        self.seen.set(0);
        self.asked.set(true);
        self.runtime.set_online(true);
    }

    /// Settles, over the waits of every retry due in the next minute.
    fn pass_time(&self, server: &Db) {
        for _ in 0..6 {
            self.settle(server);
            let wait = std::time::Duration::from_secs(10);
            self.device.advance_settle_clock(wait);
            self.asked.set(true);
        }
        self.settle(server);
    }

    /// Ends the runtime, which must rest: driven again with nothing new, it
    /// asks for no other turn.
    fn stop_at_rest(&self) {
        for _ in 0..20 {
            self.runtime.drive();
            assert!(!self.asked.get(), "an idle runtime asks for another turn");
        }
        self.runtime.stop();
    }

    /// Steps until the runtime waits inside its sync of the watched spaces,
    /// then `more` steps.
    fn run_into_a_sync(&self, server: &Db, more: usize) {
        for _ in 0..100 {
            if self.runtime.state()["stage"] == "syncing the watched spaces" {
                for _ in 0..more {
                    self.step(server);
                }
                return;
            }
            self.step(server);
        }
        panic!("no sync began: {}", self.runtime.state());
    }
}

/// A device and the frames it receives.
type Wired = (Device, Rc<RefCell<Vec<u8>>>);

/// Alice and Bob, active, and a space of Alice's with a note.
fn alice_with_a_space(server: &Db) -> (Device, Wired, uuid::Uuid) {
    let alice = device(server, account(0xa1), MemoryStore::new(), 1);
    alice.activate(server);
    let (bob, wire) = device_with_wire(server, account(0xb0), MemoryStore::new(), 2);
    bob.activate(server);
    let space = new_project(server, &alice, "plans");
    write_note(server, &alice, space, SECRET).unwrap();
    pump(server, &alice.db);
    drive(server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
    (alice, (bob, wire), space)
}

/// Contract: a delivery that reaches Bob, a member waiting for the key,
/// while his runtime reads the space at an earlier position is acquired right
/// after, wherever in that sync it arrives, with nothing else waking his host.
///
/// ```text
/// alice adds bob again ► bob's sync reads space at cut 1 ─┐
/// alice delivers ───────────► arrives, past cut 1         │
/// bob: no key at cut 1 ◄──────────────────────────────────┘ ──► another turn: held
/// ```
#[test]
fn a_delivery_arriving_during_a_sync_is_acquired_without_another_wake() {
    for more in 0..6 {
        within(move || {
            let server = secure_authority_with(&EncryptionSettings::default(), None);
            let (alice, bob, space) = alice_with_a_space(&server);
            let bob_id = bob.0.id();
            let host = QuietHost::new(bob);
            host.runtime
                .use_space(true, "projects".to_owned(), space.to_string());
            host.settle(&server);
            let address = address(&alice.db, space);
            let held = || {
                host.device
                    .with_held(|held| !held.roots_of(&address).is_empty())
            };

            add_member(&server, &alice, space, &bob_id);
            host.settle(&server);
            // Again: starts a sync that ends with nothing new to watch, whose
            // answer would wake the host.
            add_member(&server, &alice, space, &bob_id);
            host.run_into_a_sync(&server, more);
            assert!(!held());
            assert_eq!(deliver(&server, &alice, &[], space), 1);

            host.settle(&server);
            assert!(held(), "delivered {more} steps into the sync");
            host.stop_at_rest();
        });
    }
}

/// Contract: a row Bob's live query leaves out for want of a key while his
/// runtime is in a sync is settled right after: he learns that he has no
/// key to it, and his runtime then rests, although the key never comes.
///
/// ```text
/// alice adds bob again ► bob's sync of "plans" waits ────────┐
/// alice writes to "other" ──► bob's query leaves the row out │
/// bob: ◄─────────────────────────────────────────────────────┘ ──► key-unavailable
/// ```
#[test]
fn a_row_left_out_during_a_sync_is_settled_without_another_wake() {
    for more in 0..6 {
        within(move || {
            let server = secure_authority_with(&EncryptionSettings::default(), None);
            let (alice, bob, space) = alice_with_a_space(&server);
            bob.0.follow_notes(&server);
            let bob_id = bob.0.id();
            let reports = reports_of(&bob.0);
            let host = QuietHost::new(bob);
            host.runtime
                .use_space(true, "projects".to_owned(), space.to_string());
            host.settle(&server);
            let other = new_project(&server, &alice, "other");

            add_member(&server, &alice, space, &bob_id);
            host.settle(&server);
            // Again: starts a sync that ends with nothing new to watch, whose
            // answer would wake the host.
            add_member(&server, &alice, space, &bob_id);
            host.run_into_a_sync(&server, more);
            write_note(&server, &alice, other, SECRET).unwrap();
            pump(&server, &alice.db);

            host.settle(&server);
            let other = other.to_string();
            assert!(
                reports.borrow().iter().any(|report| matches!(report,
                    Report::Unreadable(unreadable)
                        if unreadable.code == UnreadableCode::KeyUnavailable
                            && unreadable.space.as_ref().is_some_and(|at| at.identifier == other))),
                "written {more} steps into the sync: {:?}",
                reports.borrow()
            );
            host.stop_at_rest();
        });
    }
}

/// Contract: the key of a space that reaches Bob while the first turns of a
/// newly opened client run opens its rows, whenever it arrives, with nothing
/// else waking his host.
///
/// ```text
/// bob (member, no key) opens ──► first turns: account, watches, reads
/// alice delivers ──► arrives during them ──► bob's query shows the note
/// ```
#[test]
fn a_key_arriving_while_a_client_opens_shows_its_rows() {
    for steps in 0..10 {
        within(move || {
            let server = secure_authority_with(&EncryptionSettings::default(), None);
            let store = MemoryStore::new();
            let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
            alice.activate(&server);
            device(&server, account(0xb0), store.clone(), 2).activate(&server);
            let space = new_project(&server, &alice, "plans");
            write_note(&server, &alice, space, SECRET).unwrap();
            pump(&server, &alice.db);
            drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
            let reopened = device_with_wire(&server, account(0xb0), store, 3);
            reopened.0.follow_notes(&server);
            add_member(&server, &alice, space, &reopened.0.id());

            let host = QuietHost::new(reopened);
            for _ in 0..steps {
                host.step(&server);
            }
            assert_eq!(deliver(&server, &alice, &[], space), 1);
            host.settle(&server);
            let shown = all(&host.db, Query::from("notes")).unwrap();
            assert_eq!(shown.len(), 1, "delivered {steps} steps after the opening");
            host.stop_at_rest();
        });
    }
}

/// Contract: changes that arrive in every turn give the runtime one turn
/// each, not a loop of its own: each host step ends, the app's own call is
/// still answered meanwhile, and the runtime rests once they stop.
///
/// ```text
/// alice adds a member per step ──► bob's runtime: one more turn each
/// app: keysDeliver ──► answered while they keep coming
/// ```
#[test]
fn changes_that_keep_arriving_do_not_hold_back_other_work() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = alice_with_a_space(&server);
        let bob_id = bob.0.id();
        let host = QuietHost::new(bob);
        host.settle(&server);
        add_member(&server, &alice, space, &bob_id);
        assert_eq!(deliver(&server, &alice, &[], space), 1);

        let mut call = host
            .runtime
            .call("keysDeliver".to_owned(), serde_json::Value::Null);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let mut answered = None;
        for step in 0..60_u8 {
            add_member(&server, &alice, space, &account_id(account(step)));
            host.step(&server);
            if answered.is_none()
                && let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut context)
            {
                answered = Some((step, answer.unwrap()));
            }
        }
        assert!(
            answered.is_some(),
            "the app's call waits behind the changes"
        );
        host.settle(&server);
        host.stop_at_rest();
    });
}

/// Alice owns a project that only she may update, and bob is a member of
/// it. Nothing encrypted has been written, so the space has no root, and
/// the authority refuses one bob makes.
fn member_of_a_space_without_a_root() -> (Db, Device, Device, uuid::Uuid) {
    let server = block_on(Db::open(jazz::db::DbConfig::new(
        owned_schema(),
        identity(0),
    )))
    .unwrap();
    block_on(server.set_authority()).unwrap();
    let alice = owned_device(&server, account(0xa1), MemoryStore::new(), 1);
    alice.activate(&server);
    let bob = owned_device(&server, account(0xb0), MemoryStore::new(), 2);
    bob.client.write_like_an_older_client_for_test();
    bob.activate(&server);
    let owner = Value::Uuid(uuid::Uuid::parse_str(&alice.id()).unwrap());
    let space = block_on(alice.db.insert(
        "projects",
        BTreeMap::from([
            ("name".to_owned(), text("plans")),
            ("ownerId".to_owned(), owner),
        ]),
        Default::default(),
    ))
    .unwrap()
    .row_uuid()
    .0;
    pump(&server, &alice.db);
    add_member(&server, &alice, space, &alice.id());
    add_member(&server, &alice, space, &bob.id());
    alice.follow_notes(&server);
    bob.follow_notes(&server);
    pump(&server, &bob.db);
    (server, alice, bob, space)
}

/// Contract: once the authority has refused bob's root, his next write is
/// not sealed under that root's key: it fails `space-pending`, and the
/// server holds no row that only his device can open.
///
/// ```text
/// bob (not owner) ──note 1 + root──► server ✗ refused
/// bob ──note 2──✗ space-pending (nothing sent)
/// ```
#[test]
fn a_write_after_a_refused_creation_is_not_sealed_under_its_key() {
    within(|| {
        let (server, _alice, bob, space) = member_of_a_space_without_a_root();
        write_note(&server, &bob, space, "first").unwrap();
        pump(&server, &bob.db);
        assert_eq!((count(&server, SPACES), count(&server, "notes")), (0, 0));

        let second = write_note(&server, &bob, space, "second");
        pump(&server, &bob.db);
        assert_eq!(
            (count(&server, SPACES), count(&server, "notes")),
            (0, 0),
            "the server took a note under a key with no root"
        );
        match second {
            Err(ClientError::Database(error)) => {
                assert_eq!(error.reason, Some(jazz::db::Reason::SpacePending));
            }
            other => panic!("expected space-pending, got {other:?}"),
        }
    });
}

/// The rows a client was told no other device can read, and their repair.
type Told = Vec<(jazz::ids::RowUuid, jazz_e2ee_client::RepairState)>;

fn told_unreadable(reports: &Rc<RefCell<Vec<Report>>>) -> Told {
    let mut told: Told = reports
        .borrow()
        .iter()
        .filter_map(|report| match report {
            Report::RowUnreadableToOthers {
                table,
                id,
                columns,
                repair,
                ..
            } => {
                assert_eq!(table, "notes");
                assert!(columns.contains(&"body".to_owned()), "{columns:?}");
                Some((*id, *repair))
            }
            _ => None,
        })
        .collect();
    told.sort_by_key(|(id, repair)| (*id, repair.as_str()));
    told
}

/// Bob's device on its own files, with a host.
struct BobFiles {
    dir: tempfile::TempDir,
    store: MemoryStore,
    schema: jazz::schema::JazzSchema,
}

impl BobFiles {
    fn open(&self, server: &Db) -> Wired {
        let settings = EncryptionSettings::default();
        let who = account(0xb0);
        let client = open_account(Rc::new(self.store.clone()), who, settings, None);
        client.write_like_an_older_client_for_test();
        let path = self.dir.path().join("bob");
        let (db, link, wire) =
            recorded_session_with(&client, server, who, self.schema.clone(), 2, Some(&path));
        let device = Device {
            who,
            client,
            db,
            _link: Some(link),
            live: Default::default(),
        };
        (device, wire)
    }

    /// Bob's client, its runtime and what it is told, driven until it rests.
    fn host(
        &self,
        server: &Db,
        watched: Option<uuid::Uuid>,
    ) -> (QuietHost, Rc<RefCell<Vec<Report>>>) {
        let bob = self.open(server);
        let reports = reports_of(&bob.0);
        // The background pass retries after a wait: only a test ends it.
        bob.0.client.advance_settle_clock(std::time::Duration::ZERO);
        let host = QuietHost::new(bob);
        if let Some(space) = watched {
            host.runtime
                .use_space(true, "projects".to_owned(), space.to_string());
        }
        host.settle(server);
        (host, reports)
    }
}

/// Alice's project, which only she may update, with bob as a member and no
/// encrypted row yet. Notes have the given policies.
fn bob_in_a_space_without_a_root(
    notes: jazz::tools::TablePolicies,
) -> (Db, Device, BobFiles, uuid::Uuid) {
    let schema = owned_schema_with(notes);
    let config = jazz::db::DbConfig::new(schema.clone(), identity(0));
    let server = block_on(Db::open(config)).unwrap();
    block_on(server.set_authority()).unwrap();
    let settings = EncryptionSettings::default();
    let who = account(0xa1);
    let client = open_account(Rc::new(MemoryStore::new()), who, settings, None);
    let (db, link, _) = recorded_session_with(&client, &server, who, schema.clone(), 1, None);
    let alice = Device {
        who,
        client,
        db,
        _link: Some(link),
        live: Default::default(),
    };
    alice.activate(&server);
    let files = BobFiles {
        dir: tempfile::tempdir().unwrap(),
        store: MemoryStore::new(),
        schema,
    };
    let (bob, _) = files.open(&server);
    bob.activate(&server);
    let owner = Value::Uuid(uuid::Uuid::parse_str(&alice.id()).unwrap());
    let space = block_on(alice.db.insert(
        "projects",
        BTreeMap::from([
            ("name".to_owned(), text("plans")),
            ("ownerId".to_owned(), owner),
        ]),
        Default::default(),
    ))
    .unwrap()
    .row_uuid()
    .0;
    pump(&server, &alice.db);
    add_member(&server, &alice, space, &alice.id());
    add_member(&server, &alice, space, &bob.id());
    alice.follow_notes(&server);
    bob.follow_notes(&server);
    pump(&server, &bob.db);
    (server, alice, files, space)
}

/// [`bob_in_a_space_without_a_root`], where bob wrote two notes before the
/// authority refused his root: it holds the second, which only his device
/// can read.
fn a_note_only_bob_can_read(
    notes: jazz::tools::TablePolicies,
) -> (Db, Device, BobFiles, uuid::Uuid, jazz::ids::RowUuid) {
    let (server, alice, files, space) = bob_in_a_space_without_a_root(notes);
    let (bob, _) = files.open(&server);
    bob.activate(&server);
    write_note(&server, &bob, space, "first").unwrap();
    let stuck = write_note(&server, &bob, space, "second")
        .unwrap()
        .row_uuid();
    pump(&server, &bob.db);
    assert_eq!((count(&server, SPACES), count(&server, "notes")), (0, 1));
    (server, alice, files, space, stuck)
}

/// Alice's first encrypted write, and her delivery of the space's key.
fn write_and_deliver(server: &Db, alice: &Device, space: uuid::Uuid) {
    write_note(server, alice, space, "owner").unwrap();
    pump(server, &alice.db);
    drive(server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
    assert_eq!(deliver(server, alice, &[], space), 1);
}

/// Contract: a client whose rows only it can read tells its app each of
/// them once: first that they wait for the space's real key, then that the
/// authority refused their repair, and again after a restart, whether or
/// not the app watches the space.
///
/// ```text
/// bob: note 1 + root ✗ refused, note 2 ✓ ──► told: waiting-for-key
/// alice ──root, delivery──► bob's repair ✗ refused ──► told: refused
/// bob restarts ──► told: refused
/// ```
#[test]
fn a_row_no_other_device_can_read_is_told_to_its_writer() {
    use jazz::tools::{PolicyExpr, TablePolicies};
    use jazz_e2ee_client::RepairState::{Refused, WaitingForKey};
    for watched in [true, false] {
        within(move || {
            let read_and_insert = TablePolicies::new()
                .with_select(PolicyExpr::True)
                .with_insert(PolicyExpr::True);
            let (server, alice, files, space, stuck) = a_note_only_bob_can_read(read_and_insert);
            let watch = watched.then_some(space);
            let (host, reports) = files.host(&server, watch);
            assert_eq!(told_unreadable(&reports), [(stuck, WaitingForKey)]);

            write_and_deliver(&server, &alice, space);
            host.settle(&server);
            assert_eq!(
                told_unreadable(&reports),
                [(stuck, Refused), (stuck, WaitingForKey)],
                "watched: {watched}"
            );
            assert_eq!(read_notes(&server, &alice, space).unwrap().len(), 1);
            host.stop_at_rest();
            drop(host);

            let (host, reports) = files.host(&server, watch);
            assert_eq!(told_unreadable(&reports), [(stuck, Refused)]);
            host.stop_at_rest();
        });
    }
}

/// Contract: where the app lets a row's creator update it, the repair
/// rewrites the row once the real key arrives: everyone reads it, and the
/// client tells that it is repaired, and no refusal.
#[test]
fn a_row_its_creator_may_update_is_repaired_and_not_told_as_refused() {
    use jazz::tools::{CmpOp, PolicyExpr, PolicyValue, TablePolicies};
    use jazz_e2ee_client::RepairState::{Repaired, WaitingForKey};
    within(|| {
        let creator = PolicyExpr::Cmp {
            column: "$createdBy.account".to_owned(),
            op: CmpOp::Eq,
            value: PolicyValue::SessionRef(vec!["user".to_owned()]),
        };
        let notes = TablePolicies::new()
            .with_select(PolicyExpr::True)
            .with_insert(PolicyExpr::True)
            .with_update(Some(creator.clone()), creator);
        let (server, alice, files, space, stuck) = a_note_only_bob_can_read(notes);
        let (host, reports) = files.host(&server, Some(space));
        write_and_deliver(&server, &alice, space);
        host.settle(&server);
        assert_eq!(
            told_unreadable(&reports),
            [(stuck, Repaired), (stuck, WaitingForKey)]
        );
        pump(&server, &alice.db);
        assert_eq!(read_notes(&server, &alice, space).unwrap().len(), 2);
        host.stop_at_rest();
        drop(host);

        let (host, reports) = files.host(&server, Some(space));
        assert_eq!(told_unreadable(&reports), []);
        host.stop_at_rest();
    });
}

/// Contract: an app that stays open is told without another write, a
/// restart or a change in the space: the refusal of bob's root alone makes
/// his runtime tell the note it leaves.
#[test]
fn a_refusal_alone_tells_the_rows_it_leaves_unreadable() {
    use jazz_e2ee_client::RepairState::WaitingForKey;
    within(|| {
        let (server, _alice, files, space) = bob_in_a_space_without_a_root(allow_all());
        let (host, reports) = files.host(&server, None);
        host.runtime.set_online(false);
        let mut rows = Vec::new();
        for body in ["first", "second"] {
            let written = block_on(host_write(&host.device, &host.db, async || {
                host.db
                    .insert("notes", note(space, body), Default::default())
                    .await
            }));
            rows.push(written.unwrap().row_uuid());
        }
        host.runtime.set_online(true);
        host.settle(&server);
        // The background pass takes the space up after a short wait.
        host.device
            .advance_settle_clock(std::time::Duration::from_millis(2_100));
        host.runtime.drive();
        host.settle(&server);
        assert_eq!(told_unreadable(&reports), [(rows[1], WaitingForKey)]);
        host.stop_at_rest();
    });
}

/// Contract: an app that stays online throughout is told too, with no
/// reconnect to start a pass: the refusal itself queues the space.
#[test]
fn a_refusal_tells_an_app_that_never_went_offline() {
    use jazz_e2ee_client::RepairState::WaitingForKey;
    within(|| {
        let (server, _alice, files, space) = bob_in_a_space_without_a_root(allow_all());
        let (host, reports) = files.host(&server, None);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        // Driven like the host's own calls: the first write reads the space
        // before it prepares a root.
        let mut write = |body: &'static str, turns: usize| {
            let mut write = std::pin::pin!(host_write(&host.device, &host.db, async || {
                host.db
                    .insert("notes", note(space, body), Default::default())
                    .await
            }));
            for _ in 0..turns {
                if let std::task::Poll::Ready(written) = write.as_mut().poll(&mut context) {
                    return written.unwrap().row_uuid();
                }
                block_on(server.tick()).unwrap();
                block_on(host.db.tick()).unwrap();
                host.runtime.drive();
            }
            panic!("the write never ended: {}", host.runtime.state());
        };
        write("first", 500);
        // Before the refusal of the first arrives: sealed under the same key.
        let stuck = write("second", 1);
        host.settle(&server);
        assert_eq!((count(&server, SPACES), count(&server, "notes")), (0, 1));
        host.device
            .advance_settle_clock(std::time::Duration::from_millis(2_100));
        host.runtime.drive();
        host.settle(&server);
        assert_eq!(told_unreadable(&reports), [(stuck, WaitingForKey)]);
        // One turn may follow the pass; then it rests.
        host.runtime.drive();
        host.settle(&server);
        host.stop_at_rest();
    });
}

/// The test app with a second encrypted table of a project, `tasks`, with
/// the given policies: only a project's owner may update it, and nobody may
/// update a note.
fn two_table_schema(tasks: jazz::tools::TablePolicies) -> jazz::schema::JazzSchema {
    use jazz::tools::deployment::artifact::system_tables::{
        derive_e2ee_policies, with_e2ee_fragment,
    };
    use jazz::tools::{
        CmpOp, ColumnType, PolicyExpr, PolicyValue, SchemaBuilder, TablePolicies,
        TableSchemaBuilder,
    };
    let owner = PolicyExpr::Cmp {
        column: "ownerId".to_owned(),
        op: CmpOp::Eq,
        value: PolicyValue::SessionRef(vec!["user".to_owned()]),
    };
    let read_and_insert = TablePolicies::new()
        .with_select(PolicyExpr::True)
        .with_insert(PolicyExpr::True);
    let builder = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("projects")
                .column("name", ColumnType::Text)
                .column("ownerId", ColumnType::Uuid)
                .policies(allow_all().with_update(Some(owner), PolicyExpr::True)),
        )
        .table(
            TableSchemaBuilder::new("notes")
                .fk_column("projectId", "projects")
                .column("body", ColumnType::Bytea)
                .policies(read_and_insert),
        )
        .table(
            TableSchemaBuilder::new("tasks")
                .fk_column("projectId", "projects")
                .column("body", ColumnType::Bytea)
                .policies(tasks),
        );
    let mut schema = with_e2ee_fragment(&builder.build());
    let tables = two_table_declarations().tables;
    for (table, policies) in
        derive_e2ee_policies(&schema, &tables, &EncryptionSettings::default()).unwrap()
    {
        schema.get_mut(&table).unwrap().policies = policies;
    }
    jazz::schema::JazzSchema::new(&schema).unwrap()
}

fn two_table_declarations() -> jazz::e2ee::E2eeDeclarations {
    let mut declared = declarations();
    let mut entry = declared.tables["notes"].clone();
    entry.columns.retain(|column, _| column == "body");
    entry.equality.clear();
    declared.tables = BTreeMap::from([
        ("notes".to_owned(), entry.clone()),
        ("tasks".to_owned(), entry),
    ]);
    declared
}

fn two_table_device(
    server: &Db,
    schema: &jazz::schema::JazzSchema,
    who: AuthorSubject,
    node: u8,
) -> Device {
    two_table_device_with_wire(server, schema, who, node).0
}

fn two_table_device_with_wire(
    server: &Db,
    schema: &jazz::schema::JazzSchema,
    who: AuthorSubject,
    node: u8,
) -> Wired {
    let client = block_on(E2eeClient::open(jazz_e2ee_client::ClientConfig {
        store: Rc::new(MemoryStore::new()),
        declarations: two_table_declarations(),
        account_id: account_id(who),
        registry: jazz_e2ee::registry::Registry::builtin(),
        random: Box::new(jazz_e2ee::OsRandom),
        device_account: None,
    }))
    .unwrap();
    client.write_like_an_older_client_for_test();
    let (db, link, wire) = recorded_session_with(&client, server, who, schema.clone(), node, None);
    let device = Device {
        who,
        client,
        db,
        _link: Some(link),
        live: Default::default(),
    };
    device.activate(server);
    (device, wire)
}

/// Contract: a repair the authority refuses in one table does not keep it
/// from the space's other tables, and is not tried again at the natural
/// moments: the first `deliver_keys` repairs the task and returns the
/// refusal of the note, the next writes nothing and is refused nothing. The
/// app is told `refused` for the rows of every refused table, and
/// `repaired` for the others.
///
/// ```text
/// bob: note + root ✗ refused, note ✓, task ✓ (only bob reads them)
/// alice ──root, delivery──► bob's repair: notes ✗ refused, tasks ✓
/// ```
#[test]
fn a_repair_refused_in_one_table_still_repairs_the_others() {
    use jazz::tools::{PolicyExpr, TablePolicies};
    let read_and_insert = TablePolicies::new()
        .with_select(PolicyExpr::True)
        .with_insert(PolicyExpr::True);
    for (tasks, repaired, notes_wait) in [
        (allow_all(), true, false),
        (read_and_insert, false, false),
        (allow_all(), true, true),
    ] {
        within(move || {
            let schema = two_table_schema(tasks);
            let config = jazz::db::DbConfig::new(schema.clone(), identity(0));
            let server = block_on(Db::open(config)).unwrap();
            block_on(server.set_authority()).unwrap();
            let alice = two_table_device(&server, &schema, account(0xa1), 1);
            let bob = two_table_device(&server, &schema, account(0xb0), 2);
            let owner = Value::Uuid(uuid::Uuid::parse_str(&alice.id()).unwrap());
            let space = block_on(alice.db.insert(
                "projects",
                BTreeMap::from([
                    ("name".to_owned(), text("plans")),
                    ("ownerId".to_owned(), owner),
                ]),
                Default::default(),
            ))
            .unwrap()
            .row_uuid()
            .0;
            pump(&server, &alice.db);
            add_member(&server, &alice, space, &alice.id());
            add_member(&server, &alice, space, &bob.id());
            let row = |body: &str| {
                BTreeMap::from([
                    ("projectId".to_owned(), Value::Uuid(space)),
                    ("body".to_owned(), text(body)),
                ])
            };
            let write = |device: &Device, table: &str, body: &str| {
                drive(
                    &server,
                    &[&device.db],
                    host_write(&device.client, &device.db, async || {
                        device.db.insert(table, row(body), Default::default()).await
                    }),
                )
                .unwrap();
            };
            let follow = |device: &Device, table: &str| {
                let prepared = device.db.prepare_query(&Query::from(table)).unwrap();
                let stream = block_on(device.db.subscribe(&prepared, Default::default())).unwrap();
                device.live.borrow_mut().push(stream);
                pump(&server, &device.db);
            };
            for table in ["notes", "tasks"] {
                follow(&alice, table);
                follow(&bob, table);
            }
            // Sealed before the refusal of the root arrives.
            bob.client.set_online(false);
            for (table, body) in [("notes", "first"), ("notes", "note"), ("tasks", "task")] {
                block_on(host_write(&bob.client, &bob.db, async || {
                    bob.db.insert(table, row(body), Default::default()).await
                }))
                .unwrap();
            }
            bob.client.set_online(true);
            pump(&server, &bob.db);
            assert_eq!((count(&server, "notes"), count(&server, "tasks")), (1, 1));

            write(&alice, "notes", "owner");
            pump(&server, &alice.db);
            drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
            assert_eq!(deliver(&server, &alice, &[&bob], space), 1);
            pump(&server, &bob.db);
            bob.acquire(&server, &space_address(&bob, space)).unwrap();

            let pass = || drive(&server, &[&bob.db], bob.client.deliver_keys(&bob.db)).unwrap();
            let reports = observe_reports(&bob.client);
            if notes_wait {
                // The note is not accepted yet: the task is repaired.
                bob.client.hold_repair_of_for_test(Some("notes"));
                let waiting = pass();
                assert!(matches!(&waiting[..], [(_, Ok(_))]), "{waiting:?}");
                pump(&server, &bob.db);
                pump(&server, &alice.db);
                let prepared = alice.db.prepare_query(&Query::from("tasks")).unwrap();
                let read = drive(
                    &server,
                    &[&alice.db],
                    host_read(&alice.client, &alice.db, async || {
                        alice.db.all(&prepared, local()).await
                    }),
                );
                assert_eq!(read.unwrap().len(), 1);
                let told_refused = reports.borrow().iter().any(|report| {
                    let refused = jazz_e2ee_client::RepairState::Refused;
                    matches!(report, Report::RowUnreadableToOthers { repair, .. } if *repair == refused)
                });
                assert!(!told_refused, "{:?}", reports.borrow());
                bob.client.hold_repair_of_for_test(None);
            }
            let first = pass();
            assert!(
                matches!(
                    &first[..],
                    [(_, Err(ClientError::Database(error)))]
                        if error.reason == Some(jazz::db::Reason::AuthorizationDenied)
                ),
                "{first:?}"
            );
            pump(&server, &bob.db);
            pump(&server, &alice.db);
            let read = |table: &str| {
                drive(
                    &server,
                    &[&alice.db],
                    host_read(&alice.client, &alice.db, async || {
                        let prepared = alice.db.prepare_query(&Query::from(table))?;
                        alice.db.all(&prepared, local()).await
                    }),
                )
                .unwrap()
                .len()
            };
            let tasks = usize::from(repaired);
            assert_eq!((read("notes"), read("tasks")), (1, tasks), "alice reads");
            let mut told: Vec<(String, &str)> = reports
                .borrow()
                .iter()
                .filter_map(|report| match report {
                    Report::RowUnreadableToOthers { table, repair, .. } => {
                        Some((table.clone(), repair.as_str()))
                    }
                    _ => None,
                })
                .collect();
            told.sort();
            let task = if repaired { "repaired" } else { "refused" };
            let expected = [("notes", "refused"), ("tasks", task)];
            assert_eq!(
                told,
                expected.map(|(table, repair)| (table.to_owned(), repair))
            );

            let through = server.accepted_through();
            let second = pass();
            assert!(matches!(&second[..], [(_, Ok(0))]), "{second:?}");
            pump(&server, &bob.db);
            assert_eq!(
                server.accepted_through(),
                through,
                "nothing is written again"
            );
        });
    }
}

/// Contract: a long search for the refused rows of one table does not hold
/// the others up: the smallest is repaired first, and one that comes later
/// gets its turn after 64 halves of the first. So it does in a repair the
/// app asks for, which goes on until every row was tried.
///
/// ```text
/// bob: notes, none of which he may update; tasks, which he may
/// alice ──root, delivery──► bob's repair: notes ✗ ✗ ✗ …, tasks ✓, notes ✗ …
/// ```
#[test]
fn a_table_with_many_refused_rows_does_not_hold_the_others_up() {
    for (notes, tasks, most, asked) in [
        (150, 1, 3, false),
        (100, 101, 64 + 4, false),
        (100, 101, 64 + 4, true),
    ] {
        within_for(std::time::Duration::from_secs(240), move || {
            let schema = two_table_schema(allow_all());
            let config = jazz::db::DbConfig::new(schema.clone(), identity(0));
            let server = block_on(Db::open(config)).unwrap();
            block_on(server.set_authority()).unwrap();
            let alice = two_table_device(&server, &schema, account(0xa1), 1);
            let bob = two_table_device_with_wire(&server, &schema, account(0xb0), 2);
            let owner = Value::Uuid(uuid::Uuid::parse_str(&alice.id()).unwrap());
            let space = block_on(alice.db.insert(
                "projects",
                BTreeMap::from([
                    ("name".to_owned(), text("plans")),
                    ("ownerId".to_owned(), owner),
                ]),
                Default::default(),
            ))
            .unwrap()
            .row_uuid()
            .0;
            pump(&server, &alice.db);
            add_member(&server, &alice, space, &alice.id());
            add_member(&server, &alice, space, &bob.0.id());
            for table in ["notes", "tasks"] {
                for device in [&alice, &bob.0] {
                    let prepared = device.db.prepare_query(&Query::from(table)).unwrap();
                    let stream =
                        block_on(device.db.subscribe(&prepared, Default::default())).unwrap();
                    device.live.borrow_mut().push(stream);
                    pump(&server, &device.db);
                }
            }
            bob.0.client.advance_settle_clock(std::time::Duration::ZERO);
            let reports = observe_reports(&bob.0.client);
            let host = QuietHost::new(bob);
            host.settle(&server);
            host.runtime.set_online(false);
            let row = |body: &str| {
                BTreeMap::from([
                    ("projectId".to_owned(), Value::Uuid(space)),
                    ("body".to_owned(), text(body)),
                ])
            };
            let insert = |table: &str| {
                block_on(host_write(&host.device, &host.db, async || {
                    host.db.insert(table, row("bob"), Default::default()).await
                }))
                .map(|_| ())
                .unwrap();
            };
            // The first is refused with the root.
            (0..=notes).for_each(|_| insert("notes"));
            (0..tasks).for_each(|_| insert("tasks"));
            host.runtime.set_online(true);
            host.settle(&server);
            host.pass_time(&server);
            drive(
                &server,
                &[&alice.db],
                host_write(&alice.client, &alice.db, async || {
                    alice
                        .db
                        .insert("notes", row("alice"), Default::default())
                        .await
                }),
            )
            .map(|_| ())
            .unwrap();
            pump(&server, &alice.db);
            drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
            assert_eq!(deliver(&server, &alice, &[], space), 1);

            let told = |of: &str, state: &str| {
                let reports = reports.borrow();
                let told = reports.iter().filter(|report| {
                    matches!(report, Report::RowUnreadableToOthers { table, repair, .. }
                        if table == of && repair.as_str() == state)
                });
                told.count()
            };
            host.device.take_work_for_test();
            let begun = std::cell::Cell::new(0);
            let count = || {
                let work = host.device.take_work_for_test();
                let more = work.iter().filter(|(kind, _)| *kind == "repair").count();
                begun.set(begun.get() + more);
            };
            if asked {
                let at = space_address(&alice, space);
                drive(&server, &[&host.db], host.device.acquire(&host.db, &at)).unwrap();
                count();
                assert_eq!(begun.get(), 0);
                let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                let mut repair = std::pin::pin!(host.device.repair_space(&host.db, &at));
                while told("tasks", "repaired") < tasks {
                    assert!(repair.as_mut().poll(&mut cx).is_pending());
                    pump(&server, &host.db);
                    count();
                }
            }
            while told("tasks", "repaired") < tasks {
                assert!(host.step(&server), "it rests after {}", begun.get());
                count();
            }
            assert!(
                begun.get() <= most,
                "{} transactions before the tasks were repaired",
                begun.get()
            );
            host.pass_time(&server);
            host.pass_time(&server);
            assert_eq!(told("notes", "refused"), notes);
            host.stop_at_rest();
        });
    }
}

/// Alice's space and bob's app, which wrote ten notes only he can read
/// (alice has the space's key ready to deliver): he may update an open one,
/// not a locked one. The notes, each with whether it is locked.
fn notes_open_and_locked(watched: bool, locked: &[usize]) -> OpenAndLocked {
    many_notes(watched, 10, locked)
}

type OpenAndLocked = (
    Db,
    Device,
    uuid::Uuid,
    QuietHost,
    Rc<RefCell<Vec<Report>>>,
    Vec<(jazz::ids::RowUuid, bool)>,
);

/// [`notes_open_and_locked`] with `count` notes.
fn many_notes(watched: bool, count: usize, locked: &[usize]) -> OpenAndLocked {
    use jazz::tools::{CmpOp, PolicyExpr, PolicyValue, TablePolicies};
    let open = PolicyExpr::Cmp {
        column: "plainNote".to_owned(),
        op: CmpOp::Eq,
        value: PolicyValue::Literal(jazz::tools::Value::Text("open".to_owned())),
    };
    let policies = TablePolicies::new()
        .with_select(PolicyExpr::True)
        .with_insert(PolicyExpr::True)
        .with_delete(PolicyExpr::True)
        .with_update(Some(open), PolicyExpr::True);
    let (server, alice, files, space) = bob_in_a_space_without_a_root(policies);
    let (host, reports) = files.host(&server, watched.then_some(space));
    host.runtime.set_online(false);
    let insert = |plain: &str| {
        let mut cells = note(space, "secret");
        cells.insert(
            "plainNote".to_owned(),
            Value::Nullable(Some(Box::new(text(plain)))),
        );
        let written = block_on(host_write(&host.device, &host.db, async || {
            host.db
                .insert("notes", cells.clone(), Default::default())
                .await
        }));
        written.unwrap().row_uuid()
    };
    // Refused with the root.
    insert("open");
    let rows = (0..count)
        .map(|at| {
            let locked = locked.contains(&at);
            (insert(if locked { "locked" } else { "open" }), locked)
        })
        .collect();
    host.runtime.set_online(true);
    host.settle(&server);
    host.pass_time(&server);
    (server, alice, space, host, reports, rows)
}

/// What bob's app is told of [`notes_open_and_locked`], once repaired.
fn told_open_and_locked(rows: &[(jazz::ids::RowUuid, bool)]) -> Told {
    use jazz_e2ee_client::RepairState::{Refused, Repaired, WaitingForKey};
    let mut told: Told = Vec::new();
    for &(row, locked) in rows {
        told.push((row, WaitingForKey));
        told.push((row, if locked { Refused } else { Repaired }));
    }
    told.sort_by_key(|(id, repair)| (*id, repair.as_str()));
    told
}

/// Contract: rows of one table that the device may not update do not keep
/// the repair from the others, though they are tried together: the app is
/// told `refused` for the first and `repaired` for the second.
///
/// ```text
/// bob: notes "open" and "locked" ✓ (only bob reads them; he may update
///      an open one)
/// alice ──root, delivery──► bob's repair: open ✓ repaired, locked ✗ refused
/// ```
#[test]
fn a_row_whose_repair_is_refused_does_not_keep_it_from_the_others() {
    within(|| {
        // Two locked ones, so that both halves hold one.
        let (server, alice, space, host, reports, rows) = notes_open_and_locked(true, &[2, 7]);
        write_and_deliver(&server, &alice, space);
        host.settle(&server);
        assert_eq!(told_unreadable(&reports), told_open_and_locked(&rows));
        pump(&server, &alice.db);
        assert_eq!(read_notes(&server, &alice, space).unwrap().len(), 1 + 8);
        host.stop_at_rest();
    });
}

/// Contract: the app is told `repaired` only for a row the authority
/// accepted: not for one whose rewrite is on its way when the connection
/// drops, at whichever step that is. It is told so once the connection is
/// back, and of the refused one if the rewrite is answered so then.
#[test]
fn a_row_is_told_repaired_only_once_others_can_read_it() {
    use jazz_e2ee_client::RepairState::Repaired;
    let mut early = 0;
    for (locked, steps) in (0..12).flat_map(|at| [(&[][..], at), (&[6][..], at)]) {
        let (told, repaired) = std::sync::mpsc::channel();
        within(move || {
            let (server, alice, space, mut host, reports, rows) =
                notes_open_and_locked(true, locked);
            host.device.take_work_for_test();
            write_and_deliver(&server, &alice, space);
            let begun = || {
                let work = host.device.take_work_for_test();
                work.iter().any(|(kind, _)| *kind == "repair")
            };
            while !begun() {
                assert!(host.step(&server));
            }
            // Its frames leave and arrive, turn by turn, until the drop.
            for _ in 0..steps {
                block_on(host.db.tick()).unwrap();
                host.runtime.drive();
                block_on(server.tick()).unwrap();
            }
            block_on(host.db.tick()).unwrap();
            host.runtime.set_online(false);
            for _ in 0..5 {
                host.runtime.drive();
            }
            let told_repaired = told_unreadable(&reports)
                .iter()
                .filter(|(_, repair)| *repair == Repaired)
                .count();
            pump(&server, &alice.db);
            let read = read_notes(&server, &alice, space).unwrap().len() - 1;
            assert!(
                read >= told_repaired,
                "{read} of {told_repaired}, drop after {steps} steps"
            );
            told.send(told_repaired > 0).unwrap();
            host.reconnect(&server, account(0xb0));
            host.pass_time(&server);
            let expected = told_open_and_locked(&rows);
            assert_eq!(
                told_unreadable(&reports),
                expected,
                "drop after {steps} steps"
            );
        });
        let before = !repaired.recv().unwrap();
        early += usize::from(before && locked.is_empty());
    }
    assert!(
        (1..12).contains(&early),
        "drops before and after the answer"
    );
}

/// Contract: a repair waits for the answer to what one stopped before it, for
/// other work, had sent before it says that nothing is left: here the
/// refusal, which it returns.
///
/// ```text
/// bob's repair ──note──►│ stopped
/// again: Pending … ──► ✗ refused (the row is not repaired)
/// ```
#[test]
fn a_repair_waits_for_the_answer_to_one_that_was_stopped() {
    use jazz::tools::{PolicyExpr, TablePolicies};
    within(|| {
        let read_and_insert = TablePolicies::new()
            .with_select(PolicyExpr::True)
            .with_insert(PolicyExpr::True);
        let (server, alice, files, space, _) = a_note_only_bob_can_read(read_and_insert);
        write_and_deliver(&server, &alice, space);
        let (bob, _) = files.open(&server);
        bob.activate(&server);
        bob.follow_notes(&server);
        let at = space_address(&bob, space);
        bob.acquire(&server, &at).unwrap();
        bob.client.hold_repair_of_for_test(Some("notes"));
        drive(&server, &[&bob.db], bob.client.deliver_keys(&bob.db)).unwrap();
        pump(&server, &bob.db);
        bob.client.hold_repair_of_for_test(None);

        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        {
            let mut repair = std::pin::pin!(bob.client.repair_space(&bob.db, &at));
            for _ in 0..200 {
                assert!(repair.as_mut().poll(&mut cx).is_pending());
                if bob.db.pending_upload_count() > 0 {
                    break;
                }
                pump(&server, &bob.db);
            }
            assert_eq!(bob.db.pending_upload_count(), 1);
        }
        let mut again = std::pin::pin!(bob.client.repair_space(&bob.db, &at));
        for _ in 0..20 {
            assert!(again.as_mut().poll(&mut cx).is_pending());
        }
        let refused = drive(&server, &[&bob.db], again);
        assert!(
            matches!(&refused, Err(ClientError::Database(error))
                if error.reason == Some(jazz::db::Reason::AuthorizationDenied)),
            "{refused:?}"
        );
    });
}

/// Contract: what the app writes to a row while a repair of it is on its way
/// is kept whichever way the repair is answered: the row being tried with a
/// locked one is no reason to refuse the app's own edit or deletion.
///
/// ```text
/// bob's repair: open notes + a locked one ──► ✗
/// bob edits one open note, deletes another ──► ✓ both, at any moment
/// ```
#[test]
fn an_apps_write_over_a_repair_on_its_way_is_never_lost() {
    for dropped in [false, true] {
        for moment in 0..24 {
            within(move || {
                let (server, alice, space, mut host, _reports, rows) =
                    notes_open_and_locked(true, &[6]);
                write_and_deliver(&server, &alice, space);
                host.device.take_work_for_test();
                let begun = || {
                    let work = host.device.take_work_for_test();
                    work.iter().any(|(kind, _)| *kind == "repair")
                };
                while !begun() {
                    assert!(host.step(&server));
                }
                // Turn by turn, through the first refusals and halves.
                for _ in 0..moment {
                    block_on(host.db.tick()).unwrap();
                    host.runtime.drive();
                    block_on(server.tick()).unwrap();
                }
                let edit = BTreeMap::from([("body".to_owned(), text("edited"))]);
                let (edited, deleted) = (rows[0].0, rows[5].0);
                block_on(host.db.update("notes", edited, edit, Default::default())).unwrap();
                block_on(host.db.delete("notes", deleted, Default::default())).unwrap();
                if dropped {
                    host.reconnect(&server, account(0xb0));
                }
                host.pass_time(&server);
                let case = format!("dropped: {dropped}, moment {moment}");
                for db in [&host.db, &server] {
                    let left = all(db, Query::from("notes")).unwrap();
                    assert!(!left.iter().any(|row| row.row_uuid() == deleted), "{case}");
                }
                for (whose, client, db) in [
                    ("alice", &alice.client, &alice.db),
                    ("bob", &host.device, &host.db),
                ] {
                    pump(&server, db);
                    let query = db.prepare_query(&Query::from("notes")).unwrap();
                    let read = drive(
                        &server,
                        &[db],
                        host_read(client, db, async || db.all(&query, local()).await),
                    )
                    .unwrap();
                    let row = read.iter().find(|row| row.row_uuid() == edited);
                    assert_eq!(
                        row.and_then(|row| row.cell("body")),
                        Some(text("edited")),
                        "{whose}, {case}"
                    );
                }
                host.stop_at_rest();
            });
        }
    }
}

/// Contract: an app that starts with the rows repaired only now, and was not
/// told of them since, is told that they are repaired.
#[test]
fn a_repair_after_a_restart_is_told() {
    use jazz::tools::{PolicyExpr, TablePolicies};
    use jazz_e2ee_client::RepairState::Repaired;
    within(|| {
        let policies = TablePolicies::new()
            .with_select(PolicyExpr::True)
            .with_insert(PolicyExpr::True)
            .with_update(Some(PolicyExpr::True), PolicyExpr::True);
        let (server, alice, files, space, stuck) = a_note_only_bob_can_read(policies);
        write_and_deliver(&server, &alice, space);
        let (host, reports) = files.host(&server, Some(space));
        host.pass_time(&server);
        assert_eq!(told_unreadable(&reports), [(stuck, Repaired)]);
        host.stop_at_rest();
    });
}

/// Contract: a repair that takes longer than a background step may is no
/// failed delivery: the keys were delivered before it. It goes on.
#[test]
fn a_slow_repair_is_no_failed_delivery() {
    within(|| {
        let (server, alice, space, host, reports, rows) = notes_open_and_locked(false, &[6]);
        host.device.hold_repair_of_for_test(Some("notes"));
        write_and_deliver(&server, &alice, space);
        host.pass_time(&server);
        host.device.hold_repair_of_for_test(None);
        host.device.take_work_for_test();
        let (mut begun, mut slow) = (0, 0);
        let mut rests = 0;
        while rests < 20 {
            if !host.step(&server) {
                rests += 1;
                let wait = std::time::Duration::from_secs(10);
                host.device.advance_settle_clock(wait);
                host.asked.set(true);
            }
            let work = host.device.take_work_for_test();
            if work.iter().any(|(kind, _)| *kind == "repair") {
                begun += 1;
                if host.runtime.state()["stage"] == "background pass" {
                    slow += 1;
                    let wait = std::time::Duration::from_secs(16);
                    host.device.advance_settle_clock(wait);
                    host.asked.set(true);
                }
            }
            assert!(begun < 200, "it never ends");
        }
        host.pass_time(&server);
        assert!(slow > 0, "{begun} repairs, none in the background pass");
        assert_eq!(told_unreadable(&reports), told_open_and_locked(&rows));
        let failed: Vec<_> = reports
            .borrow()
            .iter()
            .filter(|report| format!("{report:?}").contains("15 s bound"))
            .cloned()
            .collect();
        assert!(failed.is_empty(), "{failed:?}");
    });
}

/// Contract: with more refused rows than one attempt can tell apart, the
/// repair goes on in later ones until every row was tried, the refused ones
/// first or not: the app is told `refused` for them alone.
#[test]
fn a_repair_goes_on_until_every_row_was_tried() {
    within(|| {
        let open = [90, 91, 120, 150, 155];
        let locked: Vec<usize> = (0..160).filter(|at| !open.contains(at)).collect();
        let (server, alice, space, host, reports, rows) = many_notes(true, 160, &locked);
        write_and_deliver(&server, &alice, space);
        host.pass_time(&server);
        host.pass_time(&server);
        assert_eq!(told_unreadable(&reports), told_open_and_locked(&rows));
        pump(&server, &alice.db);
        assert_eq!(
            read_notes(&server, &alice, space).unwrap().len(),
            1 + open.len()
        );
        host.stop_at_rest();
    });
}

/// Contract: a repair cut short again and again, each time after a few
/// transactions, still gets to its end: each goes on where the last was.
#[test]
fn a_repair_cut_short_every_time_still_ends() {
    within(|| {
        let locked: Vec<usize> = (0..40).filter(|at| at % 8 == 0).collect();
        let (server, alice, space, mut host, reports, rows) = many_notes(false, 40, &locked);
        write_and_deliver(&server, &alice, space);
        let mut drops = 0;
        loop {
            host.device.take_work_for_test();
            let mut begun = 0;
            while begun < 3 && host.step(&server) {
                let work = host.device.take_work_for_test();
                begun += work.iter().filter(|(kind, _)| *kind == "repair").count();
            }
            if begun < 3 {
                break;
            }
            drops += 1;
            assert!(drops < 60, "it never ends");
            host.reconnect(&server, account(0xb0));
        }
        assert!(drops > 10, "{drops}");
        host.pass_time(&server);
        assert_eq!(told_unreadable(&reports), told_open_and_locked(&rows));
        pump(&server, &alice.db);
        assert_eq!(read_notes(&server, &alice, space).unwrap().len(), 1 + 35);
    });
}

/// What cuts a repair short in the tests below.
#[derive(Clone, Copy, PartialEq)]
enum Cut {
    /// The connection drops and comes back under the same permissions.
    Dropped,
    /// The transaction fails on the store.
    Failed,
    /// The background step is stopped for the app's work.
    Stopped,
}

/// Bob's repair of ten notes, one of them locked, cut short as its `at`th
/// transaction begins: it goes on by itself, every note he may update is
/// repaired, the other is told `refused`, and then nothing is tried again.
/// `false` if the repair took fewer transactions.
///
/// ```text
/// bob's repair: batch ✗, half ✗, … ── cut at transaction n
/// later, permissions unchanged ──► the rest: open ✓, locked ✗
/// ```
fn a_cut_repair_goes_on(cut: Cut, watched: bool, at: usize) -> bool {
    let (told, reached) = std::sync::mpsc::channel();
    within(move || {
        let (server, alice, space, mut host, reports, rows) = notes_open_and_locked(watched, &[6]);
        host.device.take_work_for_test();
        write_and_deliver(&server, &alice, space);
        let mut begun = 0;
        // The failure is in the transaction that begins next.
        let before = usize::from(cut == Cut::Failed);
        while begun + before < at && host.step(&server) {
            let work = host.device.take_work_for_test();
            begun += work.iter().filter(|(kind, _)| *kind == "repair").count();
        }
        let reached = begun + before >= at;
        told.send(reached).unwrap();
        if reached {
            match cut {
                Cut::Dropped => host.reconnect(&server, account(0xb0)),
                Cut::Failed => host.device.fail_next_repair_for_test(),
                Cut::Stopped => {
                    let other = uuid::Uuid::now_v7().to_string();
                    host.runtime.use_space(true, "projects".to_owned(), other);
                    host.runtime.drive();
                }
            }
        }
        host.pass_time(&server);
        let expected = told_open_and_locked(&rows);
        assert_eq!(told_unreadable(&reports), expected, "cut at {at}");
        pump(&server, &alice.db);
        let read = read_notes(&server, &alice, space).unwrap().len();
        assert_eq!(read, 1 + 9, "cut at {at}");

        host.device.take_work_for_test();
        host.reconnect(&server, account(0xb0));
        host.pass_time(&server);
        let work = host.device.take_work_for_test();
        assert!(work.iter().all(|(kind, _)| *kind != "repair"), "{work:?}");
        host.stop_at_rest();
    });
    reached.recv().unwrap()
}

/// Contract: a dropped connection cuts a repair short at any transaction,
/// and it goes on after the reconnect ([`a_cut_repair_goes_on`]).
#[test]
fn a_repair_cut_short_by_a_drop_goes_on_in_an_open_space() {
    let cuts = (1..).take_while(|at| a_cut_repair_goes_on(Cut::Dropped, true, *at));
    assert!(cuts.count() > 5);
}

/// The same for a space the app does not have open.
#[test]
fn a_repair_cut_short_by_a_drop_goes_on_in_a_closed_space() {
    let cuts = (1..).take_while(|at| a_cut_repair_goes_on(Cut::Dropped, false, *at));
    assert!(cuts.count() > 5);
}

/// Contract: so does one that an error or other work cuts short, early or
/// after some refusals.
#[test]
fn a_repair_cut_short_by_an_error_or_other_work_goes_on() {
    for (cut, watched) in [
        (Cut::Failed, true),
        (Cut::Failed, false),
        (Cut::Stopped, false),
    ] {
        for at in [1, 3, 6] {
            assert!(a_cut_repair_goes_on(cut, watched, at));
        }
    }
}

/// Bob's device, whose runtime follows a server that shows `alice`'s account
/// at an earlier state than the device has verified (§6.3a), with a space
/// of hers ("second") whose key was sent to Bob and that he never opened.
struct Behind {
    server: Db,
    who: AuthorSubject,
    store: MemoryStore,
    client: Rc<E2eeClient>,
    db: Rc<Db>,
    link: jazz::db::Upstream,
    runtime: Rc<jazz_e2ee_client::host::runtime::Encryption>,
    second: uuid::Uuid,
    alice: String,
    told: Rc<RefCell<Vec<Report>>>,
    /// How often a native runtime asked its host to be driven.
    wakes: Rc<Cell<usize>>,
    asleep: Option<Rc<Asleep>>,
    _dir: tempfile::TempDir,
}

/// What a host that runs the app only when asked knows of it.
struct Asleep {
    asked: Cell<bool>,
    deadline: Cell<Option<std::time::Instant>>,
    /// What the server sent, and how much of it the app was run for.
    wire: Rc<RefCell<Vec<u8>>>,
    seen: Cell<usize>,
}

impl Behind {
    fn new() -> Self {
        Self::with(false)
    }

    /// With `own`, the server is behind on Bob's own account too.
    fn with(own: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("server.sqlite");
        let old = dir.path().join("old.sqlite");
        let settings = EncryptionSettings::default();
        let store = MemoryStore::new();
        let (alice, bob, first, second) = {
            let server = secure_authority_with(&settings, Some(&live));
            let alice = device(&server, account(0xa1), MemoryStore::new(), 1);
            alice.activate(&server);
            let bob = device(&server, account(0xb0), store.clone(), 2);
            bob.activate(&server);
            let [first, second] = ["first", "second"].map(|name| {
                let space = new_project(&server, &alice, name);
                add_member(&server, &alice, space, &bob.id());
                write_note(&server, &alice, space, SECRET).unwrap();
                pump(&server, &alice.db);
                let sent = drive(&server, &[&alice.db], alice.client.deliver_keys(&alice.db));
                sent.unwrap();
                space
            });
            (alice.id(), bob, first, second)
        };
        copy_database(&live, &old);
        {
            let server = secure_authority_with(&settings, Some(&live));
            let (db, _link) = session(&bob.client, &server, bob.who, &settings, 3, None);
            for _ in 0..5 {
                project(&db, "a later write");
            }
            pump(&server, &db);
            let at = space_address(&bob, first);
            drive(&server, &[&db], bob.client.acquire(&db, &at)).unwrap();
            if own {
                drive(&server, &[&db], bob.client.ensure_account(&db)).unwrap();
            }
        }
        let who = bob.who;
        let server = secure_authority_with(&settings, Some(&old));
        let told = Rc::default();
        let (client, db, link, runtime) = Self::start(&server, who, bob.client, 4, &told);
        Self {
            server,
            who,
            store,
            client,
            db,
            link,
            runtime,
            second,
            alice,
            told,
            wakes: Rc::default(),
            asleep: None,
            _dir: dir,
        }
    }

    fn start(
        server: &Db,
        who: AuthorSubject,
        client: E2eeClient,
        node: u8,
        told: &Rc<RefCell<Vec<Report>>>,
    ) -> (
        Rc<E2eeClient>,
        Rc<Db>,
        jazz::db::Upstream,
        Rc<jazz_e2ee_client::host::runtime::Encryption>,
    ) {
        use jazz_e2ee_client::host::{bridge::JsStore, runtime};
        let settings = EncryptionSettings::default();
        let (db, link) = session(&client, server, who, &settings, node, None);
        client.advance_settle_clock(std::time::Duration::ZERO);
        let sink = Rc::clone(told);
        client.on_report(move |report| sink.borrow_mut().push(report.clone()));
        let (client, db) = (Rc::new(client), Rc::new(db));
        let runtime = runtime::Encryption::new(
            runtime::Built {
                spaces: serde_json::json!({}),
                client: Rc::clone(&client),
                reports: Rc::default(),
            },
            Rc::new(JsStore::default()),
            Rc::clone(&db),
        );
        (client, db, link, runtime)
    }

    /// Closes the app and opens it again, on the same private store.
    fn restart(mut self, node: u8) -> Self {
        drop((self.runtime, self.link, self.db, self.client));
        let settings = EncryptionSettings::default();
        let client = open_account(Rc::new(self.store.clone()), self.who, settings, None);
        self.told.borrow_mut().clear();
        (self.client, self.db, self.link, self.runtime) =
            Self::start(&self.server, self.who, client, node, &self.told);
        self
    }

    /// As [`Self::restart`], with the runtime of a native host.
    fn restart_native(mut self, node: u8) -> Self {
        use jazz_e2ee_client::host::runtime;
        drop((self.runtime, self.link, self.db, self.client));
        let settings = EncryptionSettings::default();
        let built = block_on(runtime::build_native(
            declarations_with(settings.clone()),
            account_id(self.who),
            Rc::new(self.store.clone()),
            None,
        ))
        .unwrap();
        let (db, link) = session(
            built.client(),
            &self.server,
            self.who,
            &settings,
            node,
            None,
        );
        built
            .client()
            .advance_settle_clock(std::time::Duration::ZERO);
        (self.db, self.link) = (Rc::new(db), link);
        let wakes = Rc::clone(&self.wakes);
        let wake = Rc::new(move || wakes.set(wakes.get() + 1));
        self.runtime = runtime::Encryption::new_native(built, None, Rc::clone(&self.db), wake);
        self.client = Rc::clone(&self.runtime.client);
        self
    }

    /// As [`Self::restart`], in real time, with a host that runs the app only
    /// when asked ([`Self::asked`]).
    fn restart_asleep(mut self, node: u8) -> Self {
        use jazz_e2ee_client::host::bridge::{JsStore, StoreWake};
        use jazz_e2ee_client::host::runtime;
        use std::time::{Duration, Instant};
        drop((self.runtime, self.link, self.db, self.client));
        self.told.borrow_mut().clear();
        let settings = EncryptionSettings::default();
        let client = open_account(
            Rc::new(self.store.clone()),
            self.who,
            settings.clone(),
            None,
        );
        let (db, link, wire) =
            recorded_session(&client, &self.server, self.who, &settings, node, None);
        let sink = Rc::clone(&self.told);
        client.on_report(move |report| sink.borrow_mut().push(report.clone()));
        (self.client, self.db, self.link) = (Rc::new(client), Rc::new(db), link);
        let asleep = Rc::new(Asleep {
            asked: Cell::new(true),
            deadline: Cell::new(None),
            wire,
            seen: Cell::new(0),
        });
        let store = Rc::new(JsStore::default());
        let host = Rc::clone(&asleep);
        store.set_wake(Box::new(move || host.asked.set(true)));
        let host = Rc::clone(&asleep);
        store.set_store_wake(Some(Box::new(move |wake| match wake {
            StoreWake::Deadline(after) => host
                .deadline
                .set(after.map(|after| Instant::now() + after + Duration::from_millis(1))),
            _ => host.asked.set(true),
        })));
        self.runtime = runtime::Encryption::new(
            runtime::Built {
                spaces: serde_json::json!({}),
                client: Rc::clone(&self.client),
                reports: Rc::default(),
            },
            store,
            Rc::clone(&self.db),
        );
        self.runtime.set_online(true);
        self.asleep = Some(asleep);
        self
    }

    /// Whether the app asked to run, or its deadline passed.
    fn asked(&self, now: std::time::Instant) -> bool {
        let host = self.asleep.as_ref().unwrap();
        if host.deadline.get().is_some_and(|at| now >= at) {
            host.deadline.set(None);
            host.asked.set(true);
        }
        host.asked.replace(false)
    }

    /// The server took a turn: the app runs if something arrived.
    fn arrived(&self) {
        let host = self.asleep.as_ref().unwrap();
        let sent = host.wire.borrow().len();
        if host.seen.replace(sent) != sent {
            host.asked.set(true);
        }
    }

    /// The `ready-failed` reports since the last call.
    fn ready_failures(&self) -> usize {
        let reports = self.runtime.take_reports();
        let failed = |report: &&String| report.contains("ready-failed");
        reports.iter().filter(failed).count()
    }

    /// Turns of the runtime with the clock still, more than it has work for.
    fn turns(&self) {
        for _ in 0..40 {
            self.runtime.drive();
            pump(&self.server, &self.db);
        }
    }

    /// As [`Self::turns`], after a wait of a minute.
    fn later(&self) {
        self.client
            .advance_settle_clock(std::time::Duration::from_secs(60));
        self.turns();
    }

    /// The server catches up with what the device has verified.
    fn catch_up(&self) {
        for _ in 0..40 {
            project(&self.server, "later");
        }
    }

    /// Whether the device holds a verified state of its own account.
    fn account_verified(&self) -> bool {
        self.client.with_account(|_| ()).is_some()
    }

    fn holds_second(&self) -> bool {
        let at = address(&self.db, self.second);
        self.client.with_held(|held| !held.roots_of(&at).is_empty())
    }

    /// What the device has verified of `alice`'s account, and how many
    /// spaces it holds keys of.
    fn verified(&self) -> (String, usize) {
        let floor = block_on(self.client.floor(&self.alice));
        let held = self.client.with_held(|held| held.spaces().len());
        (format!("{floor:?}"), held)
    }

    fn told(&self, reason: &str) -> bool {
        self.told.borrow().iter().any(|report| {
            matches!(report, Report::DeliveryFailed { reason: told, .. } if told.starts_with(reason))
        })
    }
}

/// Bob's device reads Alice's account from a server that is behind what the
/// device has verified, and drops its own verified account with that read.
/// Once the server has caught up, the device checks its account again by
/// itself and acquires the key it could not acquire before.
///
/// ```text
/// server (behind) ──alice's account──► bob    stale-state, told to the app
/// server (caught up) ──────────────► bob      account checked, key acquired
/// ```
#[test]
fn a_device_goes_on_receiving_space_keys_after_its_account_is_checked_again() {
    within(|| {
        let bob = Behind::new();
        bob.turns();
        assert!(!bob.holds_second());
        assert!(bob.told("stale-state"), "{:?}", bob.told.borrow());

        bob.catch_up();
        bob.later();
        bob.later();
        assert!(bob.holds_second());
        assert!(bob.account_verified());
    });
}

/// The server goes on showing the earlier state, also to the app opened
/// again: in fifty checks before and fifty after, the device refuses that
/// state, takes no key from it, and keeps what it has verified. It recovers
/// once the server has caught up.
#[test]
fn an_account_state_older_than_the_verified_one_is_never_accepted() {
    within_for(std::time::Duration::from_secs(300), || {
        let mut bob = Behind::new();
        let verified = bob.verified();
        for restarted in [false, true] {
            if restarted {
                bob = bob.restart(5);
            }
            for _ in 0..50 {
                bob.client.take_public_account_reads();
                bob.later();
                assert!(bob.client.take_public_account_reads() > 0);
                assert!(!bob.holds_second());
                assert_eq!(bob.verified(), verified);
            }
            assert!(bob.told("stale-state"), "{:?}", bob.told.borrow());
        }

        bob.catch_up();
        bob.later();
        bob.later();
        assert!(bob.holds_second());
    });
}

/// As above, for a server that has caught up and shows Alice's account with
/// a second, different keys row of the device it was created on: nothing
/// that account made counts, so the space has no root for the device,
/// however often it asks.
#[test]
fn an_account_state_contradicting_the_verified_one_is_never_accepted() {
    within_for(std::time::Duration::from_secs(300), || {
        let mut bob = Behind::new();
        bob.catch_up();
        contradict_history(&bob.server, &bob.alice);
        let verified = bob.verified();
        for restarted in [false, true] {
            if restarted {
                bob = bob.restart(5);
            }
            let second = address(&bob.db, bob.second);
            let second = jazz::e2ee::SpaceAddress {
                scope_id: second.scope_id.to_string(),
                identifier: second.identifier.clone(),
            };
            for _ in 0..50 {
                bob.later();
                let acquired = bob.client.acquire(&bob.db, &second);
                assert_eq!(
                    drive(&bob.server, &[&bob.db], acquired).unwrap(),
                    SpaceKeyState::NoRoot
                );
                assert!(!bob.holds_second());
                assert_eq!(bob.verified(), verified);
            }
        }
    });
}

/// While the state stays wrong, each check waits for its pause, and the
/// pauses grow: with the clock still the device does not check again, and in
/// a hundred seconds it checks a few times for each of the two spaces.
#[test]
fn checks_of_an_account_keep_their_pause_while_the_server_is_behind() {
    within(|| {
        let bob = Behind::new();
        bob.turns();
        bob.client.take_public_account_reads();
        bob.turns();
        assert_eq!(bob.client.take_public_account_reads(), 0);

        let mut checks = 0;
        for _ in 0..100 {
            bob.client
                .advance_settle_clock(std::time::Duration::from_secs(1));
            bob.turns();
            checks += usize::from(bob.client.take_public_account_reads() > 0);
        }
        assert!((3..=20).contains(&checks), "{checks} checks");
        assert!(!bob.holds_second());
    });
}

/// As above, with a server that is behind on Bob's own account too: his
/// device's check of it is refused as well, and is tried again until the
/// server has caught up, also by an app opened again meanwhile.
#[test]
fn a_device_checks_its_own_account_until_the_server_has_caught_up() {
    within(|| {
        for restarted in [false, true] {
            let mut bob = Behind::with(true);
            let floor = |bob: &Behind| block_on(bob.client.floor(&account_id(bob.who)));
            let verified = format!("{:?}", floor(&bob));
            if restarted {
                bob = bob.restart(5);
            }
            for _ in 0..20 {
                bob.later();
                let error = bob.runtime.state()["error"].to_string();
                assert!(error.contains("stale-state"), "{error}");
                assert!(!bob.account_verified());
                assert_eq!(format!("{:?}", floor(&bob)), verified);
            }

            bob.catch_up();
            bob.later();
            bob.later();
            assert!(bob.account_verified());
            assert!(bob.holds_second());
            assert!(bob.runtime.state()["error"].is_null());
        }
    });
}

/// The pauses between those checks grow: with the clock still the device
/// does not check again, and in a hundred seconds it checks a few times.
#[test]
fn checks_of_the_own_account_keep_their_pause_while_the_server_is_behind() {
    within(|| {
        let bob = Behind::with(true);
        bob.turns();
        assert!(!bob.account_verified());
        bob.client.take_public_account_reads();
        bob.turns();
        assert_eq!(bob.client.take_public_account_reads(), 0);

        let mut checks = 0;
        for _ in 0..100 {
            bob.client
                .advance_settle_clock(std::time::Duration::from_secs(1));
            bob.turns();
            checks += usize::from(bob.client.take_public_account_reads() > 0);
        }
        assert!((3..=10).contains(&checks), "{checks} checks");
    });
}

/// A device whose verified account a read dropped checks it after a pause,
/// not at once: with the clock still the account stays dropped.
#[test]
fn a_dropped_account_is_checked_again_after_a_pause() {
    within(|| {
        let bob = Behind::new();
        bob.turns();
        assert!(bob.told("stale-state"), "{:?}", bob.told.borrow());
        assert!(!bob.account_verified());
        bob.turns();
        assert!(!bob.account_verified());

        // Alice's account is no longer in the way of a check that succeeds.
        bob.catch_up();
        bob.turns();
        assert!(!bob.account_verified());
        bob.later();
        assert!(bob.account_verified());
    });
}

/// The server shows Bob's own account with a second, different keys row of
/// the device it was created on. Such a row is never deleted, so his device
/// goes on refusing that account however often it looks, and keeps what it
/// has verified.
#[test]
fn an_own_account_that_contradicts_itself_is_never_accepted() {
    within(|| {
        let bob = Behind::new();
        bob.turns();
        assert!(bob.told("stale-state"), "{:?}", bob.told.borrow());
        let floor = || format!("{:?}", block_on(bob.client.floor(&account_id(bob.who))));
        let verified = floor();
        contradict_history(&bob.server, &account_id(bob.who));
        bob.catch_up();
        for _ in 0..50 {
            bob.client.take_public_account_reads();
            bob.later();
            assert!(bob.client.take_public_account_reads() > 0);
            assert!(!bob.account_verified());
            assert!(!bob.holds_second());
            assert!(!bob.runtime.state()["error"].is_null());
            assert_eq!(floor(), verified);
        }
    });
}

/// On a native host too: the device that was ready goes on checking, so a
/// waiting `ready` is not over and answers the refusal at its deadline.
#[test]
fn a_native_device_goes_on_checking_an_account_that_was_refused() {
    within(|| {
        let bob = Behind::new().restart_native(5);
        bob.turns();
        assert_eq!(bob.runtime.native_ready_at_deadline(), Ok("active"));

        contradict_history(&bob.server, &account_id(bob.who));
        bob.catch_up();
        for _ in 0..5 {
            bob.client.take_public_account_reads();
            bob.later();
            assert!(bob.client.take_public_account_reads() > 0);
            assert!(!bob.account_verified());
            assert_eq!(bob.runtime.foreground_ready_outcome(0, false), None);
            assert!(bob.runtime.native_ready_at_deadline().is_err());
        }
        assert_eq!(bob.ready_failures(), 1);
    });
}

/// A native app opened again while the server is behind on the device's own
/// account checks it again by itself, tells the app why once, and is ready
/// once the server has caught up.
#[test]
fn a_native_app_opened_again_while_its_account_is_behind_becomes_ready() {
    within(|| {
        let bob = Behind::with(true).restart_native(5);
        for _ in 0..5 {
            bob.client.take_public_account_reads();
            bob.later();
            assert!(bob.client.take_public_account_reads() > 0);
            assert!(!bob.account_verified());
            assert_eq!(bob.runtime.foreground_ready_outcome(0, false), None);
            let ready = bob.runtime.native_ready_at_deadline();
            assert!(ready.unwrap_err().starts_with("stale-state"));
        }
        assert_eq!(bob.ready_failures(), 1);

        bob.catch_up();
        bob.later();
        bob.later();
        assert_eq!(bob.runtime.native_ready_at_deadline(), Ok("active"));
        assert!(bob.holds_second());
        assert_eq!(bob.ready_failures(), 0);
    });
}

/// The server answers slowly, and the host runs the app only when it asks,
/// when its deadline passes or when something arrives. A turn that waits for
/// the server may outlast the pause before the next check, and the device
/// still goes on checking, in real time.
#[test]
fn an_account_is_checked_again_after_a_turn_that_outlasts_its_pause() {
    use std::time::{Duration, Instant};
    within_for(Duration::from_secs(120), || {
        for delay in [100, 200] {
            let delay = Duration::from_millis(delay);
            let bob = Behind::new().restart_asleep(5);
            let mut turn = Instant::now();
            let mut run = |bob: &Behind, until: &dyn Fn(&Behind) -> bool| {
                let end = Instant::now() + Duration::from_secs(25);
                while !until(bob) {
                    assert!(Instant::now() < end, "{:?}", bob.runtime.state());
                    let now = Instant::now();
                    if now >= turn {
                        turn = now + delay;
                        block_on(bob.server.tick()).unwrap();
                        bob.arrived();
                    }
                    if bob.asked(now) {
                        block_on(bob.db.tick()).unwrap();
                        bob.runtime.drive();
                    }
                    std::thread::sleep(Duration::from_millis(1));
                }
            };
            run(&bob, &|bob| bob.told("stale-state"));
            // It refuses the older state a few more times.
            let refused = Instant::now();
            run(&bob, &|_| refused.elapsed() > Duration::from_secs(4));
            assert!(!bob.holds_second());

            bob.catch_up();
            run(&bob, &|bob| bob.holds_second());
            assert!(bob.account_verified());
        }
    });
}

/// On a native host, a device whose own account was dropped with a read of
/// Alice's checks it again by itself and is ready again.
#[test]
fn a_native_device_goes_on_receiving_space_keys_after_its_account_is_checked_again() {
    within(|| {
        let bob = Behind::new().restart_native(5);
        bob.turns();
        assert!(!bob.holds_second());
        assert!(!bob.account_verified());
        bob.later();

        bob.catch_up();
        bob.later();
        bob.later();
        assert!(bob.holds_second());
        assert_eq!(bob.runtime.native_ready_at_deadline(), Ok("active"));
    });
}

/// A call of the app reads the account and is refused while the runtime has
/// nothing to do: the runtime asks its host to be driven, and checks the
/// account again after a pause.
#[test]
fn a_call_that_drops_the_account_wakes_the_runtime_to_check_it() {
    within(|| {
        let bob = Behind::new().restart_native(5);
        bob.catch_up();
        bob.later();
        bob.later();
        assert!(bob.account_verified());

        contradict_history(&bob.server, &account_id(bob.who));
        let asked = bob.wakes.get();
        let devices = bob.runtime.call("devices".into(), serde_json::json!({}));
        assert!(drive(&bob.server, &[&bob.db], devices).is_err());
        assert!(!bob.account_verified());
        assert!(bob.wakes.get() > asked);

        bob.turns();
        bob.client.take_public_account_reads();
        bob.turns();
        assert_eq!(bob.client.take_public_account_reads(), 0);
        bob.later();
        assert!(bob.client.take_public_account_reads() > 0);
    });
}

/// Two copies of one authority that split before bob founded his account,
/// each with another root of it, and alice's space with bob on each. Alice's
/// two tabs share one store; the second opened before the first verified
/// bob. `reset` moves bob's account on the second copy to generation 1.
fn a_second_tab_shown_another_root_of_bob(reset: bool) {
    let dir = tempfile::tempdir().unwrap();
    let paths = [dir.path().join("a.sqlite"), dir.path().join("b.sqlite")];
    let settings = EncryptionSettings {
        allow_account_reset: true,
        ..Default::default()
    };
    let who = account(0xa1);
    let store = MemoryStore::new();
    let space = {
        let server = secure_authority_with(&settings, Some(&paths[0]));
        let client = open_account(Rc::new(store.clone()), who, settings.clone(), None);
        let (db, link) = session(&client, &server, who, &settings, 1, None);
        let alice = Device {
            who,
            client,
            db,
            _link: Some(link),
            live: Default::default(),
        };
        alice.activate(&server);
        let space = new_project(&server, &alice, "plans");
        write_note(&server, &alice, space, SECRET).unwrap();
        pump(&server, &alice.db);
        space
    };
    copy_database(&paths[0], &paths[1]);
    // Both tabs open before either verifies bob.
    let tabs = [(); 2].map(|()| open_account(Rc::new(store.clone()), who, settings.clone(), None));
    let mut outcomes = Vec::new();
    let mut bob_id = String::new();
    for (index, (client, path)) in tabs.into_iter().zip(&paths).enumerate() {
        let node = 10 * (index as u8 + 1);
        let server = secure_authority_with(&settings, Some(path));
        let (db, link) = session(&client, &server, who, &settings, node, None);
        let alice = Device {
            who,
            client,
            db,
            _link: Some(link),
            live: Default::default(),
        };
        let bob = open_account(
            Rc::new(MemoryStore::new()),
            account(0xb0),
            settings.clone(),
            None,
        );
        let (bob_db, _bob_link) = session(&bob, &server, account(0xb0), &settings, node + 1, None);
        drive(&server, &[&bob_db], bob.ensure_account(&bob_db)).unwrap();
        if reset && index == 1 {
            // A device of bob's that is not in the account starts it again.
            let new = open_account(
                Rc::new(MemoryStore::new()),
                account(0xb0),
                settings.clone(),
                None,
            );
            let (db, _link) = session(&new, &server, account(0xb0), &settings, node + 2, None);
            drive(&server, &[&db], new.ensure_account(&db)).unwrap();
            drive(&server, &[&db], new.reset_account(&db)).unwrap();
        }
        bob_id = account_id(account(0xb0));
        alice.activate(&server);
        add_member(&server, &alice, space, &bob_id);
        let address = space_address(&alice, space);
        let outcome = drive(
            &server,
            &[&alice.db],
            deliver_for(&alice.client, &alice.db, &address),
        );
        outcomes.push((outcome, block_on(alice.client.floor(&bob_id))));
    }
    let [(first, verified), (second, shown)] = &outcomes[..] else {
        panic!("two tabs");
    };
    assert!(first.is_ok(), "{first:?}");
    assert!(verified.is_some(), "the first tab floored bob");
    assert!(
        matches!(
            second,
            Err(ClientError::Protocol(ProtocolError::RootNotMine))
        ),
        "{second:?}"
    );
    assert_eq!(shown, verified, "the second tab takes the first's floor");
    let again = open_account(Rc::new(store), who, settings, None);
    assert_eq!(&block_on(again.floor(&bob_id)), verified, "the floor stays");
}

/// Contract: a floor one tab saved is checked by another tab that verified
/// the same account without it: shown another root of bob, the second tab is
/// `root-not-mine` and the first tab's floor stays.
///
/// ```text
/// tab 1 ──bob's root R──► floor R saved
/// tab 2 (opened before) ──bob's root S──► save conflicts ──► check S against R ✗
/// ```
#[test]
fn a_second_tab_never_replaces_the_root_the_first_verified() {
    within(|| a_second_tab_shown_another_root_of_bob(false));
}

/// Contract: as above when the state the second tab was shown is of a later
/// generation, whose root the first tab's floor does not name: its earlier
/// generation's root is still not the one verified.
#[test]
fn a_reset_does_not_hide_a_replaced_root_from_another_tabs_floor() {
    within(|| a_second_tab_shown_another_root_of_bob(true));
}
