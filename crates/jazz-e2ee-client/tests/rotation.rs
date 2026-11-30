mod common;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use common::*;
use jazz::db::{Db, DbConfig, DbIdentity, FileOptions, block_on, duplex};
use jazz::e2ee::{EncryptionSettings, SpaceAddress};
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz_e2ee::protocol::ProtocolError;
use jazz_e2ee::protocol::account::build::LocalDevice;
use jazz_e2ee::protocol::content::HeldSpace;
use jazz_e2ee::protocol::content::store::{
    HeldKeyRecord, StoreOwner, decode_document, set_derives_held_keys,
};
use jazz_e2ee::protocol::domain::AppDomain;
use jazz_e2ee::protocol::space::members::{DELIVERY_BATCH, holders};
use jazz_e2ee::registry::Registry;
use jazz_e2ee::{OsRandom, RandomSource};
use jazz_e2ee_client::host::bridge::JsStore;
use jazz_e2ee_client::host::runtime::{Built, Encryption};
use jazz_e2ee_client::testing::StoreWithSaveHook;
use jazz_e2ee_client::{
    AccountStatus, ClientConfig, E2eeClient, MemoryStore, PrivateStore, Report, SpaceKeyState,
    StoreError,
};

/// Alice's rotation reads all deliveries for the current epoch only.
/// A later batch reads just Alice's deliveries and cannot decide who else
/// holds that epoch. The partial ledger is internal to the rotation.
#[test]
fn rotation_reads_do_not_claim_unread_epoch_coverage() {
    let settings = EncryptionSettings::default();
    let server = secure_authority_with(&settings, None);
    let alice = account(0xa1);
    let client = open_account(deferred_memory_store(), alice, settings.clone(), None);
    let (db, _link) = session(&client, &server, alice, &settings, 1, None);
    assert_eq!(
        drive(&server, &[&db], client.ensure_account(&db)).unwrap(),
        AccountStatus::Active
    );
    let space = project(&db, "plans");
    pump(&server, &db);
    let scope = block_on(db.table_identity("projects")).unwrap().unwrap().0;
    block_on(server.insert(
        "__e2ee_members",
        BTreeMap::from([
            ("scopeId".to_owned(), Value::Uuid(scope)),
            ("identifier".to_owned(), Value::Uuid(space)),
            (
                "accountId".to_owned(),
                Value::Uuid(alice.account_id().unwrap().0),
            ),
        ]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &db);
    drive(
        &server,
        &[&db],
        host_write(&client, &db, async || {
            db.insert("notes", note(space, SECRET), Default::default())
                .await
        }),
    )
    .unwrap();
    let address = SpaceAddress {
        scope_id: scope.to_string(),
        identifier: space.to_string(),
    };
    drive(&server, &[&db], client.rotate(&db, &address)).unwrap();

    let read = |batch| {
        let (chain, ledger) = drive(
            &server,
            &[&db],
            client.rotation_read_for_test(&db, &address, batch),
        )
        .unwrap();
        (chain.unwrap(), ledger)
    };
    let (chain, ledger) = read(None);
    assert_eq!(
        holders(&chain, &ledger, 1).unwrap(),
        BTreeSet::from([account_id(alice)])
    );
    assert_eq!(
        holders(&chain, &ledger, 0),
        Err(ProtocolError::InconsistentEvidence)
    );

    let (chain, ledger) = read(Some(&[]));
    assert_eq!(
        holders(&chain, &ledger, 1),
        Err(ProtocolError::InconsistentEvidence)
    );
}

struct FailingDeliveryIds(Rc<Cell<bool>>);

impl RandomSource for FailingDeliveryIds {
    fn fill(&mut self, destination: &mut [u8]) -> jazz_e2ee::Result<()> {
        // Fail the 16-byte delivery ID draw. The pass can still save held
        // keys, whose HPKE envelopes use 32-byte randomness.
        if destination.len() == 16 && self.0.get() {
            return Err(jazz_e2ee::Error::RandomUnavailable);
        }
        OsRandom.fill(destination)
    }
}

/// Alice rotates a space with one more member than fits in the first batch.
/// The call returns after the first batch and Alice can immediately write
/// under the new key. The background pass serves the remaining member in
/// this unwatched space. A failure on the next rotation reaches her once
/// per attempt, and is retried after a wait that doubles until it works.
/// At depth four, the foreground and background saves share one sealing,
/// and the background sync runs only the rotation's batch, not the pass,
/// so it replays no delivery chain.
///
/// ```text
/// alice ──successor + first batch──► authority ──accepts──► rotate returns
/// alice ──write under new key──────► authority
/// background ──remaining delivery─► authority
/// next rotation ──background failure──► alice's report listener
/// ```
#[test]
fn rotation_dispatches_the_remaining_deliveries_after_the_successor_commits() {
    let settings = EncryptionSettings::default();
    let server = secure_authority_with(&settings, None);
    let alice = account(0xa1);
    let fails = Rc::new(Cell::new(false));
    let saves = Rc::new(RefCell::new(Vec::new()));
    let store = StoreWithSaveHook::new(MemoryStore::new(), {
        let saves = saves.clone();
        move |_, doc, bytes, _| {
            if doc.starts_with("held-") {
                saves.borrow_mut().push(bytes.to_vec());
            }
            Box::pin(async { Ok(()) })
        }
    });
    let client = block_on(E2eeClient::open(ClientConfig {
        store: Rc::new(store),
        declarations: declarations_with(settings.clone()),
        account_id: account_id(alice),
        registry: jazz_e2ee::registry::Registry::builtin(),
        random: Box::new(FailingDeliveryIds(fails.clone())),
        device_account: None,
    }))
    .unwrap();
    let (db, _link) = session(&client, &server, alice, &settings, 0xa1, None);
    assert_eq!(
        drive(&server, &[&db], client.ensure_account(&db)).unwrap(),
        AccountStatus::Active
    );
    let space = project(&db, "plans");
    pump(&server, &db);
    let scope = block_on(db.table_identity("projects")).unwrap().unwrap().0;
    let add_member = |who: AuthorSubject| {
        let id = who.account_id().unwrap().0;
        block_on(server.insert(
            "__e2ee_members",
            BTreeMap::from([
                ("scopeId".to_owned(), Value::Uuid(scope)),
                ("identifier".to_owned(), Value::Uuid(space)),
                ("accountId".to_owned(), Value::Uuid(id)),
            ]),
            Default::default(),
        ))
        .unwrap();
        id
    };
    add_member(alice);
    pump(&server, &db);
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
    drive(&server, &[&db], client.reconcile(&db)).unwrap();
    client.advance_settle_clock(std::time::Duration::ZERO);
    let address = SpaceAddress {
        scope_id: scope.to_string(),
        identifier: space.to_string(),
    };
    for _ in 0..3 {
        assert_eq!(
            drive(&server, &[&db], client.rotate(&db, &address)).unwrap(),
            0
        );
    }
    saves.borrow_mut().clear();

    let mut members = BTreeSet::new();
    let schema = secure_schema_with(&settings);
    for node in 1..=u8::try_from(DELIVERY_BATCH + 1).unwrap() {
        let member = account(node);
        let runtime = open_account(Rc::new(MemoryStore::new()), member, settings.clone(), None);
        let identity = DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author: member,
        };
        let peer = block_on(Db::open(
            DbConfig::new(schema.clone(), identity).with_e2ee(runtime.hooks()),
        ))
        .unwrap();
        let (up, down) = duplex();
        let _link = block_on(peer.connect_upstream(up));
        let subscriber = block_on(server.accept_subscriber(down, member)).unwrap();
        pump(&server, &peer);
        assert!(block_on(runtime.prepare(&peer)).unwrap());
        assert_eq!(
            drive(&server, &[&peer], runtime.ensure_account(&peer)).unwrap(),
            AccountStatus::Active
        );
        server.disconnect_subscriber(subscriber);
        members.insert(add_member(member));
    }
    pump(&server, &db);
    let written = drive(&server, &[&db], client.rotate(&db, &address)).unwrap();
    assert_eq!(written, DELIVERY_BATCH);

    let successors = all(
        &server,
        Query::from("__e2ee_space_successors")
            .filter(eq(col("identifier"), lit(Value::Uuid(space)))),
    )
    .unwrap();
    assert_eq!(successors.len(), 4);
    let successor = successors.iter().max_by_key(|row| row.seq()).unwrap();
    let epoch = successor.cell("epochId").unwrap();
    let rotation_at = successor.seq();
    assert!(rotation_at.accepted());
    let deliveries = || {
        all(
            &server,
            Query::from("__e2ee_space_deliveries")
                .filter(eq(col("keyEpochId"), lit(epoch.clone()))),
        )
        .unwrap()
    };
    let first = deliveries();
    assert_eq!(first.len(), DELIVERY_BATCH);
    assert!(first.iter().all(|delivery| delivery.seq() == rotation_at));

    let written =
        block_on(db.insert("notes", note(space, "after rotation"), Default::default())).unwrap();
    pump(&server, &db);
    let rows = all(
        &server,
        Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(written.row_uuid().0)))),
    )
    .unwrap();
    let Some(Value::Bytes(bytes)) = rows[0].cell("body") else {
        panic!("expected a sealed note");
    };
    let sealed = jazz_e2ee::records::read_stored_record(&bytes).unwrap();
    assert_eq!(Value::Uuid(sealed.epoch_id.parse().unwrap()), epoch);

    let mut watch = block_on(client.watch_spaces(&db)).unwrap();
    let mut sync = || drive(&server, &[&db], client.sync_spaces(&db, &mut watch)).unwrap();
    let replays_before = client.delivery_chain_replays();
    assert!(matches!(
        sync().as_slice(),
        [(served, Ok(jazz_e2ee_client::SpaceKeyState::Held))] if *served == address
    ));
    let mut later = 0;
    for delivery in deliveries() {
        let Some(Value::Uuid(recipient)) = delivery.cell("recipientAccountId") else {
            panic!("a delivery has no recipient");
        };
        assert!(
            members.remove(&recipient),
            "unexpected delivery to {recipient}"
        );
        let delivered_at = delivery.seq();
        assert!(delivered_at.accepted());
        if delivered_at > rotation_at {
            later += 1;
        }
    }
    assert_eq!(later, 1);
    assert!(
        members.is_empty(),
        "members missing a delivery: {members:?}"
    );
    {
        let saved = saves.borrow();
        assert_eq!(saved.len(), 2, "both saves must use compare-and-swap");
        assert_eq!(
            (
                client.delivery_chain_replays() - replays_before,
                saved[0] == saved[1]
            ),
            (0, true),
            "expected the batch alone, without the pass's chain replay, and reuse of the first sealing",
        );
    }
    let reports = Rc::new(RefCell::new(Vec::new()));
    client.on_report({
        let reports = reports.clone();
        move |report| {
            if let Report::DeliveryFailed { space, reason } = report {
                reports.borrow_mut().push((space.clone(), reason.clone()));
            }
        }
    });
    assert_eq!(
        drive(&server, &[&db], client.rotate(&db, &address)).unwrap(),
        DELIVERY_BATCH
    );
    fails.set(true);
    let failed = sync();
    let [(failed_space, Err(error))] = failed.as_slice() else {
        panic!("expected a background delivery failure, got {failed:?}");
    };
    assert_eq!(failed_space, &address);
    assert_eq!(*reports.borrow(), [(address.clone(), error.to_string())]);
    // Not tried again before its retry wait, so not reported again.
    assert!(sync().is_empty());
    assert_eq!(reports.borrow().len(), 1);
    // Tried again after it: still failing, reported once more, and the
    // wait doubles.
    client.advance_settle_clock(std::time::Duration::from_secs(2));
    assert!(matches!(sync().as_slice(), [(space, Err(_))] if *space == address));
    assert_eq!(reports.borrow().len(), 2);
    client.advance_settle_clock(std::time::Duration::from_secs(2));
    assert!(sync().is_empty());
    // Once delivery works again, the retry delivers to the member left over.
    fails.set(false);
    client.advance_settle_clock(std::time::Duration::from_secs(2));
    let before = deliveries().len();
    assert!(matches!(
        sync().as_slice(),
        [(space, Ok(jazz_e2ee_client::SpaceKeyState::Held))] if *space == address
    ));
    let epoch = all(
        &server,
        Query::from("__e2ee_space_successors")
            .filter(eq(col("identifier"), lit(Value::Uuid(space)))),
    )
    .unwrap()
    .into_iter()
    .max_by_key(|row| row.seq())
    .unwrap()
    .cell("epochId")
    .unwrap();
    let newest = all(
        &server,
        Query::from("__e2ee_space_deliveries").filter(eq(col("keyEpochId"), lit(epoch))),
    )
    .unwrap();
    assert_eq!(newest.len(), DELIVERY_BATCH + 1);
    assert_eq!(deliveries().len(), before);
    assert_eq!(reports.borrow().len(), 2);
    assert!(sync().is_empty());
}

/// Alice starts with a held key for an unwatched space. When she cannot
/// reach the authority for delivery, the startup sweep reports that space once.
#[test]
fn startup_reports_delivery_failure_for_an_unwatched_space() {
    let settings = EncryptionSettings::default();
    let server = secure_authority_with(&settings, None);
    let alice = account(0xa1);
    let client = Rc::new(open_account(
        Rc::new(MemoryStore::new()),
        alice,
        settings.clone(),
        None,
    ));
    let (db, _link) = session(&client, &server, alice, &settings, 0xa1, None);
    let project = project(&db, "plans");
    hold_new_space(&client, &db, project);
    let at = address(&db, project);
    // Account verification can still use the fixture's link. Only delivery
    // is refused by the client's offline state.
    client.set_online(false);
    let reports = observe_reports(&client);
    let db = Rc::new(db);
    let runtime = Encryption::new(
        Built {
            spaces: serde_json::json!({}),
            client,
            reports: Rc::default(),
        },
        Rc::new(JsStore::default()),
        db.clone(),
    );
    drive(&server, &[&db], async {
        loop {
            runtime.drive();
            let state = runtime.state();
            assert!(state["error"].is_null(), "{state}");
            if state["status"] == "active" && state["stage"] == "idle" {
                break;
            }
            futures::pending!();
        }
    });
    runtime.drive();
    runtime.take_reports();
    let reports = reports.borrow();
    let failures: Vec<_> = reports
        .iter()
        .filter(|report| matches!(report, Report::DeliveryFailed { .. }))
        .collect();
    assert!(
        matches!(failures.as_slice(), [Report::DeliveryFailed { space, reason }]
        if space.scope_id == at.scope_id && space.identifier == at.identifier
        && reason.contains("this client is offline")),
        "{failures:?}"
    );
    runtime.stop();
}

/// Alice starts offline with a held key for an unwatched space, and the
/// startup sweep reports it. On reconnect her sync fails before it serves
/// anything, and she is still offline for delivery: that round's sweep
/// reports the space again, since each round starts with nothing told.
#[test]
fn a_sync_that_fails_early_does_not_mute_the_next_rounds_report() {
    let settings = EncryptionSettings::default();
    let server = secure_authority_with(&settings, None);
    let alice = account(0xa1);
    let client = Rc::new(open_account(
        Rc::new(MemoryStore::new()),
        alice,
        settings.clone(),
        None,
    ));
    let (db, _link) = session(&client, &server, alice, &settings, 0xa1, None);
    let project = project(&db, "plans");
    hold_new_space(&client, &db, project);
    let at = address(&db, project);
    client.set_online(false);
    let reports = observe_reports(&client);
    let db = Rc::new(db);
    let runtime = Encryption::new(
        Built {
            spaces: serde_json::json!({}),
            client: client.clone(),
            reports: Rc::default(),
        },
        Rc::new(JsStore::default()),
        db.clone(),
    );
    let failures = || {
        reports
            .borrow()
            .iter()
            .filter(|report| {
                matches!(report, Report::DeliveryFailed { space, .. }
                if space.scope_id == at.scope_id && space.identifier == at.identifier)
            })
            .count()
    };
    let until_reported = |count: usize| {
        let mut turns = 0;
        drive(&server, &[&db], async {
            loop {
                runtime.drive();
                runtime.take_reports();
                if runtime.state()["stage"] == "idle" && failures() >= count {
                    break;
                }
                turns += 1;
                assert!(turns < 1_500, "no report {count}: {}", runtime.state());
                futures::pending!();
            }
        });
    };
    until_reported(1);
    // Back online for the runtime, so it syncs and sweeps again, but the
    // sync fails first and delivery is still refused as offline.
    client.fail_next_sync_for_test();
    runtime.set_online(true);
    client.set_online(false);
    until_reported(2);
    assert_eq!(failures(), 2, "{:?}", reports.borrow());
    runtime.stop();
}

/// Alice's app has a space open whose member Bob lacks its key, and her
/// deliveries fail. At startup the watched space's pass and the sweep over
/// held spaces both fail for it, and she is told `delivery-failed` once.
#[test]
fn startup_reports_a_watched_space_delivery_failure_once() {
    let settings = EncryptionSettings::default();
    let server = secure_authority_with(&settings, None);
    let alice = account(0xa1);
    let fails = Rc::new(Cell::new(false));
    let client = Rc::new(
        block_on(E2eeClient::open(ClientConfig {
            store: Rc::new(MemoryStore::new()),
            declarations: declarations_with(settings.clone()),
            account_id: account_id(alice),
            registry: jazz_e2ee::registry::Registry::builtin(),
            random: Box::new(FailingDeliveryIds(fails.clone())),
            device_account: None,
        }))
        .unwrap(),
    );
    let (db, _link) = session(&client, &server, alice, &settings, 0xa1, None);
    assert_eq!(
        drive(&server, &[&db], client.ensure_account(&db)).unwrap(),
        AccountStatus::Active
    );
    let project = project(&db, "plans");
    pump(&server, &db);
    let at = address(&db, project);
    let scope = block_on(db.table_identity("projects")).unwrap().unwrap().0;
    block_on(server.insert(
        "__e2ee_members",
        BTreeMap::from([
            ("scopeId".to_owned(), Value::Uuid(scope)),
            ("identifier".to_owned(), Value::Uuid(project)),
            (
                "accountId".to_owned(),
                Value::Uuid(alice.account_id().unwrap().0),
            ),
        ]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &db);
    drive(
        &server,
        &[&db],
        host_write(&client, &db, async || {
            db.insert("notes", note(project, SECRET), Default::default())
                .await
        }),
    )
    .unwrap();
    pump(&server, &db);
    let bob = account(0xb0);
    let runtime_bob = open_account(Rc::new(MemoryStore::new()), bob, settings.clone(), None);
    let (bob_db, _bob_link) = session(&runtime_bob, &server, bob, &settings, 0xb0, None);
    assert_eq!(
        drive(&server, &[&bob_db], runtime_bob.ensure_account(&bob_db)).unwrap(),
        AccountStatus::Active
    );
    block_on(server.insert(
        "__e2ee_members",
        BTreeMap::from([
            ("scopeId".to_owned(), Value::Uuid(scope)),
            ("identifier".to_owned(), Value::Uuid(project)),
            (
                "accountId".to_owned(),
                Value::Uuid(bob.account_id().unwrap().0),
            ),
        ]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &db);
    fails.set(true);
    let reports = observe_reports(&client);
    let db = Rc::new(db);
    let runtime = Encryption::new(
        Built {
            spaces: serde_json::json!({}),
            client,
            reports: Rc::default(),
        },
        Rc::new(JsStore::default()),
        db.clone(),
    );
    runtime.use_space(true, "projects".to_owned(), project.to_string());
    let failures = || {
        reports
            .borrow()
            .iter()
            .filter(|report| {
                matches!(report, Report::DeliveryFailed { space, .. }
                if space.scope_id == at.scope_id && space.identifier == at.identifier)
            })
            .count()
    };
    let mut turns = 0;
    drive(&server, &[&db], async {
        loop {
            runtime.drive();
            runtime.take_reports();
            let state = runtime.state();
            if state["stage"] == "idle" && failures() > 0 {
                break;
            }
            turns += 1;
            assert!(turns < 10_000, "no delivery failure: {state}");
            futures::pending!();
        }
    });
    assert_eq!(failures(), 1, "{:?}", reports.borrow());
    runtime.stop();
}

/// Alice rotates her space. Her device rewrites the held-key document with
/// the new key's record only: each rotation's history link opens the
/// earlier keys again on load, so their records are left out rather than
/// sealed and signed once per version.
#[test]
fn a_rotation_stores_only_the_new_key_record() {
    let settings = EncryptionSettings::default();
    let server = secure_authority_with(&settings, None);
    let alice = account(0xa1);
    let store = MemoryStore::new();
    let client = open_account(Rc::new(store.clone()), alice, settings.clone(), None);
    let (db, _link) = session(&client, &server, alice, &settings, 1, None);
    assert_eq!(
        drive(&server, &[&db], client.ensure_account(&db)).unwrap(),
        AccountStatus::Active
    );
    let space = project(&db, "plans");
    pump(&server, &db);
    let scope = block_on(db.table_identity("projects")).unwrap().unwrap().0;
    block_on(server.insert(
        "__e2ee_members",
        BTreeMap::from([
            ("scopeId".to_owned(), Value::Uuid(scope)),
            ("identifier".to_owned(), Value::Uuid(space)),
            (
                "accountId".to_owned(),
                Value::Uuid(alice.account_id().unwrap().0),
            ),
        ]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &db);
    drive(
        &server,
        &[&db],
        host_write(&client, &db, async || {
            db.insert("notes", note(space, SECRET), Default::default())
                .await
        }),
    )
    .unwrap();
    let records = || {
        let mut records = Vec::new();
        for scope in store.scopes() {
            for name in block_on(store.list(&scope)).unwrap().into_iter() {
                if !name.starts_with("held-") {
                    continue;
                }
                let stored = block_on(store.load(&scope, &name)).unwrap().unwrap();
                let value: serde_json::Value = serde_json::from_slice(&stored.bytes).unwrap();
                records.extend(
                    value["keys"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|key| key.to_string()),
                );
            }
        }
        records
    };
    let address = SpaceAddress {
        scope_id: scope.to_string(),
        identifier: space.to_string(),
    };
    // The first rotation also publishes the creation's key, so the root's
    // record, unpublished until then, is left out too.
    drive(&server, &[&db], client.rotate(&db, &address)).unwrap();
    let before = records();
    assert_eq!(before.len(), 1);
    assert!(before[0].contains(r#""depth":"1""#));
    assert!(!before[0].contains("unpublished"));

    drive(&server, &[&db], client.rotate(&db, &address)).unwrap();
    let after = records();
    assert_eq!(after.len(), 1);
    assert!(after[0].contains(r#""depth":"2""#));
}

/// `who`'s member row in `space`, accepted.
fn add_member(server: &Db, db: &Db, space: uuid::Uuid, who: AuthorSubject) {
    let scope = block_on(db.table_identity("projects")).unwrap().unwrap().0;
    block_on(server.insert(
        "__e2ee_members",
        BTreeMap::from([
            ("scopeId".to_owned(), Value::Uuid(scope)),
            ("identifier".to_owned(), Value::Uuid(space)),
            (
                "accountId".to_owned(),
                Value::Uuid(who.account_id().unwrap().0),
            ),
        ]),
        Default::default(),
    ))
    .unwrap();
    pump(server, db);
}

/// The runtime's address of `space`.
fn space_address(db: &Db, space: uuid::Uuid) -> SpaceAddress {
    let scope = block_on(db.table_identity("projects")).unwrap().unwrap().0;
    SpaceAddress {
        scope_id: scope.to_string(),
        identifier: space.to_string(),
    }
}

/// The depths of the key records in each held-key document of `store`.
fn stored_depths(store: &MemoryStore) -> Vec<u64> {
    let mut depths = Vec::new();
    for scope in store.scopes() {
        for name in block_on(store.list(&scope)).unwrap() {
            if name.starts_with("held-") {
                let stored = block_on(store.load(&scope, &name)).unwrap().unwrap();
                let document = decode_document(&stored.bytes).unwrap();
                depths.extend(document.keys.iter().map(|key| key.as_ref().unwrap().depth));
            }
        }
    }
    depths
}

/// The held-key records `client` skipped on open.
fn skipped(client: &E2eeClient) -> Vec<String> {
    let reports = observe_reports(client);
    client.flush_reports();
    std::mem::take(&mut *reports.borrow_mut())
        .into_iter()
        .filter_map(|report| match report {
            Report::SkippedRecord { document, .. } => Some(document),
            _ => None,
        })
        .collect()
}

/// Bob joins Alice's space after 100 rotations: the one delivery he
/// receives opens every earlier key through the history links, and his
/// device stores a single record for them. After a restart offline he
/// still reads Alice's note written under the root version, from the keys
/// his device derives again from the history links it keeps.
#[test]
fn a_member_who_joined_late_reads_the_root_version_offline_after_a_restart() {
    let settings = EncryptionSettings::default();
    let server = secure_authority_with(&settings, None);
    let (alice, bob) = (account(0xa1), account(0xb0));
    let alice_client = open_account(Rc::new(MemoryStore::new()), alice, settings.clone(), None);
    let (alice_db, _alice_link) = session(&alice_client, &server, alice, &settings, 1, None);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let bob_store = MemoryStore::new();
    let bob_client = open_account(Rc::new(bob_store.clone()), bob, settings.clone(), None);
    let (bob_db, bob_link) = session(&bob_client, &server, bob, &settings, 2, Some(&path));
    for (client, db) in [(&alice_client, &alice_db), (&bob_client, &bob_db)] {
        assert_eq!(
            drive(&server, &[db], client.ensure_account(db)).unwrap(),
            AccountStatus::Active
        );
    }
    let space = project(&alice_db, "plans");
    pump(&server, &alice_db);
    add_member(&server, &alice_db, space, alice);
    drive(
        &server,
        &[&alice_db],
        host_write(&alice_client, &alice_db, async || {
            alice_db
                .insert("notes", note(space, SECRET), Default::default())
                .await
        }),
    )
    .unwrap();
    let address = space_address(&alice_db, space);
    for _ in 0..100 {
        drive(
            &server,
            &[&alice_db],
            alice_client.rotate(&alice_db, &address),
        )
        .unwrap();
    }

    add_member(&server, &alice_db, space, bob);
    assert_eq!(
        drive(
            &server,
            &[&alice_db, &bob_db],
            deliver_for(&alice_client, &alice_db, &address)
        )
        .unwrap(),
        1
    );
    let notes = Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(space))));
    let prepared = bob_db.prepare_query(&notes).unwrap();
    let _following = block_on(bob_db.subscribe(&prepared, Default::default())).unwrap();
    pump(&server, &bob_db);
    assert_eq!(
        drive(&server, &[&bob_db], bob_client.acquire(&bob_db, &address)).unwrap(),
        SpaceKeyState::Held
    );
    assert_eq!(stored_depths(&bob_store), [100]);
    let rows = drive(
        &server,
        &[&bob_db],
        host_read(&bob_client, &bob_db, async || {
            bob_db.all(&prepared, local()).await
        }),
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    drop((_following, prepared, bob_link, bob_db, bob_client));

    let bob_client = open_account(Rc::new(bob_store), bob, settings.clone(), None);
    assert!(skipped(&bob_client).is_empty());
    bob_client.set_online(false);
    let config = DbConfig::new(
        secure_schema_with(&settings),
        DbIdentity {
            node: NodeUuid::from_bytes([2; 16]),
            author: bob,
        },
    )
    .with_e2ee(bob_client.hooks());
    let bob_db = block_on(Db::open_at(config, &path, FileOptions::default())).unwrap();
    assert!(block_on(bob_client.prepare(&bob_db)).unwrap());
    let rows = all(&bob_db, notes).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].cell("body"), Some(text(SECRET)));
}

/// The format name of the held-key document the first release reads.
const FIRST_RELEASE_FORMAT: &str = "jazz-e2ee-held-space-v1";

/// A runtime that predates derived held keys, on Alice's private store
/// beside the newer client (two tabs across a deploy). It keeps its own
/// held space and the store revision it last read, and does what the first
/// release does: it reads a document of its format only, loads only the
/// records present, writes one record per held key against the revision it
/// read and, on a conflict, reads the document again, keeps its keys with
/// the ones it holds and retries. Like the client, it keeps the scope's
/// incarnation from when it opened, so a save after a wipe is `Wiped`.
/// Of the newer client it shares only the device, which both read from
/// the store; it never sees the newer client's held keys.
struct OlderRuntime {
    store: MemoryStore,
    scope: String,
    incarnation: u64,
    name: String,
    registry: Registry,
    domain: AppDomain,
    account_id: String,
    device: LocalDevice,
    held: Option<HeldSpace>,
    carried: Vec<HeldKeyRecord>,
    removals: u64,
    revision: Option<u64>,
    /// Saves that met another writer's.
    conflicts: usize,
}

/// What the older runtime read from the store: the held space, the
/// records it could not open, the removal counter and the store revision.
type OlderRead = (HeldSpace, Vec<HeldKeyRecord>, u64, u64);

impl OlderRuntime {
    /// Opens the store's one held-key document.
    fn open(store: &MemoryStore, client: &E2eeClient) -> Self {
        let scope = store.scopes().pop().unwrap();
        let name = block_on(store.list(&scope))
            .unwrap()
            .into_iter()
            .find(|name| name.starts_with("held-"))
            .unwrap();
        let incarnation = block_on(store.open_scope(&scope)).unwrap();
        let mut older = Self {
            store: store.clone(),
            scope,
            incarnation,
            name,
            registry: Registry::builtin(),
            domain: AppDomain::new(
                &app_id().as_object_id().uuid().to_string(),
                Some(ENVIRONMENT),
            )
            .unwrap(),
            account_id: client.account_id().to_owned(),
            device: client.device().unwrap().clone(),
            held: None,
            carried: Vec::new(),
            removals: 0,
            revision: None,
            conflicts: 0,
        };
        let (held, carried, removals, revision) = block_on(older.read()).unwrap().unwrap();
        older.held = Some(held);
        older.carried = carried;
        older.removals = removals;
        older.revision = Some(revision);
        older
    }

    fn owner(&self) -> StoreOwner<'_> {
        StoreOwner {
            registry: &self.registry,
            domain: &self.domain,
            account_id: &self.account_id,
            device: &self.device,
        }
    }

    /// The depths it holds.
    fn depths(&self) -> Vec<u64> {
        self.held
            .iter()
            .flat_map(|held| held.held().map(|(depth, _)| depth as u64))
            .collect()
    }

    /// Reads the stored document as the first release does. A document
    /// of another format, or a record it skips, is an error here.
    async fn read(&self) -> Result<Option<OlderRead>, String> {
        let Some(stored) = self.store.load(&self.scope, &self.name).await.unwrap() else {
            return Ok(None);
        };
        let value: serde_json::Value =
            serde_json::from_slice(&stored.bytes).map_err(|error| error.to_string())?;
        if value["format"] != FIRST_RELEASE_FORMAT {
            return Err(format!("unrecognised document: {}", value["format"]));
        }
        set_derives_held_keys(false);
        let loaded = self.owner().load_stored_document(&stored.bytes);
        set_derives_held_keys(true);
        let loaded = loaded
            .map_err(|error| error.to_string())?
            .ok_or("undecodable document")?;
        if !loaded.rejected.is_empty() {
            return Err(format!("skipped records: {:?}", loaded.rejected));
        }
        let space = loaded.space.ok_or("no lineage")?;
        Ok(Some((
            space,
            loaded.unsupported,
            loaded.revision,
            stored.revision,
        )))
    }

    /// Writes one record per held key against the revision it read; on a
    /// conflict reads again, keeps the stored keys with its own and
    /// retries.
    async fn save(&mut self) -> Result<(), StoreError> {
        let mut staged = self.held.clone().unwrap();
        for _ in 0..3 {
            set_derives_held_keys(false);
            let bytes = self.owner().seal_stored_document(
                &staged,
                &self.carried,
                self.removals,
                &mut OsRandom,
            );
            set_derives_held_keys(true);
            let bytes = bytes.map_err(|error| StoreError::Failed(error.to_string()))?;
            match self
                .store
                .save(
                    &self.scope,
                    self.incarnation,
                    &self.name,
                    &bytes,
                    self.revision,
                )
                .await
            {
                Ok(revision) => {
                    self.revision = Some(revision);
                    self.held = Some(staged);
                    return Ok(());
                }
                Err(StoreError::Conflict) => {
                    self.conflicts += 1;
                    let (mut theirs, carried, removals, revision) = self
                        .read()
                        .await
                        .map_err(StoreError::Failed)?
                        .ok_or_else(|| StoreError::Failed("the document was deleted".into()))?;
                    theirs
                        .keep(staged)
                        .map_err(|error| StoreError::Failed(error.to_string()))?;
                    staged = theirs;
                    self.carried = carried;
                    self.removals = removals;
                    self.revision = Some(revision);
                }
                Err(error) => return Err(error),
            }
        }
        Err(StoreError::Conflict)
    }
}

/// Alice's newer runtime and an older one share her private store. The
/// older runtime opens after the first rotation and holds key 1 only. Each
/// save that meets the other's reads it, merges and saves, and every
/// document opens in the newer runtime with every key:
///
/// ```text
/// newer ──rotate to 3──► store [3]
/// older ──save {1}, conflict, read [3]──► store [1, 3]
///                       ◄──save 4, conflict── newer: read, merge, save [4]
/// older ──save {1, 3}, conflict, read [4]──► store [1, 3, 4]
/// newer ──rotate to 5, conflict, read, merge──► store [5]
/// ```
///
/// The older runtime reaches key 4 only by reading the newer runtime's
/// compact document, so a newer save it cannot read fails here.
#[test]
fn an_older_and_a_newer_runtime_race_a_save_on_one_store() {
    let settings = EncryptionSettings::default();
    let server = secure_authority_with(&settings, None);
    let alice = account(0xa1);
    let store = MemoryStore::new();
    let racing: Rc<RefCell<Option<OlderRuntime>>> = Rc::default();
    let raced: Rc<RefCell<Option<OlderRuntime>>> = Rc::default();
    let wrapped = StoreWithSaveHook::new(store.clone(), {
        let (racing, raced) = (racing.clone(), raced.clone());
        move |_, doc, _, _| {
            let older = doc
                .starts_with("held-")
                .then(|| racing.borrow_mut().take())
                .flatten();
            let raced = raced.clone();
            Box::pin(async move {
                if let Some(mut older) = older {
                    older.save().await.unwrap();
                    *raced.borrow_mut() = Some(older);
                }
                Ok(())
            })
        }
    });
    let client = open_account(Rc::new(wrapped), alice, settings.clone(), None);
    let (db, _link) = session(&client, &server, alice, &settings, 1, None);
    assert_eq!(
        drive(&server, &[&db], client.ensure_account(&db)).unwrap(),
        AccountStatus::Active
    );
    let space = project(&db, "plans");
    pump(&server, &db);
    add_member(&server, &db, space, alice);
    drive(
        &server,
        &[&db],
        host_write(&client, &db, async || {
            db.insert("notes", note(space, SECRET), Default::default())
                .await
        }),
    )
    .unwrap();
    let address = space_address(&db, space);
    let reopened = |expected: &[u64]| {
        let reopened = open_account(Rc::new(store.clone()), alice, settings.clone(), None);
        assert!(skipped(&reopened).is_empty());
        let depths = reopened.with_held(|held| {
            held.spaces()[0]
                .held()
                .map(|(depth, _)| depth as u64)
                .collect::<Vec<_>>()
        });
        assert_eq!(depths, expected);
    };

    drive(&server, &[&db], client.rotate(&db, &address)).unwrap();
    let older = OlderRuntime::open(&store, &client);
    assert_eq!(older.depths(), [1]);
    for _ in 0..2 {
        drive(&server, &[&db], client.rotate(&db, &address)).unwrap();
    }
    assert_eq!(stored_depths(&store), [3]);

    // The older runtime saves first, from a stale revision: it reads the
    // newer document, holds key 3 beside its own and writes both. The
    // newer runtime's save of the fourth key then meets that document.
    *racing.borrow_mut() = Some(older);
    drive(&server, &[&db], client.rotate(&db, &address)).unwrap();
    let mut older = raced.borrow_mut().take().expect("the older runtime saved");
    assert_eq!(older.conflicts, 1);
    assert_eq!(older.depths(), [1, 3]);
    assert_eq!(stored_depths(&store), [4]);
    reopened(&[0, 1, 2, 3, 4]);

    // The older runtime saves after it: its save meets the newer
    // document, from which it loads key 4, and it writes every key it
    // holds.
    block_on(older.save()).unwrap();
    assert_eq!(older.conflicts, 2);
    assert_eq!(older.depths(), [1, 3, 4]);
    assert_eq!(stored_depths(&store), [1, 3, 4]);
    reopened(&[0, 1, 2, 3, 4]);

    // The newer runtime's next save meets the older document and leaves
    // the derived records out again.
    drive(&server, &[&db], client.rotate(&db, &address)).unwrap();
    assert_eq!(stored_depths(&store), [5]);
    reopened(&[0, 1, 2, 3, 4, 5]);

    // Alice's private state is wiped: the older runtime's next save is
    // refused as wiped, and it does not create the scope again.
    block_on(store.delete(&older.scope)).unwrap();
    assert!(matches!(block_on(older.save()), Err(StoreError::Wiped)));
    assert!(store.scopes().is_empty());
}

/// Contract: a runtime that predates held-chain records shares Alice's
/// private store with a newer one. It never reads the record (it lists
/// held-key documents only), opens the held-key document rejecting
/// nothing, and saves it with a lineage longer than the record covers, as
/// it would after acquiring newer versions. The newer runtime then opens
/// without skipping anything and resumes from the record over that longer
/// lineage, and records the deeper prefix.
///
/// ```text
/// newer ──rotate ×3──► store: held [3], chain record 3
/// store: chain record set back to 1 (lineage 3)   (what an older runtime
/// older ──read (nothing rejected), save [3]──► store       leaves behind)
/// newer, reopened ──acquire──► resumes from 1, records 3
/// ```
#[test]
fn an_older_runtime_on_the_same_store_leaves_the_chain_record_usable() {
    let settings = EncryptionSettings::default();
    let server = secure_authority_with(&settings, None);
    let alice = account(0xa1);
    let store = MemoryStore::new();
    let client = open_account(Rc::new(store.clone()), alice, settings.clone(), None);
    let (db, _link) = session(&client, &server, alice, &settings, 1, None);
    assert_eq!(
        drive(&server, &[&db], client.ensure_account(&db)).unwrap(),
        AccountStatus::Active
    );
    let space = project(&db, "plans");
    pump(&server, &db);
    add_member(&server, &db, space, alice);
    drive(
        &server,
        &[&db],
        host_write(&client, &db, async || {
            db.insert("notes", note(space, SECRET), Default::default())
                .await
        }),
    )
    .unwrap();
    let address = space_address(&db, space);
    let record = || {
        let scope = store.scopes().pop().unwrap();
        let name = block_on(store.list(&scope))
            .unwrap()
            .into_iter()
            .find(|name| name.starts_with("chain-"))
            .unwrap();
        let bytes = block_on(store.load(&scope, &name)).unwrap().unwrap().bytes;
        (scope, name, bytes)
    };
    drive(&server, &[&db], client.rotate(&db, &address)).unwrap();
    let (scope, name, at_one) = record();
    for _ in 0..2 {
        drive(&server, &[&db], client.rotate(&db, &address)).unwrap();
    }
    assert_ne!(record().2, at_one, "the record follows the rotations");
    store.overwrite(&scope, &name, at_one);

    let mut older = OlderRuntime::open(&store, &client);
    assert_eq!(older.depths(), [3]);
    block_on(older.save()).unwrap();
    assert_eq!(stored_depths(&store), [3]);
    drop((_link, db, client));

    let reopened = open_account(Rc::new(store.clone()), alice, settings.clone(), None);
    assert!(skipped(&reopened).is_empty());
    let (db, _link) = session(&reopened, &server, alice, &settings, 2, None);
    drive(&server, &[&db], reopened.ensure_account(&db)).unwrap();
    reopened.take_chain_read_counts();
    assert_eq!(
        drive(&server, &[&db], reopened.acquire(&db, &address)).unwrap(),
        SpaceKeyState::Held
    );
    let counts = reopened.take_chain_read_counts();
    assert_eq!((counts.resumed, counts.replayed), (1, 0));
    assert_eq!(counts.records_written, 1, "the deeper prefix is recorded");
    assert!(skipped(&reopened).is_empty());
}
