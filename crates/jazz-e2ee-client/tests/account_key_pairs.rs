//! The account sealing key pairs a device derives from its account epoch
//! keys (`E2EE_PROTOCOL.md` §2.12) are derived once per read of the account
//! and kept with those keys, not once per space: they are let go with them
//! when the account's private state is wiped, when the app signs out, and
//! when the device enrols again after its account was reset. Each test
//! counts the pairs still alive on its thread, so a pair that is kept
//! somewhere, or leaked, fails it.

mod common;

use std::rc::Rc;

use common::*;
use jazz::db::{Db, EncryptionStage, Upstream};
use jazz::e2ee::EncryptionSettings;
use jazz::ids::AuthorSubject;
use jazz_e2ee::protocol::account::key::live_derived_sealing_key_pairs;
use jazz_e2ee_client::host::bridge::JsStore;
use jazz_e2ee_client::host::runtime::{Built, Encryption};
use jazz_e2ee_client::{AccountStatus, E2eeClient, MemoryStore};

/// One app session of a device, with its encryption runtime.
struct Session {
    client: Rc<E2eeClient>,
    db: Rc<Db>,
    _link: Upstream,
    runtime: Rc<Encryption>,
}

/// A core that holds the `refuse` stage from its start, so accounts seal
/// to X-Wing keys and sign with composite keys (§2.13).
fn post_quantum_core(settings: &EncryptionSettings) -> Db {
    let server = secure_authority_with(settings, None);
    let cut = server.accepted_through();
    server.set_encryption_stage(EncryptionStage::Refuse {
        unpublished_from: cut,
        from: cut,
    });
    server
}

/// Opens the app for `who` over `store` and runs it until it is idle.
fn open(
    server: &Db,
    settings: &EncryptionSettings,
    store: &MemoryStore,
    who: AuthorSubject,
) -> Session {
    let settings = settings.clone();
    let client = Rc::new(open_account(
        Rc::new(store.clone()),
        who,
        settings.clone(),
        None,
    ));
    let (db, link, _) = session_with_features(
        &client,
        server,
        who,
        &settings,
        1,
        None,
        jazz::wire::FEATURE_ENCRYPTION_STAGE,
    );
    let status = drive(server, &[&db], client.ensure_account(&db));
    assert_eq!(status.unwrap(), AccountStatus::Active);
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
    let session = Session {
        client,
        db,
        _link: link,
        runtime,
    };
    session.settle(server);
    session
}

impl Session {
    fn settle(&self, server: &Db) {
        for _ in 0..10 {
            pump(server, &self.db);
            drive(server, &[&self.db], async {
                loop {
                    self.runtime.drive();
                    let state = self.runtime.state();
                    assert!(state["error"].is_null(), "{state}");
                    if state["status"] == "active" && state["stage"] == "idle" {
                        break;
                    }
                    futures::pending!();
                }
            });
        }
    }

    /// A space of this account with one note: its key is held.
    fn space(&self, server: &Db) {
        let space = project(&self.db, "plans");
        pump(server, &self.db);
        drive(
            server,
            &[&self.db],
            host_write(&self.client, &self.db, async || {
                self.db
                    .insert("notes", note(space, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(server, &self.db);
    }
}

/// A device holding three spaces, opened again: its background pass
/// reads each space, and the pairs it derives are kept.
fn reopened_with_spaces(
    server: &Db,
    settings: &EncryptionSettings,
    store: &MemoryStore,
) -> Session {
    let who = account(0xc1);
    let first = open(server, settings, store, who);
    for _ in 0..3 {
        first.space(server);
    }
    first.settle(server);
    first.runtime.stop();
    drop(first);
    assert_eq!(live_derived_sealing_key_pairs(), 0, "the first run's pairs");
    let session = open(server, settings, store, who);
    let kept = session.client.kept_account_key_pairs();
    // One epoch, at most a pair per sealing mechanism: not one per space.
    assert!(
        matches!(kept, Some(1..=2)),
        "the pass keeps a pair per mechanism of the epoch: {kept:?}"
    );
    assert_eq!(Some(live_derived_sealing_key_pairs()), kept, "all alive");
    session
}

/// Contract: the pairs are let go when the account's private state is
/// wiped.
///
/// ```text
/// device ──3 spaces──► reopen: pass keeps ≤ 2 pairs ──wipe──► none
/// ```
#[test]
fn a_wipe_lets_the_kept_account_key_pairs_go() {
    let settings = EncryptionSettings::default();
    let server = post_quantum_core(&settings);
    let store = MemoryStore::new();
    let session = reopened_with_spaces(&server, &settings, &store);
    drive(&server, &[&session.db], session.client.wipe()).unwrap();
    assert_eq!(session.client.kept_account_key_pairs(), None);
    assert_eq!(live_derived_sealing_key_pairs(), 0, "dropped, not kept");
}

/// Contract: the pairs are let go when the app signs out (the host shuts
/// the runtime down).
///
/// ```text
/// device ──3 spaces──► reopen: pass keeps ≤ 2 pairs ──shutdown──► none
/// ```
#[test]
fn signing_out_lets_the_kept_account_key_pairs_go() {
    let settings = EncryptionSettings::default();
    let server = post_quantum_core(&settings);
    let store = MemoryStore::new();
    let session = reopened_with_spaces(&server, &settings, &store);
    drive(
        &server,
        &[&session.db],
        session
            .runtime
            .call("shutdown".to_owned(), serde_json::json!({})),
    )
    .unwrap();
    assert_eq!(session.client.kept_account_key_pairs(), None);
    assert_eq!(live_derived_sealing_key_pairs(), 0, "dropped, not kept");
}

/// Contract: the pairs are let go when the device enrols again because its
/// account was reset from another device.
///
/// ```text
/// device ──3 spaces──► reopen: pass keeps ≤ 2 pairs
/// another device of the account ──reset──► server
/// device ──verify──► enrolled again, awaiting approval: none
/// ```
#[test]
fn a_reset_account_lets_the_kept_account_key_pairs_go() {
    let settings = EncryptionSettings {
        allow_account_reset: true,
        ..Default::default()
    };
    let server = post_quantum_core(&settings);
    let store = MemoryStore::new();
    let session = reopened_with_spaces(&server, &settings, &store);

    let who = account(0xc1);
    let other = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
    let (other_db, _other_link, _) = session_with_features(
        &other,
        &server,
        who,
        &settings,
        2,
        None,
        jazz::wire::FEATURE_ENCRYPTION_STAGE,
    );
    assert_eq!(
        drive(&server, &[&other_db], other.ensure_account(&other_db)).unwrap(),
        AccountStatus::AwaitingApproval
    );
    assert_eq!(
        drive(&server, &[&other_db], other.reset_account(&other_db)).unwrap(),
        AccountStatus::Active
    );
    // The other device's own pairs are on this thread too.
    drop(other_db);
    drop(other);
    assert_eq!(
        Some(live_derived_sealing_key_pairs()),
        session.client.kept_account_key_pairs(),
        "only this device's pairs are alive"
    );
    pump(&server, &session.db);
    drive(&server, &[&session.db], async {
        loop {
            session.runtime.drive();
            let state = session.runtime.state();
            // Enrolled again, as a new device of the reset account.
            if state["status"] == "awaiting-approval" {
                break;
            }
            futures::pending!();
        }
    });
    assert_eq!(session.client.kept_account_key_pairs(), None);
    assert_eq!(live_derived_sealing_key_pairs(), 0, "dropped, not kept");
}

/// Contract: the pairs are let go when a later read of the account is
/// refused and the device forgets the account it verified: here the server
/// shows a second root for the account, which the account did not sign, and
/// the read is refused as conflicting roots.
///
/// ```text
/// device ──3 spaces──► reopen: pass keeps ≤ 2 pairs
/// server ──a root the account did not sign──► (stored)
/// device ──verify──✗ refused: none
/// ```
#[test]
fn a_refused_read_lets_the_kept_account_key_pairs_go() {
    use jazz::records::Value;
    let settings = EncryptionSettings::default();
    let server = post_quantum_core(&settings);
    let store = MemoryStore::new();
    let session = reopened_with_spaces(&server, &settings, &store);

    let device = uuid::Uuid::new_v4();
    let mut key_row =
        std::collections::BTreeMap::from([("deviceId".to_owned(), Value::Uuid(device))]);
    key_row.insert("publicKey".to_owned(), Value::Bytes(vec![7; 32]));
    key_row.insert("mechanism".to_owned(), text("jazz.wrap.hpke-x25519"));
    key_row.insert("version".to_owned(), Value::I64(1));
    key_row.insert("signingPublicKey".to_owned(), Value::Bytes(vec![8; 32]));
    key_row.insert("signingMechanism".to_owned(), text("jazz.sodium.sign"));
    key_row.insert("signingVersion".to_owned(), Value::I64(1));
    jazz::db::block_on(server.insert("__e2ee_device_keys", key_row, Default::default())).unwrap();
    jazz::db::block_on(server.insert(
        "__e2ee_account_roots",
        std::collections::BTreeMap::from([
            ("ledgerVersion".to_owned(), Value::I64(1)),
            ("generation".to_owned(), Value::I64(0)),
            (
                "accountId".to_owned(),
                Value::Uuid(account(0xc1).account_id().unwrap().0),
            ),
            ("deviceId".to_owned(), Value::Uuid(device)),
            ("epochId".to_owned(), Value::Uuid(uuid::Uuid::new_v4())),
            ("kind".to_owned(), text("app")),
        ]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &session.db);
    let refused = drive(
        &server,
        &[&session.db],
        session.client.ensure_account(&session.db),
    );
    assert!(
        matches!(
            refused,
            Err(jazz_e2ee_client::ClientError::Protocol(
                jazz_e2ee::protocol::ProtocolError::Intrinsic(_)
            ))
        ),
        "{refused:?}"
    );
    assert_eq!(session.client.kept_account_key_pairs(), None, "{refused:?}");
    assert_eq!(live_derived_sealing_key_pairs(), 0, "dropped, not kept");
}
