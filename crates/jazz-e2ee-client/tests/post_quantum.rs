//! Post-quantum keys through the client (`E2EE_PROTOCOL.md` §2.13): devices
//! publish their keys, recovery roots publish theirs after registration and
//! restore, and the host's recovery list says which roots did.

mod common;

use std::rc::Rc;

use common::*;
use jazz::db::Db;
use jazz::e2ee::EncryptionSettings;
use jazz::ids::AuthorSubject;
use jazz::query::{Query, col, eq, lit};
use jazz_e2ee::mechanisms::{key_seal, signature, xwing};
use jazz_e2ee::protocol::derive::RecoverySecret;
use jazz_e2ee::registry::Registry;
use jazz_e2ee_client::host::bridge::JsStore;
use jazz_e2ee_client::host::runtime;
use jazz_e2ee_client::{AccountStatus, E2eeClient, MemoryStore, PrivateStore};
use serde_json::json;

struct Device {
    client: Rc<E2eeClient>,
    db: Rc<Db>,
    _link: jazz::db::Upstream,
}

impl Device {
    fn open(
        server: &Db,
        who: AuthorSubject,
        store: Rc<dyn PrivateStore>,
        node: u8,
        settings: EncryptionSettings,
    ) -> Self {
        // The link negotiates the stage, as a current build's does.
        Self::open_over(
            server,
            who,
            store,
            node,
            settings,
            jazz::wire::FEATURE_ENCRYPTION_STAGE,
        )
    }

    /// [`Device::open`] over a link that negotiated `features`.
    fn open_over(
        server: &Db,
        who: AuthorSubject,
        store: Rc<dyn PrivateStore>,
        node: u8,
        settings: EncryptionSettings,
        features: jazz::wire::WireFeatures,
    ) -> Self {
        let client = jazz::db::block_on(E2eeClient::open(jazz_e2ee_client::ClientConfig {
            store,
            declarations: declarations_with(settings.clone()),
            account_id: account_id(who),
            registry: Registry::builtin(),
            random: Box::new(jazz_e2ee::OsRandom),
            device_account: None,
        }))
        .unwrap();
        let (db, link, _) =
            session_with_features(&client, server, who, &settings, node, None, features);
        Self {
            client: Rc::new(client),
            db: Rc::new(db),
            _link: link,
        }
    }

    fn id(&self) -> String {
        self.client.device().unwrap().id.clone()
    }

    fn status(&self, server: &Db, others: &[&Device]) -> AccountStatus {
        let mut dbs: Vec<&Db> = vec![&self.db];
        dbs.extend(others.iter().map(|device| &*device.db));
        drive(server, &dbs, self.client.ensure_account(&self.db)).unwrap()
    }

    /// The host's `recoveryList` answer.
    fn recovery_list(&self, server: &Db) -> serde_json::Value {
        let runtime = runtime::Encryption::new(
            runtime::Built {
                spaces: json!({}),
                client: Rc::clone(&self.client),
                reports: Rc::default(),
            },
            Rc::new(JsStore::default()),
            Rc::clone(&self.db),
        );
        drive(
            server,
            &[&self.db],
            runtime.call("recoveryList".to_owned(), json!({})),
        )
        .unwrap()
    }

    fn published(&self, device: &str) -> bool {
        self.client
            .with_account(|account| {
                account
                    .state
                    .device_keys(device)
                    .is_some_and(|keys| keys.is_published())
            })
            .unwrap()
    }
}

/// An authority as a current core runs one: it holds the app's stage
/// (`accept` here) from its start, and tells it to every link that
/// negotiated it.
fn current_core() -> Db {
    current_core_on(&EncryptionSettings::default())
}

/// [`current_core`] for an app on `settings`.
fn current_core_on(settings: &EncryptionSettings) -> Db {
    let server = secure_authority_with(settings, None);
    server.set_encryption_stage(jazz::db::EncryptionStage::Accept);
    server
}

/// `settings` on system policies 2, the first version that allows a
/// `rotate-keys` successor (protocol §2.13).
fn rotating(settings: EncryptionSettings) -> EncryptionSettings {
    EncryptionSettings {
        system_policies: 2,
        ..settings
    }
}

/// Settings whose allow-list has only the classical sealing and signing
/// mechanisms, as an app with an explicit allow-list from before this
/// version.
fn classical_only() -> EncryptionSettings {
    let mechanism =
        |m: jazz_e2ee::envelope::Mechanism<'_>| json!({ "id": m.id, "version": m.version });
    EncryptionSettings {
        allow_account_reset: false,
        mechanisms: Some(json!({
            "allowed": {
                "keySeal": [mechanism(key_seal::MECHANISM)],
                "signature": [mechanism(signature::MECHANISM)],
            }
        })),
        ..Default::default()
    }
}

/// Post-quantum key rows on the server for subjects of `kind`.
fn key_rows(server: &Db, kind: &str) -> usize {
    all(
        server,
        Query::from("__e2ee_commitments").filter(eq(col("subjectKind"), lit(text(kind)))),
    )
    .unwrap()
    .into_iter()
    .filter(|row| {
        [
            xwing::MECHANISM.id,
            jazz_e2ee::mechanisms::composite_signature::MECHANISM.id,
        ]
        .iter()
        .any(|mechanism| row.cell("mechanism") == Some(text(mechanism)))
    })
    .count()
}

/// Contract: a new device publishes both post-quantum keys with its request,
/// and they count; the authority accepts them. A runtime whose allow-list
/// leaves the mechanisms out publishes none and works as before.
///
/// ```text
/// alice's laptop ──request + key rows──► server ──bootstrap──► active, published
/// bob's laptop (classical allow-list) ──request──► server: no key rows
/// ```
#[test]
fn a_new_device_publishes_its_keys_with_its_request() {
    let server = current_core();
    let alice = account(0xb1);
    let laptop = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        1,
        EncryptionSettings::default(),
    );
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    assert_eq!(key_rows(&server, "device"), 2);
    assert!(laptop.published(&laptop.id()));

    let bob = account(0xb2);
    let old = Device::open(
        &server,
        bob,
        Rc::new(MemoryStore::new()),
        2,
        classical_only(),
    );
    assert_eq!(old.status(&server, &[]), AccountStatus::Active);
    assert_eq!(key_rows(&server, "device"), 2, "bob's device wrote none");
    assert!(!old.published(&old.id()));
}

/// Contract: a device that predates this version publishes its keys at its
/// next account read; a recovery root registered without keys gets them when
/// a device restores with it, and the host's recovery list says so.
///
/// ```text
/// laptop (classical) ──register root──► root, no key rows   list: postQuantum false
/// laptop (upgraded)  ──read──► its key rows
/// phone ──recover (secret)──► active; root key rows        list: postQuantum true
/// ```
#[test]
fn an_older_device_and_its_recovery_root_publish_their_keys_after_upgrade() {
    let server = current_core();
    let alice = account(0xb3);
    let store = MemoryStore::new();
    let secret = RecoverySecret::from_bytes([0x33; 32]);
    let old = Device::open(&server, alice, Rc::new(store.clone()), 1, classical_only());
    assert_eq!(old.status(&server, &[]), AccountStatus::Active);
    drive(
        &server,
        &[&old.db],
        old.client.register_recovery(&old.db, &secret),
    )
    .unwrap();
    old.status(&server, &[]);
    assert_eq!(key_rows(&server, "recovery-root"), 0);
    let listed = old.recovery_list(&server);
    assert_eq!(listed[0]["postQuantum"], json!(false), "{listed}");
    let id = old.id();
    drop(old);

    let laptop = Device::open(
        &server,
        alice,
        Rc::new(store),
        2,
        EncryptionSettings::default(),
    );
    assert_eq!(laptop.id(), id);
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    assert_eq!(key_rows(&server, "device"), 2);
    assert!(laptop.published(&id));

    let phone = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        3,
        EncryptionSettings::default(),
    );
    assert_eq!(
        phone.status(&server, &[&laptop]),
        AccountStatus::AwaitingApproval
    );
    let status = drive(
        &server,
        &[&phone.db, &laptop.db],
        phone.client.recover_device(&phone.db, &secret),
    )
    .unwrap();
    assert_eq!(status, AccountStatus::Active);
    assert_eq!(key_rows(&server, "recovery-root"), 2);
    let listed = phone.recovery_list(&server);
    assert_eq!(listed[0]["postQuantum"], json!(true), "{listed}");
}

/// Contract: registering a recovery root that is registered already, with a
/// delivery that opens, still publishes the root's keys when it has none:
/// finding the registration complete does not end the call before the keys.
///
/// ```text
/// laptop (classical) ──register root──► root + delivery, no key rows
/// laptop (upgraded)  ──register again──► root key rows    list: postQuantum true
///                    ──register again──► nothing more
/// ```
#[test]
fn registering_a_registered_root_without_keys_publishes_its_keys() {
    let server = current_core();
    let alice = account(0xb4);
    let store = MemoryStore::new();
    let secret = RecoverySecret::from_bytes([0x34; 32]);
    let old = Device::open(&server, alice, Rc::new(store.clone()), 1, classical_only());
    assert_eq!(old.status(&server, &[]), AccountStatus::Active);
    drive(
        &server,
        &[&old.db],
        old.client.register_recovery(&old.db, &secret),
    )
    .unwrap();
    assert_eq!(key_rows(&server, "recovery-root"), 0);
    drop(old);

    let laptop = Device::open(
        &server,
        alice,
        Rc::new(store),
        2,
        EncryptionSettings::default(),
    );
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    for _ in 0..2 {
        drive(
            &server,
            &[&laptop.db],
            laptop.client.register_recovery(&laptop.db, &secret),
        )
        .unwrap();
        assert_eq!(key_rows(&server, "recovery-root"), 2);
    }
    laptop.status(&server, &[]);
    let listed = laptop.recovery_list(&server);
    assert_eq!(listed.as_array().map(Vec::len), Some(1), "{listed}");
    assert_eq!(listed[0]["postQuantum"], json!(true), "{listed}");
}

/// Contract: a device account's start that finds its recovery root
/// registered, with a delivery that opens, still publishes the root's keys
/// when it has none: here the root was registered by the same device before
/// it had post-quantum keys.
///
/// ```text
/// lena's device (classical) ──start──► root + delivery, no root key rows
/// lena's device (upgraded)  ──start──► root key rows
///                           ──start──► nothing more
/// ```
#[test]
fn a_device_account_start_publishes_the_keys_of_a_root_registered_without_them() {
    let server = current_core();
    let (lena, secret) = device_account(0x5d);
    let store = MemoryStore::new();
    {
        let client = open_account(
            Rc::new(store.clone()),
            lena,
            classical_only(),
            Some(device_account(0x5d).1),
        );
        let (db, _link) = session(&client, &server, lena, &classical_only(), 1, None);
        assert_eq!(
            drive(&server, &[&db], client.start_device_account(&db, &secret)).unwrap(),
            AccountStatus::Active
        );
        assert_eq!(key_rows(&server, "recovery-root"), 0);
    }
    let client = open_account(
        Rc::new(store),
        lena,
        EncryptionSettings::default(),
        Some(device_account(0x5d).1),
    );
    let (db, _link) = session(
        &client,
        &server,
        lena,
        &EncryptionSettings::default(),
        1,
        None,
    );
    for _ in 0..2 {
        assert_eq!(
            drive(&server, &[&db], client.start_device_account(&db, &secret)).unwrap(),
            AccountStatus::Active
        );
        assert_eq!(key_rows(&server, "recovery-root"), 2);
    }
}

/// Contract: a device account's start registers its recovery root and
/// publishes the root's keys; starting again writes nothing more.
#[test]
fn a_device_account_start_publishes_its_root_keys() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let (lena, identity) = device_account(0x5c);
    let secret = RecoverySecret::from_bytes([0x5c; 32]);
    let client = open_account(
        Rc::new(MemoryStore::new()),
        lena,
        EncryptionSettings::default(),
        Some(identity),
    );
    let (db, _link) = session(
        &client,
        &server,
        lena,
        &EncryptionSettings::default(),
        1,
        None,
    );
    for _ in 0..2 {
        assert_eq!(
            drive(&server, &[&db], client.start_device_account(&db, &secret)).unwrap(),
            AccountStatus::Active
        );
        assert_eq!(key_rows(&server, "recovery-root"), 2);
    }
    let root = client
        .with_account(|account| account.state.recovery_roots[0].row.id.clone())
        .unwrap();
    assert!(
        client
            .with_account(|account| account
                .state
                .root_keys(&root)
                .is_some_and(|keys| keys.is_published()))
            .unwrap()
    );
}

impl Device {
    /// The mechanism of the account's current epoch sealing key record.
    fn account_key_mechanism(&self) -> String {
        self.client
            .with_account(|account| {
                let epoch = account.state.epoch_id();
                account
                    .public
                    .account_keys
                    .iter()
                    .find(|key| key.row.epoch_id == epoch)
                    .map(|key| key.row.mechanism.clone())
                    .unwrap()
            })
            .unwrap()
    }
}

/// Contract: no `rotate-keys` successor under `accept` (members on older
/// releases do not follow it), whether the core's host set it or the core
/// tells `accept` for want of one; once the core tells
/// `unpublished-only`, a published account moves its key to X-Wing in a new
/// epoch.
///
/// ```text
/// laptop ──bootstrap──► root epoch, X25519 account key, no successor
/// core ──stage: accept──► laptop: no successor
/// core ──stage: unpublished-only──► laptop ──rotate-keys──► epoch 2, X-Wing account key
/// ```
#[test]
fn the_account_moves_to_x_wing_once_the_core_tells_a_stricter_stage() {
    let server = secure_authority_with(&rotating(EncryptionSettings::default()), None);
    let alice = account(0xb4);
    let laptop = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        1,
        rotating(EncryptionSettings::default()),
    );
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    assert_eq!(count(&server, "__e2ee_account_successors"), 0);
    assert_eq!(laptop.account_key_mechanism(), key_seal::MECHANISM.id);

    server.set_encryption_stage(jazz::db::EncryptionStage::Accept);
    pump(&server, &laptop.db);
    assert_eq!(
        laptop.db.encryption_stage(),
        Some(jazz::db::EncryptionStage::Accept)
    );
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    laptop.status(&server, &[]);
    assert_eq!(count(&server, "__e2ee_account_successors"), 0);
    assert_eq!(laptop.account_key_mechanism(), key_seal::MECHANISM.id);

    let cut = server.accepted_through();
    server.set_encryption_stage(jazz::db::EncryptionStage::UnpublishedOnly { from: cut });
    pump(&server, &laptop.db);
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    laptop.status(&server, &[]);
    assert_eq!(count(&server, "__e2ee_account_successors"), 1);
    assert_eq!(laptop.account_key_mechanism(), xwing::MECHANISM.id);
}

/// Contract: on an app on system policies 1, the first release's, whose
/// rules allow no `rotate-keys` successor, a stricter stage moves nothing:
/// the client writes no successor, reports once that the app must move to
/// system policies 2, and keeps the device's post-quantum keys published.
/// The core refuses nothing, since nothing is sent. On version 2 the same
/// account moves ([`the_account_moves_to_x_wing_once_the_core_tells_a_stricter_stage`]).
///
/// ```text
/// laptop (policies 1) ──bootstrap──► root epoch, X25519 account key
/// core ──stage: unpublished-only──► laptop: no successor,
///      report post-quantum-rotation-needs-system-policies (1 → 2)
/// ```
#[test]
fn on_system_policies_1_the_account_reports_that_its_key_cannot_move() {
    use jazz_e2ee_client::Report;

    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = account(0xb5);
    let laptop = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        1,
        EncryptionSettings::default(),
    );
    let reports = Rc::new(std::cell::RefCell::new(Vec::new()));
    let seen = reports.clone();
    laptop
        .client
        .on_report(move |report| seen.borrow_mut().push(report.clone()));
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    assert_eq!(laptop.account_key_mechanism(), key_seal::MECHANISM.id);

    let cut = server.accepted_through();
    server.set_encryption_stage(jazz::db::EncryptionStage::UnpublishedOnly { from: cut });
    pump(&server, &laptop.db);
    for _ in 0..2 {
        assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
        laptop.client.flush_reports();
    }
    assert_eq!(count(&server, "__e2ee_account_successors"), 0);
    assert_eq!(laptop.account_key_mechanism(), key_seal::MECHANISM.id);
    assert!(
        laptop.published(&laptop.id()),
        "its device keys still count"
    );
    let reports = reports.borrow();
    let needs: Vec<_> = reports
        .iter()
        .filter(|report| {
            matches!(
                report,
                Report::PostQuantumRotationNeedsSystemPolicies { .. }
            )
        })
        .collect();
    assert_eq!(
        needs,
        [&Report::PostQuantumRotationNeedsSystemPolicies {
            version: 1,
            required: 2,
        }],
        "reported once"
    );
    assert!(
        !reports
            .iter()
            .any(|report| matches!(report, Report::PostQuantumKeysRefused { .. })),
        "{reports:?}"
    );
}

/// Contract: a core that predates the stage (its link did not negotiate
/// it) reads as `accept`, and gets no `rotate-keys` successor: its policy
/// may predate the action.
///
/// ```text
/// older core ◄── laptop ──bootstrap──► root epoch, X25519 account key, no successor
/// ```
#[test]
fn a_core_that_predates_the_stage_reads_as_accept() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let laptop = Device::open_over(
        &server,
        account(0xb9),
        Rc::new(MemoryStore::new()),
        1,
        EncryptionSettings::default(),
        jazz::wire::WireFeatures::default(),
    );
    assert_eq!(laptop.db.upstream_sends_encryption_stage(), Some(false));
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    laptop.status(&server, &[]);
    assert_eq!(count(&server, "__e2ee_account_successors"), 0);
    assert_eq!(laptop.account_key_mechanism(), key_seal::MECHANISM.id);
}

/// Contract: under `accept`, removing a device after both published moves
/// the account's key to X-Wing, and the new epoch publishes an X25519
/// sealing key record beside the X-Wing one, for members on older releases.
///
/// ```text
/// laptop, phone (published) ──► laptop removes phone
/// epoch 2: X-Wing record + X25519 record
/// ```
#[test]
fn an_accept_removal_publishes_both_account_keys() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    server.set_encryption_stage(jazz::db::EncryptionStage::Accept);
    let alice = account(0xb6);
    let laptop = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        1,
        EncryptionSettings::default(),
    );
    pump(&server, &laptop.db);
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    let phone = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        2,
        EncryptionSettings::default(),
    );
    pump(&server, &phone.db);
    assert_eq!(
        phone.status(&server, &[&laptop]),
        AccountStatus::AwaitingApproval
    );
    let both = [&*laptop.db, &*phone.db];
    let pending = drive(
        &server,
        &both,
        laptop.client.challenge_device(&laptop.db, &phone.id()),
    )
    .unwrap();
    let shown = drive(&server, &both, phone.client.answer_challenge(&phone.db)).unwrap();
    drive(
        &server,
        &both,
        laptop.client.approve_device(&laptop.db, &pending, &shown),
    )
    .unwrap();
    assert_eq!(phone.status(&server, &[&laptop]), AccountStatus::Active);
    laptop.status(&server, &[&phone]);
    assert!(laptop.published(&phone.id()));
    assert_eq!(count(&server, "__e2ee_account_successors"), 0);

    drive(
        &server,
        &[&laptop.db],
        laptop.client.remove_device(&laptop.db, &phone.id()),
    )
    .unwrap();
    laptop.status(&server, &[]);
    let mut mechanisms = laptop
        .client
        .with_account(|account| {
            let epoch = account.state.epoch_id();
            account
                .public
                .account_keys
                .iter()
                .filter(|key| key.row.epoch_id == epoch)
                .map(|key| key.row.mechanism.clone())
                .collect::<Vec<_>>()
        })
        .unwrap();
    mechanisms.sort();
    let mut expected = vec![
        key_seal::MECHANISM.id.to_owned(),
        xwing::MECHANISM.id.to_owned(),
    ];
    expected.sort();
    assert_eq!(mechanisms, expected);
    assert_eq!(count(&server, "__e2ee_account_successors"), 1);
}

/// Contract: under `refuse`, a new account's first epoch already has an
/// X-Wing account key, and no rotation follows.
#[test]
fn under_refuse_a_new_account_starts_with_an_x_wing_key() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let cut = server.accepted_through();
    server.set_encryption_stage(jazz::db::EncryptionStage::Refuse {
        unpublished_from: cut,
        from: cut,
    });
    let alice = account(0xb5);
    let laptop = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        1,
        EncryptionSettings::default(),
    );
    pump(&server, &laptop.db);
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    laptop.status(&server, &[]);
    assert_eq!(laptop.account_key_mechanism(), xwing::MECHANISM.id);
    assert_eq!(count(&server, "__e2ee_account_successors"), 0);
}

/// Contract: a write staged under one stage is not published under
/// another. A stage that reaches the client while it reads is taken, and
/// the write is staged again under it: a removal the core sets `refuse`
/// for while it is read seals the new epoch's account key to X-Wing
/// alone, as `refuse` does, not to both keys as `accept` does.
///
/// ```text
/// core (accept) ── laptop, phone active
/// core ──stage: refuse──✕ (not yet at the laptop)
/// laptop ──remove phone──► read under accept, stage arrives ──► staged again under refuse
/// ```
#[test]
fn a_stage_that_arrives_during_a_write_is_written_under() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    server.set_encryption_stage(jazz::db::EncryptionStage::Accept);
    let alice = account(0xb8);
    let laptop = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        1,
        EncryptionSettings::default(),
    );
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    let phone = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        2,
        EncryptionSettings::default(),
    );
    assert_eq!(
        phone.status(&server, &[&laptop]),
        AccountStatus::AwaitingApproval
    );
    approve_device(&server, &laptop, &phone);
    assert_eq!(phone.status(&server, &[&laptop]), AccountStatus::Active);
    laptop.status(&server, &[&phone]);

    let cut = server.accepted_through();
    server.set_encryption_stage(jazz::db::EncryptionStage::Refuse {
        unpublished_from: cut,
        from: cut,
    });
    // No pump: the laptop still holds `accept` when it starts the removal.
    assert_eq!(
        laptop.db.encryption_stage(),
        Some(jazz::db::EncryptionStage::Accept)
    );
    drive(
        &server,
        &[&laptop.db],
        laptop.client.remove_device(&laptop.db, &phone.id()),
    )
    .unwrap();
    laptop.status(&server, &[]);
    let mechanisms = laptop
        .client
        .with_account(|account| {
            let epoch = account.state.epoch_id();
            account
                .public
                .account_keys
                .iter()
                .filter(|key| key.row.epoch_id == epoch)
                .map(|key| key.row.mechanism.clone())
                .collect::<Vec<_>>()
        })
        .unwrap();
    assert_eq!(mechanisms, [xwing::MECHANISM.id]);
    // The removal's own epoch: no `rotate-keys` had to follow it.
    assert_eq!(count(&server, "__e2ee_account_successors"), 1);
}

/// Contract: under `refuse`, a new device account starts: its first device
/// seals the account key to its own X-Wing key, and its recovery root
/// publishes its keys in its registration, whose delivery is X-Wing.
///
/// ```text
/// core ──stage: refuse──► lena's first device
/// lena ──start (secret)──► root epoch (X-Wing key) + root, root keys, X-Wing delivery
/// ```
#[test]
fn under_refuse_a_new_device_account_starts() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let cut = server.accepted_through();
    server.set_encryption_stage(jazz::db::EncryptionStage::Refuse {
        unpublished_from: cut,
        from: cut,
    });
    let (lena, identity) = device_account(0x5d);
    let secret = RecoverySecret::from_bytes([0x5d; 32]);
    let client = open_account(
        Rc::new(MemoryStore::new()),
        lena,
        EncryptionSettings::default(),
        Some(identity),
    );
    let (db, _link, _) = session_with_features(
        &client,
        &server,
        lena,
        &EncryptionSettings::default(),
        1,
        None,
        jazz::wire::FEATURE_ENCRYPTION_STAGE,
    );
    pump(&server, &db);
    assert_eq!(
        drive(&server, &[&db], client.start_device_account(&db, &secret)).unwrap(),
        AccountStatus::Active
    );
    assert_eq!(key_rows(&server, "recovery-root"), 2);
    let deliveries = all(&server, Query::from("__e2ee_recovery_deliveries")).unwrap();
    assert_eq!(deliveries.len(), 1);
    let Some(jazz::records::Value::Bytes(envelope)) = deliveries[0].cell("envelope") else {
        panic!("a delivery envelope");
    };
    assert!(jazz_e2ee::envelope::decode(xwing::MECHANISM, &envelope).is_ok());
}

/// Contract: a key row for a device that does not count (here, one with a
/// zero signature, which any session of the account may write) does not stop
/// the device publishing its own keys, and the account then moves to X-Wing.
///
/// ```text
/// old device ──zero-signature X-Wing row for itself──► server (does not count)
/// laptop (same device, upgraded) ──read──► its own key rows ──► published
/// stage unpublished-only ──► rotate-keys successor, account key X-Wing
/// ```
#[test]
fn a_key_row_that_does_not_count_does_not_stop_a_device_publishing() {
    let server = current_core_on(&rotating(EncryptionSettings::default()));
    let alice = account(0xc7);
    let store = MemoryStore::new();
    let old = Device::open(
        &server,
        alice,
        Rc::new(store.clone()),
        1,
        rotating(classical_only()),
    );
    assert_eq!(old.status(&server, &[]), AccountStatus::Active);
    let id = old.id();
    let row = std::collections::BTreeMap::from([
        (
            "accountId".to_owned(),
            jazz::records::Value::Uuid(uuid::Uuid::parse_str(&account_id(alice)).unwrap()),
        ),
        ("subjectKind".to_owned(), text("device")),
        (
            "subjectId".to_owned(),
            jazz::records::Value::Uuid(uuid::Uuid::parse_str(&id).unwrap()),
        ),
        ("mechanism".to_owned(), text(xwing::MECHANISM.id)),
        ("version".to_owned(), jazz::records::Value::I64(1)),
        (
            "commitment".to_owned(),
            jazz::records::Value::Bytes(vec![0u8; 1216]),
        ),
        (
            "signature".to_owned(),
            jazz::records::Value::Bytes(vec![0u8; 64]),
        ),
    ]);
    jazz::db::block_on(old.db.insert("__e2ee_commitments", row, Default::default())).unwrap();
    pump(&server, &old.db);
    drop(old);

    let laptop = Device::open(
        &server,
        alice,
        Rc::new(store),
        2,
        rotating(EncryptionSettings::default()),
    );
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    laptop.status(&server, &[]);
    let cut = server.accepted_through();
    server.set_encryption_stage(jazz::db::EncryptionStage::UnpublishedOnly { from: cut });
    pump(&server, &laptop.db);
    laptop.status(&server, &[]);
    laptop.status(&server, &[]);
    assert!(laptop.published(&id), "the device publishes its own keys");
    assert_eq!(
        key_rows(&server, "device"),
        3,
        "the zero-signature row and its own two"
    );
    assert_eq!(count(&server, "__e2ee_account_successors"), 1);
    assert_eq!(laptop.account_key_mechanism(), xwing::MECHANISM.id);
}

/// Contract: when the post-quantum keys that count for a device are not the
/// ones it derives (rows signed with its classical key, but carrying other
/// keys), the device reports a `post-quantum-key-mismatch` for each
/// mechanism, once, and writes no rows of its own over them (the first valid
/// row counts).
///
/// ```text
/// old device ──key rows of foreign keys, signed by its classical key──► server (count)
/// laptop (same device, upgraded) ──read, read──► 2 mismatch reports, no rows of its own
/// ```
#[test]
fn a_counting_key_that_is_not_the_devices_own_is_reported() {
    use jazz_e2ee::protocol::account::build::{self, AccountWriter, LocalDevice};
    use jazz_e2ee::protocol::domain::AppDomain;
    use jazz_e2ee::protocol::post_quantum::{PostQuantumKeys, SEALING, SIGNING};
    use jazz_e2ee::protocol::records::roster::SubjectKind;
    use jazz_e2ee_client::Report;

    let server = current_core();
    let alice = account(0xc8);
    let store = MemoryStore::new();
    let old = Device::open(&server, alice, Rc::new(store.clone()), 1, classical_only());
    assert_eq!(old.status(&server, &[]), AccountStatus::Active);
    let id = old.id();
    let signing = old.client.device().unwrap().signing.clone();
    let generation = old
        .client
        .with_account(|account| account.state.generation)
        .unwrap();

    let registry = Registry::builtin();
    let config = jazz_e2ee::agility::MechanismConfig::default();
    let domain = AppDomain::new(
        &app_id().as_object_id().uuid().to_string(),
        Some(ENVIRONMENT),
    )
    .unwrap();
    let account = account_id(alice);
    let writer = AccountWriter {
        account_secret_root_id: None,
        suite: registry.select(&config).unwrap(),
        registry: &registry,
        domain: &domain,
        account_id: &account,
    };
    let other = LocalDevice::generate(
        &writer.suite,
        &registry,
        &domain.account(&account).unwrap(),
        &mut jazz_e2ee::OsRandom,
    )
    .unwrap();
    let foreign = PostQuantumKeys::for_device(&other.signing)
        .unwrap()
        .unwrap();
    let rows = build::post_quantum_key_rows(
        &writer,
        generation,
        SubjectKind::Device,
        &id,
        &signing,
        &foreign,
        &[SEALING, SIGNING],
        &mut jazz_e2ee::OsRandom,
    )
    .unwrap();
    let uuid = |id: &str| jazz::records::Value::Uuid(uuid::Uuid::parse_str(id).unwrap());
    for row in rows {
        let cells = std::collections::BTreeMap::from([
            ("accountId".to_owned(), uuid(&row.account_id)),
            ("subjectKind".to_owned(), text(row.subject_kind.as_str())),
            ("subjectId".to_owned(), uuid(&row.subject_id)),
            ("mechanism".to_owned(), text(&row.mechanism)),
            (
                "version".to_owned(),
                jazz::records::Value::I64(i64::from(row.version)),
            ),
            (
                "commitment".to_owned(),
                jazz::records::Value::Bytes(row.commitment),
            ),
            (
                "signature".to_owned(),
                jazz::records::Value::Bytes(row.signature),
            ),
        ]);
        let options = jazz::db::InsertOptions {
            row_id: Some(jazz::ids::RowUuid(uuid::Uuid::parse_str(&row.id).unwrap())),
            ..Default::default()
        };
        jazz::db::block_on(old.db.insert("__e2ee_commitments", cells, options)).unwrap();
    }
    pump(&server, &old.db);
    old.status(&server, &[]);
    assert!(old.published(&id), "the foreign keys count");
    drop(old);

    let laptop = Device::open(
        &server,
        alice,
        Rc::new(store),
        2,
        EncryptionSettings::default(),
    );
    let reports = Rc::new(std::cell::RefCell::new(Vec::new()));
    let events = reports.clone();
    laptop.client.on_report(move |report| {
        if matches!(report, Report::PostQuantumKeyMismatch { .. }) {
            events.borrow_mut().push(report.clone());
        }
    });
    for _ in 0..2 {
        assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
        laptop.client.flush_reports();
    }
    assert_eq!(key_rows(&server, "device"), 2, "it writes none of its own");
    let mismatch = |mechanism: &str| Report::PostQuantumKeyMismatch {
        subject_kind: SubjectKind::Device,
        subject_id: id.clone(),
        mechanism: mechanism.to_owned(),
    };
    assert_eq!(
        &*reports.borrow(),
        &[mismatch(SEALING.id), mismatch(SIGNING.id)]
    );
}

/// Contract: under `refuse`, a device that had not published its keys
/// before the cut is frozen: it reports `device-frozen` once, so the app can
/// say so, and writes no key rows that would never count. The core's key
/// counts show it unpublished but not unverified, even with a post-quantum
/// key row for it after the cut.
///
/// ```text
/// old device (classical) ──enrol──► server
/// stage refuse ──► laptop (same device, upgraded) ──read, read──► one device-frozen, no key rows
/// X-Wing row for it after the cut ──► counts (1, 0, 0)
/// ```
#[test]
fn a_frozen_device_reports_it() {
    use jazz_e2ee_client::Report;

    let server = current_core();
    let alice = account(0xc9);
    let store = MemoryStore::new();
    let old = Device::open(&server, alice, Rc::new(store.clone()), 1, classical_only());
    assert_eq!(old.status(&server, &[]), AccountStatus::Active);
    let id = old.id();
    drop(old);
    let cut = server.accepted_through();
    server.set_encryption_stage(jazz::db::EncryptionStage::Refuse {
        unpublished_from: cut,
        from: cut,
    });

    let laptop = Device::open(
        &server,
        alice,
        Rc::new(store),
        2,
        EncryptionSettings::default(),
    );
    let reports = Rc::new(std::cell::RefCell::new(Vec::new()));
    let events = reports.clone();
    laptop.client.on_report(move |report| {
        if matches!(report, Report::DeviceFrozen { .. }) {
            events.borrow_mut().push(report.clone());
        }
    });
    for _ in 0..2 {
        assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
        laptop.client.flush_reports();
    }
    assert_eq!(key_rows(&server, "device"), 0);
    assert_eq!(
        count(&server, "__e2ee_account_successors"),
        0,
        "it writes no rotation its signature would not count on"
    );
    assert_eq!(
        &*reports.borrow(),
        &[Report::DeviceFrozen {
            device_id: id.clone()
        }]
    );

    // A post-quantum key row for it after the cut never counts, as the
    // device is frozen: the core's counts show it unpublished, and not
    // unverified (that is for rows that should have counted).
    let row = std::collections::BTreeMap::from([
        (
            "accountId".to_owned(),
            jazz::records::Value::Uuid(uuid::Uuid::parse_str(&account_id(alice)).unwrap()),
        ),
        ("subjectKind".to_owned(), text("device")),
        (
            "subjectId".to_owned(),
            jazz::records::Value::Uuid(uuid::Uuid::parse_str(&id).unwrap()),
        ),
        ("mechanism".to_owned(), text(xwing::MECHANISM.id)),
        ("version".to_owned(), jazz::records::Value::I64(1)),
        (
            "commitment".to_owned(),
            jazz::records::Value::Bytes(vec![0u8; 1216]),
        ),
        (
            "signature".to_owned(),
            jazz::records::Value::Bytes(vec![0u8; 64]),
        ),
    ]);
    jazz::db::block_on(
        laptop
            .db
            .insert("__e2ee_commitments", row, Default::default()),
    )
    .unwrap();
    pump(&server, &laptop.db);
    assert_eq!(key_rows(&server, "device"), 1);
    let counts = jazz_server::portable::encryption_key_counts::device_key_counts(
        &server,
        &app_id().as_object_id().uuid().to_string(),
        ENVIRONMENT,
        &jazz_server::portable::encryption_settings::EncryptionSettings {
            classical_keys: jazz_server::portable::encryption_settings::ClassicalKeys::Refuse,
            unpublished_from: Some(cut),
            refuse_from: Some(cut),
            earlier: Vec::new(),
        },
    )
    .unwrap();
    assert_eq!(
        (counts.total, counts.published, counts.unverified),
        (1, 0, 0),
        "the frozen device is unpublished, not unverified"
    );
}

/// A frozen device is left out of the next rotation another device writes:
/// it then finds it is no longer active and enrols again as a new device.
///
/// ```text
/// laptop (post-quantum) + desk (classical, approved) ──► stage refuse
/// laptop ──read──► rotate-keys without desk ──► desk (updated) ──read──► reenrolled
/// ```
#[test]
fn a_frozen_device_is_rotated_out_and_enrols_again() {
    let server = current_core_on(&rotating(EncryptionSettings::default()));
    let alice = account(0xca);
    let open = |store: MemoryStore, node: u8, settings: EncryptionSettings| {
        let device = Device::open(&server, alice, Rc::new(store), node, settings);
        pump(&server, &device.db);
        device
    };
    let laptop = open(
        MemoryStore::new(),
        1,
        rotating(EncryptionSettings::default()),
    );
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    let desk_store = MemoryStore::new();
    let old_desk = open(desk_store.clone(), 2, rotating(classical_only()));
    old_desk.status(&server, &[&laptop]);
    approve_device(&server, &laptop, &old_desk);
    assert_eq!(old_desk.status(&server, &[&laptop]), AccountStatus::Active);
    let frozen = old_desk.id();
    drop(old_desk);
    let cut = server.accepted_through();
    server.set_encryption_stage(jazz::db::EncryptionStage::Refuse {
        unpublished_from: cut,
        from: cut,
    });

    pump(&server, &laptop.db);
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    assert_eq!(
        laptop
            .client
            .with_account(|account| account.state.is_active(&frozen)),
        Some(false),
        "the laptop's rotation leaves the frozen desk out"
    );
    // The desk, updated, finds it is no longer active and enrols again.
    let desk = open(desk_store, 3, rotating(EncryptionSettings::default()));
    assert_eq!(desk.status(&server, &[&laptop]), AccountStatus::Reenrolled);
    assert_ne!(desk.id(), frozen, "it enrols again as a new device");
}

/// Approves `device` from `approver`, the challenge, answer and approval.
fn approve_device(server: &Db, approver: &Device, device: &Device) {
    let both = [&*approver.db, &*device.db];
    let pending = drive(
        server,
        &both,
        approver.client.challenge_device(&approver.db, &device.id()),
    )
    .unwrap();
    let shown = drive(server, &both, device.client.answer_challenge(&device.db)).unwrap();
    drive(
        server,
        &both,
        approver
            .client
            .approve_device(&approver.db, &pending, &shown),
    )
    .unwrap();
    assert_eq!(device.status(server, &[approver]), AccountStatus::Active);
}

/// The core's `encryption-key-counts` over `server`'s rows, verified under
/// `environment`: `(total, published, unverified)`.
fn key_counts(server: &Db, environment: &str) -> (u64, u64, u64) {
    let counts = jazz_server::portable::encryption_key_counts::device_key_counts(
        server,
        &app_id().as_object_id().uuid().to_string(),
        environment,
        &Default::default(),
    )
    .unwrap();
    (counts.total, counts.published, counts.unverified)
}

/// Contract: the core's key counts are verified. A device removed by a
/// verified successor is not counted; a key row its device did not sign
/// (here forged by a session of the account, with a zero signature) does not
/// make it published, and counts it as unverified. Under another environment
/// label than the clients sign with, nothing an approval or a key row signs
/// verifies: only the root's device is active in the replay, and it is
/// unpublished and unverified, so `unpublished` is never 0.
///
/// ```text
/// laptop, phone (publish) · tablet, desk (classical) ── laptop removes tablet
/// desk's account ──forged X-Wing and composite rows for desk──► server
/// counts under "test": 3 devices, 2 published, 1 unverified
/// counts under "prod": 1 device (laptop, the root's), 0 published, 1 unverified
/// ```
#[test]
fn the_cores_key_counts_are_verified() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    server.set_encryption_stage(jazz::db::EncryptionStage::Accept);
    let alice = account(0xca);
    let open = |node: u8, settings: EncryptionSettings| {
        let device = Device::open(&server, alice, Rc::new(MemoryStore::new()), node, settings);
        pump(&server, &device.db);
        device
    };
    let laptop = open(1, EncryptionSettings::default());
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    let phone = open(2, EncryptionSettings::default());
    phone.status(&server, &[&laptop]);
    approve_device(&server, &laptop, &phone);
    let tablet = open(3, classical_only());
    tablet.status(&server, &[&laptop]);
    approve_device(&server, &laptop, &tablet);
    let desk = open(4, classical_only());
    desk.status(&server, &[&laptop]);
    approve_device(&server, &laptop, &desk);
    assert_eq!(key_counts(&server, ENVIRONMENT), (4, 2, 0));

    drive(
        &server,
        &[&laptop.db],
        laptop.client.remove_device(&laptop.db, &tablet.id()),
    )
    .unwrap();
    laptop.status(&server, &[]);
    pump(&server, &laptop.db);
    assert_eq!(
        key_counts(&server, ENVIRONMENT),
        (3, 2, 0),
        "the removed tablet is not counted"
    );

    let uuid = |id: &str| jazz::records::Value::Uuid(uuid::Uuid::parse_str(id).unwrap());
    for (mechanism, length) in [
        (xwing::MECHANISM.id, 1216),
        (
            jazz_e2ee::mechanisms::composite_signature::MECHANISM.id,
            1984,
        ),
    ] {
        let row = std::collections::BTreeMap::from([
            ("accountId".to_owned(), uuid(&account_id(alice))),
            ("subjectKind".to_owned(), text("device")),
            ("subjectId".to_owned(), uuid(&desk.id())),
            ("mechanism".to_owned(), text(mechanism)),
            ("version".to_owned(), jazz::records::Value::I64(1)),
            (
                "commitment".to_owned(),
                jazz::records::Value::Bytes(vec![0u8; length]),
            ),
            (
                "signature".to_owned(),
                jazz::records::Value::Bytes(vec![0u8; 64]),
            ),
        ]);
        jazz::db::block_on(
            desk.db
                .insert("__e2ee_commitments", row, Default::default()),
        )
        .unwrap();
    }
    pump(&server, &desk.db);
    assert_eq!(
        key_counts(&server, ENVIRONMENT),
        (3, 2, 1),
        "the forged rows publish nothing, and show desk as unverified"
    );
    assert_eq!(
        key_counts(&server, "prod"),
        (1, 0, 1),
        "under another label no approval or key row verifies"
    );
}

/// Contract: the core's key counts judge each key row under the stage in
/// force where it was accepted. A device enrolled before a `refuse` cut that
/// publishes after it is not published, and stays so once the stage is
/// lowered to `accept`, while `refuse` holds for the rows accepted under it.
///
/// ```text
/// laptop (publishes) · tablet (classical) ── refuse cut ── tablet upgrades, publishes
/// counts under refuse: 1 of 2 published
/// counts under accept, lowered from refuse after the rows: 1 of 2 published
/// counts under accept, never stricter: 2 of 2 published
/// ```
#[test]
fn the_cores_key_counts_judge_rows_under_the_stage_they_were_accepted_under() {
    use jazz_server::portable::encryption_settings::{ClassicalKeys, EncryptionSettings};

    let server = secure_authority_with(&jazz::e2ee::EncryptionSettings::default(), None);
    // The clients write as under accept; the counts are asked under the
    // settings below.
    server.set_encryption_stage(jazz::db::EncryptionStage::Accept);
    let alice = account(0xcb);
    let laptop = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        1,
        jazz::e2ee::EncryptionSettings::default(),
    );
    pump(&server, &laptop.db);
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    let store = MemoryStore::new();
    let tablet = Device::open(&server, alice, Rc::new(store.clone()), 2, classical_only());
    pump(&server, &tablet.db);
    tablet.status(&server, &[&laptop]);
    approve_device(&server, &laptop, &tablet);
    let tablet_id = tablet.id();
    drop(tablet);
    let cut = server.accepted_through();

    let upgraded = Device::open(
        &server,
        alice,
        Rc::new(store),
        3,
        jazz::e2ee::EncryptionSettings::default(),
    );
    upgraded.status(&server, &[&laptop]);
    upgraded.status(&server, &[&laptop]);
    assert!(
        upgraded.published(&tablet_id),
        "the tablet published under accept"
    );
    let lowered_at = server.accepted_through();

    let counts = |settings: &EncryptionSettings| {
        let counts = jazz_server::portable::encryption_key_counts::device_key_counts(
            &server,
            &app_id().as_object_id().uuid().to_string(),
            ENVIRONMENT,
            settings,
        )
        .unwrap();
        (counts.total, counts.published)
    };
    let refuse = EncryptionSettings {
        classical_keys: ClassicalKeys::Refuse,
        unpublished_from: Some(cut),
        refuse_from: Some(cut),
        earlier: Vec::new(),
    };
    assert_eq!(counts(&refuse), (2, 1), "the tablet is frozen under refuse");
    let lowered = EncryptionSettings {
        classical_keys: ClassicalKeys::Accept,
        unpublished_from: Some(cut),
        refuse_from: Some(cut),
        earlier: vec![jazz::protocol::EarlierEncryptionStage {
            stage: refuse.stage(),
            through: lowered_at,
        }],
    };
    assert_eq!(
        counts(&lowered),
        (2, 1),
        "rows accepted under refuse keep its rules"
    );
    assert_eq!(counts(&EncryptionSettings::default()), (2, 2));
}

/// `future` driven as [`drive`] does, with `server` locking its stage as a
/// core's runtime does (E2EE §2.13 "Default stage"): after every server tick
/// that accepted rows, while none is stored, the first E2EE row locks
/// `refuse` in with its cuts at the accepted position then. Returns once
/// locked or done.
fn drive_locking<T>(
    server: &Db,
    clients: &[&Db],
    future: impl std::future::Future<Output = T>,
) -> T {
    use jazz_server::portable::encryption_settings::lock_at_first_row;
    let mut future = std::pin::pin!(future);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut checked = server.accepted_through();
    for _ in 0..2_000 {
        if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }
        for client in clients {
            jazz::db::block_on(client.tick()).unwrap();
        }
        jazz::db::block_on(server.tick()).unwrap();
        if server.encryption_stages().is_none() && server.accepted_through() != checked {
            checked = server.accepted_through();
            if let Some(settings) = lock_at_first_row(server).unwrap() {
                server.set_encryption_stages(settings.stages());
            }
        }
    }
    panic!("the operation did not finish within 2,000 turns");
}

/// Contract (§2.13 "Default stage"): a new app's stage locks at `refuse` on
/// the first E2EE row, and the first user is not frozen, wherever in its
/// bootstrap the lock falls: its device publishes with its request, so its
/// keys count before any record that needs them, it keeps writing key
/// records and approvals, and a second device it approves after the lock
/// publishes and counts too. Locked after the whole bootstrap, the account
/// key was classical, and the upgrade rotation moves it to X-Wing; locked
/// on the first row mid-bootstrap, the client stages the rest under
/// `refuse` and the root is X-Wing already. The account ends X-Wing either
/// way.
///
/// ```text
/// core (provisional: tells accept) ◄── laptop ──bootstrap──► first row: lock refuse
/// laptop ──(rotate-keys)──► X-Wing account key
/// phone ──request + key rows──► laptop approves ──► both published, none frozen
/// ```
#[test]
fn the_first_user_keeps_writing_after_the_stage_locks_mid_bootstrap() {
    the_first_user_keeps_writing_after_the_lock(true);
}

#[test]
fn the_first_user_keeps_writing_after_the_stage_locks_after_bootstrap() {
    the_first_user_keeps_writing_after_the_lock(false);
}

fn the_first_user_keeps_writing_after_the_lock(mid_bootstrap: bool) {
    use jazz_e2ee_client::Report;
    use jazz_server::portable::encryption_settings::lock_at_first_row;

    let server = secure_authority_with(&rotating(EncryptionSettings::default()), None);
    assert_eq!(server.encryption_stages(), None, "provisional");
    let alice = account(if mid_bootstrap { 0xd1 } else { 0xd2 });
    let laptop = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        1,
        rotating(EncryptionSettings::default()),
    );
    let frozen = Rc::new(std::cell::RefCell::new(Vec::new()));
    let events = frozen.clone();
    laptop.client.on_report(move |report| {
        if matches!(report, Report::DeviceFrozen { .. }) {
            events.borrow_mut().push(report.clone());
        }
    });
    let bootstrap = laptop.client.ensure_account(&laptop.db);
    let status = if mid_bootstrap {
        drive_locking(&server, &[&laptop.db], bootstrap)
    } else {
        let status = drive(&server, &[&laptop.db], bootstrap);
        assert_eq!(server.encryption_stages(), None, "no tick has locked yet");
        let settings = lock_at_first_row(&server).unwrap().expect("rows held");
        server.set_encryption_stages(settings.stages());
        status
    };
    assert_eq!(status.unwrap(), AccountStatus::Active);
    let Some(jazz::protocol::EncryptionStages {
        current: jazz::db::EncryptionStage::Refuse { from: cut, .. },
        ..
    }) = server.encryption_stages()
    else {
        panic!(
            "the first row locked refuse: {:?}",
            server.encryption_stages()
        );
    };
    pump(&server, &laptop.db);
    assert_eq!(
        laptop.db.encryption_stage(),
        Some(jazz::db::EncryptionStage::Refuse {
            unpublished_from: cut,
            from: cut,
        })
    );
    assert!(laptop.published(&laptop.id()), "published before the cut");

    // Key records after the lock: the upgrade rotation where the account
    // key was classical.
    for _ in 0..2 {
        assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
        laptop.client.flush_reports();
    }
    assert_eq!(laptop.account_key_mechanism(), xwing::MECHANISM.id);
    if !mid_bootstrap {
        assert_eq!(count(&server, "__e2ee_account_successors"), 1);
    }

    // An approval after the lock, of a device enrolled after it.
    let before_phone = server.accepted_through();
    assert!(before_phone > cut || mid_bootstrap);
    let phone = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        2,
        rotating(EncryptionSettings::default()),
    );
    phone.status(&server, &[&laptop]);
    approve_device(&server, &laptop, &phone);
    assert!(server.accepted_through() > cut);
    laptop.status(&server, &[&phone]);
    laptop.client.flush_reports();
    assert!(laptop.published(&laptop.id()));
    assert!(laptop.published(&phone.id()));
    assert!(phone.published(&laptop.id()));
    assert!(phone.published(&phone.id()));
    assert!(frozen.borrow().is_empty(), "{:?}", frozen.borrow());

    let counts = jazz_server::portable::encryption_key_counts::device_key_counts(
        &server,
        &app_id().as_object_id().uuid().to_string(),
        ENVIRONMENT,
        &jazz_server::portable::encryption_settings::EncryptionSettings {
            classical_keys: jazz_server::portable::encryption_settings::ClassicalKeys::Refuse,
            unpublished_from: Some(cut),
            refuse_from: Some(cut),
            earlier: Vec::new(),
        },
    )
    .unwrap();
    assert_eq!((counts.total, counts.published), (2, 2));
}

/// Regression: a row for a device's key, written by any session of its
/// account but not counting (a bad signature), does not stop the device
/// publishing its own.
#[test]
fn a_bogus_key_row_does_not_block_publishing() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let alice = account(0xc7);
    let store = MemoryStore::new();
    let old = Device::open(&server, alice, Rc::new(store.clone()), 1, classical_only());
    assert_eq!(old.status(&server, &[]), AccountStatus::Active);
    let id = old.id();
    let row = std::collections::BTreeMap::from([
        (
            "accountId".to_owned(),
            jazz::records::Value::Uuid(uuid::Uuid::parse_str(&account_id(alice)).unwrap()),
        ),
        ("subjectKind".to_owned(), text("device")),
        (
            "subjectId".to_owned(),
            jazz::records::Value::Uuid(uuid::Uuid::parse_str(&id).unwrap()),
        ),
        ("mechanism".to_owned(), text(xwing::MECHANISM.id)),
        ("version".to_owned(), jazz::records::Value::I64(1)),
        (
            "commitment".to_owned(),
            jazz::records::Value::Bytes(vec![0u8; 1216]),
        ),
        (
            "signature".to_owned(),
            jazz::records::Value::Bytes(vec![0u8; 64]),
        ),
    ]);
    jazz::db::block_on(old.db.insert("__e2ee_commitments", row, Default::default())).unwrap();
    pump(&server, &old.db);
    drop(old);

    let laptop = Device::open(
        &server,
        alice,
        Rc::new(store),
        2,
        EncryptionSettings::default(),
    );
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    laptop.status(&server, &[]);
    let cut = server.accepted_through();
    server.set_encryption_stage(jazz::db::EncryptionStage::UnpublishedOnly { from: cut });
    pump(&server, &laptop.db);
    laptop.status(&server, &[]);
    laptop.status(&server, &[]);
    assert!(
        laptop.published(&id),
        "the device never publishes its own keys"
    );
}

/// Regression: a device never approved (only the account's sign-in) writes
/// a public approval of itself, then signs a `remove-device` successor for
/// an unpublished device. Replay counts neither, so the core's key counts
/// still show the unpublished device.
#[test]
fn an_unapproved_device_cannot_hide_an_unpublished_one_from_key_counts() {
    use jazz::db::InsertOptions;
    use jazz::ids::RowUuid;
    use jazz::records::Value;
    use jazz::tools::OpenTransactionId;
    use jazz_e2ee::protocol::domain::AppDomain;
    use jazz_e2ee::protocol::json;
    use jazz_e2ee::protocol::records::account::{
        AccountAction, AccountSuccessorColumns, PublicAccountSuccessor,
    };

    let server = secure_authority_with(&EncryptionSettings::default(), None);
    server.set_encryption_stage(jazz::db::EncryptionStage::Accept);
    let alice = account(0xd1);
    let open = |node: u8, settings: EncryptionSettings| {
        let device = Device::open(&server, alice, Rc::new(MemoryStore::new()), node, settings);
        pump(&server, &device.db);
        device
    };
    let laptop = open(1, EncryptionSettings::default());
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    let desk = open(2, classical_only());
    desk.status(&server, &[&laptop]);
    approve_device(&server, &laptop, &desk);
    assert_eq!(
        key_counts(&server, ENVIRONMENT),
        (2, 1, 0),
        "desk is unpublished"
    );

    let mallory = open(3, EncryptionSettings::default());
    assert_eq!(
        mallory.status(&server, &[&laptop]),
        AccountStatus::AwaitingApproval
    );
    let me = mallory.id();
    let epoch = laptop
        .client
        .with_account(|account| account.state.epoch_id().to_owned())
        .unwrap();
    let uuid = |id: &str| Value::Uuid(uuid::Uuid::parse_str(id).unwrap());
    let bytes = |b: Vec<u8>| Value::Bytes(b);
    let new_id = || uuid::Uuid::new_v4().to_string();
    /// Rows to commit: `(table, id, cells)`.
    type Rows<'a> = Vec<(&'a str, String, Vec<(&'a str, Value)>)>;
    let commit = |rows: Rows<'_>| {
        let db = &mallory.db;
        let tx = OpenTransactionId::new();
        jazz::db::block_on(db.begin_serializable(tx)).unwrap();
        for (table, id, cells) in rows {
            let cells: std::collections::BTreeMap<String, Value> =
                cells.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
            jazz::db::block_on(db.tx_ref(tx).insert(
                table,
                cells,
                InsertOptions {
                    row_id: Some(RowUuid(uuid::Uuid::parse_str(&id).unwrap())),
                    ..Default::default()
                },
            ))
            .unwrap();
        }
        jazz::db::block_on(db.commit_serializable_handle(tx)).unwrap();
        pump(&server, db);
    };
    let account = account_id(alice);
    // Mallory's own challenge, then a private and public approval of itself.
    let challenge = new_id();
    commit(vec![(
        "__e2ee_device_challenges",
        challenge.clone(),
        vec![
            ("deviceId", uuid(&me)),
            ("epochId", uuid(&epoch)),
            ("envelope", bytes(vec![1])),
            ("nonce", bytes(vec![1])),
            ("signerId", uuid(&me)),
            ("signature", bytes(vec![1])),
        ],
    )]);
    let approval = new_id();
    commit(vec![
        (
            "__e2ee_device_approvals",
            approval.clone(),
            vec![
                ("challengeId", uuid(&challenge)),
                ("signerId", uuid(&me)),
                ("verification", bytes(vec![1])),
                ("signature", bytes(vec![1])),
            ],
        ),
        (
            "__e2ee_public_device_approvals",
            approval.clone(),
            vec![
                ("accountId", uuid(&account)),
                ("epochId", uuid(&epoch)),
                ("deviceId", uuid(&me)),
                ("signerId", uuid(&me)),
                ("signature", bytes(vec![1])),
            ],
        ),
    ]);
    // A remove-device successor of the current epoch, signed by Mallory.
    let id = new_id();
    let columns = AccountSuccessorColumns {
        id: id.clone(),
        account_id: account.clone(),
        predecessor: epoch.clone(),
        epoch_id: new_id(),
        signer_id: me.clone(),
        action: AccountAction::RemoveDevice,
        removed_device_id: Some(desk.id()),
        retired_recovery_root_ids: json::encode_root_id_list(Vec::<String>::new()).unwrap(),
        membership: json::encode_id_list([laptop.id(), me.clone()]).unwrap(),
    };
    let mut public = PublicAccountSuccessor {
        columns: columns.clone(),
        revision: json::encode_revision(Vec::<String>::new()).unwrap(),
        signature: Vec::new(),
    };
    let domain = AppDomain::new(
        &app_id().as_object_id().uuid().to_string(),
        Some(ENVIRONMENT),
    )
    .unwrap();
    let signed = public
        .signed_bytes(&domain.account(&account).unwrap())
        .unwrap();
    let signing = mallory.client.device().unwrap().signing.clone();
    public.signature = Registry::builtin()
        .signer(signing.public.mechanism.as_mechanism())
        .unwrap()
        .sign(&signing, &signed)
        .unwrap();
    let common = |revision: Vec<u8>| {
        vec![
            ("accountId", uuid(&account)),
            ("predecessor", uuid(&columns.predecessor)),
            ("epochId", uuid(&columns.epoch_id)),
            ("signerId", uuid(&me)),
            ("action", text("remove-device")),
            ("removedDeviceId", uuid(&desk.id())),
            (
                "retiredRecoveryRootIds",
                bytes(columns.retired_recovery_root_ids.clone()),
            ),
            ("membership", bytes(columns.membership.clone())),
            ("revision", bytes(revision)),
        ]
    };
    let mut private = common(public.revision.clone());
    private.extend([
        ("verification", bytes(vec![1])),
        ("history", bytes(vec![1])),
        ("deliveries", bytes(vec![1])),
        ("signature", bytes(vec![1])),
    ]);
    let mut public_cells = common(public.revision.clone());
    public_cells.push(("signature", bytes(public.signature.clone())));
    commit(vec![
        ("__e2ee_account_successors", id.clone(), private),
        ("__e2ee_public_account_successors", id.clone(), public_cells),
    ]);

    let counts = key_counts(&server, ENVIRONMENT);
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    assert_eq!(
        laptop
            .client
            .with_account(|account| account.state.is_active(&desk.id())),
        Some(true),
        "the replay keeps desk"
    );
    assert_eq!(
        counts.0 - counts.1,
        1,
        "desk is still active and unpublished, so keyCounts must still show it"
    );
}

/// Contract: an account the core cannot replay (here a root of a ledger
/// version no client knows) counts every device its roots and
/// approvals name, and none as published, though both devices published
/// their post-quantum keys: more devices unpublished, never fewer.
///
/// ```text
/// laptop (root) + phone, both published ──► counts (2, 2, 0)
/// a root of an unknown ledger version ──► counts (2, 0, 2)
/// ```
#[test]
fn an_account_the_core_cannot_replay_counts_no_device_as_published() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    server.set_encryption_stage(jazz::db::EncryptionStage::Accept);
    let alice = account(0xd6);
    let open = |node: u8| {
        let device = Device::open(
            &server,
            alice,
            Rc::new(MemoryStore::new()),
            node,
            EncryptionSettings::default(),
        );
        pump(&server, &device.db);
        device
    };
    let laptop = open(1);
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    let phone = open(2);
    phone.status(&server, &[&laptop]);
    approve_device(&server, &laptop, &phone);
    assert_eq!(phone.status(&server, &[&laptop]), AccountStatus::Active);
    assert_eq!(key_counts(&server, ENVIRONMENT), (2, 2, 0));

    // A second root of the account in a ledger version no client knows.
    let root = laptop
        .client
        .with_account(|account| account.state.root.row.clone())
        .unwrap();
    let uuid = |id: &str| jazz::records::Value::Uuid(uuid::Uuid::parse_str(id).unwrap());
    let cells = std::collections::BTreeMap::from([
        ("ledgerVersion".to_owned(), jazz::records::Value::I64(999)),
        ("generation".to_owned(), jazz::records::Value::I64(0)),
        ("accountId".to_owned(), uuid(&root.account_id)),
        ("deviceId".to_owned(), uuid(&root.device_id)),
        ("epochId".to_owned(), uuid(&root.epoch_id)),
        ("kind".to_owned(), text(root.kind.as_str())),
        (
            "deviceAccountPublicKey".to_owned(),
            jazz::records::Value::Nullable(None),
        ),
        (
            "deviceAccountSignature".to_owned(),
            jazz::records::Value::Nullable(None),
        ),
    ]);
    jazz::db::block_on(server.insert("__e2ee_account_roots", cells, Default::default())).unwrap();
    assert_eq!(
        key_counts(&server, ENVIRONMENT),
        (2, 0, 2),
        "both devices counted, neither as published"
    );
}

/// The core's public ledger for `client`'s account, asserted equal row for
/// row to the one `client` read (the cut aside), and returned.
fn assert_core_ledger_matches(
    server: &Db,
    client: &jazz_e2ee_client::E2eeClient,
) -> jazz_e2ee::protocol::account::ledger::PublicAccountLedger {
    let sorted = |mut ledger: jazz_e2ee::protocol::account::ledger::PublicAccountLedger| {
        macro_rules! by_position {
            ($($field:ident),*) => {
                $(ledger.$field.sort_by(|a, b| {
                    (a.position, format!("{:?}", a.row)).cmp(&(b.position, format!("{:?}", b.row)))
                });)*
            };
        }
        by_position!(
            roots,
            keys,
            approvals,
            successors,
            recovery_roots,
            account_keys,
            removal_requests,
            commitments
        );
        ledger.through = jazz_e2ee::protocol::Position(0);
        ledger
    };
    let client = client
        .with_account(|account| account.public.clone())
        .unwrap();
    let core = jazz_server::portable::encryption_key_counts::public_ledgers(server)
        .unwrap()
        .into_iter()
        .find(|ledger| ledger.account_id == client.account_id)
        .unwrap();
    let (core, client) = (sorted(core), sorted(client));
    assert_eq!(core, client);
    core
}

/// Contract: the core's key counts replay the same public ledger a client
/// replays, decoding every kind of public row as the client does. An app
/// account with approvals (one a recovery root signed), a recovery root,
/// key rows, a removal request, a removal and a stricter stage, and a
/// device account's start: the ledger the core builds from its rows
/// equals the one the client read, row for row (the cut aside), and every
/// kind of row is in one of them.
///
/// ```text
/// laptop (root) ── approves phone and tablet, registers a recovery root
/// tablet ── requests its removal; laptop removes phone
/// spare ── recovers with the secret (an approval the recovery root signs)
/// core ──stage: unpublished-only──► laptop reads again
/// core's public ledger == laptop's public ledger
/// lena (device account) ── starts ── core's ledger == lena's
/// ```
#[test]
fn the_cores_public_ledgers_match_the_clients() {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    server.set_encryption_stage(jazz::db::EncryptionStage::Accept);
    let alice = account(0xd4);
    let open = |node: u8| {
        let device = Device::open(
            &server,
            alice,
            Rc::new(MemoryStore::new()),
            node,
            EncryptionSettings::default(),
        );
        pump(&server, &device.db);
        device
    };
    let laptop = open(1);
    assert_eq!(laptop.status(&server, &[]), AccountStatus::Active);
    let phone = open(2);
    phone.status(&server, &[&laptop]);
    approve_device(&server, &laptop, &phone);
    let tablet = open(3);
    tablet.status(&server, &[&laptop]);
    approve_device(&server, &laptop, &tablet);
    assert_eq!(tablet.status(&server, &[&laptop]), AccountStatus::Active);
    let secret = RecoverySecret::from_bytes([0x5a; 32]);
    drive(
        &server,
        &[&laptop.db],
        laptop.client.register_recovery(&laptop.db, &secret),
    )
    .unwrap();
    drive(
        &server,
        &[&tablet.db, &laptop.db],
        tablet.client.request_removal(&tablet.db),
    )
    .unwrap();
    drive(
        &server,
        &[&laptop.db],
        laptop.client.remove_device(&laptop.db, &phone.id()),
    )
    .unwrap();
    let spare = open(4);
    spare.status(&server, &[&laptop]);
    assert_eq!(
        drive(
            &server,
            &[&spare.db, &laptop.db],
            spare.client.recover_device(&spare.db, &secret),
        )
        .unwrap(),
        AccountStatus::Active
    );
    let cut = server.accepted_through();
    server.set_encryption_stage(jazz::db::EncryptionStage::UnpublishedOnly { from: cut });
    pump(&server, &laptop.db);
    laptop.status(&server, &[]);
    laptop.status(&server, &[]);
    assert!(count(&server, "__e2ee_account_successors") >= 1);

    let ledger = assert_core_ledger_matches(&server, &laptop.client);
    macro_rules! present {
        ($($field:ident),*) => {
            $(assert!(!ledger.$field.is_empty(), concat!("no ", stringify!($field)));)*
        };
    }
    present!(
        roots,
        keys,
        approvals,
        successors,
        recovery_roots,
        account_keys,
        removal_requests,
        commitments
    );
    assert!(
        ledger
            .approvals
            .iter()
            .any(|approval| approval.row.recovery_root_id.is_some()
                && approval.row.recovery_signature.is_some()),
        "an approval the recovery root signed"
    );

    // A device account's start: its root is of the device-account kind.
    let (lena, identity) = device_account(0x5d);
    let lena_secret = RecoverySecret::from_bytes([0x5d; 32]);
    let client = open_account(
        Rc::new(MemoryStore::new()),
        lena,
        EncryptionSettings::default(),
        Some(identity),
    );
    let (db, _link) = session(
        &client,
        &server,
        lena,
        &EncryptionSettings::default(),
        5,
        None,
    );
    assert_eq!(
        drive(
            &server,
            &[&db],
            client.start_device_account(&db, &lena_secret)
        )
        .unwrap(),
        AccountStatus::Active
    );
    let ledger = assert_core_ledger_matches(&server, &client);
    assert!(
        ledger.roots.iter().any(|root| root.row.kind
            == jazz_e2ee::protocol::records::account::AccountKind::DeviceAccount),
        "a device-account root"
    );
}

/// Contract: a client whose upstream negotiated the stage but has not sent
/// one writes no account record: before any upstream, and behind a relay
/// that has not heard its own upstream yet. Once the relay hears its
/// upstream, the stage reaches the client and it may write.
///
/// ```text
/// client (no upstream) ── may write? ── not-observed
/// client ──link (stage negotiated)──► relay (no upstream yet) ── may write? ── not-observed
/// relay ──link──► core (accept) ── stage reaches the client ── may write
/// ```
#[test]
fn a_client_writes_nothing_until_its_upstream_sends_the_stage() {
    use jazz::db::{DbConfig, DbIdentity};
    use jazz::ids::NodeUuid;

    let server = current_core();
    let alice = account(0xd7);
    let settings = EncryptionSettings::default();
    let client = open_account(Rc::new(MemoryStore::new()), alice, settings.clone(), None);
    let open = |node: u8| {
        let config = DbConfig::new(
            secure_schema_with(&settings),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author: alice,
            },
        );
        jazz::db::block_on(Db::open(config)).unwrap()
    };
    let not_observed = |db: &Db| {
        let error = client.may_write_under_stage(db).expect_err("no stage yet");
        assert_eq!(error.code, jazz::db::ErrorCode::NotObserved, "{error:?}");
    };

    let db = open(1);
    assert_eq!(db.upstream_sends_encryption_stage(), None);
    not_observed(&db);

    let relay = open(2);
    let (_link, _) = link_with_features(
        &db,
        &relay,
        alice,
        None,
        jazz::wire::FEATURE_ENCRYPTION_STAGE,
    );
    pump(&relay, &db);
    assert_eq!(db.upstream_sends_encryption_stage(), Some(true));
    assert_eq!(relay.encryption_stage(), None);
    assert_eq!(db.encryption_stage(), None);
    not_observed(&db);

    let (_upstream, _) = link_with_features(
        &relay,
        &server,
        alice,
        None,
        jazz::wire::FEATURE_ENCRYPTION_STAGE,
    );
    pump(&server, &relay);
    pump(&relay, &db);
    assert_eq!(
        db.encryption_stage(),
        Some(jazz::db::EncryptionStage::Accept)
    );
    client.may_write_under_stage(&db).unwrap();
}

/// A new encrypting app's first user on a release from before post-quantum
/// keys (classical mechanisms only, a link without the stage), on a core
/// whose earlier build locked `refuse` at that first row, with the cut
/// after its own rows: its device enrolled classically before the cut and
/// never published. Updated, the same device stays in
/// its account but is frozen: it reports `device-frozen`, writes no key
/// rows and no upgrade rotation (there is no other device to write one),
/// its account key stays classical, and it cannot approve a new device.
///
/// ```text
/// core (provisional) ◄── old desk ──bootstrap──► first row: earlier build locks refuse
/// desk (updated, same store) ──read, read──► frozen: no key rows, no rotation
/// phone ──request──► desk cannot approve it
/// ```
#[test]
fn a_classical_first_user_under_an_earlier_builds_refuse_is_frozen() {
    use jazz_e2ee_client::Report;
    let (server, alice, store, id, cut) = classical_first_user(0xe1);
    lock_refuse_as_an_earlier_build(&server, cut);

    let desk = Device::open(
        &server,
        alice,
        Rc::new(store),
        2,
        rotating(EncryptionSettings::default()),
    );
    pump(&server, &desk.db);
    let reports = observe_reports(&desk.client);
    for _ in 0..2 {
        assert_eq!(desk.status(&server, &[]), AccountStatus::Active);
        desk.client.flush_reports();
    }
    assert_eq!(desk.id(), id, "the same device");
    assert!(
        reports
            .borrow()
            .iter()
            .any(|report| matches!(report, Report::DeviceFrozen { .. })),
        "{:?}",
        reports.borrow()
    );
    assert_eq!(key_rows(&server, "device"), 0, "frozen: publishes nothing");
    assert_eq!(count(&server, "__e2ee_account_successors"), 0);
    assert_eq!(desk.account_key_mechanism(), key_seal::MECHANISM.id);
    assert!(!desk.published(&id));
    assert!(server.accepted_through() >= cut);

    let phone = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        3,
        rotating(EncryptionSettings::default()),
    );
    phone.status(&server, &[&desk]);
    assert!(
        !try_approve(&server, &desk, &phone),
        "a frozen device's approval does not count"
    );
}

/// Recovery from the lockout above, for apps an earlier build locked at
/// `refuse`: the backend lowers
/// `encryption.classicalKeys` to `unpublished-only` on purpose
/// (`allowLowering`, which closes the `refuse` span as an earlier stage).
/// The same device, updated, is no longer frozen for records after the
/// lowering: it publishes, its keys count, it writes the upgrade rotation
/// (system policies 2) so the account key is X-Wing, and it approves a new
/// device. Raised back to `refuse` afterwards, it keeps working.
///
/// ```text
/// locked out (above) ──backend lowers to unpublished-only──►
/// desk (updated) ──read──► publishes, rotate-keys: X-Wing ──► approves phone
/// raised to refuse ──► desk approves tablet
/// ```
#[test]
fn a_frozen_classical_first_user_after_lowering_to_unpublished_only() {
    use jazz_server::portable::encryption_settings::{ClassicalKeys, EncryptionSettings as Stored};
    let (server, alice, store, id, cut) = classical_first_user(0xe2);
    lock_refuse_as_an_earlier_build(&server, cut);
    let locked = Stored {
        classical_keys: ClassicalKeys::Refuse,
        unpublished_from: Some(cut),
        refuse_from: Some(cut),
        earlier: Vec::new(),
    };
    let lowered = locked.switched(ClassicalKeys::UnpublishedOnly, server.accepted_through());
    server.set_encryption_stages(lowered.stages());

    let desk = Device::open(
        &server,
        alice,
        Rc::new(store),
        2,
        rotating(EncryptionSettings::default()),
    );
    pump(&server, &desk.db);
    let reports = observe_reports(&desk.client);
    for _ in 0..3 {
        assert_eq!(desk.status(&server, &[]), AccountStatus::Active);
        desk.client.flush_reports();
        pump(&server, &desk.db);
    }
    let phone = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        3,
        rotating(EncryptionSettings::default()),
    );
    phone.status(&server, &[&desk]);
    let approved = try_approve(&server, &desk, &phone);
    assert_eq!(desk.id(), id, "the same device, not re-enrolled");
    assert!(desk.published(&id), "it publishes and its keys count");
    assert_eq!(
        count(&server, "__e2ee_account_successors"),
        1,
        "the upgrade rotation"
    );
    assert_eq!(desk.account_key_mechanism(), xwing::MECHANISM.id);
    assert!(approved, "it approves a new device");
    assert!(
        !reports
            .borrow()
            .iter()
            .any(|report| matches!(report, jazz_e2ee_client::Report::DeviceFrozen { .. })),
        "{:?}",
        reports.borrow()
    );

    // Raised back to `refuse` on purpose: the recovered account keeps
    // working, and approves another device.
    let raised = lowered.switched(ClassicalKeys::Refuse, server.accepted_through());
    server.set_encryption_stages(raised.stages());
    pump(&server, &desk.db);
    assert_eq!(desk.status(&server, &[&phone]), AccountStatus::Active);
    let tablet = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        4,
        rotating(EncryptionSettings::default()),
    );
    tablet.status(&server, &[&desk]);
    assert!(
        try_approve(&server, &desk, &tablet),
        "approves under refuse"
    );
}

/// A new encrypting app (provisional, system policies 2) whose first user
/// bootstraps from a client from before post-quantum keys; the server
/// locks the new app's stage (`unpublished-only`) at that first row as a
/// core's runtime does. The client's store, device ID and the cut.
fn classical_first_user(seed: u8) -> (Db, AuthorSubject, MemoryStore, String, u64) {
    let server = secure_authority_with(&rotating(EncryptionSettings::default()), None);
    assert_eq!(server.encryption_stages(), None, "provisional");
    let alice = account(seed);
    let store = MemoryStore::new();
    let old = Device::open_over(
        &server,
        alice,
        Rc::new(store.clone()),
        1,
        rotating(classical_only()),
        jazz::wire::WireFeatures::default(),
    );
    let status = drive_locking(&server, &[&old.db], old.client.ensure_account(&old.db));
    assert_eq!(status.unwrap(), AccountStatus::Active);
    // Finish its bootstrap, as the old client would before it is refused.
    for _ in 0..2 {
        old.status(&server, &[]);
    }
    let id = old.id();
    drop(old);
    let Some(jazz::protocol::EncryptionStages {
        current: jazz::db::EncryptionStage::UnpublishedOnly { from: cut },
        ..
    }) = server.encryption_stages()
    else {
        panic!(
            "the first row locked unpublished-only: {:?}",
            server.encryption_stages()
        );
    };
    assert_eq!(key_rows(&server, "device"), 0, "it published nothing");
    (server, alice, store, id, cut)
}

/// The stage an earlier build's runtime locked at the first row instead:
/// `refuse`, both cuts at `cut`.
fn lock_refuse_as_an_earlier_build(server: &Db, cut: u64) {
    server.set_encryption_stage(jazz::db::EncryptionStage::Refuse {
        unpublished_from: cut,
        from: cut,
    });
}

/// A new encrypting app whose first user bootstraps from a client from
/// before post-quantum keys locks `unpublished-only` (E2EE §2.13 "Default
/// stage"), so that device, updated, is not frozen: it publishes, its keys
/// count, it writes the upgrade rotation once every active device has
/// published (system policies 2), so the account key is X-Wing, and it
/// approves a new device. (Its old link is refused sync from the lock on,
/// by the core's runtime, as under `refuse`.)
///
/// ```text
/// core (provisional) ◄── old desk ──bootstrap──► first row: lock unpublished-only
/// desk (updated, same store) ──read──► publishes, rotate-keys: X-Wing ──► approves phone
/// ```
#[test]
fn a_classical_first_user_updated_is_not_frozen_under_the_new_app_default() {
    let (server, alice, store, id, _) = classical_first_user(0xe3);
    let desk = Device::open(
        &server,
        alice,
        Rc::new(store),
        2,
        rotating(EncryptionSettings::default()),
    );
    pump(&server, &desk.db);
    let reports = observe_reports(&desk.client);
    for _ in 0..3 {
        assert_eq!(desk.status(&server, &[]), AccountStatus::Active);
        desk.client.flush_reports();
        pump(&server, &desk.db);
    }
    assert_eq!(desk.id(), id, "the same device, not re-enrolled");
    assert!(desk.published(&id), "it publishes and its keys count");
    assert_eq!(count(&server, "__e2ee_account_successors"), 1);
    assert_eq!(desk.account_key_mechanism(), xwing::MECHANISM.id);
    assert!(
        !reports
            .borrow()
            .iter()
            .any(|report| matches!(report, jazz_e2ee_client::Report::DeviceFrozen { .. })),
        "{:?}",
        reports.borrow()
    );
    let phone = Device::open(
        &server,
        alice,
        Rc::new(MemoryStore::new()),
        3,
        rotating(EncryptionSettings::default()),
    );
    phone.status(&server, &[&desk]);
    assert!(
        try_approve(&server, &desk, &phone),
        "it approves a new device"
    );
}

/// Whether `approver` gets `device` approved (challenge, answer, approval
/// and the device then active), without panicking on a refusal.
fn try_approve(server: &Db, approver: &Device, device: &Device) -> bool {
    let both = [&*approver.db, &*device.db];
    let Ok(pending) = drive(
        server,
        &both,
        approver.client.challenge_device(&approver.db, &device.id()),
    ) else {
        return false;
    };
    let Ok(shown) = drive(server, &both, device.client.answer_challenge(&device.db)) else {
        return false;
    };
    if drive(
        server,
        &both,
        approver
            .client
            .approve_device(&approver.db, &pending, &shown),
    )
    .is_err()
    {
        return false;
    }
    pump(server, &approver.db);
    pump(server, &device.db);
    device.status(server, &[approver]) == AccountStatus::Active
}
