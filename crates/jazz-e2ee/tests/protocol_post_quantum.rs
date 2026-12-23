//! Post-quantum keys (`E2EE_PROTOCOL.md` §2.13): devices and recovery roots
//! publish X-Wing and ML-DSA-65 + Ed25519 keys beside their classical ones,
//! the account's key moves to them in a `rotate-keys` epoch (stricter
//! stages) or at its next ordinary rotation (`accept`), and the
//! `encryption.classicalKeys` stage decides which classical signatures and
//! envelopes still count. These tests drive the public builders and replay.

mod common;

use std::collections::BTreeMap;

use common::TestRandom;
use common::protocol::{ALICE, Env, Ledger};
use jazz_e2ee::agility::{KeyPair, MechanismAllowList};
use jazz_e2ee::envelope;
use jazz_e2ee::mechanisms::{key_seal, signature, xwing};
use jazz_e2ee::protocol::account::build::{
    self, ApprovalRecords, LocalDevice, RotationRecords, RotationTarget,
};
use jazz_e2ee::protocol::account::{
    AccountKey, AccountKeyEvidence, AccountReplay, AccountState, verify_private,
};
use jazz_e2ee::protocol::derive::{RecoveryKeys, RecoverySecret};
use jazz_e2ee::protocol::error::{ProtocolError, RefusalCode};
use jazz_e2ee::protocol::post_quantum::{ClassicalKeys, EarlierStage, PostQuantumKeys};
use jazz_e2ee::protocol::records::account::{
    AccountAction, AccountSuccessor, AccountSuccessorColumns,
};
use jazz_e2ee::protocol::records::roster::SubjectKind;
use jazz_e2ee::protocol::{Accepted, Position, json};
use jazz_e2ee::registry::Registry;

const FIXTURE: &str = include_str!("../../jazz/SPEC/fixtures/e2ee-post-quantum-keys-v1.txt");

fn fixture() -> BTreeMap<&'static str, &'static str> {
    FIXTURE
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| line.split_once('=').expect("name=value"))
        .collect()
}

fn sha256_hex(bytes: &[u8]) -> String {
    common::to_hex(&jazz_e2ee::primitives::hash::sha256(bytes))
}

/// `ledger` as replayed and written under `stage`.
fn at(ledger: &Ledger, stage: ClassicalKeys) -> Ledger {
    let mut ledger = ledger.clone();
    ledger.stage = stage;
    ledger
}

fn replay<'a>(ledger: &'a Ledger, env: &'a Env, stage: ClassicalKeys) -> AccountReplay<'a> {
    ledger.replay(env).with_stage(stage)
}

fn state(ledger: &Ledger, env: &Env, stage: ClassicalKeys) -> AccountState {
    at(ledger, stage).state(env)
}

fn acquire(
    ledger: &Ledger,
    env: &Env,
    stage: ClassicalKeys,
    device: &LocalDevice,
) -> Result<AccountKey, ProtocolError> {
    at(ledger, stage).acquire(env, device)
}

/// Publishes a device's or recovery root's missing post-quantum keys in
/// one transaction.
fn publish_subject(
    ledger: &mut Ledger,
    env: &Env,
    (kind, id, classical): (SubjectKind, &str, &KeyPair),
    keys: &PostQuantumKeys,
    rng: &mut TestRandom,
) -> usize {
    let rows = {
        let replay = replay(ledger, env, ClassicalKeys::Accept);
        let published = replay.subject_keys(kind, id).unwrap();
        let missing = build::missing_post_quantum_keys(&published, &ClassicalKeys::Accept);
        let generation = replay
            .generation_before(Position(ledger.next_position()))
            .unwrap();
        build::post_quantum_key_rows(
            &env.writer(),
            generation,
            kind,
            id,
            classical,
            keys,
            &missing,
            rng,
        )
        .unwrap()
    };
    let (count, at) = (rows.len(), ledger.next());
    for row in rows {
        ledger.public.commitments.push(Accepted::new(at, row));
    }
    count
}

fn publish(ledger: &mut Ledger, env: &Env, device: &LocalDevice, rng: &mut TestRandom) {
    let subject = (SubjectKind::Device, device.id.as_str(), &device.signing);
    let keys = device.post_quantum.as_ref().unwrap();
    assert_eq!(publish_subject(ledger, env, subject, keys, rng), 2);
}

fn publish_root(ledger: &mut Ledger, env: &Env, root: &RecoveryKeys, rng: &mut TestRandom) {
    let subject = (
        SubjectKind::RecoveryRoot,
        root.root_id.as_str(),
        &root.signing,
    );
    publish_subject(ledger, env, subject, &root.post_quantum, rng);
}

/// Runs `step` on `ledger` replayed and written under `stage`.
fn under<T>(ledger: &mut Ledger, stage: ClassicalKeys, step: impl FnOnce(&mut Ledger) -> T) -> T {
    let previous = std::mem::replace(&mut ledger.stage, stage);
    let outcome = step(ledger);
    ledger.stage = previous;
    outcome
}

/// The approval of `requester` by `approver` under `stage`.
fn approve(
    ledger: &mut Ledger,
    env: &Env,
    stage: ClassicalKeys,
    approver: &LocalDevice,
    requester: &mut LocalDevice,
    rng: &mut TestRandom,
) -> Result<(Position, ApprovalRecords), ProtocolError> {
    under(ledger, stage, |ledger| {
        ledger.try_approve(env, approver, requester, rng)
    })
}

/// A rotation by `author` under `stage`.
fn rotate(
    ledger: &mut Ledger,
    env: &Env,
    stage: ClassicalKeys,
    author: &LocalDevice,
    target: RotationTarget,
    rng: &mut TestRandom,
) -> Result<RotationRecords, ProtocolError> {
    under(ledger, stage, |ledger| {
        ledger.try_rotate(env, author, target, rng)
    })
    .map(|(_, records)| records)
}

fn is_xwing(sealed: &[u8]) -> bool {
    envelope::decode(xwing::MECHANISM, sealed).is_ok()
}

fn delivery_envelopes(records: &RotationRecords) -> Vec<(String, Vec<u8>)> {
    json::decode_delivery_map(&records.private.deliveries).unwrap()
}

/// Alice's laptop bootstraps her account; her phone is approved.
fn laptop_and_phone(seed: u64) -> (Env, Ledger, TestRandom, LocalDevice, LocalDevice) {
    let env = Env::new(ALICE);
    let mut rng = TestRandom(seed);
    let laptop = env.device(&mut rng);
    let mut phone = env.device(&mut rng);
    let mut ledger = Ledger::new(ALICE);
    ledger.request(&laptop, &mut rng);
    ledger.root(&env, &laptop, 0, &mut rng);
    ledger.request(&phone, &mut rng);
    ledger.approve(&env, &laptop, &mut phone, &mut rng);
    (env, ledger, rng, laptop, phone)
}

/// The derivation labels of the post-quantum keys are a durable encoding:
/// a device's keys derive from its Ed25519 seed, a recovery root's from its
/// recovery secret, and the public keys of fixed inputs are pinned.
#[test]
fn post_quantum_key_derivations_are_pinned() {
    let values = fixture();
    let seed: [u8; 32] = core::array::from_fn(|i| i as u8);
    let device = signature::Builtin;
    let signing = jazz_e2ee::agility::Signer::derive_key_pair(&device, &seed).unwrap();
    let keys = PostQuantumKeys::for_device(&signing).unwrap().unwrap();
    assert_eq!(keys.sealing.public.bytes.len(), 1216);
    assert_eq!(keys.signing.public.bytes.len(), 1984);
    assert_eq!(
        sha256_hex(&keys.sealing.public.bytes),
        values["device-xwing-public-sha256"]
    );
    assert_eq!(
        sha256_hex(&keys.signing.public.bytes),
        values["device-composite-public-sha256"]
    );

    let env = Env::new(ALICE);
    let secret = RecoverySecret::from_bytes(seed);
    let root = RecoveryKeys::derive(&secret, &env.application(), 0).unwrap();
    assert_eq!(
        sha256_hex(&root.post_quantum.sealing.public.bytes),
        values["recovery-xwing-public-sha256"]
    );
    assert_eq!(
        sha256_hex(&root.post_quantum.signing.public.bytes),
        values["recovery-composite-public-sha256"]
    );
}

/// A `rotate-keys` successor's signed bytes are pinned: its target ID is
/// empty and it retires no recovery root.
#[test]
fn rotate_keys_successor_signed_bytes_are_pinned() {
    let env = Env::new(ALICE);
    let successor = AccountSuccessor {
        columns: AccountSuccessorColumns {
            id: "a1a1a1a1-a1a1-4a1a-9a1a-a1a1a1a1a1a1".into(),
            account_id: ALICE.into(),
            predecessor: "e1e1e1e1-e1e1-4e1e-8e1e-e1e1e1e1e1e1".into(),
            epoch_id: "e2e2e2e2-e2e2-4e2e-ae2e-e2e2e2e2e2e2".into(),
            signer_id: "11111111-1111-4111-8111-111111111111".into(),
            action: AccountAction::RotateKeys,
            removed_device_id: None,
            retired_recovery_root_ids: json::encode_root_id_list(Vec::<String>::new()).unwrap(),
            membership: json::encode_id_list(["11111111-1111-4111-8111-111111111111"]).unwrap(),
        },
        revision: json::encode_id_list(Vec::<String>::new()).unwrap(),
        verification: b"marker".to_vec(),
        history: b"history".to_vec(),
        deliveries: json::encode_delivery_map([(
            "11111111-1111-4111-8111-111111111111",
            vec![7u8; 3],
        )])
        .unwrap(),
        signature: Vec::new(),
    };
    let bytes = successor.signed_bytes(&env.application()).unwrap();
    assert_eq!(
        common::to_hex(&bytes),
        fixture()["rotate-keys-successor-signed-bytes"]
    );
}

/// An account epoch's X-Wing sealing key derivation is pinned: the key
/// pair a reader derives from the epoch key must not change.
#[test]
fn account_epoch_x_wing_sealing_key_derivation_is_pinned() {
    let epoch_key: [u8; 32] = core::array::from_fn(|i| i as u8);
    let pair =
        jazz_e2ee::protocol::derive::account_sealing_key_pair(&xwing::Builtin, &epoch_key).unwrap();
    assert_eq!(pair.public.mechanism.as_mechanism(), xwing::MECHANISM);
    assert_eq!(
        sha256_hex(&pair.public.bytes),
        fixture()["account-epoch-xwing-public-sha256"]
    );
}

/// The signed bytes of a post-quantum key row are pinned: the epoch field
/// carries the account's generation, the subject kind and the key envelope
/// follow the context.
#[test]
fn post_quantum_key_row_signed_bytes_are_pinned() {
    let env = Env::new(ALICE);
    let seed: [u8; 32] = core::array::from_fn(|i| i as u8);
    let signing = jazz_e2ee::agility::Signer::derive_key_pair(&signature::Builtin, &seed).unwrap();
    let keys = PostQuantumKeys::for_device(&signing).unwrap().unwrap();
    let row = jazz_e2ee::protocol::records::roster::Commitment {
        id: "c1c1c1c1-c1c1-4c1c-8c1c-c1c1c1c1c1c1".into(),
        account_id: ALICE.into(),
        subject_kind: SubjectKind::Device,
        subject_id: "11111111-1111-4111-8111-111111111111".into(),
        mechanism: xwing::MECHANISM.id.into(),
        version: xwing::MECHANISM.version,
        commitment: keys.sealing.public.bytes.clone(),
        signature: Vec::new(),
    };
    let bytes = row.signed_bytes(&env.application(), 3).unwrap();
    assert_eq!(
        sha256_hex(&bytes),
        fixture()["post-quantum-key-row-signed-bytes-sha256"]
    );
}

/// Under `unpublished-only`, once every active device published its
/// post-quantum keys, the account starts a `rotate-keys` epoch whose key
/// reaches the devices only under X-Wing, and the epoch's only sealing key
/// is X-Wing. Under `accept` the rotation never starts: members on older
/// releases do not follow that action.
///
/// ```text
/// laptop, phone ──publish──► ledger   accept: no rotation
/// unpublished-only ──► laptop ──rotate-keys──► epoch e1: X-Wing deliveries, X-Wing key only
/// ```
#[test]
fn upgrade_rotates_the_account_key_to_post_quantum_keys_only() {
    let (env, mut ledger, mut rng, laptop, phone) = laptop_and_phone(40);
    let accept = ClassicalKeys::Accept;
    let needs_rotation = |ledger: &Ledger, stage| {
        let replay = replay(ledger, &env, stage);
        let state = replay.current().unwrap().unwrap();
        replay.needs_key_rotation(&state).unwrap()
    };
    publish(&mut ledger, &env, &laptop, &mut rng);
    let stricter = ClassicalKeys::UnpublishedOnly {
        from: Position(ledger.next_position()),
    };
    assert!(!needs_rotation(&ledger, stricter));
    publish(&mut ledger, &env, &phone, &mut rng);
    assert!(!needs_rotation(&ledger, accept));
    assert!(needs_rotation(&ledger, stricter));

    let records = rotate(
        &mut ledger,
        &env,
        stricter,
        &laptop,
        RotationTarget::RotateKeys,
        &mut rng,
    )
    .unwrap();
    assert_eq!(records.public.columns.action, AccountAction::RotateKeys);
    let deliveries = delivery_envelopes(&records);
    assert_eq!(deliveries.len(), 2);
    assert!(deliveries.iter().all(|(_, sealed)| is_xwing(sealed)));
    assert_eq!(records.account_key.mechanism, xwing::MECHANISM.id);
    assert!(records.classical_account_key.is_none());

    let state = state(&ledger, &env, stricter);
    assert_eq!(state.epoch_id(), records.public.columns.epoch_id);
    for device in [&laptop, &phone] {
        assert_eq!(
            *acquire(&ledger, &env, stricter, device).unwrap().key(),
            *records.key
        );
    }
    // A copy of the phone that holds only its classical key gets nothing.
    let mut classical = phone.clone();
    classical.post_quantum = None;
    assert!(acquire(&ledger, &env, stricter, &classical).is_err());
    assert!(!needs_rotation(&ledger, stricter));
}

/// Under `accept`, the account's key moves to X-Wing at its next ordinary
/// rotation, and that epoch publishes a classical sealing key record beside
/// the X-Wing one. A reader on an older release (classical mechanisms only)
/// follows the removal and seals to the new classical record, so the
/// removed device cannot open what it seals; current readers prefer the
/// X-Wing record.
///
/// ```text
/// laptop, phone, tablet ──publish──► ledger (accept: no rotate-keys)
/// laptop ──remove phone──► epoch e1: X-Wing deliveries, X-Wing + X25519 records
/// classical-only reader: current epoch e1, seals to e1's X25519 record
/// ```
#[test]
fn an_accept_removal_publishes_both_sealing_keys_for_older_readers() {
    let (env, mut ledger, mut rng, laptop, phone) = laptop_and_phone(47);
    let mut tablet = env.device(&mut rng);
    ledger.request(&tablet, &mut rng);
    ledger.approve(&env, &laptop, &mut tablet, &mut rng);
    for device in [&laptop, &phone, &tablet] {
        publish(&mut ledger, &env, device, &mut rng);
    }
    let accept = ClassicalKeys::Accept;
    let records = rotate(
        &mut ledger,
        &env,
        accept,
        &laptop,
        RotationTarget::RemoveDevice(phone.id.clone()),
        &mut rng,
    )
    .unwrap();
    let epoch = records.public.columns.epoch_id.clone();
    assert!(
        delivery_envelopes(&records)
            .iter()
            .all(|(_, sealed)| is_xwing(sealed))
    );
    assert_eq!(records.account_key.mechanism, xwing::MECHANISM.id);
    let classical = records
        .classical_account_key
        .clone()
        .expect("a classical record beside the X-Wing one");
    assert_eq!(classical.mechanism, key_seal::MECHANISM.id);
    assert_eq!(classical.epoch_id, epoch);
    // Both derive from the new epoch's key.
    let derived =
        jazz_e2ee::protocol::derive::account_sealing_key_pair(&key_seal::Builtin, &records.key)
            .unwrap();
    assert_eq!(derived.public.bytes, classical.public_key);

    let current = replay(&ledger, &env, accept)
        .sealing_keys()
        .unwrap()
        .unwrap();
    assert_eq!(current.current_epoch_id(), epoch);
    assert_eq!(
        current.current(xwing::MECHANISM).unwrap().row.id,
        records.account_key.id
    );

    let old = Env::with(
        Registry::builtin()
            .allowing(&MechanismAllowList {
                key_seal: vec![key_seal::MECHANISM.into()],
                signature: vec![signature::MECHANISM.into()],
                ..Default::default()
            })
            .unwrap(),
        env.config.clone(),
        ALICE,
    );
    let older = ledger.replay(&old).sealing_keys().unwrap().unwrap();
    assert_eq!(older.current_epoch_id(), epoch);
    assert_eq!(
        older.current(key_seal::MECHANISM).unwrap().row.id,
        classical.id
    );
    assert!(ledger.state(&old).is_active(&tablet.id));
    assert!(!ledger.state(&old).is_active(&phone.id));
    assert!(acquire(&ledger, &env, accept, &phone).is_err());
    assert_eq!(
        *acquire(&ledger, &env, accept, &tablet).unwrap().key(),
        *records.key
    );
}

/// Under `unpublished-only`, an Ed25519 signature from a signer whose
/// composite key was published before the record is refused from the cut
/// on; under `refuse`, every Ed25519 signature from the cut on. Records
/// before a cut keep counting.
///
/// ```text
/// laptop publishes ─► laptop approves phone with Ed25519 at p
/// stage cut ≤ p: phone not active      stage cut > p: phone active
/// ```
#[test]
fn classical_signatures_count_only_before_their_cut() {
    let (env, mut ledger, mut rng, laptop, _) = laptop_and_phone(41);
    publish(&mut ledger, &env, &laptop, &mut rng);
    let mut tablet = env.device(&mut rng);
    ledger.request(&tablet, &mut rng);
    let (at, _) = approve(
        &mut ledger,
        &env,
        ClassicalKeys::Accept,
        &laptop,
        &mut tablet,
        &mut rng,
    )
    .unwrap();
    let before = Position(at.0);
    let after = Position(at.0 + 1);
    let active = |stage| state(&ledger, &env, stage).is_active(&tablet.id);
    assert!(active(ClassicalKeys::Accept));
    assert!(!active(ClassicalKeys::UnpublishedOnly { from: before }));
    assert!(active(ClassicalKeys::UnpublishedOnly { from: after }));
    assert!(!active(ClassicalKeys::Refuse {
        unpublished_from: after,
        from: before,
    }));
    assert!(active(ClassicalKeys::Refuse {
        unpublished_from: after,
        from: after,
    }));
}

/// Lowering the stage does not re-judge the records accepted while the
/// stricter stage was in force (§2.13): an Ed25519 approval accepted under
/// `refuse` stays refused once the app is back at `accept`, and one
/// accepted after the lowering counts.
///
/// ```text
/// refuse from p, lowered at p or later: tablet not active
/// refuse from p, lowered before p:      tablet active
/// ```
#[test]
fn a_lowered_stage_keeps_judging_the_records_accepted_under_it() {
    let (env, mut ledger, mut rng, laptop, _) = laptop_and_phone(43);
    publish(&mut ledger, &env, &laptop, &mut rng);
    let mut tablet = env.device(&mut rng);
    ledger.request(&tablet, &mut rng);
    let (at, _) = approve(
        &mut ledger,
        &env,
        ClassicalKeys::Accept,
        &laptop,
        &mut tablet,
        &mut rng,
    )
    .unwrap();
    let refused = ClassicalKeys::Refuse {
        unpublished_from: Position(at.0),
        from: Position(at.0),
    };
    let active = |until: Position| {
        ledger
            .replay(&env)
            .with_stage_history(
                ClassicalKeys::Accept,
                &[EarlierStage {
                    stage: refused,
                    until,
                }],
            )
            .current()
            .unwrap()
            .expect("a root")
            .is_active(&tablet.id)
    };
    assert!(!active(Position(at.0 + 1)), "lowered after the approval");
    assert!(active(Position(at.0)), "lowered before the approval");
}

/// Under `unpublished-only` an approver whose composite key counts signs
/// with it, and the approval counts; with either half of the composite
/// signature broken it does not.
#[test]
fn a_composite_signature_needs_both_halves() {
    let (env, mut ledger, mut rng, laptop, _) = laptop_and_phone(42);
    publish(&mut ledger, &env, &laptop, &mut rng);
    let stage = ClassicalKeys::UnpublishedOnly {
        from: Position(ledger.next_position()),
    };
    let mut tablet = env.device(&mut rng);
    ledger.request(&tablet, &mut rng);
    let (_, records) = approve(&mut ledger, &env, stage, &laptop, &mut tablet, &mut rng).unwrap();
    assert!(state(&ledger, &env, stage).is_active(&tablet.id));
    let composite = &records.public.signature;
    assert!(
        envelope::decode(
            jazz_e2ee::mechanisms::composite_signature::MECHANISM,
            composite
        )
        .is_ok()
    );

    // The ML-DSA-65 half comes first, the Ed25519 half last.
    for broken_at in [composite.len() / 2, composite.len() - 1] {
        let mut tampered = ledger.clone();
        tampered.public.approvals.last_mut().unwrap().row.signature[broken_at] ^= 1;
        tampered.private.approvals.last_mut().unwrap().row.signature[broken_at] ^= 1;
        assert!(!state(&tampered, &env, stage).is_active(&tablet.id));
    }
}

/// Under `refuse`, nothing new is sealed to a classical key: a device that
/// has not published its X-Wing key cannot be approved, and once it has,
/// its delivery is X-Wing.
#[test]
fn refuse_never_seals_to_a_classical_key() {
    let (env, mut ledger, mut rng, laptop, phone) = laptop_and_phone(43);
    publish(&mut ledger, &env, &laptop, &mut rng);
    publish(&mut ledger, &env, &phone, &mut rng);
    rotate(
        &mut ledger,
        &env,
        ClassicalKeys::Accept,
        &laptop,
        RotationTarget::RotateKeys,
        &mut rng,
    )
    .unwrap();
    let cut = Position(ledger.next_position());
    let refuse = ClassicalKeys::Refuse {
        unpublished_from: cut,
        from: cut,
    };
    let mut tablet = env.device(&mut rng);
    ledger.request(&tablet, &mut rng);
    let mut attempt = ledger.clone();
    assert_eq!(
        approve(
            &mut attempt,
            &env,
            refuse,
            &laptop,
            &mut tablet.clone(),
            &mut rng
        )
        .unwrap_err(),
        ProtocolError::Refused(RefusalCode::UnsupportedRecipient)
    );
    publish(&mut ledger, &env, &tablet, &mut rng);
    let (_, records) = approve(&mut ledger, &env, refuse, &laptop, &mut tablet, &mut rng).unwrap();
    assert!(is_xwing(&records.delivery.envelope));
    assert!(state(&ledger, &env, refuse).is_active(&tablet.id));

    let records = rotate(
        &mut ledger,
        &env,
        refuse,
        &laptop,
        RotationTarget::RemoveDevice(phone.id.clone()),
        &mut rng,
    )
    .unwrap();
    let deliveries = delivery_envelopes(&records);
    assert_eq!(deliveries.len(), 2);
    assert!(deliveries.iter().all(|(_, sealed)| is_xwing(sealed)));
    assert_eq!(
        *acquire(&ledger, &env, refuse, &tablet).unwrap().key(),
        *records.key
    );
}

/// Under `refuse`, key rows a device writes after the cut count only if its
/// classical keys came after the cut too: a device that had not published
/// before the cut stays frozen whatever it publishes later, while a device
/// that enrolled after the cut publishes as usual.
///
/// ```text
/// laptop ──publish──► counts
/// ── refuse cut ──
/// phone (enrolled before the cut) ──publish──► does not count; frozen
/// tablet (requested after the cut) ──publish, approved──► counts
/// ```
#[test]
fn a_frozen_devices_key_rows_after_the_cut_do_not_count() {
    let (env, mut ledger, mut rng, laptop, phone) = laptop_and_phone(48);
    publish(&mut ledger, &env, &laptop, &mut rng);
    let cut = Position(ledger.next_position());
    let refuse = ClassicalKeys::Refuse {
        unpublished_from: cut,
        from: cut,
    };
    publish(&mut ledger, &env, &phone, &mut rng);
    let mut tablet = env.device(&mut rng);
    ledger.request(&tablet, &mut rng);
    publish(&mut ledger, &env, &tablet, &mut rng);
    under(&mut ledger, refuse, |ledger| {
        ledger.approve(&env, &laptop, &mut tablet, &mut rng)
    });

    let replay = replay(&ledger, &env, refuse);
    assert!(replay.device_keys(&laptop.id).unwrap().is_published());
    let phone_keys = replay.device_keys(&phone.id).unwrap();
    assert!(phone_keys.sealing.is_none() && phone_keys.signing.is_none());
    assert!(phone_keys.is_frozen(&refuse));
    let tablet_keys = replay.device_keys(&tablet.id).unwrap();
    assert!(tablet_keys.is_published());
    assert!(!tablet_keys.is_frozen(&refuse));
}

/// Under `refuse`, devices whose classical keys predate the cut and that
/// never published post-quantum keys are frozen: they are left out of a
/// rotation. So the account can still remove a stolen upgraded phone, and
/// the phone gets no new key.
///
/// ```text
/// laptop (upgraded) · tablet, desk (frozen) · phone (upgraded, stolen)
/// ── refuse cut ──
/// laptop ──remove phone──► epoch e2: laptop only; phone, tablet, desk get nothing
/// ```
#[test]
fn frozen_devices_do_not_block_removing_a_stolen_device() {
    let (env, mut ledger, mut rng, laptop, phone) = laptop_and_phone(44);
    let mut tablet = env.device(&mut rng);
    ledger.request(&tablet, &mut rng);
    ledger.approve(&env, &laptop, &mut tablet, &mut rng);
    let mut desk = env.device(&mut rng);
    ledger.request(&desk, &mut rng);
    ledger.approve(&env, &laptop, &mut desk, &mut rng);
    publish(&mut ledger, &env, &laptop, &mut rng);
    publish(&mut ledger, &env, &phone, &mut rng);
    let cut = Position(ledger.next_position());
    let refuse = ClassicalKeys::Refuse {
        unpublished_from: cut,
        from: cut,
    };

    let records = rotate(
        &mut ledger,
        &env,
        refuse,
        &laptop,
        RotationTarget::RemoveDevice(phone.id.clone()),
        &mut rng,
    )
    .unwrap();
    let state = state(&ledger, &env, refuse);
    assert_eq!(state.epoch_id(), records.public.columns.epoch_id);
    assert!(state.is_removed(&phone.id));
    let deliveries = delivery_envelopes(&records);
    assert_eq!(
        deliveries.iter().map(|(id, _)| id).collect::<Vec<_>>(),
        [&laptop.id]
    );
    assert_eq!(
        *acquire(&ledger, &env, refuse, &laptop).unwrap().key(),
        *records.key
    );
    for device in [&phone, &tablet, &desk] {
        assert!(acquire(&ledger, &env, refuse, device).is_err());
    }
}

/// A reader whose registry lists only the classical mechanisms replays an
/// account carrying post-quantum key rows, as before: the rows are not its
/// concern, and the devices keep their classical keys.
#[test]
fn a_classical_only_reader_replays_an_account_with_post_quantum_keys() {
    let (env, mut ledger, mut rng, laptop, phone) = laptop_and_phone(45);
    publish(&mut ledger, &env, &laptop, &mut rng);
    publish(&mut ledger, &env, &phone, &mut rng);
    let old = Env::with(
        Registry::builtin()
            .allowing(&MechanismAllowList {
                key_seal: vec![key_seal::MECHANISM.into()],
                signature: vec![signature::MECHANISM.into()],
                ..Default::default()
            })
            .unwrap(),
        env.config.clone(),
        ALICE,
    );
    let state = ledger.state(&old);
    assert!(state.is_active(&laptop.id));
    assert!(state.is_active(&phone.id));
    assert!(ledger.acquire(&old, &phone).is_ok());
}

/// Under `refuse`, a recovery root that never published its post-quantum
/// keys cannot approve a device; under `accept` the same root restores it.
#[test]
fn refuse_blocks_a_recovery_root_without_post_quantum_keys() {
    let (env, mut ledger, mut rng, laptop, _) = laptop_and_phone(46);
    let secret = RecoverySecret::from_bytes([9; 32]);
    let root = RecoveryKeys::derive(&secret, &env.application(), 0).unwrap();
    ledger.register_recovery(&env, &laptop, &root, &mut rng);
    let mut lost = env.device(&mut rng);
    ledger.request(&lost, &mut rng);
    let cut = Position(ledger.next_position());
    let refuse = ClassicalKeys::Refuse {
        unpublished_from: cut,
        from: cut,
    };

    let recover = |stage, lost: &mut LocalDevice| {
        let replay = replay(&ledger, &env, stage);
        let state = replay.current().unwrap().unwrap();
        let private = verify_private(&replay, &state, &ledger.private).unwrap();
        let key = AccountKeyEvidence::new(&replay, &state, &private)
            .unwrap()
            .acquire_with_recovery(&root, &ledger.private.recovery_deliveries)
            .unwrap();
        build::recovery_approve(&env.writer(), &state, lost, &root, &key, &mut TestRandom(7))
    };
    assert_eq!(
        recover(refuse, &mut lost.clone()).unwrap_err(),
        ProtocolError::Refused(RefusalCode::PostQuantumKeyRequired)
    );
    assert!(recover(ClassicalKeys::Accept, &mut lost).unwrap().is_some());

    // Published before the cut, the root's keys count under `refuse`.
    publish_root(&mut ledger, &env, &root, &mut rng);
    let root_keys = state(&ledger, &env, ClassicalKeys::Accept);
    assert!(
        root_keys
            .root_keys(&root.root_id)
            .is_some_and(|keys| keys.is_published())
    );
}

/// A post-quantum key row signed by another device's key does not count
/// for the subject it names.
#[test]
fn a_key_row_signed_by_another_device_does_not_count() {
    let (env, mut ledger, mut rng, laptop, phone) = laptop_and_phone(47);
    let rows = {
        let replay = replay(&ledger, &env, ClassicalKeys::Accept);
        let generation = replay
            .generation_before(Position(ledger.next_position()))
            .unwrap();
        build::post_quantum_key_rows(
            &env.writer(),
            generation,
            SubjectKind::Device,
            &phone.id,
            &laptop.signing,
            phone.post_quantum.as_ref().unwrap(),
            &[
                jazz_e2ee::protocol::post_quantum::SEALING,
                jazz_e2ee::protocol::post_quantum::SIGNING,
            ],
            &mut rng,
        )
        .unwrap()
    };
    let at = ledger.next();
    for row in rows {
        ledger.public.commitments.push(Accepted::new(at, row));
    }
    let replay = replay(&ledger, &env, ClassicalKeys::Accept);
    let keys = replay.device_keys(&phone.id).unwrap();
    assert!(keys.sealing.is_none() && keys.signing.is_none());
}
