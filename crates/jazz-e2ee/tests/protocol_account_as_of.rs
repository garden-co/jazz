//! An account's state as of a position (`E2EE_PROTOCOL.md` §2.4, "State as
//! of a position") is the replay of the rows accepted strictly before it,
//! whichever positions one replay was asked about before. One replay answers
//! many positions (every signed space record checks its author's account
//! there) and keeps what it computed; these tests check that what it keeps
//! never changes an answer: every position of varied ledgers, asked in
//! several orders of one replay, gives what a fresh replay gives for that
//! position alone, errors included.

mod common;

use common::TestRandom;
use common::protocol::{ALICE, Env, Ledger};
use jazz_e2ee::agility::KeyPair;
use jazz_e2ee::protocol::account::build::{self, LocalDevice, RotationTarget};
use jazz_e2ee::protocol::account::{AccountReplay, AccountState, PublicAccountLedger};
use jazz_e2ee::protocol::derive::{RecoveryKeys, RecoverySecret};
use jazz_e2ee::protocol::error::{IntrinsicContradiction, ProtocolError};
use jazz_e2ee::protocol::post_quantum::{ClassicalKeys, EarlierStage, PostQuantumKeys};
use jazz_e2ee::protocol::records::roster::SubjectKind;
use jazz_e2ee::protocol::{Accepted, Position, ProtocolResult, ids};

/// Publishes a subject's missing post-quantum keys in one transaction.
fn publish(
    ledger: &mut Ledger,
    env: &Env,
    (kind, id, classical): (SubjectKind, &str, &KeyPair),
    keys: &PostQuantumKeys,
    rng: &mut TestRandom,
) {
    let rows = {
        let replay = ledger.replay(env);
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
    let at = ledger.next();
    for row in rows {
        ledger.public.commitments.push(Accepted::new(at, row));
    }
}

fn publish_device(ledger: &mut Ledger, env: &Env, device: &LocalDevice, rng: &mut TestRandom) {
    let subject = (SubjectKind::Device, device.id.as_str(), &device.signing);
    publish(
        ledger,
        env,
        subject,
        device.post_quantum.as_ref().unwrap(),
        rng,
    );
}

/// Alice's account through most of what an account's public history holds:
/// approvals, published post-quantum keys, a recovery root, a removal
/// request, every kind of rotation and a reset. Private rows (challenges,
/// proofs, deliveries) take positions of their own, so the public ledger
/// has gaps.
///
/// ```text
/// laptop: root ─ publish ─ approve phone ─ approve tablet ─ rotate-keys
///   ─ recovery root ─ publish root ─ tablet asks removal ─ remove phone
///   ─ retire recovery root ─ reset with desktop (generation 1)
/// ```
fn history(seed: u64) -> (Env, Ledger) {
    let env = Env::new(ALICE);
    let mut rng = TestRandom(seed);
    let laptop = env.device(&mut rng);
    let mut phone = env.device(&mut rng);
    let mut tablet = env.device(&mut rng);
    let mut ledger = Ledger::new(ALICE);
    ledger.request(&laptop, &mut rng);
    ledger.root(&env, &laptop, 0, &mut rng);
    publish_device(&mut ledger, &env, &laptop, &mut rng);
    ledger.request(&phone, &mut rng);
    ledger.approve(&env, &laptop, &mut phone, &mut rng);
    ledger.request(&tablet, &mut rng);
    ledger.approve(&env, &laptop, &mut tablet, &mut rng);
    publish_device(&mut ledger, &env, &phone, &mut rng);
    ledger.rotate(&env, &laptop, RotationTarget::RotateKeys, &mut rng);

    let recovery = RecoveryKeys::derive(
        &RecoverySecret::from_bytes([seed as u8; 32]),
        &env.application(),
        0,
    )
    .unwrap();
    ledger.register_recovery(&env, &laptop, &recovery, &mut rng);
    let subject = (
        SubjectKind::RecoveryRoot,
        recovery.root_id.as_str(),
        &recovery.signing,
    );
    publish(&mut ledger, &env, subject, &recovery.post_quantum, &mut rng);

    let state = ledger.state(&env);
    let request = build::removal_request(&env.writer(), &state, &tablet, &mut rng).unwrap();
    let at = ledger.next();
    ledger
        .public
        .removal_requests
        .push(Accepted::new(at, request));

    ledger.rotate(
        &env,
        &laptop,
        RotationTarget::RemoveDevice(phone.id.clone()),
        &mut rng,
    );
    ledger.rotate(
        &env,
        &laptop,
        RotationTarget::RetireRecoveryRoot(recovery.root_id.clone()),
        &mut rng,
    );

    let desktop = env.device(&mut rng);
    ledger.request(&desktop, &mut rng);
    let generation = ledger.state(&env).generation + 1;
    ledger.root(&env, &desktop, generation, &mut rng);
    (env, ledger)
}

/// What a fresh replay says about `position`, asked only that.
fn alone(
    ledger: &PublicAccountLedger,
    env: &Env,
    stage: ClassicalKeys,
    earlier: &[EarlierStage],
    position: Position,
) -> ProtocolResult<Option<AccountState>> {
    AccountReplay::new(ledger, &env.domain, &env.registry)
        .unwrap()
        .with_stage_history(stage, earlier)
        .as_of(position)
}

/// Asks one replay about every position from 0 to one past the cut, in
/// ascending, descending and shuffled order, twice each, and compares every
/// answer with [`alone`], and the current state after each with `alone` one
/// past the cut. Returns how many positions had a state, how many
/// had none and how many an error, so callers can check the ledger
/// exercised what they meant.
fn check_every_position(
    ledger: &PublicAccountLedger,
    env: &Env,
    stage: ClassicalKeys,
    earlier: &[EarlierStage],
    seed: u64,
) -> (usize, usize, usize) {
    let positions: Vec<_> = (0..=ledger.through.0 + 2).map(Position).collect();
    let expected: Vec<_> = positions
        .iter()
        .map(|position| alone(ledger, env, stage, earlier, *position))
        .collect();

    let ascending: Vec<usize> = (0..positions.len()).collect();
    let descending: Vec<usize> = ascending.iter().rev().copied().collect();
    let mut shuffled = ascending.clone();
    let mut rng = TestRandom(seed | 1);
    for at in (1..shuffled.len()).rev() {
        shuffled.swap(at, rng.below(at + 1));
    }
    for order in [ascending, descending, shuffled] {
        let replay = AccountReplay::new(ledger, &env.domain, &env.registry)
            .unwrap()
            .with_stage_history(stage, earlier);
        // The current state is the state as of the position after the cut.
        let after_cut = ledger.through.0 as usize + 1;
        for _ in 0..2 {
            for &index in &order {
                assert_eq!(
                    replay.as_of(positions[index]),
                    expected[index],
                    "as of {:?} under {stage:?}",
                    positions[index],
                );
                assert_eq!(replay.current(), expected[after_cut], "current");
            }
        }
    }
    let states = expected.iter().filter(|e| matches!(e, Ok(Some(_)))).count();
    let none = expected.iter().filter(|e| matches!(e, Ok(None))).count();
    (states, none, expected.len() - states - none)
}

/// The stages the ledgers are replayed under: written under `accept`, so
/// the stricter ones, cut halfway, refuse or freeze part of the history.
fn stages(ledger: &PublicAccountLedger) -> Vec<(ClassicalKeys, Vec<EarlierStage>)> {
    let half = Position(ledger.through.0 / 2);
    let refuse = ClassicalKeys::Refuse {
        unpublished_from: Position(half.0 / 2),
        from: half,
    };
    vec![
        (ClassicalKeys::Accept, Vec::new()),
        (ClassicalKeys::UnpublishedOnly { from: half }, Vec::new()),
        (refuse, Vec::new()),
        (
            ClassicalKeys::Accept,
            vec![EarlierStage {
                stage: refuse,
                until: Position(ledger.through.0 - 3),
            }],
        ),
    ]
}

fn check_all_stages(ledger: &PublicAccountLedger, env: &Env, seed: u64) -> (usize, usize, usize) {
    let mut total = (0, 0, 0);
    for (stage, earlier) in stages(ledger) {
        let (states, none, errors) = check_every_position(ledger, env, stage, &earlier, seed);
        total = (total.0 + states, total.1 + none, total.2 + errors);
    }
    total
}

/// Alice's account history: every position, under every stage, agrees
/// with a fresh replay of that position. Also without its sealing key
/// records, which replay does not read: each root and successor is then
/// the only public row at its position.
#[test]
fn states_as_of_every_position_match_a_fresh_replay() {
    for seed in [1, 2, 3] {
        let (env, ledger) = history(seed);
        let (states, none, errors) = check_all_stages(&ledger.public, &env, seed);
        assert!(states > 0 && none > 0, "{states} {none}");
        // Past the cut, and one more: inconsistent evidence.
        assert!(errors >= 4, "{errors}");
        let mut bare = ledger.public.clone();
        bare.account_keys.clear();
        let (states, _, _) = check_all_stages(&bare, &env, seed);
        assert!(states > 0);
    }
}

/// Two rotations of one epoch accepted in one transaction: neither is
/// accepted (§2.4 step 3), and later positions agree with a fresh replay.
#[test]
fn successors_sharing_a_position_match_a_fresh_replay() {
    let env = Env::new(ALICE);
    let mut rng = TestRandom(11);
    let laptop = env.device(&mut rng);
    let mut phone = env.device(&mut rng);
    let mut ledger = Ledger::new(ALICE);
    ledger.request(&laptop, &mut rng);
    ledger.root(&env, &laptop, 0, &mut rng);
    ledger.request(&phone, &mut rng);
    ledger.approve(&env, &laptop, &mut phone, &mut rng);
    let state = ledger.state(&env);
    let mut rotations = Vec::new();
    for author in [&laptop, &phone] {
        let key = ledger.acquire(&env, author).unwrap();
        rotations.push(
            build::rotate(
                &env.writer(),
                &state,
                author,
                &key,
                &RotationTarget::RotateKeys,
                &mut rng,
            )
            .unwrap(),
        );
    }
    let at = ledger.next();
    for records in &rotations {
        ledger.accept_rotation(at, records);
    }
    assert_eq!(ledger.state(&env).epochs.len(), 1, "a tie accepts neither");
    ledger.rotate(&env, &phone, RotationTarget::RotateKeys, &mut rng);
    assert_eq!(ledger.state(&env).epochs.len(), 2);
    check_all_stages(&ledger.public, &env, 11);
}

/// Rows the server or a member could add that no check accepts: copies of
/// an approval, a successor, a key row and a commitment under new IDs, each
/// in a transaction of its own. Every position still agrees.
#[test]
fn junk_rows_match_a_fresh_replay() {
    let (env, mut ledger) = history(21);
    let mut rng = TestRandom(21);
    let public = &ledger.public;
    let mut approval = public.approvals[0].row.clone();
    let mut successor = public.successors[0].row.clone();
    let mut commitment = public.commitments[0].row.clone();
    let mut key = public.keys[1].row.clone();
    approval.id = ids::random_v4(&mut rng).unwrap();
    successor.columns.id = ids::random_v4(&mut rng).unwrap();
    commitment.id = ids::random_v4(&mut rng).unwrap();
    key.id = ids::random_v4(&mut rng).unwrap();
    let at = ledger.next();
    ledger.public.approvals.push(Accepted::new(at, approval));
    let at = ledger.next();
    ledger.public.successors.push(Accepted::new(at, successor));
    let at = ledger.next();
    ledger
        .public
        .commitments
        .push(Accepted::new(at, commitment));
    let at = ledger.next();
    ledger.public.keys.push(Accepted::new(at, key));
    check_all_stages(&ledger.public, &env, 21);
}

/// A second generation-0 root by another device, accepted later, is a
/// contradiction (§2.4 step 1): every position after it is that error,
/// every position before it a state, in any order of asking.
#[test]
fn a_contradiction_from_a_later_root_matches_a_fresh_replay() {
    let (env, mut ledger) = history(31);
    let mut rng = TestRandom(31);
    let intruder = env.device(&mut rng);
    let mut other = Ledger::new(ALICE);
    other.request(&intruder, &mut rng);
    other.root(&env, &intruder, 0, &mut rng);
    let mid = ledger.public.successors[0].position;
    // Accepted between two of the history's transactions.
    for key in &other.public.keys {
        ledger.public.keys.push(Accepted::new(mid, key.row.clone()));
    }
    for root in &other.public.roots {
        ledger
            .public
            .roots
            .push(Accepted::new(mid, root.row.clone()));
    }
    let replay = ledger.replay(&env);
    assert_eq!(
        replay.current(),
        Err(ProtocolError::Intrinsic(
            IntrinsicContradiction::ConflictingRoots
        ))
    );
    let (states, _, errors) = check_all_stages(&ledger.public, &env, 31);
    assert!(states > 0 && errors > 4, "{states} {errors}");
}

/// The root device's key row is missing: every position from the root on
/// is [`IntrinsicContradiction::MissingRootKey`].
#[test]
fn a_missing_root_key_matches_a_fresh_replay() {
    let (env, mut ledger) = history(41);
    let root_device = ledger.public.roots[0].row.device_id.clone();
    ledger
        .public
        .keys
        .retain(|key| key.row.device_id != root_device);
    assert_eq!(
        ledger
            .replay(&env)
            .as_of(Position(ledger.public.roots[0].position.0 + 1)),
        Err(ProtocolError::Intrinsic(
            IntrinsicContradiction::MissingRootKey
        ))
    );
    check_all_stages(&ledger.public, &env, 41);
}
