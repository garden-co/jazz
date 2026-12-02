//! Acquiring with keys the device already holds (`acquire_seeded`): the
//! result is the full walk's (`E2EE_PROTOCOL.md` §3.3, §3.4), and what lies
//! behind a held key is not unwrapped again.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::TestRandom;
use common::space::*;
use jazz_e2ee::agility::{KeySealer, KeyWrapper, MechanismAllowList, MechanismConfig};
use jazz_e2ee::agility::{MechanismId, MechanismImpl};
use jazz_e2ee::envelope::{self, Mechanism};
use jazz_e2ee::mechanisms::{cell, equality, key_envelope, key_seal, signature, stream};
use jazz_e2ee::protocol::content::HeldSpace;
use jazz_e2ee::protocol::records::space::SpaceSuccessor;
use jazz_e2ee::protocol::space::{Acquisition, acquire, acquire_seeded};
use jazz_e2ee::protocol::{Accepted, derive, ids};
use jazz_e2ee::registry::Registry;
use jazz_e2ee::{RandomSource, Result, Zeroizing};

const COUNTING_WRAP: Mechanism<'static> = Mechanism::new("com.example.counting-wrap", 1);

/// The built-in key wrapping under [`COUNTING_WRAP`], counting unwraps:
/// every marker check and every `history` link is one.
#[derive(Default)]
struct CountingWrapper {
    unwraps: Arc<AtomicUsize>,
}

impl MechanismImpl for CountingWrapper {
    fn mechanism(&self) -> Mechanism<'static> {
        COUNTING_WRAP
    }
}

impl KeyWrapper for CountingWrapper {
    fn wrap(
        &self,
        wrapping_key: &[u8; 32],
        context: &[u8],
        key: &[u8; 32],
        rng: &mut dyn RandomSource,
    ) -> Result<Vec<u8>> {
        let wrapped = key_envelope::Builtin.wrap(wrapping_key, context, key, rng)?;
        envelope::encode(
            COUNTING_WRAP,
            envelope::decode(key_envelope::MECHANISM, &wrapped)?,
        )
    }

    fn unwrap(
        &self,
        wrapping_key: &[u8; 32],
        context: &[u8],
        wrapped: &[u8],
    ) -> Result<Zeroizing<[u8; 32]>> {
        self.unwraps.fetch_add(1, Ordering::SeqCst);
        let builtin = envelope::encode(
            key_envelope::MECHANISM,
            envelope::decode(COUNTING_WRAP, wrapped)?,
        )?;
        key_envelope::Builtin.unwrap(wrapping_key, context, &builtin)
    }
}

fn counting_registry() -> (Registry, Arc<AtomicUsize>) {
    let wrapper = CountingWrapper::default();
    let unwraps = wrapper.unwraps.clone();
    let mut registry = Registry::builtin();
    registry.register_key_wrapper(Arc::new(wrapper)).unwrap();
    (registry, unwraps)
}

fn counting_config() -> MechanismConfig {
    MechanismConfig {
        key_wrap: COUNTING_WRAP.into(),
        ..MechanismConfig::default()
    }
}

/// Alice's space with `members` (Alice first), whose current version every
/// other member has been delivered.
fn shared_space(world: &mut World, members: &[&str], config: &MechanismConfig) {
    for account in members {
        world.account_with(account, config.clone());
        world.add_member(account);
    }
    world.create(ALICE);
    let v0 = world.current();
    for account in &members[1..] {
        world.deliver(ALICE, account, &v0);
    }
}

/// What `account` holds after acquiring at the current cut.
fn holding(world: &World, account: &str) -> Option<HeldSpace> {
    let chain = world.read().chain(world).unwrap();
    HeldSpace::from_acquisition(&chain, &world.acquire(account).keys).unwrap()
}

fn seeded(world: &World, account: &str, held: &HeldSpace) -> Acquisition {
    let read = world.read();
    let chain = read.chain(world).unwrap();
    let own = world.own(account);
    acquire_seeded(
        &chain,
        &read.space,
        &read.directory(world),
        &own.epoch_keys,
        Some(held),
    )
    .unwrap()
}

/// Every key and every report is the same.
#[track_caller]
fn assert_same(actual: &Acquisition, full: &Acquisition, at: &str) {
    let keys = |acquisition: &Acquisition| {
        acquisition
            .keys
            .epoch_ids()
            .map(|epoch| {
                (
                    epoch.to_owned(),
                    *acquisition.keys.key(epoch).expect("a held epoch"),
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(keys(actual), keys(full), "keys, {at}");
    assert_eq!(
        actual.invalid_deliveries, full.invalid_deliveries,
        "invalid deliveries, {at}"
    );
    assert_eq!(
        actual.non_derived_deliveries, full.non_derived_deliveries,
        "non-derived deliveries, {at}"
    );
    assert_eq!(
        actual.broken_history, full.broken_history,
        "broken history, {at}"
    );
    assert_eq!(actual.unsupported, full.unsupported, "unsupported, {at}");
}

/// Re-signs a successor with `account`'s default device after a test
/// changed it.
fn resign(world: &World, account: &str, successor: &mut SpaceSuccessor) {
    let chain = world.read().chain(world).unwrap();
    let device = &world.accounts[account].device;
    let bytes = successor
        .signed_bytes(chain.application(), &chain.scope)
        .unwrap();
    let signer = world
        .shared
        .registry
        .signer(device.signing.public.mechanism.as_mechanism())
        .unwrap();
    successor.signature = signer.sign(&device.signing, &bytes).unwrap();
}

/// Alice rotates, but her successor's `history` opens a key that is not the
/// predecessor's, so no walk of it is accepted.
fn rotate_with_a_wrong_history(world: &mut World) -> String {
    let chain = world.read().chain(world).unwrap();
    let mut rotation = world.build_rotation(ALICE, false).unwrap();
    let key = *rotation.records.key;
    let successor = &mut rotation.records.successor;
    let context = successor
        .history_context(chain.application(), &chain.scope)
        .unwrap();
    successor.history = key_envelope::Builtin
        .wrap(&key, &context, &[7; 32], &mut TestRandom(5))
        .unwrap();
    resign(world, ALICE, successor);
    world.accept_rotation(rotation)
}

/// Re-signs the accepted successor of `depth` after damaging its `history`
/// link: the rows a device verified have been rewritten.
fn damage_accepted_history(world: &mut World, depth: usize) {
    let chain = world.read().chain(world).unwrap();
    let accepted = chain.versions()[depth].successor.as_ref().unwrap();
    let index = world
        .space
        .successors
        .iter()
        .position(|successor| successor.row.id == accepted.row.id)
        .unwrap();
    let mut damaged = world.space.successors[index].row.clone();
    let last = damaged.history.len() - 1;
    damaged.history[last] ^= 1;
    let author = damaged.author_account_id.clone();
    resign(world, &author, &mut damaged);
    world.space.successors[index].row = damaged;
}

/// A delivery to `to` of version `epoch_id`, accepted now, that opens a key
/// other than the version's.
fn deliver_another_key(world: &mut World, from: &str, to: &str, epoch_id: &str) -> String {
    let mut delivery = world.build_delivery(from, to, epoch_id).unwrap();
    delivery.id = ids::random_v4(&mut world.rng).unwrap();
    let chain = world.read().chain(world).unwrap();
    let own = world.own(to);
    let pair = derive::account_sealing_key_pair(
        &key_seal::Builtin,
        own.epoch_keys
            .get(&delivery.recipient_account_epoch_id)
            .unwrap(),
    )
    .unwrap();
    let context = delivery
        .seal_context(chain.application(), &chain.scope)
        .unwrap();
    delivery.envelope = key_seal::Builtin
        .seal(&pair.public, &context, &[9; 32], &mut TestRandom(6))
        .unwrap();
    let id = delivery.id.clone();
    let at = world.next();
    world.space.deliveries.push(Accepted::new(at, delivery));
    id
}

/// Histories of rotations, recovery rotations that skip versions, wrong
/// history links, junk deliveries and rewritten rows. After every step,
/// for every holding either member ever had, acquiring with it gives what
/// the full walk gives.
#[test]
fn a_seeded_acquisition_matches_the_full_walk_after_every_step() {
    // Cases the histories must reach for the comparison to mean anything.
    let (mut skipped, mut broken, mut invalid, mut rewritten) = (0, 0, 0, 0);
    for seed in 0..3u64 {
        let mut world = World::new(900 + seed);
        shared_space(&mut world, &[ALICE, BOB], &MechanismConfig::default());
        let mut choices = TestRandom(7000 + seed);
        let mut holdings: Vec<(&str, HeldSpace)> = Vec::new();
        // What each member's device keeps: every holding so far, merged.
        let mut kept: [Option<HeldSpace>; 2] = [None, None];
        for step in 0..10 {
            let mut byte = [0; 2];
            choices.fill(&mut byte).unwrap();
            let rotator = [ALICE, BOB][usize::from(byte[1] % 2)];
            match byte[0] % 6 {
                // A version only Alice holds, then Bob's recovery
                // rotation, which skips it.
                0 => {
                    world.remove_member(BOB);
                    if world.build_rotation(ALICE, false).is_ok() {
                        world.rotate(ALICE);
                    }
                    world.add_member(BOB);
                    if let Ok(rotation) = world.build_rotation(BOB, true) {
                        world.accept_rotation(rotation);
                    }
                }
                1 if world.build_rotation(ALICE, false).is_ok() => {
                    rotate_with_a_wrong_history(&mut world);
                }
                2 => {
                    let epoch = world.current();
                    if world.acquire(ALICE).keys.holds(&epoch) {
                        deliver_another_key(&mut world, ALICE, BOB, &epoch);
                    }
                }
                3 if step > 3 => {
                    let depth = world.read().chain(&world).unwrap().versions().len() - 1;
                    if depth > 1 {
                        damage_accepted_history(&mut world, 1 + usize::from(byte[1]) % (depth - 1));
                        rewritten += 1;
                    }
                }
                _ => {
                    let recovery = world.build_rotation(rotator, false).is_err();
                    if let Ok(rotation) = world.build_rotation(rotator, recovery) {
                        world.accept_rotation(rotation);
                    }
                }
            }
            let read = world.read();
            let chain = read.chain(&world).unwrap();
            let directory = read.directory(&world);
            skipped += usize::from(!chain.skipped().is_empty());
            for (account, kept) in [ALICE, BOB].into_iter().zip(&mut kept) {
                let own = world.own(account);
                let full = acquire(&chain, &read.space, &directory, &own.epoch_keys).unwrap();
                broken += usize::from(!full.broken_history.is_empty());
                invalid += usize::from(!full.invalid_deliveries.is_empty());
                if let Some(held) = HeldSpace::from_acquisition(&chain, &full.keys).unwrap() {
                    if !holdings
                        .iter()
                        .any(|(holder, seen)| *holder == account && seen.same_stored_state(&held))
                    {
                        holdings.push((account, held.clone()));
                    }
                    // A holding of rewritten rows is another lineage, which
                    // the device does not merge.
                    match kept {
                        Some(kept) => drop(kept.keep(held)),
                        None => *kept = Some(held),
                    }
                }
                let earlier = holdings
                    .iter()
                    .filter(|(holder, _)| *holder == account)
                    .map(|(_, held)| held);
                for (index, held) in kept.iter().chain(earlier).enumerate() {
                    let acquired = acquire_seeded(
                        &chain,
                        &read.space,
                        &directory,
                        &own.epoch_keys,
                        Some(held),
                    )
                    .unwrap();
                    assert_same(
                        &acquired,
                        &full,
                        &format!("seed {seed}, step {step}, {account}, holding {index}"),
                    );
                }
            }
        }
    }
    assert!(
        skipped > 0 && broken > 0 && invalid > 0 && rewritten > 0,
        "skipped {skipped}, broken {broken}, invalid {invalid}, rewritten {rewritten}"
    );
}

/// A walk unwraps nothing behind the first held key it reaches: with the
/// current version held, nothing at all; after one more rotation, the new
/// version's marker and its `history` link only.
#[test]
fn a_walk_unwraps_nothing_behind_a_held_key() {
    const DEPTH: usize = 30;
    let (registry, unwraps) = counting_registry();
    let mut world = World::with_registry(910, registry);
    shared_space(&mut world, &[ALICE], &counting_config());
    for _ in 0..DEPTH {
        world.rotate(ALICE);
    }
    let held = holding(&world, ALICE).unwrap();
    let counted = |world: &World, held: &HeldSpace| {
        let read = world.read();
        let chain = read.chain(world).unwrap();
        let directory = read.directory(world);
        let own = world.own(ALICE);
        unwraps.store(0, Ordering::SeqCst);
        let full = acquire(&chain, &read.space, &directory, &own.epoch_keys).unwrap();
        let full_unwraps = unwraps.swap(0, Ordering::SeqCst);
        let acquired =
            acquire_seeded(&chain, &read.space, &directory, &own.epoch_keys, Some(held)).unwrap();
        assert_same(&acquired, &full, "after rotations");
        assert!(acquired.keys.depths().eq(0..chain.versions().len()));
        (full_unwraps, unwraps.load(Ordering::SeqCst))
    };
    assert_eq!(counted(&world, &held), (2 * DEPTH + 1, 0));
    world.rotate(ALICE);
    assert_eq!(counted(&world, &held), (2 * DEPTH + 3, 2));
}

/// A `history` link into a held depth that opens another key is walked in
/// full: it is a broken history, as for a device that holds nothing, and
/// the new version's key is not accepted on the strength of the held one.
#[test]
fn a_history_that_opens_another_key_than_the_held_one_is_broken() {
    let mut world = World::new(911);
    shared_space(&mut world, &[ALICE, BOB], &MechanismConfig::default());
    world.rotate(ALICE);
    let held = holding(&world, BOB).unwrap();
    let broken = rotate_with_a_wrong_history(&mut world);

    let full = world.acquire(BOB);
    assert!(!full.keys.holds(&broken));
    assert_eq!(full.broken_history.len(), 1);
    assert_same(&seeded(&world, BOB, &held), &full, "wrong history");
}

/// A delivery of a held version that opens another key is still checked
/// and reported against its sender (§3.4).
#[test]
fn a_delivery_of_another_key_for_a_held_version_is_still_reported() {
    let mut world = World::new(912);
    world.account(ALICE);
    world.account(BOB);
    world.add_member(ALICE);
    world.add_member(BOB);
    world.create(ALICE);
    let v0 = world.current();
    // Accepted first, so it is the first candidate Bob opens.
    let junk = deliver_another_key(&mut world, ALICE, BOB, &v0);
    world.deliver(ALICE, BOB, &v0);
    let held = holding(&world, BOB).unwrap();

    let full = world.acquire(BOB);
    assert_eq!(full.invalid_deliveries.len(), 1);
    assert_eq!(full.invalid_deliveries[0].delivery_id, junk);
    assert_same(&seeded(&world, BOB, &held), &full, "junk delivery");
}

/// A held lineage vouches only for the rows it was verified from. When the
/// server shows another row behind a held depth (here the root's marker, or
/// a middle successor's `history`), the walk goes through the shown rows,
/// as a device that holds nothing would.
#[test]
fn held_keys_do_not_carry_past_rows_that_differ_from_the_chains() {
    for depth in [0, 1] {
        let mut world = World::new(913 + depth as u64);
        shared_space(&mut world, &[ALICE, BOB], &MechanismConfig::default());
        for _ in 0..3 {
            world.rotate(ALICE);
        }
        let held = holding(&world, BOB).unwrap();
        if depth == 0 {
            let mut root = world.space.roots[0].row.clone();
            let last = root.verification.len() - 1;
            root.verification[last] ^= 1;
            // The root's signature covers the marker: sign it again.
            let application = world
                .shared
                .domain
                .account(&root.creator_account_id)
                .unwrap();
            let device = &world.accounts[ALICE].device;
            let signer = world
                .shared
                .registry
                .signer(device.signing.public.mechanism.as_mechanism())
                .unwrap();
            let bytes = root.signed_bytes(&application).unwrap();
            root.signature = signer.sign(&device.signing, &bytes).unwrap();
            world.space.roots[0].row = root;
        } else {
            damage_accepted_history(&mut world, depth);
        }

        let full = world.acquire(BOB);
        assert!(full.keys.depths().count() < 4, "depth {depth}");
        assert_same(
            &seeded(&world, BOB, &held),
            &full,
            &format!("rewritten row at depth {depth}"),
        );
    }
}

/// Narrowing the app's mechanisms so that a link behind a held key is no
/// longer routed gives what a full walk gives: the held key does not stand
/// in for the link.
#[test]
fn a_held_key_does_not_stand_in_for_an_unrouted_link() {
    let (registry, _) = counting_registry();
    let mut world = World::with_registry(915, registry);
    // The root and the first successor are wrapped under the mechanism the
    // app later drops; the second successor is not.
    shared_space(&mut world, &[ALICE], &counting_config());
    world.rotate(ALICE);
    world.accounts.get_mut(ALICE).unwrap().env.config = MechanismConfig::default();
    world.rotate(ALICE);
    let held = holding(&world, ALICE).unwrap();
    assert_eq!(held.held().count(), 3);

    let read = world.read();
    let chain = read.chain(&world).unwrap();
    let own = world.own(ALICE);
    let only = |mechanism: Mechanism<'_>| vec![MechanismId::from(mechanism)];
    let narrowed = world
        .shared
        .registry
        .allowing(&MechanismAllowList {
            cell: only(cell::MECHANISM),
            key_wrap: only(key_envelope::MECHANISM),
            key_seal: only(key_seal::MECHANISM),
            signature: only(signature::MECHANISM),
            equality: only(equality::MECHANISM),
            stream: only(stream::MECHANISM),
        })
        .unwrap();
    world.shared.registry = narrowed;
    let directory = read.directory(&world);
    let full = acquire(&chain, &read.space, &directory, &own.epoch_keys).unwrap();
    assert!(full.keys.depths().next().is_none());
    assert!(!full.unsupported.is_empty());
    let acquired = acquire_seeded(
        &chain,
        &read.space,
        &directory,
        &own.epoch_keys,
        Some(&held),
    )
    .unwrap();
    assert_same(&acquired, &full, "narrowed");
}

/// A recovery rotation skips a version Bob holds, and the server no longer
/// shows his delivery of it. Stopping at the held current version takes
/// only what its `history` path reaches: a held key that no
/// candidate leads to is not part of the acquisition, and stays held.
#[test]
fn a_walk_takes_only_the_held_keys_its_history_path_reaches() {
    let mut world = World::new(916);
    shared_space(
        &mut world,
        &[ALICE, BOB, CAROL],
        &MechanismConfig::default(),
    );
    let v0 = world.current();
    // Carol is not a member while Alice rotates, so only Alice and Bob
    // hold v1, and Carol's recovery rotation skips it.
    world.remove_member(CAROL);
    let v1 = world.rotate(ALICE);
    world.add_member(CAROL);
    let rotation = world.build_rotation(CAROL, true).unwrap();
    assert_eq!(rotation.records.successor.history_epoch_id, v0);
    let v2 = world.accept_rotation(rotation);
    let mut held = holding(&world, BOB).unwrap();
    assert_eq!(held.held().count(), 3);
    world.space.deliveries.retain(|delivery| {
        delivery.row.recipient_account_id != BOB || delivery.row.key_epoch_id != v1
    });

    let full = world.acquire(BOB);
    assert!(full.keys.holds(&v0) && full.keys.holds(&v2));
    assert!(!full.keys.holds(&v1));
    let acquired = seeded(&world, BOB, &held);
    assert_same(&acquired, &full, "skipped version without a delivery");

    let chain = world.read().chain(&world).unwrap();
    held.keep(
        HeldSpace::from_acquisition(&chain, &acquired.keys)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        held.held().map(|(depth, _)| depth).collect::<Vec<_>>(),
        [0, 1, 2],
        "every key held before is still held"
    );
}
