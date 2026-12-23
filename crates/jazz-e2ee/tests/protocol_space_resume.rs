//! Resuming a space's chain from a prefix the device verified before
//! (`E2EE_PROTOCOL.md` §3.3): the read pins the prefix, only what follows
//! it is checked, and the result is the chain a full replay of the same
//! rows gives. A read that does not hold the prefix as verified is not
//! resumed, and the caller replays in full.
//!
//! Tests build records with the crate's own builders and accept them on
//! one sequence of positions, as `protocol_space.rs` does. Some accept rows
//! the server would refuse (tampered signatures, moved or rewritten rows)
//! to model a server that forks the chain.

mod common;

use common::TestRandom;
use common::mechanisms::{OTHER_SEAL, OTHER_SIGN, custom_registry};
use common::space::*;
use jazz_e2ee::agility::MechanismConfig;
use jazz_e2ee::protocol::error::ProtocolError;
use jazz_e2ee::protocol::records::space::SpaceSuccessor;
use jazz_e2ee::protocol::space::build::{self, Author};
use jazz_e2ee::protocol::space::{AccountDirectory, SpaceChain, SpaceLedger, VerifiedPrefix};
use jazz_e2ee::protocol::{Accepted, Position};
use jazz_e2ee::registry::Registry;

/// The read a resuming device makes: every root, the prefix's last
/// successor, and every successor naming as predecessor the last
/// version's epoch or the epoch of a successor already read.
fn suffix_read(space: &SpaceLedger, prefix: &VerifiedPrefix) -> SpaceLedger {
    let mut read = SpaceLedger::whole_space(space.address.clone(), space.through)
        .successors_from(prefix.tip_id());
    read.roots = space.roots.clone();
    read.members = space.members.clone();
    read.deliveries = space.deliveries.clone();
    let mut epochs = vec![match prefix.successors().last() {
        Some(tip) => {
            read.successors.push(tip.clone());
            tip.row.epoch_id.clone()
        }
        None => prefix.root().row.epoch_id.clone(),
    }];
    while let Some(epoch) = epochs.pop() {
        for successor in &space.successors {
            if successor.row.predecessor == epoch
                && !read
                    .successors
                    .iter()
                    .any(|read| read.row.id == successor.row.id)
            {
                read.successors.push(successor.clone());
                epochs.push(successor.row.epoch_id.clone());
            }
        }
    }
    read
}

fn directory<'a>(world: &'a World, read: &'a Read, registry: &'a Registry) -> AccountDirectory<'a> {
    AccountDirectory::new(
        &read.ledgers,
        &world.shared.domain,
        registry,
        read.space.through,
    )
    .unwrap()
}

/// Builds and accepts a rotation by `account`, if it can rotate.
fn try_rotate(world: &mut World, account: &str) {
    if let Ok(rotation) = world.build_rotation(account, false) {
        world.accept_rotation(rotation);
    }
}

/// A successor by a second device of `account`, built before that device
/// is removed and accepted after.
fn successor_by_removed_device(world: &mut World, account: &str) {
    let phone = world.approve_device(account);
    let read = world.read();
    let chain = read.chain(world).unwrap();
    let Ok(acquisition) = world.try_acquire(account) else {
        return;
    };
    let own = world.own_with(account, &phone).unwrap();
    let mut rng = TestRandom(world.rng.next_u64());
    let Ok(rotation) = build::rotate(
        &world.writer(account),
        &chain,
        &acquisition.keys,
        &Author::new(&read.directory(world), account, &own.key, &phone).unwrap(),
        &[],
        &mut rng,
    ) else {
        return;
    };
    world.remove_device(account, &phone.id);
    let at = world.next();
    world
        .space
        .successors
        .push(Accepted::new(at, rotation.successor));
}

/// Junk successors: a second successor of a version, accepted after the
/// first, and one with a tampered signature.
fn junk_successors(world: &mut World) {
    if let Ok(stale) = world.build_rotation(ALICE, false) {
        try_rotate(world, ALICE);
        world.accept_rotation(stale);
    }
    if let Ok(rotation) = world.build_rotation(BOB, false) {
        let mut tampered = rotation.records.successor;
        tampered.signature[70] ^= 1;
        let at = world.next();
        world.space.successors.push(Accepted::new(at, tampered));
    }
}

/// Bob rotates while not a member, then recovers from the newest version
/// he holds: the versions between are skipped (§3.5).
fn recovery_rotation(world: &mut World) {
    world.remove_member(BOB);
    try_rotate(world, ALICE);
    world.add_member(BOB);
    if let Ok(rotation) = world.build_rotation(BOB, true) {
        world.accept_rotation(rotation);
    }
}

/// Contract: resuming from any prefix a device verified, at any earlier
/// cut, gives the chain a full replay of the same rows gives. Chains are generated from
/// ordinary and recovery rotations, junk successors (a second successor of
/// a version, a tampered signature, one by a device removed before it was
/// accepted), an invalid root before the space's root, later lost roots,
/// a member reset, and a tail this reader cannot resolve (Carol signs with
/// a mechanism the reader lacks).
///
/// ```text
/// cut c₁ … cₙ: alice, bob, carol write ──► verified prefix at every depth
///                                               │
/// final cut ──► resume(prefix, suffix read) ══ replay(whole read)
/// ```
#[test]
fn resuming_from_every_verified_depth_equals_a_full_replay() {
    let reader = Registry::builtin();
    let mut resumes = 0;
    let mut unresolved = 0;
    let mut skipped = 0;
    for seed in 1..=4 {
        let (registry, _) = custom_registry(OTHER_SEAL);
        let mut world = World::with_registry(seed, registry);
        world.account(ALICE);
        world.account(BOB);
        world.account_with(
            CAROL,
            MechanismConfig {
                signature: OTHER_SIGN.into(),
                ..MechanismConfig::default()
            },
        );
        for account in [ALICE, BOB, CAROL] {
            world.add_member(account);
        }
        // A root before the space's root that is not valid.
        let device = world.accounts[BOB].device.clone();
        let mut early = world.build_root(ROW, BOB, &device).unwrap().root;
        early.signature[70] ^= 1;
        let at = world.next();
        world.space.roots.push(Accepted::new(at, early));
        world.create(ALICE);

        let mut prefixes = Vec::new();
        let verify = |world: &World, prefixes: &mut Vec<VerifiedPrefix>| {
            let read = world.read();
            let chain = SpaceChain::replay(&read.space, &directory(world, &read, &reader))
                .unwrap()
                .unwrap();
            prefixes.extend(
                (0..chain.versions.len()).map(|depth| chain.verified_prefix(depth).unwrap()),
            );
        };
        for _ in 0..10 {
            match world.rng.below(8) {
                0 | 1 => try_rotate(&mut world, ALICE),
                2 => try_rotate(&mut world, BOB),
                3 => recovery_rotation(&mut world),
                4 => junk_successors(&mut world),
                5 => successor_by_removed_device(&mut world, ALICE),
                6 => {
                    world.create(BOB);
                }
                _ => world.reset(BOB),
            }
            verify(&world, &mut prefixes);
        }
        if seed % 2 == 0 {
            // A tail this reader cannot resolve, and rotations after it.
            try_rotate(&mut world, CAROL);
            verify(&world, &mut prefixes);
            try_rotate(&mut world, ALICE);
        }

        let read = world.read();
        let accounts = directory(&world, &read, &reader);
        let full = SpaceChain::replay(&read.space, &accounts).unwrap().unwrap();
        unresolved += usize::from(full.unresolved.is_some());
        skipped += usize::from(!full.skipped().is_empty());
        for prefix in &prefixes {
            let suffix = suffix_read(&read.space, prefix);
            let resumed = SpaceChain::resume(prefix, &suffix, &accounts).unwrap();
            assert_eq!(
                resumed.as_ref(),
                Some(&full),
                "seed {seed}, depth {}",
                prefix.depth()
            );
            resumes += 1;
        }
    }
    assert!(resumes > 50, "{resumes} resumes");
    assert!(unresolved > 0, "some chain ends unresolved");
    assert!(skipped > 0, "some chain skips versions");
}

/// Alice's space with Bob a member: an invalid root of Bob's before
/// Alice's root, and three rotations. Returns the tampered root's index.
fn forked_world() -> (World, usize) {
    let mut world = World::new(23);
    world.account(ALICE);
    world.account(BOB);
    world.add_member(ALICE);
    world.add_member(BOB);
    let device = world.accounts[BOB].device.clone();
    let mut early = world.build_root(ROW, BOB, &device).unwrap().root;
    early.signature[70] ^= 1;
    let at = world.next();
    world.space.roots.push(Accepted::new(at, early));
    world.create(ALICE);
    for account in [ALICE, BOB, ALICE] {
        world.rotate(account);
    }
    (world, 0)
}

/// Contract: a read that does not hold the verified prefix as verified is
/// not resumed (the caller replays in full): the root or the last
/// successor missing, moved or changed, or a root ordered before the
/// space's root now valid.
///
/// ```text
/// verified: r ── s1 ── s2 ── s3      server shows:
///   r moved / missing ────────────► None
///   earlier root now valid ───────► None
///   s3 missing / moved / changed ─► None
/// ```
#[test]
fn a_read_that_differs_from_the_verified_prefix_is_not_resumed() {
    let (mut world, early) = forked_world();
    let read = world.read();
    let verified = read.chain(&world).unwrap().verified_prefix(3).unwrap();
    world.rotate(BOB);
    let read = world.read();
    let accounts = read.directory(&world);
    let resumes = |change: &dyn Fn(&mut SpaceLedger)| {
        let mut suffix = suffix_read(&read.space, &verified);
        change(&mut suffix);
        SpaceChain::resume(&verified, &suffix, &accounts)
            .unwrap()
            .is_some()
    };
    assert!(resumes(&|_| {}));
    let tip = verified.tip_id().to_owned();
    let root = verified.root().row.id.clone();
    let tip_rows = |change: fn(&mut Accepted<SpaceSuccessor>)| {
        let tip = tip.clone();
        move |space: &mut SpaceLedger| {
            space
                .successors
                .iter_mut()
                .filter(|successor| successor.row.id == tip)
                .for_each(change)
        }
    };
    assert!(!resumes(&|space| {
        space.successors.retain(|s| s.row.id != tip)
    }));
    assert!(!resumes(&tip_rows(|tip| {
        tip.position = Position(tip.position.0 + 1)
    })));
    assert!(!resumes(&tip_rows(|tip| tip.row.history[0] ^= 1)));
    assert!(!resumes(&|space| {
        for candidate in &mut space.roots {
            if candidate.row.id == root {
                candidate.position = Position(candidate.position.0 + 1);
            }
        }
    }));
    assert!(!resumes(&|space| space.roots.retain(|r| r.row.id != root)));
    assert!(!resumes(&|space| space.roots[early].row.signature[70] ^= 1));
}

/// Contract: a prefix is resumed only by a reader routing the signing
/// mechanisms its verifier routed. Bob signs with a mechanism the narrower
/// reader lacks: a full replay leaves the chain unresolved at his
/// successor, and resuming does not accept it either. A wider reader
/// replays in full too.
///
/// ```text
/// verified with {builtin, other}: v0 ── v1 by bob (other)
/// reader {builtin}: resume ──► None;  replay ──► unresolved at v1
/// ```
#[test]
fn a_reader_routing_other_signing_mechanisms_replays_in_full() {
    let (registry, _) = custom_registry(OTHER_SEAL);
    let mut world = World::with_registry(24, registry);
    world.account(ALICE);
    world.account_with(
        BOB,
        MechanismConfig {
            signature: OTHER_SIGN.into(),
            ..MechanismConfig::default()
        },
    );
    world.add_member(ALICE);
    world.add_member(BOB);
    world.create(ALICE);
    world.rotate(ALICE);
    world.rotate(BOB);
    let read = world.read();
    let wide = read.chain(&world).unwrap();
    assert_eq!(wide.versions.len(), 3);
    let verified = wide.verified_prefix(2).unwrap();

    let narrow = Registry::builtin();
    let accounts = directory(&world, &read, &narrow);
    let full = SpaceChain::replay(&read.space, &accounts).unwrap().unwrap();
    assert_eq!(full.versions.len(), 2);
    assert!(full.unresolved.is_some());
    let suffix = suffix_read(&read.space, &verified);
    assert_eq!(
        SpaceChain::resume(&verified, &suffix, &accounts).unwrap(),
        None
    );

    let narrow_verified = full.verified_prefix(1).unwrap();
    let accounts = read.directory(&world);
    let suffix = suffix_read(&read.space, &narrow_verified);
    assert_eq!(
        SpaceChain::resume(&narrow_verified, &suffix, &accounts).unwrap(),
        None
    );
}

/// Contract: a full replay never takes a read of only the suffix, and a
/// resume takes only a read of the suffix of its own prefix.
#[test]
fn a_read_of_only_the_suffix_serves_only_its_prefix() {
    let (world, _) = forked_world();
    let read = world.read();
    let chain = read.chain(&world).unwrap();
    let accounts = read.directory(&world);
    let verified = chain.verified_prefix(2).unwrap();
    let suffix = suffix_read(&read.space, &verified);
    assert_eq!(
        SpaceChain::replay(&suffix, &accounts).err(),
        Some(ProtocolError::InconsistentEvidence)
    );
    let other = chain.verified_prefix(1).unwrap();
    for (prefix, space) in [(&other, &suffix), (&verified, &read.space)] {
        assert_eq!(
            SpaceChain::resume(prefix, space, &accounts).err(),
            Some(ProtocolError::InconsistentEvidence)
        );
    }
}

/// Contract: a verified prefix resumes only in the application domain it
/// was verified in: the domain its chain's signatures use. A read whose
/// account directory is of another domain (another application or
/// environment) is refused, even over the same rows.
#[test]
fn a_prefix_resumes_only_in_the_domain_it_was_verified_in() {
    let mut world = World::new(26);
    world.account(ALICE);
    world.add_member(ALICE);
    world.create(ALICE);
    world.rotate(ALICE);
    world.rotate(ALICE);
    let read = world.read();
    let chain = read.chain(&world).unwrap();
    let verified = chain.verified_prefix(2).unwrap();

    let registry = Registry::builtin();
    let other = jazz_e2ee::protocol::domain::AppDomain::new(
        "00000000-0000-4000-8000-0000000000ff",
        Some("test"),
    )
    .unwrap();
    let elsewhere =
        AccountDirectory::new(&read.ledgers, &other, &registry, read.space.through).unwrap();
    let suffix = suffix_read(&read.space, &verified);
    assert_eq!(
        SpaceChain::resume(&verified, &suffix, &elsewhere).err(),
        Some(ProtocolError::InconsistentEvidence)
    );
    assert_eq!(
        SpaceChain::resume(&verified, &suffix, &read.directory(&world)).unwrap(),
        Some(chain)
    );
}

/// Contract: a prefix resumes only under the stage it was verified under
/// (§2.13, §3.3). One verified under `accept` is not resumed by a reader
/// under a stricter stage, whose full replay refuses what that stage
/// refuses.
///
/// ```text
/// alice: create, rotate ×2 ──► verified under accept (depth 2)
/// reader under refuse from the start: resume ──► None; replay ──► refuses
/// ```
#[test]
fn a_prefix_verified_under_another_stage_replays_in_full() {
    use jazz_e2ee::protocol::post_quantum::ClassicalKeys;
    let mut world = World::new(31);
    world.account(ALICE);
    world.account(BOB);
    world.add_member(ALICE);
    world.add_member(BOB);
    world.create(ALICE);
    world.rotate(ALICE);
    world.rotate(BOB);
    let read = world.read();
    let registry = Registry::builtin();
    let lax = directory(&world, &read, &registry);
    let verified = SpaceChain::replay(&read.space, &lax)
        .unwrap()
        .unwrap()
        .verified_prefix(2)
        .unwrap();

    let strict = directory(&world, &read, &registry).with_stage(ClassicalKeys::Refuse {
        unpublished_from: Position(0),
        from: Position(0),
    });
    // The stricter stage refuses every classical signature: no root is
    // valid, so the space has no chain under it.
    assert_eq!(SpaceChain::replay(&read.space, &strict).unwrap(), None);
    let suffix = suffix_read(&read.space, &verified);
    assert_eq!(
        SpaceChain::resume(&verified, &suffix, &strict).unwrap(),
        None,
        "resumed under another stage"
    );
    // Under the stage it was verified under, it resumes.
    assert!(
        SpaceChain::resume(&verified, &suffix, &lax)
            .unwrap()
            .is_some()
    );
}
