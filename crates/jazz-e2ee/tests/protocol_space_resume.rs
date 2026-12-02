//! Resuming a space's chain from a prefix the device verified before
//! (`E2EE_PROTOCOL.md` §3.3, §6.2): the read pins the prefix, only what
//! follows it is checked, and the result is the chain a full replay of the
//! same rows gives. A read that does not hold the prefix as verified
//! diverges, and the caller replays in full.
//!
//! Tests build records with the crate's own builders and accept them on
//! one sequence of positions, as `protocol_space.rs` does. Some accept rows
//! the server would refuse (tampered signatures, moved or rewritten rows)
//! to model a server that forks the chain.

mod common;

use common::TestRandom;
use common::mechanisms::{OTHER_SEAL, OTHER_SIGN, custom_registry};
use common::protocol::{Env, Ledger};
use common::space::*;
use jazz_e2ee::agility::MechanismConfig;
use jazz_e2ee::protocol::account::build::LocalDevice;
use jazz_e2ee::protocol::content::store::StoreOwner;
use jazz_e2ee::protocol::error::ProtocolError;
use jazz_e2ee::protocol::space::build::{self, Author};
use jazz_e2ee::protocol::space::members::DeliveryChain;
use jazz_e2ee::protocol::space::{
    AccountDirectory, Divergence, Resumed, SpaceChain, SpaceLedger, VerifiedPrefix,
};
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

fn chain_of(resumed: Resumed) -> SpaceChain {
    match resumed {
        Resumed::Chain(chain) => *chain,
        Resumed::Diverged(divergence) => panic!("diverged: {divergence:?}"),
    }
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
/// cut, with a read of only the suffix or of every successor, gives the
/// chain a full replay of the same rows gives. Chains are generated from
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
///           └─► resume(prefix, whole read)  ══ replay(whole read)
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
                (0..chain.versions().len()).map(|depth| chain.verified_prefix(depth).unwrap()),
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
            let whole = SpaceChain::resume(prefix, &read.space, &accounts).unwrap();
            assert_eq!(
                chain_of(whole),
                full,
                "seed {seed}, whole read, depth {}",
                prefix.depth()
            );
            let suffix = suffix_read(&read.space, prefix);
            let resumed = SpaceChain::resume(prefix, &suffix, &accounts).unwrap();
            assert_eq!(
                chain_of(resumed),
                full,
                "seed {seed}, suffix read, depth {}",
                prefix.depth()
            );
            resumes += 2;
        }
    }
    assert!(resumes > 100, "{resumes} resumes");
    assert!(unresolved > 0, "some chain ends unresolved");
    assert!(skipped > 0, "some chain skips versions");
}

/// Contract: the suffix is checked by the whole chain rule. A successor
/// of the verified tip by a device removed before it was accepted is
/// refused, and the next valid successor, by alice's own device, is taken.
///
/// ```text
/// v0 ── v1 (verified) ─┬─ s by alice's phone, removed before s ──✗
///                      └─ v2 by alice ──► next version
/// ```
#[test]
fn a_suffix_successor_by_a_removed_device_is_refused_and_the_next_valid_taken() {
    let mut world = World::new(21);
    world.account(ALICE);
    world.account(BOB);
    world.add_member(ALICE);
    world.add_member(BOB);
    world.create(ALICE);
    let v1 = {
        world.rotate(ALICE);
        world.current()
    };
    let read = world.read();
    let verified = read.chain(&world).unwrap().verified_prefix(1).unwrap();

    successor_by_removed_device(&mut world, ALICE);
    let by_phone = world.space.successors.last().unwrap().row.id.clone();
    let v2 = world.rotate(ALICE);

    let read = world.read();
    let accounts = read.directory(&world);
    let full = read.chain(&world).unwrap();
    let suffix = suffix_read(&read.space, &verified);
    assert!(suffix.successors.iter().any(|s| s.row.id == by_phone));
    let resumed = chain_of(SpaceChain::resume(&verified, &suffix, &accounts).unwrap());
    let epochs: Vec<_> = resumed
        .versions()
        .iter()
        .map(|v| v.epoch_id.as_str())
        .collect();
    assert_eq!(epochs[1..], [v1.as_str(), v2.as_str()]);
    assert_eq!(resumed, full);
}

/// Contract: resuming does not read the history of an account that wrote
/// only inside the verified prefix. Bob rotates, then resets his account;
/// alice rotates after. The device resumes with no ledger of Bob's, where a
/// full replay of the same rows needs it.
///
/// ```text
/// v0 ── v1 by bob (verified) ── bob resets ── v2 by alice
/// resume(read without bob's account) ══ replay(read with it)
/// ```
#[test]
fn an_author_who_reset_after_rotating_is_not_read_again() {
    let mut world = World::new(22);
    world.account(ALICE);
    world.account(BOB);
    world.add_member(ALICE);
    world.add_member(BOB);
    world.create(ALICE);
    world.rotate(ALICE);
    world.rotate(BOB);
    let read = world.read();
    let verified = read.chain(&world).unwrap().verified_prefix(2).unwrap();
    assert_eq!(verified.successors()[1].row.author_account_id, BOB);

    world.reset(BOB);
    world.rotate(ALICE);

    let read = world.read();
    let full = read.chain(&world).unwrap();
    assert_eq!(full.versions().len(), 4);
    let without_bob: Vec<_> = read
        .ledgers
        .iter()
        .filter(|ledger| ledger.account_id != BOB)
        .cloned()
        .collect();
    let accounts = AccountDirectory::new(
        &without_bob,
        &world.shared.domain,
        &world.shared.registry,
        read.space.through,
    )
    .unwrap();
    assert_eq!(
        SpaceChain::replay(&read.space, &accounts).err(),
        Some(ProtocolError::InconsistentEvidence),
        "a full replay needs bob's history"
    );
    let suffix = suffix_read(&read.space, &verified);
    assert_eq!(
        chain_of(SpaceChain::resume(&verified, &suffix, &accounts).unwrap()),
        full
    );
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

/// Contract: a read that does not hold the verified prefix as verified
/// diverges, and nothing of it is used: the root or the last successor
/// missing, moved or changed, a successor inside the prefix changed (seen
/// in a read of every successor), a root ordered before the space's root
/// now valid, a read at an earlier cut. Each is the server showing another
/// chain than the one the device verified.
///
/// ```text
/// verified: r ── s1 ── s2 ── s3      server shows:
///   r moved / missing ────────────► Root
///   earlier root now valid ───────► EarlierRoot
///   s3 missing / moved / changed ─► Tip
///   s1 changed (every successor) ─► Prefix
///   earlier cut ──────────────────► Stale
/// ```
#[test]
fn a_read_that_differs_from_the_verified_prefix_diverges() {
    let (mut world, early) = forked_world();
    let read = world.read();
    let verified = read.chain(&world).unwrap().verified_prefix(3).unwrap();
    world.rotate(BOB);
    let read = world.read();
    let accounts = read.directory(&world);
    let resume =
        |space: &SpaceLedger| match SpaceChain::resume(&verified, space, &accounts).unwrap() {
            Resumed::Chain(_) => None,
            Resumed::Diverged(divergence) => Some(divergence),
        };
    let both = |change: &dyn Fn(&mut SpaceLedger)| {
        let mut whole = read.space.clone();
        change(&mut whole);
        let mut suffix = suffix_read(&read.space, &verified);
        change(&mut suffix);
        (resume(&whole), resume(&suffix))
    };
    assert_eq!(both(&|_| {}), (None, None));
    let tip = verified.tip_id().to_owned();
    let middle = verified.successors()[0].row.id.clone();
    let root = verified.root().row.id.clone();

    let tip_missing = both(&|space| space.successors.retain(|s| s.row.id != tip));
    assert_eq!(tip_missing, (Some(Divergence::Tip), Some(Divergence::Tip)));
    let moved = |id: String| {
        move |space: &mut SpaceLedger| {
            for successor in &mut space.successors {
                if successor.row.id == id {
                    successor.position = Position(successor.position.0 + 1);
                }
            }
        }
    };
    assert_eq!(
        both(&moved(tip.clone())),
        (Some(Divergence::Tip), Some(Divergence::Tip))
    );
    let tip_changed = both(&|space| {
        for successor in &mut space.successors {
            if successor.row.id == tip {
                successor.row.history[0] ^= 1;
            }
        }
    });
    assert_eq!(tip_changed, (Some(Divergence::Tip), Some(Divergence::Tip)));
    // A middle row is in a read of every successor only.
    let middle_changed = both(&|space| {
        for successor in &mut space.successors {
            if successor.row.id == middle {
                successor.row.history[0] ^= 1;
            }
        }
    });
    assert_eq!(middle_changed, (Some(Divergence::Prefix), None));

    let root_moved = both(&|space| {
        for candidate in &mut space.roots {
            if candidate.row.id == root {
                candidate.position = Position(candidate.position.0 + 1);
            }
        }
    });
    assert_eq!(root_moved, (Some(Divergence::Root), Some(Divergence::Root)));
    let root_missing = both(&|space| space.roots.retain(|r| r.row.id != root));
    assert_eq!(
        root_missing,
        (Some(Divergence::Root), Some(Divergence::Root))
    );
    let earlier_valid = both(&|space| space.roots[early].row.signature[70] ^= 1);
    assert_eq!(
        earlier_valid,
        (Some(Divergence::EarlierRoot), Some(Divergence::EarlierRoot))
    );

    // A read at a cut before the one the prefix was verified in.
    let mut earlier = world.read();
    earlier.space.through = Position(verified.through().0 - 1);
    earlier
        .space
        .successors
        .retain(|s| s.position <= earlier.space.through);
    earlier
        .space
        .deliveries
        .retain(|d| d.position <= earlier.space.through);
    earlier
        .space
        .members
        .retain(|m| m.position <= earlier.space.through);
    for ledger in &mut earlier.ledgers {
        *ledger = ledger.before(Position(verified.through().0));
        ledger.through = earlier.space.through;
    }
    let accounts = earlier.directory(&world);
    assert_eq!(
        SpaceChain::resume(&verified, &earlier.space, &accounts).unwrap(),
        Resumed::Diverged(Divergence::Stale)
    );
}

/// Contract: a prefix is resumed only by a reader routing the signing
/// mechanisms its verifier routed. Bob signs with a mechanism the narrower
/// reader lacks: a full replay leaves the chain unresolved at his
/// successor, and resuming does not accept it either. A wider reader
/// replays in full too.
///
/// ```text
/// verified with {builtin, other}: v0 ── v1 by bob (other)
/// reader {builtin}: resume ──► Mechanisms;  replay ──► unresolved at v1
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
    assert_eq!(wide.versions().len(), 3);
    let verified = wide.verified_prefix(2).unwrap();

    let narrow = Registry::builtin();
    let accounts = directory(&world, &read, &narrow);
    let full = SpaceChain::replay(&read.space, &accounts).unwrap().unwrap();
    assert_eq!(full.versions().len(), 2);
    assert!(full.unresolved.is_some());
    for space in [read.space.clone(), suffix_read(&read.space, &verified)] {
        assert_eq!(
            SpaceChain::resume(&verified, &space, &accounts).unwrap(),
            Resumed::Diverged(Divergence::Mechanisms)
        );
    }

    let narrow_verified = full.verified_prefix(1).unwrap();
    let accounts = read.directory(&world);
    assert_eq!(
        SpaceChain::resume(&narrow_verified, &read.space, &accounts).unwrap(),
        Resumed::Diverged(Divergence::Mechanisms)
    );
}

/// Contract: a full replay never takes a read of only the suffix, and a
/// suffix read made for another prefix is refused.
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
    assert_eq!(
        SpaceChain::resume(&other, &suffix, &accounts).err(),
        Some(ProtocolError::InconsistentEvidence)
    );
}

/// Known limit, pinned and listed in §8 ("A device checks only what
/// follows the chain it verified"): an account's kind is decided over the
/// whole read (§2.4 step 1), so a valid `device-account` root accepted
/// later makes the account's earlier `app` roots not count, and a fresh
/// replay drops what its devices signed under them. A resumed device keeps a successor it
/// verified before. The server refuses an `app` root for an account its
/// registry says a device-account identity founded (R6), and an app
/// account's registry ID cannot be derived from a key, so only a server
/// that breaks R6 reaches this; that server could already sign as the
/// account to every client until the real root appears.
///
/// ```text
/// mallory's server: app root for X ── X rotates (v2, verified)
/// X's own identity: device-account root for X
/// fresh replay: v2 dropped (X had no counting root)   resume: v2 kept
/// ```
#[test]
fn a_later_device_account_root_does_not_change_a_resumed_verdict() {
    let identity = Env::device_account([9; 32]);
    let x = identity.account.clone();
    let mut world = World::new(25);
    world.account(ALICE);
    // An `app` root for the device account's ID.
    world.account(&x);
    world.add_member(ALICE);
    world.add_member(&x);
    world.create(ALICE);
    world.rotate(ALICE);
    world.rotate(&x);
    let read = world.read();
    let verified = read.chain(&world).unwrap().verified_prefix(2).unwrap();

    world.with_account(&x, |entry, rng| {
        let device: LocalDevice = identity.device(rng);
        let mut own = Ledger::new(&x);
        own.advance_to(entry.ledger.next_position());
        own.request(&device, rng);
        own.root(&identity, &device, 0, rng);
        entry.ledger.advance_to(own.next_position());
        entry.ledger.public.keys.extend(own.public.keys);
        entry.ledger.public.roots.extend(own.public.roots);
        entry
            .ledger
            .public
            .account_keys
            .extend(own.public.account_keys);
    });

    let read = world.read();
    let accounts = read.directory(&world);
    let fresh = read.chain(&world).unwrap();
    assert_eq!(
        fresh.versions().len(),
        2,
        "a fresh replay drops X's successor"
    );
    for space in [read.space.clone(), suffix_read(&read.space, &verified)] {
        let resumed = chain_of(SpaceChain::resume(&verified, &space, &accounts).unwrap());
        assert_eq!(resumed.versions().len(), 3, "the resumed chain keeps it");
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
    for space in [read.space.clone(), suffix_read(&read.space, &verified)] {
        assert_eq!(
            SpaceChain::resume(&verified, &space, &elsewhere).err(),
            Some(ProtocolError::InconsistentEvidence)
        );
        assert_eq!(
            chain_of(SpaceChain::resume(&verified, &space, &read.directory(&world)).unwrap()),
            chain
        );
    }
}

/// Contract: a held-chain record never moves a prefix to another
/// application domain. A store owner of another domain refuses to seal a
/// prefix verified in this one, so no record of it loads there and resumes
/// a read of that domain; in its own domain the record loads and resumes.
///
/// ```text
/// verified in D ──seal (owner in D')──✗ InconsistentEvidence
/// verified in D ──seal (owner in D)──► load ──► resume in D ✓, in D' ✗
/// ```
#[test]
fn a_record_never_moves_a_prefix_to_another_domain() {
    let mut world = World::new(28);
    world.account(ALICE);
    world.add_member(ALICE);
    world.create(ALICE);
    world.rotate(ALICE);
    world.rotate(ALICE);
    let read = world.read();
    let chain = read.chain(&world).unwrap();
    let verified = chain.verified_prefix(2).unwrap();
    let root = chain.root().row.clone();
    let successors: Vec<_> = verified
        .successors()
        .iter()
        .map(|successor| successor.row.clone())
        .collect();

    let registry = Registry::builtin();
    let other = jazz_e2ee::protocol::domain::AppDomain::new(
        "00000000-0000-4000-8000-0000000000ff",
        Some("test"),
    )
    .unwrap();
    let elsewhere =
        AccountDirectory::new(&read.ledgers, &other, &registry, read.space.through).unwrap();
    let device = &world.accounts[ALICE].device;
    let owner_in = |domain| StoreOwner {
        registry: &registry,
        domain,
        account_id: ALICE,
        device,
    };
    let resume_through = |owner: &StoreOwner<'_>, accounts: &AccountDirectory<'_>| {
        let record = owner.seal_held_chain(&verified)?;
        let loaded = owner
            .load_held_chain(&record, &root, &successors)?
            .expect("a record the owner just sealed loads");
        SpaceChain::resume(&loaded, &read.space, accounts)
    };

    assert_eq!(
        resume_through(&owner_in(&other), &elsewhere).err(),
        Some(ProtocolError::InconsistentEvidence)
    );
    assert_eq!(
        owner_in(&other).seal_held_chain(&verified).err(),
        Some(ProtocolError::InconsistentEvidence)
    );
    let own = owner_in(&world.shared.domain);
    assert_eq!(
        chain_of(resume_through(&own, &read.directory(&world)).unwrap()),
        chain
    );
    assert_eq!(
        resume_through(&own, &elsewhere).err(),
        Some(ProtocolError::InconsistentEvidence)
    );
}

/// Contract: with every successor read, a resume runs the chain rule over
/// the recorded versions too, so it never follows a recorded successor
/// past a valid successor ordered before it that names the same version.
/// The device verified a read that hid that earlier successor; a read of
/// every successor that shows it diverges, and the full replay takes it.
/// A read of only the suffix does not hold it: that change goes unnoticed
/// (§8).
///
/// ```text
/// server:     R ── a (position 1)      R ── b (position 2)
/// verified:   R ── b                    (a hidden)
/// read of every successor ──► diverged (sibling); replay: R ── a
/// ```
#[test]
fn a_valid_earlier_sibling_of_a_recorded_successor_is_not_skipped() {
    let mut world = World::new(27);
    world.account(ALICE);
    world.account(BOB);
    world.add_member(ALICE);
    world.add_member(BOB);
    world.create(ALICE);
    let root_epoch = world
        .read()
        .chain(&world)
        .unwrap()
        .root()
        .row
        .epoch_id
        .clone();
    world.deliver(ALICE, BOB, &root_epoch);
    let earlier = world.build_rotation(ALICE, false).unwrap();
    let recorded = world.build_rotation(BOB, false).unwrap();
    let earlier_epoch = world.accept_rotation(earlier);
    world.accept_rotation(recorded);

    let read = world.read();
    let mut hidden = Read {
        ledgers: read.ledgers.clone(),
        space: read.space.clone(),
    };
    hidden
        .space
        .successors
        .retain(|row| row.row.epoch_id != earlier_epoch);
    let shown = hidden.chain(&world).unwrap();
    assert_eq!(shown.versions().len(), 2);
    let verified = shown.verified_prefix(1).unwrap();

    let accounts = read.directory(&world);
    let full = SpaceChain::replay(&read.space, &accounts).unwrap().unwrap();
    assert_eq!(full.versions()[1].epoch_id, earlier_epoch);
    assert_eq!(
        SpaceChain::resume(&verified, &read.space, &accounts).unwrap(),
        Resumed::Diverged(Divergence::Sibling)
    );
    // The suffix read holds only what names the recorded tip.
    let suffix = suffix_read(&read.space, &verified);
    assert!(
        chain_of(SpaceChain::resume(&verified, &suffix, &accounts).unwrap())
            .versions()
            .len()
            == 2
    );
}

/// Contract: a delivery chain is reused only for a read of the same kind
/// as the one it was verified from: the successors after the same prefix,
/// or every successor. With a prefix of the root alone, the suffix read and
/// a read of every successor hold the same rows here, yet a resumed chain
/// is not reused for the full read, nor a replayed one for the suffix.
///
/// ```text
/// R ── s1 ── s2; prefix: R
/// resumed from R, read again after R ──► reused
/// resumed from R, read of every successor (same rows) ──► not reused
/// replayed, read after R (same rows) ──► not reused
/// ```
#[test]
fn a_delivery_chain_is_reused_only_for_a_read_of_the_same_kind() {
    let mut world = World::new(27);
    world.account(ALICE);
    world.add_member(ALICE);
    world.create(ALICE);
    world.rotate(ALICE);
    world.rotate(ALICE);
    let read = world.read();
    let registry = &world.shared.registry;
    let accounts = directory(&world, &read, registry);
    let prefix = read.chain(&world).unwrap().verified_prefix(0).unwrap();
    let suffix = suffix_read(&read.space, &prefix);
    assert_eq!(suffix.successors, read.space.successors, "the same rows");

    let resumed = DeliveryChain::resume(&prefix, &suffix, &accounts, registry)
        .unwrap()
        .unwrap();
    assert!(resumed.reuse(&suffix, &accounts).unwrap().is_some());
    assert!(resumed.reuse(&read.space, &accounts).unwrap().is_none());

    let replayed = DeliveryChain::replay(&read.space, &accounts, registry)
        .unwrap()
        .unwrap();
    assert!(replayed.reuse(&read.space, &accounts).unwrap().is_some());
    assert!(replayed.reuse(&suffix, &accounts).unwrap().is_none());
}
