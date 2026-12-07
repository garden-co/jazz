//! Delivery compaction: which deliveries of a superseded version the rule
//! allows deleting, and that deleting them takes no version from any
//! member.
//!
//! These are protocol-level tests: the rule is a pure function of one
//! read, so the tests build spaces with the crate's own builders on one
//! sequence of positions, delete what the rule allows straight from the
//! ledger, and replay acquisition from empty local state. The server's
//! delete policy and the clients that run compaction are tested with the
//! system tables and the client.

mod common;

use std::collections::{BTreeMap, BTreeSet};

use common::TestRandom;
use common::mechanisms::{OTHER_SEAL, OTHER_SIGN, custom_registry};
use common::space::*;
use jazz_e2ee::agility::MechanismConfig;
use jazz_e2ee::protocol::ProtocolError;
use jazz_e2ee::protocol::error::UnsupportedCapability;
use jazz_e2ee::protocol::space::compact::{
    FurtherRead, KeptVersion, NarrowCompaction, VersionCompaction, compactable, compactable_narrow,
    compaction_epochs, narrow_compaction_epochs,
};
use jazz_e2ee::protocol::space::members::{UnsupportedMember, lacking_held, rotation_mark};
use jazz_e2ee::protocol::space::{AccountDirectory, SpaceChain, SpaceLedger};
use jazz_e2ee::registry::Registry;

/// Alice's space with `members` as members (Alice first), created by
/// Alice, with v0 delivered by Alice to every other member.
fn space(seed: u64, members: &[&str]) -> World {
    let mut world = World::new(seed);
    for account in members {
        world.account(account);
    }
    for account in members {
        world.add_member(account);
    }
    world.create(ALICE);
    let v0 = world.current();
    for account in &members[1..] {
        world.deliver(ALICE, account, &v0);
    }
    world
}

/// The rule for the version at `depth`, by `compactor`, over a read of
/// exactly the epochs [`compaction_epochs`] names. A narrow read (the
/// version, the next one, then the rest only for members still waiting)
/// gives the same answer.
fn compaction(world: &World, compactor: &str, depth: usize) -> VersionCompaction {
    let read = world.read();
    let directory = read.directory(world);
    let chain = read.chain(world).unwrap();
    let keys = world.acquire(compactor).keys;
    let epochs = compaction_epochs(&chain, &keys, depth).unwrap();
    let ledger = read.space.clone().for_epochs(epochs);
    let found = compactable(&chain, &ledger, &directory, &keys, depth).unwrap();
    let first = read
        .space
        .clone()
        .for_epochs(narrow_compaction_epochs(&chain, &keys, depth).unwrap());
    let narrow = match compactable_narrow(&chain, &first, &[], &directory, &keys, depth).unwrap() {
        NarrowCompaction::Decided(narrow) => narrow,
        NarrowCompaction::Further(further) => {
            let reads = further_reads(&read.space, &further);
            match compactable_narrow(&chain, &first, &reads, &directory, &keys, depth).unwrap() {
                NarrowCompaction::Decided(narrow) => narrow,
                NarrowCompaction::Further(again) => panic!("asked twice: {again:?}"),
            }
        }
    };
    assert_eq!(narrow, found, "a narrow read decides as a read of the run");
    found
}

/// For each account `further` names, its deliveries of the named epochs,
/// read from `space` at the same cut.
fn further_reads(space: &SpaceLedger, further: &FurtherRead) -> Vec<SpaceLedger> {
    further
        .accounts
        .iter()
        .map(|account| {
            let mut read = SpaceLedger::one_account(address(), space.through, account);
            read.deliveries = space
                .deliveries
                .iter()
                .filter(|delivery| &delivery.row.recipient_account_id == account)
                .cloned()
                .collect();
            read.for_epochs(further.epochs.clone())
        })
        .collect()
}

/// Deletes what the rule allows for the version at `depth`.
fn compact(world: &mut World, compactor: &str, depth: usize) -> VersionCompaction {
    let found = compaction(world, compactor, depth);
    let gone: BTreeSet<_> = found
        .deletable
        .iter()
        .map(|delivery| delivery.delivery_id.clone())
        .collect();
    world
        .space
        .deliveries
        .retain(|delivery| !gone.contains(&delivery.row.id));
    found
}

/// Compacts every version, in `order` of depth.
fn compact_all(world: &mut World, compactor: &str, order: impl IntoIterator<Item = usize>) {
    for depth in order {
        compact(world, compactor, depth);
    }
}

fn depth(world: &World) -> usize {
    world.read().chain(world).unwrap().current_depth().unwrap()
}

/// The versions each account's default device acquires from empty local
/// state.
fn acquired(world: &World, accounts: &[&str]) -> BTreeMap<String, BTreeSet<String>> {
    accounts
        .iter()
        .map(|account| {
            let keys = world.acquire(account).keys;
            (
                account.to_string(),
                keys.epoch_ids().map(str::to_owned).collect(),
            )
        })
        .collect()
}

fn lacking(world: &World, holder: &str) -> Vec<(String, Vec<String>)> {
    let read = world.read();
    let chain = read.chain(world).unwrap();
    lacking_held(
        &chain,
        &read.space,
        &read.directory(world),
        &world.acquire(holder).keys,
    )
    .unwrap()
    .lacking
    .into_iter()
    .map(|entry| (entry.account_id, entry.epoch_ids))
    .collect()
}

/// The recipients of the deletable deliveries, sorted.
fn recipients(found: &VersionCompaction) -> Vec<String> {
    let mut found: Vec<_> = found
        .deletable
        .iter()
        .map(|delivery| delivery.recipient_account_id.clone())
        .collect();
    found.sort();
    found
}

fn deliveries_of(world: &World, epoch: &str) -> Vec<String> {
    let mut found: Vec<_> = world
        .space
        .deliveries
        .iter()
        .filter(|delivery| delivery.row.key_epoch_id == epoch)
        .map(|delivery| delivery.row.recipient_account_id.clone())
        .collect();
    found.sort();
    found
}

/// The issue's example: Carol creates the space and delivers v0 to Alice
/// and Bob; Alice rotates to v1, delivering to Bob and Carol. Both v0
/// deliveries may go: Alice wrote v1's successor, and Bob has a delivery
/// of v1. A new device of Bob then opens v1 from his delivery and v0 from
/// the successor's `history`.
///
/// ```text
/// carol ──root v0──► space ──delivery(v0)──► alice, bob
/// alice ──successor v1 (history → v0) + delivery(v1)──► bob, carol
/// compact v0: delete delivery(v0)→alice, delivery(v0)→bob
/// bob's new phone: delivery(v1) ✓ → history → v0 ✓
/// ```
#[test]
fn the_issue_example_deletes_both_superseded_deliveries() {
    let mut world = World::new(1);
    for account in [ALICE, BOB, CAROL] {
        world.account(account);
        world.add_member(account);
    }
    world.create(CAROL);
    let v0 = world.current();
    world.deliver(CAROL, ALICE, &v0);
    world.deliver(CAROL, BOB, &v0);
    let v1 = world.rotate(ALICE);

    let found = compact(&mut world, ALICE, 0);
    assert_eq!(found.kept, None);
    assert_eq!(recipients(&found), [ALICE, BOB]);
    assert!(found.waiting.is_empty());
    assert!(deliveries_of(&world, &v0).is_empty());

    let phone = world.approve_device(BOB);
    let read = world.read();
    let chain = read.chain(&world).unwrap();
    let own = world.own_with(BOB, &phone).unwrap();
    let bob = jazz_e2ee::protocol::space::acquire(
        &chain,
        &read.space,
        &read.directory(&world),
        &own.epoch_keys,
    )
    .unwrap();
    assert!(bob.keys.holds(&v0));
    assert!(bob.keys.holds(&v1));
}

/// The current version's deliveries are never deletable (rule 2): the
/// needs-rotation mark, key holders and who lacks a key read them. A
/// removed member that held the current version still marks the space
/// after compaction; its deliveries of an earlier version may go, as may a
/// removed member's that never got anything newer.
///
/// ```text
/// alice ──delivery(v0)──► bob, carol, dave
/// dave removed; alice rotates to v1 ──► bob, carol
/// bob removed (holds v1: the space needs rotation)
/// compact v1: kept (current)      compact v0: bob, carol, dave
/// ```
#[test]
fn the_current_version_is_kept_and_removed_members_lose_only_older_rows() {
    let mut world = space(2, &[ALICE, BOB, CAROL, DAVE]);
    world.remove_member(DAVE);
    let v1 = world.rotate(ALICE);
    world.remove_member(BOB);
    let before = rotation_mark(
        &world.read().chain(&world).unwrap(),
        &world.read().space,
        &world.read().directory(&world),
    )
    .unwrap();
    assert_eq!(before.former_members, [BOB]);

    let current = compact(&mut world, ALICE, 1);
    assert_eq!(current.kept, Some(KeptVersion::Current));
    assert!(current.deletable.is_empty());
    assert_eq!(
        recipients(&compact(&mut world, ALICE, 0)),
        [BOB, CAROL, DAVE]
    );

    assert_eq!(deliveries_of(&world, &v1), [BOB, CAROL]);
    let read = world.read();
    let after = rotation_mark(
        &read.chain(&world).unwrap(),
        &read.space,
        &read.directory(&world),
    )
    .unwrap();
    assert_eq!(after, before);
    assert!(after.needs_rotation());
    assert_eq!(acquired(&world, &[CAROL])[CAROL].len(), 2);
}

/// A member that has not yet received the next version keeps its delivery
/// of this one: its delivery is its only key. Once a holder delivers the
/// next version, it may go.
#[test]
fn a_member_waiting_for_the_next_version_keeps_its_delivery() {
    let mut world = space(3, &[ALICE, BOB, CAROL]);
    let v0 = world.current();
    world.remove_member(BOB);
    let v1 = world.rotate(ALICE);
    world.add_member(BOB);

    let found = compact(&mut world, ALICE, 0);
    assert_eq!(recipients(&found), [CAROL]);
    assert_eq!(found.waiting, [BOB]);
    assert_eq!(deliveries_of(&world, &v0), [BOB]);
    assert!(world.acquire(BOB).keys.holds(&v0));

    world.deliver(CAROL, BOB, &v1);
    assert_eq!(recipients(&compact(&mut world, ALICE, 0)), [BOB]);
    let bob = world.acquire(BOB).keys;
    assert!(bob.holds(&v0) && bob.holds(&v1));
}

/// A recipient whose newer delivery names an account epoch of a
/// generation it has since reset (§2.11) cannot open it, so it lacks the
/// newer version and keeps its delivery.
#[test]
fn a_newer_delivery_to_a_reset_generation_does_not_count() {
    let mut world = space(4, &[ALICE, BOB, CAROL]);
    let v0 = world.current();
    world.rotate(ALICE);
    world.reset(BOB);

    let found = compact(&mut world, ALICE, 0);
    assert_eq!(recipients(&found), [CAROL]);
    assert_eq!(found.waiting, [BOB]);
    assert_eq!(deliveries_of(&world, &v0), [BOB]);
}

/// The stranding case: an existing space whose v0..v5 were never
/// compacted gains v6, whose author compacts the version it replaced (v5)
/// first. Compacting v0..v4 afterwards still clears them: each member's
/// v6 envelope reaches every older version through ordinary links, even
/// though its v5 delivery is gone. Only v6's deliveries remain, and every
/// member acquires every version.
///
/// ```text
/// v0 → v1 → … → v5 (never compacted) → v6 (alice)
/// compact v5, then v0, v1, …, v4 ⇒ only delivery(v6) rows remain
/// ```
#[test]
fn compacting_the_replaced_version_first_strands_nothing_older() {
    let mut world = space(5, &[ALICE, BOB, CAROL]);
    for rotator in [BOB, CAROL, ALICE, BOB, CAROL] {
        world.rotate(rotator);
    }
    let before = acquired(&world, &[ALICE, BOB, CAROL]);
    let v6 = world.rotate(ALICE);
    assert_eq!(depth(&world), 6);

    compact(&mut world, ALICE, 5);
    compact_all(&mut world, ALICE, 0..5);

    let remaining: BTreeSet<_> = world
        .space
        .deliveries
        .iter()
        .map(|delivery| delivery.row.key_epoch_id.clone())
        .collect();
    assert_eq!(remaining, BTreeSet::from([v6.clone()]));
    assert_eq!(deliveries_of(&world, &v6), [BOB, CAROL]);
    let after = acquired(&world, &[ALICE, BOB, CAROL]);
    for (account, held) in before {
        assert!(held.is_subset(&after[&account]), "{account}");
        assert_eq!(after[&account].len(), 7, "{account}");
    }
}

/// Generated chains of ordinary rotations by random members, with members
/// that miss rotations and catch up later: compacting every version
/// (oldest first, or newest first) takes no version from any member and
/// makes nobody lack a version (rule 1, and compaction never causes a
/// delivery), and both orders delete the same rows.
#[test]
fn generated_ordinary_chains_lose_no_version_in_either_order() {
    let accounts = [ALICE, BOB, CAROL, DAVE];
    for seed in 10..13 {
        let build = || {
            let mut world = space(seed, &accounts);
            let mut rng = TestRandom(seed);
            // Who holds the current version: every member has v0.
            let mut holding: Vec<&str> = accounts.to_vec();
            for _ in 0..6 {
                let rotator = holding[rng.below(holding.len())];
                let away: Vec<&str> = accounts
                    .iter()
                    .copied()
                    .filter(|account| *account != rotator && rng.below(3) == 0)
                    .collect();
                for account in &away {
                    world.remove_member(account);
                }
                let epoch = world.rotate(rotator);
                holding = accounts
                    .iter()
                    .copied()
                    .filter(|account| !away.contains(account))
                    .collect();
                for account in &away {
                    world.add_member(account);
                    if rng.below(2) == 0 {
                        world.deliver(rotator, account, &epoch);
                        holding.push(account);
                    }
                }
            }
            world
        };
        let mut oldest = build();
        let mut newest = build();
        let stored = oldest.space.deliveries.len();
        let before = acquired(&oldest, &accounts);
        let lacks = lacking(&oldest, ALICE);
        let top = depth(&oldest);
        compact_all(&mut oldest, ALICE, 0..top);
        compact_all(&mut newest, ALICE, (0..top).rev());
        assert_eq!(acquired(&oldest, &accounts), before, "seed {seed}");
        assert_eq!(acquired(&newest, &accounts), before, "seed {seed}");
        assert_eq!(lacking(&oldest, ALICE), lacks, "seed {seed}");
        let ids = |world: &World| {
            world
                .space
                .deliveries
                .iter()
                .map(|delivery| delivery.row.id.clone())
                .collect::<BTreeSet<_>>()
        };
        assert_eq!(ids(&oldest), ids(&newest), "seed {seed}");
        assert!(ids(&oldest).len() < stored, "seed {seed}");
    }
}

/// A recovery rotation (§3.5) skips versions: their deliveries are kept,
/// as are those of the version a recovery rotation follows (rule 3),
/// since no `history` link opens it. Here Carol's recovery v3 wraps v1,
/// skipping v2, while Bob holds v1 only from Alice's delivery and v2 from
/// his own successor: deleting his v1 delivery would take v1 from him.
///
/// ```text
/// v0 ──► v1 (alice only) ──recovery──► v2 (bob; history → v0) ──recovery──► v3 (carol; history → v1)
/// alice ──delivery(v1)──► bob, carol          bob is away for v3
/// kept: v1 (recovery follows), v2 (skipped), v3 (current)
/// ```
#[test]
fn versions_around_recovery_rotations_are_kept() {
    let mut world = space(6, &[ALICE, BOB, CAROL]);
    let v0 = world.current();
    world.remove_member(BOB);
    world.remove_member(CAROL);
    let v1 = world.rotate(ALICE);
    world.add_member(BOB);
    world.remove_member(CAROL);
    let recovery = world.build_rotation(BOB, true).unwrap();
    assert_eq!(recovery.records.successor.history_epoch_id, v0);
    let v2 = world.accept_rotation(recovery);
    world.add_member(CAROL);
    world.deliver(ALICE, BOB, &v1);
    world.deliver(ALICE, CAROL, &v1);
    world.remove_member(BOB);
    let recovery = world.build_rotation(CAROL, true).unwrap();
    assert_eq!(recovery.records.successor.history_epoch_id, v1);
    let v3 = world.accept_rotation(recovery);
    world.add_member(BOB);
    let chain = world.read().chain(&world).unwrap();
    assert_eq!(chain.skipped(), [2]);

    let before = acquired(&world, &[ALICE, BOB, CAROL]);
    let lacks = lacking(&world, ALICE);
    compact_all(&mut world, ALICE, 0..4);
    assert_eq!(acquired(&world, &[ALICE, BOB, CAROL]), before);
    assert_eq!(lacking(&world, ALICE), lacks);
    assert!(deliveries_of(&world, &v0).is_empty());
    assert_eq!(deliveries_of(&world, &v1), [BOB, CAROL]);
    assert_eq!(
        [1, 2, 3].map(|depth| compaction(&world, ALICE, depth).kept),
        [
            Some(KeptVersion::RecoveryFollowed),
            Some(KeptVersion::Skipped),
            Some(KeptVersion::Current)
        ]
    );
    assert!(before[BOB].contains(&v1) && !before[BOB].contains(&v3));
    assert!(before[BOB].contains(&v2));

    // A new device of Bob reads v1 after compaction.
    let phone = world.approve_device(BOB);
    let read = world.read();
    let chain = read.chain(&world).unwrap();
    let own = world.own_with(BOB, &phone).unwrap();
    let bob = jazz_e2ee::protocol::space::acquire(
        &chain,
        &read.space,
        &read.directory(&world),
        &own.epoch_keys,
    )
    .unwrap();
    assert!(bob.keys.holds(&v1));
}

/// Versions inside a skipped range are kept (rule 3) even where an
/// ordinary link above opens them: holders deliver a skipped version to
/// every member without an envelope of that exact version, so deleting one
/// would cause a delivery on the next pass.
///
/// ```text
/// v0 ──► v1 ──► v2 (alice only) ──recovery──► v3 (bob; history → v0)
/// alice ──delivery(v1), delivery(v2)──► bob, carol
/// kept: v1, v2 (skipped)        compact v0: bob, carol
/// ```
#[test]
fn skipped_versions_are_kept_even_when_a_link_opens_them() {
    let mut world = space(7, &[ALICE, BOB, CAROL]);
    world.remove_member(BOB);
    world.remove_member(CAROL);
    let v1 = world.rotate(ALICE);
    let v2 = world.rotate(ALICE);
    world.add_member(BOB);
    world.add_member(CAROL);
    let recovery = world.build_rotation(BOB, true).unwrap();
    world.accept_rotation(recovery);
    for epoch in [&v1, &v2] {
        world.deliver(ALICE, BOB, epoch);
        world.deliver(ALICE, CAROL, epoch);
    }
    assert_eq!(world.read().chain(&world).unwrap().skipped(), [1, 2]);
    let before = acquired(&world, &[ALICE, BOB, CAROL]);
    let lacks = lacking(&world, ALICE);
    assert!(lacks.is_empty());

    compact_all(&mut world, ALICE, 0..3);
    assert_eq!(acquired(&world, &[ALICE, BOB, CAROL]), before);
    assert_eq!(lacking(&world, ALICE), lacks);
    assert_eq!(deliveries_of(&world, &v1), [BOB, CAROL]);
    assert_eq!(deliveries_of(&world, &v2), [BOB, CAROL]);
    assert_eq!(
        [1, 2].map(|depth| compaction(&world, ALICE, depth).kept),
        [Some(KeptVersion::Skipped); 2]
    );
}

/// A `history` link that does not open (§3.4 `broken-history`) gives the
/// compactor no key of the versions above it, so it has not verified that
/// link and keeps everything below it, as a device falls back to its older
/// deliveries.
///
/// ```text
/// alice ──successor v1 (history later damaged)──► space
/// carol ──successor v2──► space
/// bob holds v0 only (from his delivery)        compact v0: kept
/// ```
#[test]
fn a_history_link_the_compactor_cannot_open_keeps_everything_below_it() {
    let mut world = space(8, &[ALICE, BOB, CAROL]);
    let v0 = world.current();
    let v1 = world.rotate(ALICE);
    world.rotate(CAROL);
    let index = world
        .space
        .successors
        .iter()
        .position(|successor| successor.row.epoch_id == v1)
        .unwrap();
    let mut damaged = world.space.successors[index].row.clone();
    let last = damaged.history.len() - 1;
    damaged.history[last] ^= 1;
    resign(&world, ALICE, &mut damaged);
    world.space.successors[index].row = damaged;
    assert_eq!(depth(&world), 2);
    let before = acquired(&world, &[ALICE, BOB, CAROL]);
    assert_eq!(before[BOB], BTreeSet::from([v0.clone()]));

    for compactor in [ALICE, BOB, CAROL] {
        compact_all(&mut world, compactor, 0..2);
    }
    assert_eq!(acquired(&world, &[ALICE, BOB, CAROL]), before);
    assert_eq!(deliveries_of(&world, &v0), [BOB, CAROL]);
    for compactor in [ALICE, BOB, CAROL] {
        assert_eq!(
            compaction(&world, compactor, 0).kept,
            Some(KeptVersion::LinkNotVerified),
            "{compactor}"
        );
    }
}

fn resign(
    world: &World,
    account: &str,
    successor: &mut jazz_e2ee::protocol::records::space::SpaceSuccessor,
) {
    let chain = world.read().chain(world).unwrap();
    let device = &world.accounts[account].device;
    let bytes = successor
        .signed_bytes(&chain.application, &chain.scope)
        .unwrap();
    let signer = world
        .shared
        .registry
        .signer(device.signing.public.mechanism.as_mechanism())
        .unwrap();
    successor.signature = signer.sign(&device.signing, &bytes).unwrap();
}

/// Rows of another space are ignored: a copy of a deletable delivery that
/// names another space's row, with the same epoch, is never returned, and
/// compacting one space leaves the other's rows alone.
#[test]
fn rows_of_another_space_are_ignored() {
    let mut world = space(9, &[ALICE, BOB, CAROL]);
    world.add_member_of(OTHER_ROW, ALICE);
    world.create_of(OTHER_ROW, ALICE);
    let v0 = world.current();
    world.rotate(ALICE);
    let mut copy = world
        .space
        .deliveries
        .iter()
        .find(|delivery| delivery.row.key_epoch_id == v0)
        .unwrap()
        .clone();
    copy.row.id = "0e1d2c3b-4a59-4687-9776-655443322110".into();
    copy.row.identifier = OTHER_ROW.into();
    world.space.deliveries.push(copy.clone());

    // A read of the whole space: the copy is in it.
    let read = world.read();
    let directory = read.directory(&world);
    let chain = read.chain(&world).unwrap();
    let keys = world.acquire(ALICE).keys;
    let found = compactable(&chain, &read.space, &directory, &keys, 0).unwrap();
    assert_eq!(recipients(&found), [BOB, CAROL]);
    assert!(
        found
            .deletable
            .iter()
            .all(|delivery| delivery.delivery_id != copy.row.id)
    );
}

/// A read that does not cover what the decision needs is inconsistent
/// evidence, never a smaller answer: a read filtered for one account, a
/// read missing the deliveries of the next version, and a directory
/// missing a recipient's account rows.
#[test]
fn a_read_missing_evidence_is_refused() {
    let mut world = space(11, &[ALICE, BOB, CAROL]);
    let v0 = world.current();
    world.rotate(ALICE);
    let read = world.read();
    let directory = read.directory(&world);
    let chain = read.chain(&world).unwrap();
    let keys = world.acquire(ALICE).keys;
    let inconsistent = Err(ProtocolError::InconsistentEvidence);

    let filtered = SpaceLedger::one_account(address(), read.space.through, BOB);
    let mut filtered = filtered;
    filtered.members = read.space.members.clone();
    filtered.roots = read.space.roots.clone();
    filtered.successors = read.space.successors.clone();
    assert_eq!(
        compactable(&chain, &filtered, &directory, &keys, 0),
        inconsistent
    );
    let only_v0 = read.space.clone().for_epochs(BTreeSet::from([v0]));
    assert_eq!(
        compactable(&chain, &only_v0, &directory, &keys, 0),
        inconsistent
    );
    let ledgers: Vec<_> = read
        .ledgers
        .iter()
        .filter(|ledger| ledger.account_id != CAROL)
        .cloned()
        .collect();
    let without_carol = AccountDirectory::new(
        &ledgers,
        &world.shared.domain,
        &world.shared.registry,
        read.space.through,
    )
    .unwrap();
    assert_eq!(
        compactable(&chain, &read.space, &without_carol, &keys, 0),
        inconsistent
    );
}

/// A member whose account history needs a capability this client lacks
/// keeps its deliveries and is reported as unsupported, never treated as
/// invalid; the rest of the version is still compacted.
#[test]
fn a_member_this_client_cannot_read_keeps_its_rows_and_is_reported() {
    let (registry, _) = custom_registry(OTHER_SEAL);
    let mut world = World::with_registry(12, registry);
    world.account(ALICE);
    world.account_with(
        BOB,
        MechanismConfig {
            signature: OTHER_SIGN.into(),
            ..MechanismConfig::default()
        },
    );
    world.account(CAROL);
    for account in [ALICE, BOB, CAROL] {
        world.add_member(account);
    }
    world.create(ALICE);
    let v0 = world.current();
    world.deliver(ALICE, BOB, &v0);
    world.deliver(ALICE, CAROL, &v0);
    let phone = world.approve_device(BOB);
    world.remove_device(BOB, &phone.id);
    world.rotate(ALICE);

    let builtin = Registry::builtin();
    let read = world.read();
    let directory = AccountDirectory::new(
        &read.ledgers,
        &world.shared.domain,
        &builtin,
        read.space.through,
    )
    .unwrap();
    let chain = SpaceChain::replay(&read.space, &directory)
        .unwrap()
        .unwrap();
    let keys = world.acquire(ALICE).keys;
    let found = compactable(&chain, &read.space, &directory, &keys, 0).unwrap();
    assert_eq!(recipients(&found), [CAROL]);
    assert_eq!(
        found.unsupported,
        [UnsupportedMember {
            account_id: BOB.to_owned(),
            capability: UnsupportedCapability::SigningMechanism,
        }]
    );
    assert!(found.waiting.is_empty());
}

/// A backlog's narrow read does not grow with the versions above it: for
/// every version it covers that version and the next, while a read of the
/// whole run covers every later version. Only a member the next version
/// leaves waiting is read further, and only its own deliveries: Bob,
/// removed for v1, is read up the run and found holding v2, so his v0
/// delivery goes as with a read of the whole run. A read further that
/// misses an epoch, or is for no single account, is inconsistent evidence.
///
/// ```text
/// v0 → alice, bob, carol; bob removed; v1 → carol; bob back; v2..v8 → bob, carol
/// compact v0: read v0, v1 for all; Further {bob} → bob's v2..v8 ⇒ bob, carol deletable
/// compact v3: read v3, v4 only ⇒ bob, carol deletable
/// ```
#[test]
fn a_backlogs_narrow_read_takes_two_versions_and_reads_waiting_members_alone() {
    let mut world = space(13, &[ALICE, BOB, CAROL]);
    world.remove_member(BOB);
    world.rotate(ALICE);
    world.add_member(BOB);
    for _ in 2..=8 {
        world.rotate(ALICE);
    }
    let read = world.read();
    let directory = read.directory(&world);
    let chain = read.chain(&world).unwrap();
    let keys = world.acquire(ALICE).keys;
    for depth in 0..8 {
        assert_eq!(
            narrow_compaction_epochs(&chain, &keys, depth)
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            compaction_epochs(&chain, &keys, depth).unwrap().len(),
            9 - depth
        );
    }
    assert_eq!(narrow_compaction_epochs(&chain, &keys, 8).unwrap().len(), 1);

    let first = read
        .space
        .clone()
        .for_epochs(narrow_compaction_epochs(&chain, &keys, 0).unwrap());
    let NarrowCompaction::Further(further) =
        compactable_narrow(&chain, &first, &[], &directory, &keys, 0).unwrap()
    else {
        panic!("bob holds no v1");
    };
    let rest: BTreeSet<_> = chain.versions[2..]
        .iter()
        .map(|version| version.epoch_id.clone())
        .collect();
    assert_eq!(
        further,
        FurtherRead {
            accounts: BTreeSet::from([BOB.to_owned()]),
            epochs: rest.clone(),
        }
    );
    let reads = further_reads(&read.space, &further);
    let NarrowCompaction::Decided(found) =
        compactable_narrow(&chain, &first, &reads, &directory, &keys, 0).unwrap()
    else {
        panic!("bob's read settles him");
    };
    assert_eq!(recipients(&found), [BOB, CAROL]);
    assert!(found.waiting.is_empty());

    let inconsistent = Err(ProtocolError::InconsistentEvidence);
    let mut short = further.clone();
    short.epochs.pop_last();
    assert_eq!(
        compactable_narrow(
            &chain,
            &first,
            &further_reads(&read.space, &short),
            &directory,
            &keys,
            0
        ),
        inconsistent
    );
    let unfiltered = read.space.clone().for_epochs(rest);
    assert_eq!(
        compactable_narrow(&chain, &first, &[unfiltered], &directory, &keys, 0),
        inconsistent
    );

    let first = read
        .space
        .clone()
        .for_epochs(narrow_compaction_epochs(&chain, &keys, 3).unwrap());
    let NarrowCompaction::Decided(found) =
        compactable_narrow(&chain, &first, &[], &directory, &keys, 3).unwrap()
    else {
        panic!("every member holds v4");
    };
    assert_eq!(recipients(&found), [BOB, CAROL]);
}

/// In Alice's space with 200 already compacted versions, asking what each
/// narrow read needs compares only its next successor. Count comparisons
/// because an eager walk yields exactly the same epoch IDs.
#[test]
fn narrow_reads_compare_one_link_per_compacted_version() {
    use jazz_e2ee::protocol::space::compact::take_compaction_link_comparisons;
    use jazz_e2ee::protocol::space::{build, chain::SpaceVersion};
    use jazz_e2ee::protocol::{Accepted, Position};

    let world = space(19, &[ALICE]);
    let read = world.read();
    let mut chain = read.chain(&world).unwrap();
    let mut keys = world.acquire(ALICE).keys;
    let own = world.own(ALICE);
    let author = build::Author::new(
        &read.directory(&world),
        ALICE,
        &own.key,
        &world.accounts[ALICE].device,
    )
    .unwrap();
    let writer = world.writer(ALICE);
    let mut random = TestRandom(20);
    // No delivery rows: Alice wrote all the rotations and holds every key.
    for depth in 1..=200 {
        let rotation = build::rotate(&writer, &chain, &keys, &author, &[], &mut random).unwrap();
        let position = Position(chain.root.position.0 + depth);
        chain.versions.push(SpaceVersion {
            epoch_id: rotation.successor.epoch_id.clone(),
            successor: Some(Accepted::new(position, rotation.successor)),
            position,
        });
        keys.authenticate(
            &chain,
            writer.registry,
            &chain.last().epoch_id,
            &rotation.key,
        )
        .unwrap();
    }

    take_compaction_link_comparisons();
    for depth in 0..200 {
        assert_eq!(
            narrow_compaction_epochs(&chain, &keys, depth)
                .unwrap()
                .len(),
            2
        );
    }
    assert_eq!(take_compaction_link_comparisons(), 200);
}

/// Alice keeps Bob's only usable delivery when his supposed newer
/// envelope predates the space root. Carol has a genuine newer delivery.
#[test]
fn a_delivery_before_the_root_cannot_replace_a_members_older_key() {
    use jazz_e2ee::protocol::Position;
    let mut world = space(21, &[ALICE, BOB, CAROL]);
    let newer = world.rotate(ALICE);
    let root = world.space.roots[0].position;
    let bob = world
        .space
        .deliveries
        .iter_mut()
        .find(|d| d.row.key_epoch_id == newer && d.row.recipient_account_id == BOB)
        .unwrap();
    bob.position = Position(root.0 - 1);
    let result = compaction(&world, ALICE, 0);
    assert_eq!(result.waiting, [BOB]);
    assert_eq!(recipients(&result), [CAROL]);
}
