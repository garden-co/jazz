//! Held-key documents of the private store (`E2EE_PROTOCOL.md` §6.1,
//! §6.2): the canonical encoding, pinned by fixtures written by hand from
//! the specification; sealing and signing; and every load-time check.

mod common;
mod content_support;

use std::sync::atomic::Ordering;

use common::TestRandom;
use common::mechanisms::{
    FLAKY_SEAL, FLAKY_WRAP, NO_KEY_WRAP, UNROUTED_SEAL, custom_registry, flaky_registry,
    no_key_wrap_registry, relabelled, sealing_with,
};
use common::space::*;
use content_support::*;
use jazz_e2ee::agility::{MechanismAllowList, MechanismConfig, PublicKey};
use jazz_e2ee::mechanisms::{key_seal, signature};
use jazz_e2ee::primitives::hash::sha256;
use jazz_e2ee::protocol::ProtocolError;
use jazz_e2ee::protocol::content::cells::{CellInput, Opened, open_cell, seal_cells};
use jazz_e2ee::protocol::content::store::{
    Binding, DecodedDocument, HeldDocument, HeldKeyRecord, LineageRecord, Rejected, RejectedRecord,
    Rejection, StoreOwner, UnrecognisedDocument, decode_document, device_hash, prefix_hash,
};
use jazz_e2ee::protocol::content::{
    CreationFate, HeldKeys, HeldSpace, KeyMark, RowTarget, WriteChoice,
};
use jazz_e2ee::protocol::records::space::{SpaceRoot, SpaceSuccessor};
use jazz_e2ee::protocol::space::build::{self, Author};
use jazz_e2ee::registry::Registry;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

// Fixture rows: not valid records, only values to encode.
const ROOT_ID: &str = "10000000-0000-4000-8000-000000000001";
const EPOCH_0: &str = "e0000000-0000-4000-8000-000000000000";
const EPOCH_1: &str = "e1000000-0000-4000-8000-000000000000";
const EPOCH_2: &str = "e2000000-0000-4000-8000-000000000000";

fn fixture_root() -> SpaceRoot {
    SpaceRoot {
        id: ROOT_ID.into(),
        scope_id: SCOPE.into(),
        identifier: ROW.into(),
        creator_account_id: ALICE.into(),
        device_id: "d0000000-0000-4000-8000-000000000000".into(),
        account_epoch_id: "a0000000-0000-4000-8000-000000000000".into(),
        epoch_id: EPOCH_0.into(),
        mechanism: "jazz.wrap.xchacha20poly1305".into(),
        version: 1,
        verification: vec![1, 2],
        account_envelope: vec![3],
        signature: vec![4, 255],
    }
}

fn fixture_successor(index: u8, predecessor: &str, epoch: &str) -> SpaceSuccessor {
    SpaceSuccessor {
        id: format!("2000000{index}-0000-4000-8000-000000000000"),
        scope_id: SCOPE.into(),
        identifier: ROW.into(),
        predecessor: predecessor.into(),
        history_epoch_id: predecessor.into(),
        epoch_id: epoch.into(),
        author_account_id: ALICE.into(),
        author_device_id: "d0000000-0000-4000-8000-000000000000".into(),
        author_epoch_id: "a0000000-0000-4000-8000-000000000000".into(),
        verification: vec![index],
        history: vec![],
        account_envelope: vec![0],
        signature: vec![7],
    }
}

/// The stored root row, written by hand: §1.3 columns plus `id`, keys in
/// code unit order, bytes as arrays, `version` a number.
const ROOT_JSON: &str = concat!(
    r#"{"accountEnvelope":[3],"accountEpochId":"a0000000-0000-4000-8000-000000000000","#,
    r#""creatorAccountId":"a11ce000-0000-5000-8000-00000000a11c","#,
    r#""deviceId":"d0000000-0000-4000-8000-000000000000","#,
    r#""epochId":"e0000000-0000-4000-8000-000000000000","#,
    r#""id":"10000000-0000-4000-8000-000000000001","#,
    r#""identifier":"018f2e3d-4c5b-7a69-8877-665544332211","#,
    r#""mechanism":"jazz.wrap.xchacha20poly1305","#,
    r#""scopeId":"5c0e1d2a-3b4c-7d5e-8f60-718293a4b5c6","#,
    r#""signature":[4,255],"verification":[1,2],"version":1}"#
);

fn successor_json(index: u8, predecessor: &str, epoch: &str) -> String {
    format!(
        concat!(
            r#"{{"accountEnvelope":[0],"#,
            r#""authorAccountId":"a11ce000-0000-5000-8000-00000000a11c","#,
            r#""authorDeviceId":"d0000000-0000-4000-8000-000000000000","#,
            r#""authorEpochId":"a0000000-0000-4000-8000-000000000000","#,
            r#""epochId":"{epoch}","history":[],"historyEpochId":"{predecessor}","#,
            r#""id":"2000000{index}-0000-4000-8000-000000000000","#,
            r#""identifier":"018f2e3d-4c5b-7a69-8877-665544332211","#,
            r#""predecessor":"{predecessor}","#,
            r#""scopeId":"5c0e1d2a-3b4c-7d5e-8f60-718293a4b5c6","#,
            r#""signature":[7],"verification":[{index}]}}"#
        ),
        index = index,
        predecessor = predecessor,
        epoch = epoch
    )
}

/// The account domain as a JSON string inside JSON: its quotes escaped.
const APPLICATION: &str =
    r#"["0a0a0a0a-0000-4000-8000-000000000000","dev","a11ce000-0000-5000-8000-00000000a11c"]"#;
const APPLICATION_JSON: &str = r#""[\"0a0a0a0a-0000-4000-8000-000000000000\",\"dev\",\"a11ce000-0000-5000-8000-00000000a11c\"]""#;

fn fixture_binding() -> Binding {
    Binding {
        application: APPLICATION.into(),
        device: "d0000000-0000-4000-8000-000000000000".into(),
        keys: "ab".repeat(32),
    }
}

fn binding_json() -> String {
    format!(
        r#"{{"application":{APPLICATION_JSON},"device":"d0000000-0000-4000-8000-000000000000","keys":"{}"}}"#,
        "ab".repeat(32)
    )
}

// The pinned digests below were computed independently (Python's hashlib)
// over the hand-written texts, not by this crate.

#[test]
fn the_device_hash_is_pinned() {
    let sealing = PublicKey {
        mechanism: key_seal::MECHANISM.into(),
        bytes: vec![1, 2, 3],
    };
    let signing = PublicKey {
        mechanism: signature::MECHANISM.into(),
        bytes: vec![4, 5],
    };
    let framed = concat!(
        r#"["jazz-e2ee-held-device-v1",[[1,2,3],[4,5],"#,
        r#"{"id":"jazz.wrap.hpke-x25519","version":1},"#,
        r#"{"id":"jazz.sodium.sign","version":1}]]"#
    );
    let expected = hex(&sha256(framed.as_bytes()));
    assert_eq!(device_hash(&sealing, &signing).unwrap(), expected);
    assert_eq!(
        expected,
        "9d60cb262c856648a7725437da8016d1a10c1b17966453369daf7493a928bbed"
    );
    // Every input takes part.
    let other_version = PublicKey {
        mechanism: jazz_e2ee::agility::MechanismId::new("jazz.sodium.sign", 2),
        bytes: vec![4, 5],
    };
    assert_ne!(device_hash(&sealing, &other_version).unwrap(), expected);
    assert_ne!(device_hash(&signing, &sealing).unwrap(), expected);
}

#[test]
fn the_lineage_prefix_hash_is_pinned_at_depths_0_and_2() {
    let root = fixture_root();
    let successors = [
        fixture_successor(1, EPOCH_0, EPOCH_1),
        fixture_successor(2, EPOCH_1, EPOCH_2),
    ];
    let depth_0 = format!(r#"["jazz-e2ee-held-prefix-v1",[{ROOT_JSON},[]]]"#);
    let depth_2 = format!(
        r#"["jazz-e2ee-held-prefix-v1",[{ROOT_JSON},[{},{}]]]"#,
        successor_json(1, EPOCH_0, EPOCH_1),
        successor_json(2, EPOCH_1, EPOCH_2)
    );
    assert_eq!(
        prefix_hash(&root, &[]).unwrap(),
        hex(&sha256(depth_0.as_bytes()))
    );
    assert_eq!(
        prefix_hash(&root, &successors).unwrap(),
        hex(&sha256(depth_2.as_bytes()))
    );
    assert_eq!(
        prefix_hash(&root, &[]).unwrap(),
        "7bf68f4a08bc1f8864787068168dfa5fb1bc0a26b71deae6c3d24ad7d1c782db"
    );
    assert_eq!(
        prefix_hash(&root, &successors).unwrap(),
        "49cd636af60ee8836e53fe77cb99cd9e0ca594ae6be89f87e4b27eecf820fda4"
    );
}

#[test]
fn a_lineage_record_and_a_held_key_record_are_pinned() {
    let lineage = LineageRecord {
        binding: fixture_binding(),
        root: fixture_root(),
        successors: vec![fixture_successor(1, EPOCH_0, EPOCH_1)],
        signature: vec![9, 8],
    };
    let head = format!(
        r#"{{"binding":{},"format":"jazz-e2ee-held-lineage-v1","root":{ROOT_JSON}"#,
        binding_json()
    );
    let successors = format!(r#""successors":[{}]"#, successor_json(1, EPOCH_0, EPOCH_1));
    assert_eq!(
        String::from_utf8(lineage.encode().unwrap()).unwrap(),
        format!(r#"{head},"signature":[9,8],{successors}}}"#)
    );
    assert_eq!(
        String::from_utf8(lineage.signed_bytes().unwrap()).unwrap(),
        format!(r#"["jazz-e2ee-held-lineage-v1",{head},{successors}}}]"#)
    );
    assert_eq!(
        LineageRecord::decode(&lineage.encode().unwrap()),
        Ok(lineage)
    );

    let record = HeldKeyRecord {
        binding: fixture_binding(),
        root_id: ROOT_ID.into(),
        epoch_id: EPOCH_1.into(),
        depth: 1,
        prefix: "cd".repeat(32),
        unpublished: Some("tx-1".into()),
        refused: false,
        envelope: vec![5],
        signature: vec![6],
    };
    let head = format!(r#"{{"binding":{},"depth":"1""#, binding_json());
    let middle = format!(
        r#""epochId":"{EPOCH_1}","format":"jazz-e2ee-held-key-v3","prefix":"{}","rootId":"{ROOT_ID}""#,
        "cd".repeat(32)
    );
    let tail = r#""unpublished":{"transaction":"tx-1"}}"#;
    assert_eq!(
        String::from_utf8(record.encode().unwrap()).unwrap(),
        format!(r#"{head},"envelope":[5],{middle},"signature":[6],{tail}"#)
    );
    assert_eq!(
        String::from_utf8(record.body_bytes().unwrap()).unwrap(),
        format!(r#"["jazz-e2ee-held-key-v3",{head},{middle},{tail}]"#)
    );
    assert_eq!(
        String::from_utf8(record.signed_bytes().unwrap()).unwrap(),
        format!(r#"["jazz-e2ee-held-key-v3",{head},"envelope":[5],{middle},{tail}]"#)
    );
    assert_eq!(
        HeldKeyRecord::decode(&record.encode().unwrap()),
        Ok(record.clone())
    );
    // A refused record carries `refused: true` and no `unpublished`.
    let refused = HeldKeyRecord {
        unpublished: None,
        refused: true,
        ..record.clone()
    };
    let text = String::from_utf8(refused.encode().unwrap()).unwrap();
    assert!(text.contains(r#""refused":true,"rootId""#), "{text}");
    assert!(!text.contains("unpublished"));
    let published = HeldKeyRecord {
        unpublished: None,
        ..record
    };
    let text = String::from_utf8(published.encode().unwrap()).unwrap();
    assert!(!text.contains("refused") && !text.contains("unpublished"));
}

#[test]
fn decoding_refuses_anything_but_the_canonical_encoding() {
    let record = HeldKeyRecord {
        binding: fixture_binding(),
        root_id: ROOT_ID.into(),
        epoch_id: EPOCH_1.into(),
        depth: 1,
        prefix: "cd".repeat(32),
        unpublished: None,
        refused: false,
        envelope: vec![5],
        signature: vec![6],
    };
    let text = String::from_utf8(record.encode().unwrap()).unwrap();
    let variants = [
        text.replace(r#""depth":"1""#, r#""depth":"01""#),
        text.replace(r#""depth":"1""#, r#""depth":1"#),
        text.replace(r#""envelope":[5]"#, r#""envelope":[5],"extra":1"#),
        text.replace(r#""envelope":[5]"#, r#""envelope":[256]"#),
        text.replace(r#"{"binding""#, r#"{ "binding""#),
        text.replace(
            r#""format":"jazz-e2ee-held-key-v3""#,
            r#""format":"jazz-e2ee-held-key-v2""#,
        ),
        text.replace(r#""signature":[6]"#, r#""signature":[6],"refused":false"#),
        // Keys out of order.
        text.replace(r#""envelope":[5],"#, "")
            .replace(r#""signature":[6]"#, r#""signature":[6],"envelope":[5]"#),
        format!("{text} "),
    ];
    for variant in variants {
        assert!(
            HeldKeyRecord::decode(variant.as_bytes()).is_err(),
            "{variant}"
        );
    }
}

fn owner<'a>(world: &'a World, account: &'a str) -> StoreOwner<'a> {
    StoreOwner {
        registry: &world.shared.registry,
        domain: &world.shared.domain,
        account_id: account,
        device: &world.accounts[account].device,
    }
}

/// Alice's held keys of her space after one rotation, and her own lost
/// creation of the same address, refused.
fn alice_holding(seed: u64) -> (World, HeldSpace, HeldSpace) {
    let mut world = World::new(seed);
    world.account(ALICE);
    world.add_member(ALICE);
    world.create(ALICE);
    world.rotate(ALICE);
    let space = acquire_held(&world, ALICE, ROW);
    let lost = lost_creation(&world);
    (world, space, lost)
}

fn lost_creation(world: &World) -> HeldSpace {
    let own = world.own(ALICE);
    let read = world.read();
    let directory = read.directory(world);
    let device = world.accounts[ALICE].device.clone();
    let author = Author::new(&directory, ALICE, &own.key, &device).unwrap();
    let records = build::space_root(
        &world.writer(ALICE),
        &space(ROW),
        &author,
        &mut TestRandom(99),
    )
    .unwrap();
    let mut lost = HeldSpace::from_creation(
        &world.shared.registry,
        &world.shared.domain,
        &records,
        "tx-9",
    )
    .unwrap();
    lost.settle(CreationFate::NotAccepted, None);
    lost
}

fn stored(world: &World, space: &HeldSpace) -> Vec<u8> {
    owner(world, ALICE)
        .seal_document(space, &[], 3, &mut TestRandom(5))
        .unwrap()
        .encode()
        .unwrap()
}

/// The document a first-release runtime writes for `space`: one record
/// per held key. It routes no key wrapper, so it opens no history link
/// and leaves no record out.
fn first_release_document(
    world: &World,
    space: &HeldSpace,
    revision: u64,
    rng: &mut TestRandom,
) -> HeldDocument {
    let mut allowed = MechanismAllowList::default();
    allowed.key_wrap.clear();
    let registry = world.shared.registry.allowing(&allowed).unwrap();
    StoreOwner {
        registry: &registry,
        ..owner(world, ALICE)
    }
    .seal_document(space, &[], revision, rng)
    .unwrap()
}

fn marks(space: &HeldSpace) -> Vec<(usize, KeyMark)> {
    space
        .held()
        .map(|(depth, mark)| (depth, mark.clone()))
        .collect()
}

/// Alice's stored keys at the root and two rotated depths, as a
/// first-release runtime writes them, authenticate the same bytes as the
/// original held-key encoding; this runtime stores only the newest. This
/// goes through the protocol store because the client does not expose
/// those bytes.
#[test]
fn a_rotated_document_preserves_the_authenticated_bytes() {
    let (mut world, _, _) = alice_holding(41);
    world.rotate(ALICE);
    let space = acquire_held(&world, ALICE, ROW);
    let owner = owner(&world, ALICE);
    let document = first_release_document(&world, &space, 3, &mut TestRandom(5));

    assert_eq!(document.keys.len(), 3);
    let mut rng = TestRandom(5);
    for (depth, record) in document.keys.iter().enumerate() {
        let single = owner.seal_key(&space, depth, &mut rng).unwrap();
        assert_eq!(record.body_bytes().unwrap(), single.body_bytes().unwrap());
        assert_eq!(
            record.signed_bytes().unwrap(),
            single.signed_bytes().unwrap()
        );
    }
    assert_eq!(
        hex(&sha256(&document.encode().unwrap())),
        "29dce4b41030f6ca7f58a8c1f4813259e3bad3962b0c06fde03227faf5b88c86"
    );

    // Without the middle record, its key comes back through the newest
    // key's history link, and this runtime's rewrite stores only the
    // newest record.
    let mut decoded = DecodedDocument::from(document);
    decoded.keys.remove(1);
    let loaded = owner.load(&decoded).unwrap();
    assert!(loaded.rejected.is_empty());
    let sparse = loaded.space.unwrap();
    assert_eq!(marks(&sparse), marks(&space));
    let document = owner
        .seal_document(&sparse, &[], 3, &mut TestRandom(5))
        .unwrap();
    let [newest] = document.keys.as_slice() else {
        panic!("the root and middle keys are derived from the newest");
    };
    assert_eq!(
        newest,
        &owner.seal_key(&sparse, 2, &mut TestRandom(5)).unwrap()
    );
}

/// Mallory's change to an early or late link in Alice's stored lineage
/// invalidates the whole document. A signed key with the wrong prefix is
/// rejected at either depth while the other keys still load; the shallow
/// key comes back through the next key's history link, the newest does
/// not.
#[test]
fn loading_rejects_tampering_at_shallow_and_deep_rotations() {
    let (mut world, _, _) = alice_holding(42);
    for _ in 1..100 {
        world.rotate(ALICE);
    }
    let space = acquire_held(&world, ALICE, ROW);
    let owner = owner(&world, ALICE);
    let document = first_release_document(&world, &space, 0, &mut TestRandom(5));

    for depth in [1, 100] {
        let mut changed = document.clone();
        changed.lineage.successors[depth - 1].history[0] ^= 1;
        let decoded = decode_document(&changed.encode().unwrap()).unwrap();
        let loaded = owner.load(&decoded).unwrap();
        assert!(loaded.space.is_none());
        assert_eq!(
            loaded.rejected,
            [Rejected {
                record: RejectedRecord::Lineage,
                reason: Rejection::Signature,
            }]
        );

        let mut changed = document.clone();
        changed.keys[depth].prefix = "00".repeat(32);
        changed.keys[depth] = resign_key(&world, changed.keys[depth].clone());
        let decoded = decode_document(&changed.encode().unwrap()).unwrap();
        let loaded = owner.load(&decoded).unwrap();
        assert_eq!(
            loaded.rejected,
            [Rejected {
                record: RejectedRecord::Key {
                    index: depth,
                    epoch_id: Some(document.keys[depth].epoch_id.clone()),
                },
                reason: Rejection::Prefix,
            }]
        );
        let held = loaded.space.unwrap();
        if depth == 100 {
            assert_eq!(held.held().count(), 100);
            assert!(held.mark(depth).is_none());
        } else {
            assert_eq!(marks(&held), marks(&space));
        }
    }
}

#[test]
fn a_held_space_survives_the_store() {
    let (world, space, lost) = alice_holding(1);
    let domain = shared(&world);
    let row_space = content_support::space(ROW);
    let target = RowTarget {
        domain: &domain,
        space: &row_space,
        table_id: TABLE,
        row_id: ROW_1,
    };
    let mut before = HeldKeys::new();
    before.hold(space).unwrap();
    before.hold(lost).unwrap();
    let suite = world
        .shared
        .registry
        .select(&MechanismConfig::default())
        .unwrap();
    let WriteChoice::Key(key) = before.write_key(&row_space, false) else {
        panic!("a key");
    };
    let cell = seal_cells(
        &suite,
        &key,
        &target,
        &[CellInput {
            column: notes(),
            value: b"kept",
            equality: None,
        }],
        &mut TestRandom(1),
    )
    .unwrap()
    .cells
    .remove(0)
    .stored;

    let mut after = HeldKeys::new();
    for space in before.spaces() {
        let bytes = stored(&world, space);
        let document = decode_document(&bytes).unwrap();
        assert_eq!(document.revision, 3);
        let loaded = owner(&world, ALICE).load(&document).unwrap();
        assert_eq!(loaded.rejected, Vec::<Rejected>::new());
        let held = loaded.space.unwrap();
        assert_eq!(marks(&held), marks(space));
        assert_eq!(held.successors(), space.successors());
        after.hold(held).unwrap();
    }
    let WriteChoice::Key(key_after) = after.write_key(&row_space, false) else {
        panic!("a key");
    };
    assert_eq!(key_after.epoch_id(), key.epoch_id());
    assert_eq!(
        open_cell(&world.shared.registry, &after, &target, &notes(), &cell).unwrap(),
        Opened::Value(jazz_e2ee::Zeroizing::new(b"kept".to_vec()))
    );
}

#[test]
fn a_refused_key_is_kept_for_good_through_the_store() {
    let (world, _, lost) = alice_holding(2);
    let owner = owner(&world, ALICE);
    let loaded = owner
        .load(&decode_document(&stored(&world, &lost)).unwrap())
        .unwrap()
        .space
        .unwrap();
    assert_eq!(loaded.mark(0), Some(&KeyMark::Refused));
    let mut held = HeldKeys::new();
    held.hold(loaded).unwrap();
    assert!(matches!(
        held.write_key(&content_support::space(ROW), false),
        WriteChoice::NeedsKey
    ));
    // A later record of the same epoch, unpublished, does not lift it, in
    // either order.
    let records = {
        let own = world.own(ALICE);
        let read = world.read();
        let directory = read.directory(&world);
        let device = world.accounts[ALICE].device.clone();
        let author = Author::new(&directory, ALICE, &own.key, &device).unwrap();
        build::space_root(
            &world.writer(ALICE),
            &content_support::space(ROW),
            &author,
            &mut TestRandom(99),
        )
        .unwrap()
    };
    let pending = HeldSpace::from_creation(
        &world.shared.registry,
        &world.shared.domain,
        &records,
        "tx-9",
    )
    .unwrap();
    let mut rng = TestRandom(3);
    let refused_record = owner.seal_key(&lost, 0, &mut rng).unwrap();
    let pending_record = owner.seal_key(&pending, 0, &mut rng).unwrap();
    for keys in [
        vec![refused_record.clone(), pending_record.clone()],
        vec![pending_record, refused_record],
    ] {
        let document = HeldDocument {
            revision: 0,
            lineage: owner.seal_lineage(&lost).unwrap(),
            keys,
        };
        let space = owner.load(&document.into()).unwrap().space.unwrap();
        assert_eq!(space.mark(0), Some(&KeyMark::Refused));
    }
}

/// Signs `record` again with Alice's device, as a device could after
/// changing it.
fn resign_key(world: &World, mut record: HeldKeyRecord) -> HeldKeyRecord {
    let device = &world.accounts[ALICE].device;
    let signer = world
        .shared
        .registry
        .signer(device.signing.public.mechanism.as_mechanism())
        .unwrap();
    record.signature = signer
        .sign(&device.signing, &record.signed_bytes().unwrap())
        .unwrap();
    record
}

fn resign_lineage(world: &World, mut record: LineageRecord) -> LineageRecord {
    let device = &world.accounts[ALICE].device;
    let signer = world
        .shared
        .registry
        .signer(device.signing.public.mechanism.as_mechanism())
        .unwrap();
    record.signature = signer
        .sign(&device.signing, &record.signed_bytes().unwrap())
        .unwrap();
    record
}

fn assert_only_good_key_loads(
    owner: &StoreOwner<'_>,
    lineage: &LineageRecord,
    bad: Option<HeldKeyRecord>,
    good: &HeldKeyRecord,
    reason: Rejection,
) {
    let epoch_id = bad.as_ref().map(|record| record.epoch_id.clone());
    let loaded = owner
        .load(&DecodedDocument {
            revision: 0,
            lineage: Some(lineage.clone()),
            keys: vec![bad, Some(good.clone())],
        })
        .unwrap();
    assert_eq!(
        loaded.rejected,
        [Rejected {
            record: RejectedRecord::Key { index: 0, epoch_id },
            reason,
        }]
    );

    // The good key, at the first rotation, and the root key its history
    // link opens.
    let held = loaded
        .space
        .unwrap_or_else(|| panic!("the good key must load after {reason:?}"));
    assert_eq!(good.depth, 1);
    assert_eq!(
        held.held()
            .map(|(depth, _)| (depth, held.epoch_at(depth)))
            .collect::<Vec<_>>(),
        [
            (0, Some(lineage.root.epoch_id.as_str())),
            (1, Some(good.epoch_id.as_str()))
        ],
        "{reason:?}"
    );
}

/// Alice's store skips a bad record and keeps the following rotation key.
#[test]
fn every_held_key_check_skips_only_its_record() {
    let (world, space, _) = alice_holding(3);
    let owner = owner(&world, ALICE);
    let document = first_release_document(&world, &space, 0, &mut TestRandom(4));
    let lineage = document.lineage.clone();
    let good = document.keys[1].clone();
    assert_eq!(good.depth, 1);
    let device = &world.accounts[ALICE].device;
    let sealer = world
        .shared
        .registry
        .key_sealer(device.sealing.public.mechanism.as_mechanism())
        .unwrap();
    let with = |change: &dyn Fn(&mut HeldKeyRecord)| {
        let mut record = good.clone();
        change(&mut record);
        resign_key(&world, record)
    };
    let cases: Vec<(HeldKeyRecord, Rejection)> = vec![
        (
            {
                let mut record = good.clone();
                record.signature[70] ^= 1;
                record
            },
            Rejection::Signature,
        ),
        (
            with(&|record| record.binding.device = "d9000000-0000-4000-8000-000000000000".into()),
            Rejection::Binding,
        ),
        (
            with(&|record| record.binding.keys = "00".repeat(32)),
            Rejection::Binding,
        ),
        (
            with(&|record| record.root_id = "10000000-0000-4000-8000-000000000001".into()),
            Rejection::RootMismatch,
        ),
        (with(&|record| record.depth = 2), Rejection::Depth),
        (
            with(&|record| record.prefix = "00".repeat(32)),
            Rejection::Prefix,
        ),
        (
            with(&|record| {
                record.depth = 0;
                record.prefix = prefix_hash(&lineage.root, &[]).unwrap();
            }),
            Rejection::Epoch,
        ),
        (
            with(&|record| {
                record.unpublished = Some("tx".into());
                record.refused = true;
            }),
            Rejection::Malformed,
        ),
        (
            with(&|record| record.unpublished = Some(String::new())),
            Rejection::Malformed,
        ),
        // Changing the body changes the envelope's context.
        (
            with(&|record| record.unpublished = Some("tx".into())),
            Rejection::Envelope,
        ),
        (
            with(&|record| record.envelope[40] ^= 1),
            Rejection::Envelope,
        ),
        (
            with(&|record| {
                record.envelope = sealer
                    .seal(
                        &device.sealing.public,
                        &record.body_bytes().unwrap(),
                        &[7; 32],
                        &mut TestRandom(8),
                    )
                    .unwrap();
            }),
            Rejection::Marker,
        ),
    ];
    for (record, reason) in cases {
        assert_only_good_key_loads(&owner, &lineage, Some(record), &good, reason);
    }
    assert_only_good_key_loads(&owner, &lineage, None, &good, Rejection::Malformed);
}

#[test]
fn a_lineage_that_fails_skips_the_document() {
    let (mut world, space, _) = alice_holding(4);
    let other = world.approve_device(ALICE);
    let owner_alice = owner(&world, ALICE);
    let document = owner_alice
        .seal_document(&space, &[], 0, &mut TestRandom(4))
        .unwrap();
    let lineage_reason = |world: &World, owner: StoreOwner<'_>, lineage: LineageRecord| {
        let _ = world;
        let loaded = owner
            .load(&DecodedDocument {
                revision: 0,
                lineage: Some(lineage),
                keys: document.keys.iter().cloned().map(Some).collect(),
            })
            .unwrap();
        assert!(loaded.space.is_none());
        match loaded.rejected.as_slice() {
            [
                Rejected {
                    record: RejectedRecord::Lineage,
                    reason,
                },
            ] => *reason,
            other => panic!("{other:?}"),
        }
    };
    let mut tampered = document.lineage.clone();
    tampered.signature[70] ^= 1;
    assert_eq!(
        lineage_reason(&world, owner_alice, tampered),
        Rejection::Signature
    );
    let mut swapped = document.lineage.clone();
    swapped.successors[0].predecessor = swapped.successors[0].epoch_id.clone();
    assert_eq!(
        lineage_reason(&world, owner_alice, resign_lineage(&world, swapped)),
        Rejection::Malformed
    );
    let mut detached = document.lineage.clone();
    detached.successors[0].predecessor = "e9000000-0000-4000-8000-000000000000".into();
    detached.successors[0].history_epoch_id = detached.successors[0].predecessor.clone();
    assert_eq!(
        lineage_reason(&world, owner_alice, resign_lineage(&world, detached)),
        Rejection::NotAChain
    );
    let mut forked = document.lineage.clone();
    let mut second = forked.successors[0].clone();
    second.id = "30000000-0000-4000-8000-000000000000".into();
    forked.successors.push(second);
    assert_eq!(
        lineage_reason(&world, owner_alice, resign_lineage(&world, forked)),
        Rejection::NotAChain
    );
    // A chain that comes back to an epoch it already used.
    let mut looped = document.lineage.clone();
    let mut back = looped.successors[0].clone();
    back.id = "30000000-0000-4000-8000-000000000000".into();
    back.predecessor = back.epoch_id.clone();
    back.history_epoch_id = back.epoch_id.clone();
    back.epoch_id = looped.root.epoch_id.clone();
    looped.successors.push(back);
    assert_eq!(
        lineage_reason(&world, owner_alice, resign_lineage(&world, looped)),
        Rejection::NotAChain
    );
    let mut broken_root = document.lineage.clone();
    broken_root.root.verification.clear();
    assert_eq!(
        lineage_reason(&world, owner_alice, resign_lineage(&world, broken_root)),
        Rejection::Malformed
    );
    // A missing lineage is malformed.
    let loaded = owner_alice
        .load(&DecodedDocument {
            revision: 0,
            lineage: None,
            keys: Vec::new(),
        })
        .unwrap();
    assert_eq!(loaded.rejected[0].reason, Rejection::Malformed);
    // Another device of the account, or another account, is not bound.
    let other_owner = StoreOwner {
        device: &other,
        ..owner(&world, ALICE)
    };
    assert_eq!(
        lineage_reason(&world, other_owner, document.lineage.clone()),
        Rejection::Binding
    );
    let bob_owner = StoreOwner {
        account_id: BOB,
        ..owner(&world, ALICE)
    };
    assert_eq!(
        lineage_reason(&world, bob_owner, document.lineage.clone()),
        Rejection::Binding
    );
    // A signing mechanism this reader does not route is unsupported.
    let empty = Registry::empty();
    let unsupported = StoreOwner {
        registry: &empty,
        ..owner(&world, ALICE)
    };
    assert_eq!(
        lineage_reason(&world, unsupported, document.lineage.clone()),
        Rejection::Unsupported
    );
}

#[test]
fn a_provider_failure_fails_the_load() {
    let (registry, wrap_fails, _) = flaky_registry();
    let mut world = World::with_registry(5, registry);
    world.account_with(
        ALICE,
        MechanismConfig {
            key_wrap: FLAKY_WRAP.into(),
            ..MechanismConfig::default()
        },
    );
    world.add_member(ALICE);
    world.create(ALICE);
    let space = acquire_held(&world, ALICE, ROW);
    let document = decode_document(&stored(&world, &space)).unwrap();
    assert!(
        owner(&world, ALICE)
            .load(&document)
            .unwrap()
            .space
            .is_some_and(|space| !space.is_empty())
    );
    wrap_fails.store(true, Ordering::SeqCst);
    assert_eq!(
        owner(&world, ALICE).load(&document).unwrap_err(),
        ProtocolError::ProviderFailure
    );
}

#[test]
fn a_provider_failure_opening_a_held_key_envelope_fails_the_load() {
    let (registry, seal_fails) = custom_registry(FLAKY_SEAL);
    let mut world = World::with_registry(7, registry);
    world.account_with(ALICE, sealing_with(FLAKY_SEAL));
    world.add_member(ALICE);
    world.create(ALICE);
    let space = acquire_held(&world, ALICE, ROW);
    let document = decode_document(&stored(&world, &space)).unwrap();
    assert!(
        owner(&world, ALICE)
            .load(&document)
            .unwrap()
            .space
            .is_some_and(|space| !space.is_empty())
    );
    // The envelope's own mechanism fails, not the marker's: never a
    // skipped record.
    seal_fails.store(true, Ordering::SeqCst);
    assert_eq!(
        owner(&world, ALICE).load(&document).unwrap_err(),
        ProtocolError::ProviderFailure
    );
}

#[test]
fn a_key_record_of_a_mechanism_this_reader_does_not_route_is_unsupported() {
    // An envelope of an unrouted sealing mechanism.
    let (world, space, _) = alice_holding(8);
    let owner_alice = owner(&world, ALICE);
    let document = first_release_document(&world, &space, 0, &mut TestRandom(4));
    let good = document.keys[1].clone();
    let mut unrouted = good.clone();
    unrouted.envelope = relabelled(key_seal::MECHANISM, UNROUTED_SEAL, &unrouted.envelope);
    assert_only_good_key_loads(
        &owner_alice,
        &document.lineage,
        Some(resign_key(&world, unrouted)),
        &good,
        Rejection::Unsupported,
    );

    // A marker of a key-wrap mechanism this reader does not route: the
    // space was made with one this reader's registry lacks.
    let (registry, _, _) = flaky_registry();
    let mut world = World::with_registry(9, registry);
    world.account_with(
        ALICE,
        MechanismConfig {
            key_wrap: FLAKY_WRAP.into(),
            ..MechanismConfig::default()
        },
    );
    world.add_member(ALICE);
    world.create(ALICE);
    let space = acquire_held(&world, ALICE, ROW);
    let document = decode_document(&stored(&world, &space)).unwrap();
    let builtin = Registry::builtin();
    let reader = StoreOwner {
        registry: &builtin,
        ..owner(&world, ALICE)
    };
    let loaded = reader.load(&document).unwrap();
    assert!(loaded.space.unwrap().is_empty());
    assert_eq!(
        loaded.rejected,
        vec![Rejected {
            record: RejectedRecord::Key {
                index: 0,
                epoch_id: Some(space.root().epoch_id.clone()),
            },
            reason: Rejection::Unsupported,
        }]
    );
}

#[test]
fn an_unrecognised_document_is_refused_whole() {
    let (world, space, _) = alice_holding(6);
    let bytes = first_release_document(&world, &space, 3, &mut TestRandom(5))
        .encode()
        .unwrap();
    let text = String::from_utf8(bytes.clone()).unwrap();
    for variant in [
        text.replace("jazz-e2ee-held-space-v1", "jazz-e2ee-held-space-v2"),
        text.replace(r#""format":"#, r#" "format":"#),
        text.replace(r#""revision":3"#, r#""revision":"3""#),
        text.replace(r#","revision":3"#, ""),
        text.replace(r#""revision":3"#, r#""revision":03"#),
        text.replace(r#""keys":["#, r#""keys": ["#),
        text.replace(r#"},{"binding""#, r#"}, {"binding""#),
        format!("{text}\n"),
        "[]".into(),
        String::new(),
    ] {
        assert_eq!(
            decode_document(variant.as_bytes()),
            Err(UnrecognisedDocument),
            "{variant}"
        );
    }
    // A record inside it that does not decode is skipped, not the document.
    let damaged = text.replacen(r#""depth":"0""#, r#""depth":"x""#, 1);
    assert_ne!(damaged, text);
    let document = decode_document(damaged.as_bytes()).unwrap();
    assert!(document.lineage.is_some());
    assert_eq!(document.keys[0], None);
    assert!(document.keys[1].is_some());
}

#[test]
fn one_non_canonical_record_is_skipped_and_the_others_load() {
    let (world, space, _) = alice_holding(10);
    let document = first_release_document(&world, &space, 3, &mut TestRandom(5));
    let text = String::from_utf8(document.encode().unwrap()).unwrap();
    let owner = owner(&world, ALICE);
    // The first key record's first envelope byte with a leading zero, then
    // with whitespace inside the record: the same values, not canonical.
    for damaged in [
        text.replacen(r#""envelope":["#, r#""envelope":[0"#, 1),
        text.replacen(r#""depth":"#, r#""depth": "#, 1),
    ] {
        assert_ne!(damaged, text);
        let document = decode_document(damaged.as_bytes()).unwrap();
        assert!(document.lineage.is_some());
        assert_eq!(document.keys[0], None);
        assert!(document.keys[1].is_some());
        let loaded = owner.load(&document).unwrap();
        assert_eq!(
            loaded.rejected,
            vec![Rejected {
                record: RejectedRecord::Key {
                    index: 0,
                    epoch_id: None
                },
                reason: Rejection::Malformed
            }]
        );
        // The skipped root key comes back through the first rotation's
        // history link.
        assert_eq!(marks(&loaded.space.unwrap()), marks(&space));
    }
    // A non-canonical lineage skips the document, as any failed lineage.
    let damaged = text.replacen(r#""successors":["#, r#""successors": ["#, 1);
    let document = decode_document(damaged.as_bytes()).unwrap();
    assert_eq!(document.lineage, None);
    assert_eq!(
        owner.load(&document).unwrap().rejected[0].record,
        RejectedRecord::Lineage
    );
}

/// Alice replaces a verified, published root record with a pending record
/// for the same key. The new record has no verification marker. This goes
/// through the protocol store because the client does not expose the marker.
#[test]
fn replacing_a_verified_root_key_clears_the_marker() {
    let mut world = World::new(11);
    world.account(ALICE);
    let device = world.accounts[ALICE].device.clone();
    let root = world.build_root(ROW, ALICE, &device).unwrap();
    let pending = HeldSpace::from_creation(
        &world.shared.registry,
        &world.shared.domain,
        &root,
        "alice's creation",
    )
    .unwrap();
    let mut published = pending.clone();
    published.settle(CreationFate::Accepted, Some(&root.root.id));
    let owner = owner(&world, ALICE);
    let bytes = owner
        .seal_stored_document(&published, &[], 0, &mut TestRandom(4))
        .unwrap();
    let verified = owner
        .load_stored_document(&bytes)
        .unwrap()
        .unwrap()
        .updated_document
        .unwrap();
    let mut space = owner
        .load_stored_document(&verified)
        .unwrap()
        .unwrap()
        .space
        .unwrap();

    space.keep(pending).unwrap();
    assert!(matches!(space.mark(0), Some(KeyMark::Unpublished { .. })));
    let bytes = owner
        .seal_stored_document(&space, &[], 1, &mut TestRandom(5))
        .unwrap();
    let unmarked = owner
        .seal_document(&space, &[], 1, &mut TestRandom(5))
        .unwrap()
        .encode()
        .unwrap();
    assert!(
        bytes == unmarked,
        "the replacement must not inherit the old marker"
    );
}

/// Alice carries over a record whose key envelope her build cannot open.
/// A rewrite must not claim that depth was verified. This goes through
/// the protocol store because the client does not expose the marker.
#[test]
fn a_carried_record_does_not_inherit_a_verification_marker() {
    let (world, space, _) = alice_holding(11);
    let owner = owner(&world, ALICE);
    let bytes = owner
        .seal_stored_document(&space, &[], 0, &mut TestRandom(4))
        .unwrap();
    let verified = owner
        .load_stored_document(&bytes)
        .unwrap()
        .unwrap()
        .updated_document
        .unwrap();
    let space = owner
        .load_stored_document(&verified)
        .unwrap()
        .unwrap()
        .space
        .unwrap();
    let mut carried = owner.seal_key(&space, 0, &mut TestRandom(5)).unwrap();
    carried.envelope = relabelled(key_seal::MECHANISM, UNROUTED_SEAL, &carried.envelope);

    let carried = resign_key(&world, carried);
    let records = std::slice::from_ref(&carried);
    let rewritten = owner
        .seal_stored_document(&space, records, 1, &mut TestRandom(6))
        .unwrap();
    let unmarked = owner
        .seal_document(&space, records, 1, &mut TestRandom(6))
        .unwrap()
        .encode()
        .unwrap();
    assert!(
        rewritten == unmarked,
        "the marker must not cover the carried record"
    );
    let reopened = owner.load_stored_document(&rewritten).unwrap().unwrap();
    assert_eq!(reopened.unsupported, [carried]);
    assert_eq!(reopened.rejected[0].reason, Rejection::Unsupported);
    assert_eq!(reopened.space.unwrap().held().count(), 2);
}

#[test]
fn a_record_this_device_cannot_read_survives_a_rewrite() {
    let (world, space, _) = alice_holding(11);
    let owner = owner(&world, ALICE);
    let document = first_release_document(&world, &space, 0, &mut TestRandom(4));
    // The deeper key in an envelope only a newer client opens, and a copy
    // of the root key whose signature fails.
    let mut unreadable = document.keys[1].clone();
    unreadable.envelope = relabelled(key_seal::MECHANISM, UNROUTED_SEAL, &unreadable.envelope);
    let unreadable = resign_key(&world, unreadable);
    let mut forged = document.keys[0].clone();
    forged.signature[70] ^= 1;
    let stored = HeldDocument {
        revision: 0,
        lineage: document.lineage.clone(),
        keys: vec![document.keys[0].clone(), unreadable.clone(), forged],
    }
    .encode()
    .unwrap();
    let loaded = owner.load(&decode_document(&stored).unwrap()).unwrap();
    assert_eq!(
        loaded
            .rejected
            .iter()
            .map(|rejected| rejected.reason)
            .collect::<Vec<_>>(),
        vec![Rejection::Unsupported, Rejection::Signature]
    );
    assert_eq!(loaded.unsupported, vec![unreadable.clone()]);

    // The device rewrites the document, as when it stores a key.
    let rewritten = owner
        .seal_document(
            loaded.space.as_ref().unwrap(),
            &loaded.unsupported,
            1,
            &mut TestRandom(5),
        )
        .unwrap()
        .encode()
        .unwrap();
    let record = unreadable.encode().unwrap();
    assert!(
        rewritten
            .windows(record.len())
            .any(|window| window == record.as_slice()),
        "the unreadable record is carried over byte for byte"
    );
    let reloaded = owner.load(&decode_document(&rewritten).unwrap()).unwrap();
    assert_eq!(reloaded.unsupported, vec![unreadable]);
    // The forged record is dropped.
    assert_eq!(
        reloaded
            .rejected
            .iter()
            .map(|rejected| rejected.reason)
            .collect::<Vec<_>>(),
        vec![Rejection::Unsupported]
    );
    assert_eq!(
        marks(&reloaded.space.unwrap()),
        marks(loaded.space.as_ref().unwrap())
    );

    // A carried record deeper than the lineage written now is refused:
    // the next load would drop it.
    let mut too_deep = loaded.unsupported[0].clone();
    too_deep.depth = 99;
    assert!(
        owner
            .seal_document(
                loaded.space.as_ref().unwrap(),
                &[too_deep],
                2,
                &mut TestRandom(6),
            )
            .is_err()
    );

    // A record of another root is not carried.
    let (_, _, lost) = alice_holding(11);
    assert!(
        owner
            .seal_document(&lost, &loaded.unsupported, 2, &mut TestRandom(6))
            .is_err()
    );
}

/// When no key record of a document loads here (every one needs a
/// mechanism this device lacks), the checked lineage still comes back, so
/// the device can rewrite the document and carry every record over at the
/// depth it needs.
#[test]
fn a_document_whose_keys_all_need_a_newer_client_can_still_be_rewritten() {
    let (world, space, _) = alice_holding(12);
    let owner = owner(&world, ALICE);
    let document = first_release_document(&world, &space, 0, &mut TestRandom(4));
    let unreadable = |index: usize| {
        let mut record = document.keys[index].clone();
        record.envelope = relabelled(key_seal::MECHANISM, UNROUTED_SEAL, &record.envelope);
        resign_key(&world, record)
    };
    let carried = vec![unreadable(0), unreadable(1)];
    let stored = HeldDocument {
        revision: 0,
        lineage: document.lineage.clone(),
        keys: carried.clone(),
    }
    .encode()
    .unwrap();
    let loaded = owner.load(&decode_document(&stored).unwrap()).unwrap();
    let base = loaded.space.as_ref().expect("the checked lineage");
    assert!(base.is_empty(), "no key loads here");
    let rewritten = owner
        .seal_document(base, &loaded.unsupported, 1, &mut TestRandom(5))
        .unwrap()
        .encode()
        .unwrap();
    let reloaded = owner.load(&decode_document(&rewritten).unwrap()).unwrap();
    assert_eq!(
        reloaded.unsupported, carried,
        "every record is carried at its depth"
    );

    // A key acquired later is kept into the key-less space and the
    // document rewritten: the new key loads and the records stay carried.
    let mut base = owner
        .load(&decode_document(&stored).unwrap())
        .unwrap()
        .space
        .expect("the key-less space");
    base.keep(acquire_held(&world, ALICE, ROW)).unwrap();
    let rewritten = owner
        .seal_document(&base, &carried, 2, &mut TestRandom(6))
        .unwrap()
        .encode()
        .unwrap();
    let reloaded = owner.load(&decode_document(&rewritten).unwrap()).unwrap();
    assert!(
        reloaded.space.is_some_and(|space| !space.is_empty()),
        "the kept key loads"
    );
    assert_eq!(reloaded.unsupported, carried);
}

/// A record skipped as unsupported keeps its depth to itself: the load
/// never holds a key derived from above there, since that record may mark
/// the key refused and this reader cannot see the mark.
#[test]
fn a_carried_record_never_holds_a_derived_key() {
    let (world, space, _) = alice_holding(77);
    let owner = owner(&world, ALICE);
    let document = first_release_document(&world, &space, 0, &mut TestRandom(4));
    assert_eq!(document.keys.len(), 2);
    let mut refused = document.keys[0].clone();
    refused.refused = true;
    refused.envelope = relabelled(key_seal::MECHANISM, UNROUTED_SEAL, &refused.envelope);
    let refused = resign_key(&world, refused);
    let stored = HeldDocument {
        revision: 0,
        lineage: document.lineage.clone(),
        keys: vec![refused.clone(), document.keys[1].clone()],
    }
    .encode()
    .unwrap();
    let loaded = owner.load(&decode_document(&stored).unwrap()).unwrap();
    assert_eq!(loaded.unsupported, vec![refused]);
    let held = loaded.space.unwrap();
    assert_eq!(
        marks(&held),
        vec![(1, KeyMark::Published)],
        "no derived key beside the carried refused record"
    );
}

/// The walk still continues through a carried depth, as the save's walk
/// does: a key the document left out below it loads again, while the
/// carried depth itself holds nothing.
#[test]
fn derivation_walks_through_a_carried_depth() {
    let (mut world, _, _) = alice_holding(78);
    world.rotate(ALICE);
    let space = acquire_held(&world, ALICE, ROW);
    let owner = owner(&world, ALICE);
    let document = first_release_document(&world, &space, 0, &mut TestRandom(4));
    assert_eq!(document.keys.len(), 3);
    let mut unreadable = document.keys[1].clone();
    unreadable.envelope = relabelled(key_seal::MECHANISM, UNROUTED_SEAL, &unreadable.envelope);
    let unreadable = resign_key(&world, unreadable);
    // The root record is left out: only the walk through depth 1 reaches it.
    let stored = HeldDocument {
        revision: 0,
        lineage: document.lineage.clone(),
        keys: vec![unreadable.clone(), document.keys[2].clone()],
    }
    .encode()
    .unwrap();
    let loaded = owner.load(&decode_document(&stored).unwrap()).unwrap();
    assert_eq!(loaded.unsupported, vec![unreadable.clone()]);
    let held = loaded.space.as_ref().unwrap();
    assert_eq!(
        marks(held),
        vec![(0, KeyMark::Published), (2, KeyMark::Published)]
    );

    // The rewrite leaves the root out again and carries depth 1; the
    // reload holds the same keys.
    let rewritten = owner
        .seal_document(held, &loaded.unsupported, 1, &mut TestRandom(5))
        .unwrap();
    assert_eq!(
        rewritten
            .keys
            .iter()
            .map(|record| record.depth)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    let reloaded = owner
        .load(&decode_document(&rewritten.encode().unwrap()).unwrap())
        .unwrap();
    assert_eq!(reloaded.unsupported, vec![unreadable]);
    assert_eq!(marks(&reloaded.space.unwrap()), marks(held));
}

/// A history link whose custom key-wrap mechanism holds no key for it
/// ends that walk only, as a mechanism this reader does not route does:
/// the load keeps the stored key and is neither a failure nor a rejection.
#[test]
fn a_history_link_without_a_key_for_its_mechanism_ends_the_walk_only() {
    let (registry, no_key) = no_key_wrap_registry();
    let mut world = World::with_registry(79, registry);
    world.account_with(
        ALICE,
        MechanismConfig {
            key_wrap: NO_KEY_WRAP.into(),
            ..MechanismConfig::default()
        },
    );
    world.add_member(ALICE);
    world.create(ALICE);
    world.rotate(ALICE);
    let space = acquire_held(&world, ALICE, ROW);
    let document = decode_document(&stored(&world, &space)).unwrap();
    assert_eq!(document.keys.len(), 1, "the root key is derived");
    let owner = owner(&world, ALICE);
    let loaded = owner.load(&document).unwrap();
    assert_eq!(
        marks(&loaded.space.unwrap()),
        vec![(0, KeyMark::Published), (1, KeyMark::Published)]
    );

    no_key.store(true, Ordering::SeqCst);
    let loaded = owner.load(&document).unwrap();
    assert!(loaded.rejected.is_empty());
    assert_eq!(marks(&loaded.space.unwrap()), vec![(1, KeyMark::Published)]);
}
