mod common;

use std::collections::BTreeMap;

use common::{FixedRandom, hex};
use hpke::{Deserializable, Kem, Serializable, kem::XWing};
use jazz_e2ee::agility::{KeyPair, MechanismAllowList, MechanismConfig, PublicKey, SecretKey};
use jazz_e2ee::conformance::check_key_sealer;
use jazz_e2ee::mechanisms::{key_seal, xwing};
use jazz_e2ee::{Error, registry::Registry};

/// Alice seals to Bob using each X-Wing draft vector. This byte-level check
/// pins the KEM output and the Jazz HPKE key schedule independently of Rust.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn xwing_draft_and_jazz_envelope_vectors() {
    let registry = Registry::builtin();
    let sealer = registry.key_sealer(xwing::MECHANISM).unwrap();
    check_key_sealer(sealer, &[]).unwrap();
    let key = std::array::from_fn(|i| i as u8);
    let context = b"Jazz X-Wing v1";
    let vectors: Vec<_> = include_str!("../../jazz/SPEC/fixtures/e2ee-xwing-v1.txt")
        .trim()
        .split("\n\n")
        .collect();
    assert_eq!(vectors.len(), 3);
    for vector in vectors {
        let bytes: BTreeMap<_, _> = vector
            .lines()
            .map(|line| {
                let (name, value) = line.split_once('=').unwrap();
                (name, hex(value))
            })
            .collect();
        let seed = <XWing as Kem>::PrivateKey::from_bytes(&bytes["sk"]).unwrap();
        assert_eq!(&*XWing::sk_to_pk(&seed).to_bytes(), bytes["pk"]);
        let enc = <XWing as Kem>::EncappedKey::from_bytes(&bytes["ct"]).unwrap();
        assert_eq!(&*XWing::decap(&seed, None, &enc).unwrap().0, bytes["ss"]);
        let bob = KeyPair {
            public: PublicKey {
                mechanism: xwing::MECHANISM.into(),
                bytes: bytes["pk"].clone(),
            },
            secret: SecretKey::new(bytes["sk"].clone()),
        };
        let envelope = sealer
            .seal(
                &bob.public,
                context,
                &key,
                &mut FixedRandom(bytes["eseed"].clone()),
            )
            .unwrap();
        let mut expected = hex("4a45324501146a617a7a2e777261702e68706b652d7877696e6700000001");
        expected.extend_from_slice(&bytes["ct"]);
        expected.extend_from_slice(&bytes["ciphertext"]);
        assert_eq!(envelope, expected);
        assert_eq!(
            *registry.open_sealed(&[bob], context, &expected).unwrap(),
            key
        );
    }
}

/// Bob's upgraded client accepts hybrid envelopes by default. Alice's old
/// allow-list identifies the same envelope as unsupported before trying a key.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn xwing_reading_is_default_and_writing_is_opt_in() {
    let registry = Registry::builtin();
    let upgraded = registry.allowing(&MechanismAllowList::default()).unwrap();
    let writer = upgraded.select(&MechanismConfig::default()).unwrap();
    let classical = registry.key_sealer(key_seal::MECHANISM).unwrap();
    let bob = classical.derive_key_pair(&[13; 32]).unwrap();
    let envelope = writer
        .seal_to(
            &[bob.public],
            b"delivery",
            &[1; 32],
            &mut FixedRandom(vec![7; 32]),
        )
        .unwrap();
    assert_eq!(
        jazz_e2ee::envelope::decode(key_seal::MECHANISM, &envelope)
            .unwrap()
            .len(),
        80
    );
    let hybrid = upgraded.key_sealer(xwing::MECHANISM).unwrap();
    let pair = hybrid.derive_key_pair(&[42; 32]).unwrap();
    assert_eq!(
        pair.secret.as_bytes(),
        hex("5a04d37a8c83d373ba07da5cf96806002e3635ad8add42ce6ee9902dfc9a1f27")
    );
    let mut ciphertext = hybrid
        .seal(
            &pair.public,
            b"delivery",
            &[1; 32],
            &mut FixedRandom(vec![7; 64]),
        )
        .unwrap();
    let held = [pair];
    assert_eq!(
        *upgraded
            .open_sealed(&held, b"delivery", &ciphertext)
            .unwrap(),
        [1; 32]
    );
    let old = registry
        .allowing(&MechanismAllowList {
            key_seal: vec![key_seal::MECHANISM.into()],
            ..Default::default()
        })
        .unwrap();
    assert!(matches!(
        old.key_sealer(xwing::MECHANISM),
        Err(Error::UnknownMechanism)
    ));
    assert_eq!(
        old.open_sealed(&held, b"delivery", &ciphertext),
        Err(Error::UnsupportedFormat)
    );
    ciphertext.pop();
    assert_eq!(
        upgraded.open_sealed(&held, b"delivery", &ciphertext),
        Err(Error::InvalidCiphertext)
    );
    assert_eq!(
        old.open_sealed(&held, b"delivery", &ciphertext),
        Err(Error::UnsupportedFormat)
    );
}

/// Alice checks Bob's advertised recipient before selecting it for delivery.
/// Both the length and ML-KEM coefficient encoding must pass the seal decoder.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn xwing_recipient_validation() {
    let registry = Registry::builtin();
    let sealer = registry.key_sealer(xwing::MECHANISM).unwrap();
    let mut bob = sealer.derive_key_pair(&[42; 32]).unwrap().public;
    assert_eq!(bob.bytes.len(), 1216);
    sealer.check_recipient(&bob).unwrap();
    bob.mechanism = key_seal::MECHANISM.into();
    assert_eq!(
        sealer.check_recipient(&bob),
        Err(Error::RecipientUnsupported)
    );
    bob.mechanism = xwing::MECHANISM.into();
    bob.bytes.push(0);
    assert_eq!(sealer.check_recipient(&bob), Err(Error::InvalidInput));
    bob.bytes.truncate(1215);
    assert_eq!(sealer.check_recipient(&bob), Err(Error::InvalidInput));
    bob.bytes.push(0);
    // 0xfff exceeds the ML-KEM modulus, so the first coefficient is invalid.
    bob.bytes[..2].fill(0xff);
    assert_eq!(sealer.check_recipient(&bob), Err(Error::InvalidInput));
}

/// Bob derives his X-Wing key pair only from at least 32 bytes of keying
/// material, and opens only with a key pair labelled X-Wing. Mallory's
/// envelopes, keys and seeds of the wrong length are refused with a typed
/// error, never a panic.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn xwing_lengths_and_labels_are_exact() {
    use jazz_e2ee::agility::KeySealer;

    let sealer = xwing::Builtin;
    assert_eq!(
        sealer.derive_key_pair(&[42; 31]).map(|_| ()),
        Err(Error::InvalidInput)
    );
    sealer.derive_key_pair(&[42; 33]).unwrap();
    let bob = sealer.derive_key_pair(&[42; 32]).unwrap();
    let envelope = sealer
        .seal(
            &bob.public,
            b"delivery",
            &[1; 32],
            &mut FixedRandom(vec![7; 64]),
        )
        .unwrap();
    assert_eq!(*sealer.open(&bob, b"delivery", &envelope).unwrap(), [1; 32]);

    // The recipient's public key, one byte short and one byte long.
    for length in [1215, 1217] {
        let mut public = bob.public.clone();
        public.bytes.resize(length, 0);
        assert_eq!(sealer.check_recipient(&public), Err(Error::InvalidInput));
        assert_eq!(
            sealer.seal(
                &public,
                b"delivery",
                &[1; 32],
                &mut FixedRandom(vec![7; 64])
            ),
            Err(Error::InvalidInput)
        );
    }
    // Bob's stored seed, one byte short and one byte long.
    for length in [31, 33] {
        let mut secret = bob.secret.as_bytes().to_vec();
        secret.resize(length, 0);
        let held = KeyPair {
            public: bob.public.clone(),
            secret: SecretKey::new(secret),
        };
        assert_eq!(
            sealer.open(&held, b"delivery", &envelope).map(|_| ()),
            Err(Error::InvalidInput)
        );
    }
    // The envelope one byte short, one byte long, and cut inside the
    // encapsulated key.
    let header = envelope.len() - 1168;
    for junk in [
        envelope[..envelope.len() - 1].to_vec(),
        [envelope.as_slice(), &[0]].concat(),
        envelope[..header + 100].to_vec(),
    ] {
        assert_eq!(
            sealer.open(&bob, b"delivery", &junk).map(|_| ()),
            Err(Error::InvalidCiphertext),
            "{} bytes",
            junk.len()
        );
    }
    // Bob's X-Wing key pair relabelled as another mechanism is not used.
    let relabelled = KeyPair {
        public: PublicKey {
            mechanism: key_seal::MECHANISM.into(),
            bytes: bob.public.bytes.clone(),
        },
        secret: bob.secret.clone(),
    };
    assert_eq!(
        sealer.open(&relabelled, b"delivery", &envelope).map(|_| ()),
        Err(Error::RecipientUnsupported)
    );
}

/// Mallory, holding the server, puts an X-Wing envelope in the delivery to
/// Bob's classical phone. It does not match the phone's key, so the phone
/// skips it as unopenable rather than unsupported, without a panic, and
/// still opens the valid classical delivery beside it.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn an_xwing_envelope_to_a_classical_device_is_skipped() {
    use common::TestRandom;
    use common::protocol::{ALICE, Env, Ledger};
    use jazz_e2ee::agility::KeySealer;
    use jazz_e2ee::protocol::error::ProtocolError;

    let env = Env::new(ALICE);
    let mut rng = TestRandom(37);
    let mut ledger = Ledger::new(ALICE);
    let laptop = env.device(&mut rng);
    ledger.request(&laptop, &mut rng);
    let (_, key) = ledger.root(&env, &laptop, 0, &mut rng);
    let mut phone = env.device(&mut rng);
    assert_eq!(phone.sealing.public.mechanism, key_seal::MECHANISM);
    ledger.request(&phone, &mut rng);
    // Two approvals of the one request, as when two approvers race: the
    // copy answers the second challenge with the same nonce.
    let mut twin = phone.clone();
    ledger.approve(&env, &laptop, &mut phone, &mut rng);
    ledger.approve(&env, &laptop, &mut twin, &mut rng);
    assert_eq!(ledger.private.deliveries.len(), 2);

    let elsewhere = xwing::Builtin.derive_key_pair(&[9; 32]).unwrap();
    let junk = xwing::Builtin
        .seal(
            &elsewhere.public,
            b"delivery",
            &[3; 32],
            &mut FixedRandom(vec![5; 64]),
        )
        .unwrap();
    assert_eq!(*ledger.acquire(&env, &phone).unwrap().key(), key);
    // The X-Wing envelope in either position: the classical one opens.
    for junked in 0..2 {
        let mut read = ledger.clone();
        read.private.deliveries[junked].row.envelope = junk.clone();
        assert_eq!(*read.acquire(&env, &phone).unwrap().key(), key, "{junked}");
    }
    // Alone, it leaves the key unavailable: not unsupported, no panic.
    let mut read = ledger.clone();
    for delivery in &mut read.private.deliveries {
        delivery.row.envelope = junk.clone();
    }
    assert!(matches!(
        read.acquire(&env, &phone),
        Err(ProtocolError::AccountKeyUnavailable)
    ));
}
