//! A composite (ML-DSA-65 + Ed25519) verification decodes the ML-DSA key
//! once per distinct key and keeps a few decoded keys. Keeping them must
//! never change an answer: a signature verifies under exactly the key that
//! made it, whatever was verified before, and keys beyond what is kept
//! verify as well as the first.

use jazz_e2ee::agility::{KeyPair, Signer};
use jazz_e2ee::mechanisms::composite_signature::BUILTIN;

const RECORD: &[u8] = b"space successor";
/// The ML-DSA-65 part of a composite public key; the Ed25519 key follows.
const ML_PUBLIC_BYTES: usize = 1952;

fn pair(seed: u8) -> KeyPair {
    BUILTIN.derive_key_pair(&[seed; 32]).unwrap()
}

/// Alice's signature verifies under her key. Mallory's key, and keys that
/// differ from Alice's in a single byte of the ML-DSA part (its seed, its
/// middle, its last byte), never verify it, even right after Alice's key
/// was decoded and kept; and Alice's key still verifies it afterwards.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn a_signature_verifies_only_under_its_own_key() {
    let alice = pair(1);
    let mallory = pair(2);
    let signature = BUILTIN.sign(&alice, RECORD).unwrap();
    let by_mallory = BUILTIN.sign(&mallory, RECORD).unwrap();
    assert!(BUILTIN.verify(&alice.public, RECORD, &signature).unwrap());
    for at in [0, 31, 32, ML_PUBLIC_BYTES / 2, ML_PUBLIC_BYTES - 1] {
        let mut altered = alice.public.clone();
        altered.bytes[at] ^= 1;
        assert!(
            !BUILTIN.verify(&altered, RECORD, &signature).unwrap(),
            "a key differing at byte {at} verified Alice's signature",
        );
        assert!(BUILTIN.verify(&alice.public, RECORD, &signature).unwrap());
    }
    assert!(!BUILTIN.verify(&mallory.public, RECORD, &signature).unwrap());
    assert!(
        BUILTIN
            .verify(&mallory.public, RECORD, &by_mallory)
            .unwrap()
    );
    assert!(!BUILTIN.verify(&alice.public, RECORD, &by_mallory).unwrap());
    assert!(BUILTIN.verify(&alice.public, RECORD, &signature).unwrap());
}

/// Forty devices, more than are kept decoded: in any order, each one's
/// signature verifies under its own key and not under the next device's.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn more_keys_than_are_kept_verify_the_same() {
    let devices: Vec<_> = (0..40)
        .map(|seed| {
            let pair = pair(seed);
            let signature = BUILTIN.sign(&pair, RECORD).unwrap();
            (pair, signature)
        })
        .collect();
    let count = devices.len();
    let forward: Vec<usize> = (0..count).collect();
    let backward: Vec<usize> = (0..count).rev().collect();
    let strided: Vec<usize> = (0..count).map(|i| (i * 7) % count).collect();
    for order in [forward, backward, strided] {
        for index in order {
            let (pair, signature) = &devices[index];
            let (next, _) = &devices[(index + 1) % count];
            assert!(BUILTIN.verify(&pair.public, RECORD, signature).unwrap());
            assert!(!BUILTIN.verify(&next.public, RECORD, signature).unwrap());
        }
    }
}
