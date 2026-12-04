mod common;

use jazz_e2ee::Error;
use jazz_e2ee::agility::{MechanismAllowList, MechanismConfig, PublicKey, SecretKey, Signer};
use jazz_e2ee::conformance::{self, SignatureVector};
use jazz_e2ee::mechanisms::{composite_signature as hybrid, signature};
use jazz_e2ee::protocol::{
    error::{ProtocolError, UnsupportedCapability},
    signing,
};
use jazz_e2ee::registry::Registry;

const PUBLIC: &[u8; 2019] =
    include_bytes!("../../jazz/SPEC/fixtures/mldsa65-ed25519-v1-public.bin");
const SIGNATURE: &[u8; 3408] =
    include_bytes!("../../jazz/SPEC/fixtures/mldsa65-ed25519-v1-signature.bin");
const RECORD: &[u8] = b"account/epoch/membership revision";

/// Alice explicitly selects hybrid signatures. Bob verifies with both built-in signers
/// enabled by default. A reader with only Ed25519 reports an unsupported format.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn hybrid_readers_and_writers() {
    let registry = Registry::builtin()
        .allowing(&MechanismAllowList::default())
        .unwrap();
    let default = MechanismConfig::default();
    assert_eq!(
        registry.select(&default).unwrap().signature.mechanism(),
        signature::MECHANISM
    );
    let suite = registry
        .select(&MechanismConfig {
            signature: hybrid::MECHANISM.into(),
            ..default
        })
        .unwrap();
    let pair = suite
        .signature
        .derive_key_pair(&core::array::from_fn::<_, 32, _>(|i| i as u8))
        .unwrap();
    assert_eq!(pair.public.encode().unwrap().as_slice(), PUBLIC);
    assert_eq!(
        pair.secret.as_bytes(),
        common::hex(concat!(
            "9b2e2883210d4de00e30ed54fba9e50dfb7a2dce2c599ce6dd0f33c3437c9b72",
            "d2cf1ba06392b23ad304c3dbb1ba24cb95b2a73450018ae2c9781538b960219e"
        ))
    );
    assert_eq!(
        suite.signature.sign(&pair, RECORD).unwrap().as_slice(),
        SIGNATURE
    );
    assert_eq!(registry.verify(&pair.public, RECORD, SIGNATURE), Ok(true));
    let legacy = registry
        .allowing(&MechanismAllowList {
            signature: vec![signature::MECHANISM.into()],
            ..MechanismAllowList::default()
        })
        .unwrap();
    assert_eq!(
        legacy.verify(&pair.public, RECORD, SIGNATURE),
        Err(Error::UnsupportedFormat)
    );
    assert!(matches!(
        signing::verify(&legacy, &pair.public, RECORD, SIGNATURE),
        Err(ProtocolError::Unsupported(
            UnsupportedCapability::SigningMechanism
        ))
    ));
}

/// Mallory substitutes a valid signature component from another message while keeping
/// the other one intact. Bob must reject either substitution and malformed keys.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn both_components_are_required() {
    let signer = hybrid::BUILTIN;
    let mut pair = signer.derive_key_pair(&[7; 32]).unwrap();
    let first = signer.sign(&pair, b"first").unwrap();
    let second = signer.sign(&pair, b"second").unwrap();
    let boundary = first.len() - 64;
    let mismatched = [&first[..boundary], &second[boundary..]].concat();
    for message in [b"first".as_slice(), b"second"] {
        assert_eq!(signer.verify(&pair.public, message, &mismatched), Ok(false));
    }
    assert!(matches!(
        signer.derive_key_pair(&[0; 31]),
        Err(Error::InvalidInput)
    ));
    pair.public.bytes.pop();
    assert_eq!(signer.verify(&pair.public, b"first", &first), Ok(false));
    assert_eq!(signer.sign(&pair, b"first"), Err(Error::InvalidInput));
    pair.secret = SecretKey::new(vec![]);
    assert_eq!(signer.sign(&pair, b"first"), Err(Error::InvalidInput));
}

/// Mallory sends Bob junk in place of Alice's hybrid signature: empty bytes,
/// truncations, extra bytes, a zeroed or malformed component, the components
/// swapped, and the Ed25519 component alone. Bob refuses each one as invalid,
/// without a panic or an error, and still accepts Alice's real signature.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn junk_signatures_are_refused() {
    let registry = Registry::builtin()
        .allowing(&MechanismAllowList::default())
        .unwrap();
    let alice = PublicKey::decode(PUBLIC).unwrap();
    let envelope =
        |payload: &[u8]| jazz_e2ee::envelope::encode(hybrid::MECHANISM, payload).unwrap();
    let payload = jazz_e2ee::envelope::decode(hybrid::MECHANISM, SIGNATURE).unwrap();
    let (ml, ed) = payload.split_at(payload.len() - 64);
    let zeroed = |range: core::ops::Range<usize>| {
        let mut bytes = payload.to_vec();
        bytes[range].fill(0);
        envelope(&bytes)
    };
    let header = SIGNATURE.len() - payload.len();
    let junk: Vec<(&str, Vec<u8>)> = vec![
        ("empty", vec![]),
        ("header only", SIGNATURE[..header].to_vec()),
        ("one byte short", SIGNATURE[..SIGNATURE.len() - 1].to_vec()),
        (
            "ML-DSA component only",
            SIGNATURE[..SIGNATURE.len() - 64].to_vec(),
        ),
        ("one byte extra", [SIGNATURE.as_slice(), &[0]].concat()),
        ("twice the payload", envelope(&[payload, payload].concat())),
        ("ML-DSA component zeroed", zeroed(0..ml.len())),
        (
            "ML-DSA component all ones",
            envelope(&[&vec![0xff; ml.len()], ed].concat()),
        ),
        ("Ed25519 component zeroed", zeroed(ml.len()..payload.len())),
        ("components swapped", envelope(&[ed, ml].concat())),
        ("Ed25519 component alone", envelope(ed)),
        ("Ed25519 component without a header", ed.to_vec()),
    ];
    for (name, signature) in &junk {
        assert_eq!(
            hybrid::BUILTIN.verify(&alice, RECORD, signature),
            Ok(false),
            "{name}"
        );
        assert_eq!(
            registry.verify(&alice, RECORD, signature),
            Ok(false),
            "{name}"
        );
    }
    assert_eq!(registry.verify(&alice, RECORD, SIGNATURE), Ok(true));
}

/// Bob verifies only against a hybrid public key of the exact length, and
/// Alice signs only with one. A key one byte short or long, or cut inside
/// its ML-DSA component, verifies nothing and signs nothing, without a panic.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn composite_public_key_length_is_exact() {
    let signer = hybrid::BUILTIN;
    let alice = signer.derive_key_pair(&[7; 32]).unwrap();
    let signature = signer.sign(&alice, RECORD).unwrap();
    assert_eq!(signer.verify(&alice.public, RECORD, &signature), Ok(true));
    for length in [1983, 1985, 100] {
        let mut pair = alice.clone();
        pair.public.bytes.resize(length, 0);
        assert_eq!(
            signer.verify(&pair.public, RECORD, &signature),
            Ok(false),
            "{length} bytes"
        );
        assert_eq!(
            signer.sign(&pair, RECORD),
            Err(Error::InvalidInput),
            "{length} bytes"
        );
    }
}

/// Alice and Bob interoperate with an independent RFC 10073 implementation and
/// reject signatures relabelled to another Jazz mechanism or version.
#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn composite_signer_conformance() {
    conformance::check_signer(
        &hybrid::BUILTIN,
        &[SignatureVector {
            seed: (0..32).collect(),
            public: PublicKey::decode(PUBLIC).unwrap().bytes,
            record: RECORD.to_vec(),
            signature: SIGNATURE.to_vec(),
            deterministic: true,
        }],
    )
    .unwrap();
    conformance::check_signer_header_binding(&hybrid::BUILTIN, &|m| {
        Box::new(hybrid::CompositeSigner::sibling(m))
    })
    .unwrap();
}
