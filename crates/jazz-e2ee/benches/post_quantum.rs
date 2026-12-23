//! Wall-clock costs a device pays per space it holds, under post-quantum
//! keys: checking a composite signature by a key it checked before, and
//! decoding canonical JSON whose byte strings are X-Wing envelopes.

use jazz_e2ee::protocol::json::{decode_delivery_map, encode_delivery_map};
use jazz_e2ee::protocol::post_quantum::SIGNING;
use jazz_e2ee::registry::Registry;

fn main() {
    divan::main();
}

/// A composite ML-DSA-65 + Ed25519 signature by a key this thread checked
/// before: a space root's signature, checked once per space read.
#[divan::bench]
fn e2ee_composite_signature_check(bencher: divan::Bencher<'_, '_>) {
    let registry = Registry::builtin();
    let signer = registry.signer(SIGNING).unwrap();
    let pair = signer.derive_key_pair(&[7; 32]).unwrap();
    let record = [0x5a_u8; 600];
    let signature = signer.sign(&pair, &record).unwrap();
    bencher.bench_local(|| {
        assert!(
            signer
                .verify(divan::black_box(&pair.public), &record, &signature)
                .unwrap()
        );
    });
}

/// A delivery map of eight X-Wing-sized envelopes (1,198 bytes each), as
/// canonical JSON: byte strings written as arrays of numbers.
#[divan::bench]
fn e2ee_canonical_byte_strings_decode(bencher: divan::Bencher<'_, '_>) {
    let entries: Vec<(String, Vec<u8>)> = (0..8u8)
        .map(|index| {
            (
                format!("0000000{index}-0000-4000-8000-000000000000"),
                (0..1198)
                    .map(|at| (at as u8).wrapping_mul(index + 3))
                    .collect(),
            )
        })
        .collect();
    let encoded =
        encode_delivery_map(entries.iter().map(|(d, e)| (d.as_str(), e.as_slice()))).unwrap();
    bencher.bench_local(|| {
        let decoded = decode_delivery_map(divan::black_box(&encoded)).unwrap();
        assert_eq!(decoded.len(), 8);
    });
}
