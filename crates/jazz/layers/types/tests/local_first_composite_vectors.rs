//! Pins version 1 of the composite (ML-DSA-65 + Ed25519) device-account key:
//! the key each secret derives, a sign-in token and a key publish. The
//! TypeScript package (`src/local-first-auth` in jazz-tools) reads the same
//! file, so neither side can drift on its own. Both halves sign
//! deterministically, so both sides produce byte-identical values.
//!
//! Regenerate (only for an intentional, versioned format change):
//! `JAZZ_WRITE_LOCAL_FIRST_COMPOSITE_VECTORS=1 cargo test -p jazz-types --test local_first_composite_vectors`

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use jazz_types::identity::{
    COMPOSITE_PUBLIC_KEY_BYTES, COMPOSITE_SIGNATURE_BYTES, COMPOSITE_TOKEN_CONTEXT,
    CompositeSigningKey, DEVICE_ACCOUNT_ISSUER, DEVICE_ACCOUNT_KEY_MECHANISM,
    DEVICE_ACCOUNT_KEY_VERSION, DEVICE_ACCOUNT_PUBLISH_CONTEXT, DeviceAccountKeyPublish,
    SelfSignedCheck, SignInMechanism, VerifiedSelfSigned, derive_ml_dsa_seed, derive_user_id,
    derive_verifying_key, device_account_publish_signing_input, mint_jazz_composite_token_at,
    self_signed_token_mechanism, sign_device_account_challenge_composite,
    sign_device_account_key_publish, verify_composite_signature,
    verify_device_account_challenge_any, verify_device_account_key_publish_at,
    verify_self_signed_proof_with_key_at,
};
use serde_json::{Value, json};
use uuid::Uuid;

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/local-first-composite-v1.json"
);
const NOW: u64 = 1_800_000_000;
const TTL: u64 = 3600;
const APP: &str = "6b0c3f8e-2d9a-4f61-9a57-1c2e3d4f5a6b";
const CHALLENGE: &str = "link-challenge-1";

fn seeds() -> [[u8; 32]; 2] {
    [
        std::array::from_fn(|i| i as u8),
        std::array::from_fn(|i| (i as u8).wrapping_mul(37).wrapping_add(11)),
    ]
}

fn generate() -> Value {
    let cases: Vec<Value> = seeds()
        .iter()
        .map(|seed| {
            let key = CompositeSigningKey::derive(seed);
            let public_key = key.public_key();
            let subject = derive_user_id(seed).to_string();
            let publish = sign_device_account_key_publish(seed, APP, NOW).unwrap();
            let publish_input = device_account_publish_signing_input(
                APP,
                NOW,
                DEVICE_ACCOUNT_KEY_MECHANISM,
                &publish.public_key,
                &subject,
                DEVICE_ACCOUNT_KEY_VERSION,
            );
            json!({
                "secret": format!("jazz-auth-v1:{}", URL_SAFE_NO_PAD.encode(seed)),
                "mlDsaSeed": URL_SAFE_NO_PAD.encode(*derive_ml_dsa_seed(seed)),
                "mlDsaPublicKey": URL_SAFE_NO_PAD.encode(&public_key[..1952]),
                "ed25519PublicKey": URL_SAFE_NO_PAD.encode(derive_verifying_key(seed).as_bytes()),
                "compositePublicKey": URL_SAFE_NO_PAD.encode(&public_key),
                "subject": subject,
                "token": mint_jazz_composite_token_at(seed, APP, TTL, NOW).unwrap(),
                "challengeProof": sign_device_account_challenge_composite(seed, CHALLENGE).unwrap(),
                "publishSigningInput": publish_input,
                "publish": publish,
            })
        })
        .collect();
    json!({
        "mechanism": DEVICE_ACCOUNT_KEY_MECHANISM,
        "version": DEVICE_ACCOUNT_KEY_VERSION,
        "proofMechanism": SignInMechanism::COMPOSITE,
        "tokenContext": std::str::from_utf8(COMPOSITE_TOKEN_CONTEXT).unwrap(),
        "publishContext": std::str::from_utf8(DEVICE_ACCOUNT_PUBLISH_CONTEXT).unwrap(),
        "challengeContext": "jazz-local-first-challenge-v1",
        "challenge": CHALLENGE,
        "app": APP,
        "now": NOW,
        "ttl": TTL,
        "cases": cases,
    })
}

#[test]
fn composite_vectors_match_the_shared_file() {
    let generated = generate();
    if std::env::var_os("JAZZ_WRITE_LOCAL_FIRST_COMPOSITE_VECTORS").is_some() {
        std::fs::write(
            VECTORS,
            serde_json::to_string_pretty(&generated).unwrap() + "\n",
        )
        .unwrap();
    }
    let pinned: Value = serde_json::from_str(&std::fs::read_to_string(VECTORS).unwrap()).unwrap();
    assert_eq!(generated, pinned, "regenerate only for a versioned change");
}

/// Every pinned token and publish verifies, as TypeScript's must too: the
/// token against the account's published key, the publish against the app.
#[test]
fn pinned_tokens_and_publishes_verify() {
    let pinned: Value = serde_json::from_str(&std::fs::read_to_string(VECTORS).unwrap()).unwrap();
    for case in pinned["cases"].as_array().unwrap() {
        let key = URL_SAFE_NO_PAD
            .decode(case["compositePublicKey"].as_str().unwrap())
            .unwrap();
        assert_eq!(key.len(), COMPOSITE_PUBLIC_KEY_BYTES);
        let token = case["token"].as_str().unwrap();
        assert_eq!(
            self_signed_token_mechanism(token),
            SignInMechanism::Composite
        );
        let verified = verify_composite(token, &key).unwrap();
        assert_eq!(verified.user_id, case["subject"].as_str().unwrap());
        assert_eq!(verified.issuer, DEVICE_ACCOUNT_ISSUER);
        let publish: DeviceAccountKeyPublish =
            serde_json::from_value(case["publish"].clone()).unwrap();
        let verified =
            verify_device_account_key_publish_at(&publish, Uuid::parse_str(APP).unwrap(), NOW)
                .unwrap();
        assert_eq!(verified.subject, case["subject"].as_str().unwrap());
        assert_eq!(verified.public_key, key);
        let proof = case["challengeProof"].as_str().unwrap();
        let verified = verify_device_account_challenge_any(proof, CHALLENGE).unwrap();
        assert_eq!(verified.user_id.to_string(), case["subject"]);
        assert_eq!(verified.mechanism, SignInMechanism::Composite);
        assert_eq!(verified.composite_public_key.as_deref(), Some(&key[..]));
        assert!(verify_device_account_challenge_any(proof, "another").is_err());
    }
}

/// Mallory keeps one half of a real signature and replaces the other: with
/// the other message's half, zeroes, or nothing. A composite signature
/// verifies only with both halves, so every one is refused, as is a token
/// carrying such a signature.
#[test]
fn either_half_broken_is_refused() {
    let seed = seeds()[0];
    let key = CompositeSigningKey::derive(&seed);
    let public = key.public_key();
    let first = key.sign(COMPOSITE_TOKEN_CONTEXT, b"first").unwrap();
    let second = key.sign(COMPOSITE_TOKEN_CONTEXT, b"second").unwrap();
    assert_eq!(first.len(), COMPOSITE_SIGNATURE_BYTES);
    assert!(verify_composite_signature(
        &public,
        COMPOSITE_TOKEN_CONTEXT,
        b"first",
        &first
    ));
    let ml = COMPOSITE_SIGNATURE_BYTES - 64;
    let zeroed = |range: std::ops::Range<usize>| {
        let mut bytes = first.clone();
        bytes[range].fill(0);
        bytes
    };
    let broken: Vec<(&str, Vec<u8>)> = vec![
        (
            "ML-DSA half from another message",
            [&second[..ml], &first[ml..]].concat(),
        ),
        (
            "Ed25519 half from another message",
            [&first[..ml], &second[ml..]].concat(),
        ),
        ("ML-DSA half zeroed", zeroed(0..ml)),
        ("Ed25519 half zeroed", zeroed(ml..first.len())),
        ("Ed25519 half alone", first[ml..].to_vec()),
        ("ML-DSA half alone", first[..ml].to_vec()),
        ("one byte extra", [first.as_slice(), &[0]].concat()),
        ("empty", vec![]),
    ];
    for (name, signature) in &broken {
        assert!(
            !verify_composite_signature(&public, COMPOSITE_TOKEN_CONTEXT, b"first", signature),
            "{name}"
        );
    }
    assert!(
        !verify_composite_signature(&public, DEVICE_ACCOUNT_PUBLISH_CONTEXT, b"first", &first),
        "another context"
    );

    let token = mint_jazz_composite_token_at(&seed, APP, TTL, NOW).unwrap();
    let (input, signature) = token.rsplit_once('.').unwrap();
    let signature = URL_SAFE_NO_PAD.decode(signature).unwrap();
    for half in [0..ml, ml..signature.len()] {
        let mut bytes = signature.clone();
        bytes[half.start] ^= 1;
        let forged = format!("{input}.{}", URL_SAFE_NO_PAD.encode(bytes));
        assert!(verify_composite(&forged, &public).is_err());
    }
    // Another account's published key does not verify this account's token.
    let other = CompositeSigningKey::derive(&seeds()[1]).public_key();
    assert!(verify_composite(&token, &other).is_err());
}

/// A composite token against `key`, for [`APP`], just after it was minted.
fn verify_composite(token: &str, key: &[u8]) -> Result<VerifiedSelfSigned, String> {
    verify_self_signed_proof_with_key_at(
        token,
        &SelfSignedCheck {
            audience: APP,
            published_key: Some(key),
            max_ttl_seconds: TTL,
            now_seconds: NOW + 1,
        },
    )
}
