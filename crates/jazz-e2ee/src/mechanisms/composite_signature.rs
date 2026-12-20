//! RFC 10073 ML-DSA-65 + Ed25519 with the Jazz envelope header as context.

use std::cell::RefCell;

use ml_dsa::{EncodedVerifyingKey, MlDsa65, Signature, SigningKey, VerifyingKey};
use sha2::{Digest, Sha512};

use super::concat;
use crate::agility::{KeyPair, MechanismImpl, PublicKey, SecretKey, Signer};
use crate::envelope::{self, Mechanism};
use crate::error::{Error, Result};
use crate::primitives::{hash, sign};

pub const MECHANISM: Mechanism<'static> = Mechanism::new("jazz.sign.mldsa65-ed25519", 1);
pub const BUILTIN: CompositeSigner = CompositeSigner(MECHANISM);

const LABEL: &[u8] = b"COMPSIG-MLDSA65-Ed25519-SHA512";
const ML_PUBLIC_BYTES: usize = 1952;
const ML_SIGNATURE_BYTES: usize = 3309;

#[derive(Debug, Clone, Copy)]
pub struct CompositeSigner(Mechanism<'static>);

impl CompositeSigner {
    /// Uses the same algorithm under a sibling header for the conformance kit.
    #[cfg(feature = "conformance")]
    pub fn sibling(mechanism: Mechanism<'static>) -> Self {
        Self(mechanism)
    }
}

/// RFC 10073 §2.2 message representative M' for the application context `ctx`.
fn representative(ctx: &[u8], record: &[u8]) -> Result<Vec<u8>> {
    let length = u8::try_from(ctx.len()).map_err(|_| Error::InvalidInput)?;
    Ok(concat(&[
        b"CompositeAlgorithmSignatures2025",
        LABEL,
        &[length],
        ctx,
        &Sha512::digest(record),
    ]))
}

/// The two component signing keys from the 64-byte private key: the ML-DSA
/// seed followed by the Ed25519 seed (RFC 10073 §4.2).
fn signing_keys(secret: &[u8]) -> Result<(SigningKey<MlDsa65>, sign::SigningKeyPair)> {
    let secret: &[u8; 64] = secret.try_into().map_err(|_| Error::InvalidInput)?;
    let (ml_seed, ed_seed) = secret.split_at(32);
    Ok((
        SigningKey::<MlDsa65>::from_seed(ml_seed.try_into().expect("32-byte seed")),
        sign::SigningKeyPair::from_seed(ed_seed.try_into().expect("32-byte seed")),
    ))
}

/// RFC 10073 §3.2 Sign with deterministic ML-DSA: the raw `mldsaSig || edSig`.
fn sign_with(
    ml: &SigningKey<MlDsa65>,
    ed: &sign::SigningKeyPair,
    ctx: &[u8],
    record: &[u8],
) -> Result<Vec<u8>> {
    let message = representative(ctx, record)?;
    let ml_signature = ml
        .expanded_key()
        .sign_deterministic(&message, LABEL)
        .map_err(|_| Error::CryptoFailure)?;
    let ed_signature = sign::sign(&ed.secret_key, &message)?;
    Ok(concat(&[&ml_signature.encode(), &ed_signature]))
}

/// RFC 10073 §3.3 Verify of a raw composite signature against a raw
/// `mldsaPK || edPK`. Malformed keys or signatures are `false`.
fn verify_with(public: &[u8], ctx: &[u8], record: &[u8], signature: &[u8]) -> bool {
    if public.len() != ML_PUBLIC_BYTES + sign::PUBLIC_KEY_BYTES
        || signature.len() != ML_SIGNATURE_BYTES + sign::SIGNATURE_BYTES
    {
        return false;
    }
    let (ml_bytes, ed_public) = public.split_at(ML_PUBLIC_BYTES);
    let (ml_signature, ed_signature) = signature.split_at(ML_SIGNATURE_BYTES);
    let Ok(ml_signature) = Signature::<MlDsa65>::try_from(ml_signature) else {
        return false;
    };
    let ml_public: &EncodedVerifyingKey<MlDsa65> =
        ml_bytes.try_into().expect("1952-byte public key");
    let Ok(message) = representative(ctx, record) else {
        return false;
    };
    sign::verify(ed_public, &message, ed_signature)
        && with_verifying_key(ml_public, |key| {
            key.verify_with_context(&message, LABEL, &ml_signature)
        })
}

/// How many decoded ML-DSA-65 verifying keys a thread keeps.
const DECODED_KEYS: usize = 16;

/// A decoded key with the exact bytes it was decoded from.
type Decoded = (Box<EncodedVerifyingKey<MlDsa65>>, VerifyingKey<MlDsa65>);

std::thread_local! {
    /// Decoded verifying keys with their exact encodings, most recently used
    /// first. Decoding expands the key's matrix, about as much work as the
    /// verification itself, and a replay checks many records by one device.
    static DECODED: RefCell<Vec<Decoded>> = const { RefCell::new(Vec::new()) };
}

/// Runs `check` with the decoded `encoded` key. Decoding is a pure function
/// of the bytes, so a key decoded earlier from the same bytes is the same
/// key; any other bytes decode afresh.
fn with_verifying_key<T>(
    encoded: &EncodedVerifyingKey<MlDsa65>,
    check: impl FnOnce(&VerifyingKey<MlDsa65>) -> T,
) -> T {
    DECODED.with(|decoded| {
        let mut decoded = decoded.borrow_mut();
        match decoded.iter().position(|(bytes, _)| **bytes == *encoded) {
            Some(0) => {}
            Some(found) => {
                let entry = decoded.remove(found);
                decoded.insert(0, entry);
            }
            None => {
                let key = VerifyingKey::<MlDsa65>::decode(encoded);
                decoded.insert(0, (Box::new(*encoded), key));
                decoded.truncate(DECODED_KEYS);
            }
        }
        check(&decoded[0].1)
    })
}

/// The RFC 10073 construction with an arbitrary application context, for
/// checking it against the RFC's own vectors. Jazz itself always uses the
/// envelope header as the context.
#[cfg(feature = "conformance")]
pub mod rfc10073 {
    use super::*;

    /// The raw `mldsaPK || edPK` public key of a raw 64-byte private key.
    pub fn public_key(secret: &[u8]) -> Result<Vec<u8>> {
        let (ml, ed) = signing_keys(secret)?;
        Ok(concat(&[&ml.as_ref().encode(), &ed.public_key]))
    }

    /// Composite-ML-DSA.Sign(sk, M, ctx) with deterministic ML-DSA.
    pub fn sign(secret: &[u8], ctx: &[u8], message: &[u8]) -> Result<Vec<u8>> {
        let (ml, ed) = signing_keys(secret)?;
        sign_with(&ml, &ed, ctx, message)
    }

    /// Composite-ML-DSA.Verify(pk, M, s, ctx).
    pub fn verify(public: &[u8], ctx: &[u8], message: &[u8], signature: &[u8]) -> bool {
        verify_with(public, ctx, message, signature)
    }
}

impl MechanismImpl for CompositeSigner {
    fn mechanism(&self) -> Mechanism<'static> {
        self.0
    }
}

impl Signer for CompositeSigner {
    fn derive_key_pair(&self, seed: &[u8]) -> Result<KeyPair> {
        let seed = seed.try_into().map_err(|_| Error::InvalidInput)?;
        let ml_seed = hash::keyed_hash(seed, b"jazz.sign.mldsa65-ed25519.v1/mldsa65\0");
        let ed_seed = hash::keyed_hash(seed, b"jazz.sign.mldsa65-ed25519.v1/ed25519\0");
        let ml = SigningKey::<MlDsa65>::from_seed((&*ml_seed).into());
        let ed = sign::SigningKeyPair::from_seed(&ed_seed);
        Ok(KeyPair {
            public: PublicKey {
                mechanism: self.0.into(),
                bytes: concat(&[&ml.as_ref().encode(), &ed.public_key]),
            },
            secret: SecretKey::new(concat(&[&ml_seed[..], &ed_seed[..]])),
        })
    }

    fn sign(&self, key: &KeyPair, record: &[u8]) -> Result<Vec<u8>> {
        if key.public.mechanism != self.0 {
            return Err(Error::RecipientUnsupported);
        }
        let (ml, ed) = signing_keys(key.secret.as_bytes())?;
        let ml_public = ml.as_ref().encode();
        if key.public.bytes.split_at_checked(ML_PUBLIC_BYTES)
            != Some((ml_public.as_slice(), ed.public_key.as_slice()))
        {
            return Err(Error::InvalidInput);
        }
        let signature = sign_with(&ml, &ed, &self.0.header()?, record)?;
        envelope::encode(self.0, &signature)
    }

    fn verify(&self, public: &PublicKey, record: &[u8], signature: &[u8]) -> Result<bool> {
        if public.mechanism != self.0 {
            return Ok(false);
        }
        let Ok(payload) = envelope::decode(self.0, signature) else {
            return Ok(false);
        };
        Ok(verify_with(
            &public.bytes,
            &self.0.header()?,
            record,
            payload,
        ))
    }
}
