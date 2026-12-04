//! RFC 10073 ML-DSA-65 + Ed25519 with the Jazz envelope header as context.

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

    fn representative(&self, record: &[u8]) -> Result<Vec<u8>> {
        let context = self.0.header()?;
        Ok(concat(&[
            b"CompositeAlgorithmSignatures2025",
            LABEL,
            &[context.len() as u8], // The envelope caps mechanism IDs at 64 bytes.
            &context,
            &Sha512::digest(record),
        ]))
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
        let secret: &[u8; 64] = key
            .secret
            .as_bytes()
            .try_into()
            .map_err(|_| Error::InvalidInput)?;
        let (ml_seed, ed_seed) = secret.split_at(32);
        let ml = SigningKey::<MlDsa65>::from_seed(ml_seed.try_into().expect("32-byte seed"));
        let ed = sign::SigningKeyPair::from_seed(ed_seed.try_into().expect("32-byte seed"));
        let ml_public = ml.as_ref().encode();
        if key.public.bytes.split_at_checked(ML_PUBLIC_BYTES)
            != Some((ml_public.as_slice(), ed.public_key.as_slice()))
        {
            return Err(Error::InvalidInput);
        }
        let message = self.representative(record)?;
        let ml_signature = ml
            .expanded_key()
            .sign_deterministic(&message, LABEL)
            .map_err(|_| Error::CryptoFailure)?;
        let ed_signature = sign::sign(&ed.secret_key, &message)?;
        envelope::encode(self.0, &concat(&[&ml_signature.encode(), &ed_signature]))
    }

    fn verify(&self, public: &PublicKey, record: &[u8], signature: &[u8]) -> Result<bool> {
        if public.mechanism != self.0
            || public.bytes.len() != ML_PUBLIC_BYTES + sign::PUBLIC_KEY_BYTES
        {
            return Ok(false);
        }
        let Ok(payload) = envelope::decode(self.0, signature) else {
            return Ok(false);
        };
        if payload.len() != ML_SIGNATURE_BYTES + sign::SIGNATURE_BYTES {
            return Ok(false);
        }
        let (ml_bytes, ed_public) = public.bytes.split_at(ML_PUBLIC_BYTES);
        let (ml_signature, ed_signature) = payload.split_at(ML_SIGNATURE_BYTES);
        let Ok(ml_signature) = Signature::<MlDsa65>::try_from(ml_signature) else {
            return Ok(false);
        };
        let ml_public: &EncodedVerifyingKey<MlDsa65> =
            ml_bytes.try_into().expect("1952-byte public key");
        let message = self.representative(record)?;
        Ok(sign::verify(ed_public, &message, ed_signature)
            && VerifyingKey::<MlDsa65>::decode(ml_public).verify_with_context(
                &message,
                LABEL,
                &ml_signature,
            ))
    }
}
