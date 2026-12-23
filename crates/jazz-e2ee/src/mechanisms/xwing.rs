//! HPKE Base with X-Wing, HKDF-SHA256 and ChaCha20Poly1305.

use hpke::{Deserializable, Kem, Serializable, kem::XWing};
use shake::{ExtendableOutput, Shake256};
use zeroize::Zeroizing;

use crate::agility::{KeyPair, KeySealer, MechanismImpl, PublicKey, SecretKey};
use crate::envelope::{self, Mechanism};
use crate::error::{Error, Result};
use crate::primitives::hpke::{TAG_BYTES, open_with, seal_with};
use crate::random::RandomSource;

pub const MECHANISM: Mechanism<'static> = Mechanism::new("jazz.wrap.hpke-xwing", 1);
const ENCAPSULATED_BYTES: usize = 1120;

#[derive(Debug, Clone, Copy, Default)]
pub struct Builtin;

impl MechanismImpl for Builtin {
    fn mechanism(&self) -> Mechanism<'static> {
        MECHANISM
    }
}

impl KeySealer for Builtin {
    fn derive_key_pair(&self, ikm: &[u8]) -> Result<KeyPair> {
        if ikm.len() < 32 {
            return Err(Error::InvalidInput);
        }
        // draft-connolly-cfrg-xwing-kem-11 §5.6 specifies unlabelled SHAKE256.
        let mut seed = SecretKey::new(vec![0; 32]);
        Shake256::digest_xof(ikm, &mut seed.0);
        let secret = <XWing as Kem>::PrivateKey::from_bytes(seed.as_bytes())
            .map_err(|_| Error::CryptoFailure)?;
        let public = XWing::sk_to_pk(&secret);
        Ok(KeyPair {
            public: PublicKey {
                mechanism: MECHANISM.into(),
                bytes: public.to_bytes().to_vec(),
            },
            secret: seed,
        })
    }

    fn check_recipient(&self, recipient: &PublicKey) -> Result<()> {
        if recipient.mechanism != MECHANISM {
            return Err(Error::RecipientUnsupported);
        }
        // Use the same decoder as seal: it checks the length and the ML-KEM encoding.
        <XWing as Kem>::PublicKey::from_bytes(&recipient.bytes)
            .map(|_| ())
            .map_err(|_| Error::InvalidInput)
    }

    fn seal(
        &self,
        recipient: &PublicKey,
        context: &[u8],
        key: &[u8; 32],
        rng: &mut dyn RandomSource,
    ) -> Result<Vec<u8>> {
        if recipient.mechanism != MECHANISM {
            return Err(Error::RecipientUnsupported);
        }
        let mut envelope = MECHANISM.header()?;
        let (enc, ciphertext) = seal_with::<XWing>(&recipient.bytes, &envelope, context, key, rng)?;
        envelope.extend_from_slice(&enc.to_bytes());
        envelope.extend_from_slice(&ciphertext);
        Ok(envelope)
    }

    fn open(
        &self,
        recipient: &KeyPair,
        context: &[u8],
        envelope: &[u8],
    ) -> Result<Zeroizing<[u8; 32]>> {
        let payload = envelope::decode(MECHANISM, envelope)?;
        if payload.len() != ENCAPSULATED_BYTES + 32 + TAG_BYTES {
            return Err(Error::InvalidCiphertext);
        }
        if recipient.public.mechanism != MECHANISM {
            return Err(Error::RecipientUnsupported);
        }
        let (enc, ciphertext) = payload.split_at(ENCAPSULATED_BYTES);
        let plaintext = open_with::<XWing>(
            recipient.secret.as_bytes(),
            enc,
            &MECHANISM.header()?,
            context,
            ciphertext,
        )?;
        Ok(Zeroizing::new(
            plaintext[..]
                .try_into()
                .map_err(|_| Error::InvalidCiphertext)?,
        ))
    }
}
