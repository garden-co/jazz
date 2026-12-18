//! Post-quantum keys (`E2EE_PROTOCOL.md` §2.13): the X-Wing sealing key and
//! the ML-DSA-65 + Ed25519 composite signing key a device or recovery root
//! publishes beside its classical keys, how they derive, and the stage that
//! says how much classical keys are still trusted.
//!
//! A subject's post-quantum keys derive from a secret it already holds: a
//! device's from its Ed25519 seed, a recovery root's from its recovery seed.
//! Nothing new is stored. They are published as `__e2ee_commitments` rows
//! (one per mechanism) signed by the subject's classical signing key.

use zeroize::Zeroizing;

use crate::agility::{KeyPair, KeySealer as _, Signer as _};
use crate::envelope::Mechanism;
use crate::mechanisms::{composite_signature, xwing};
use crate::primitives::hash;

use super::error::{ProtocolError, ProtocolResult};
use super::position::Position;

/// The post-quantum sealing mechanism, `jazz.wrap.hpke-xwing` v1.
pub const SEALING: Mechanism<'static> = xwing::MECHANISM;
/// The post-quantum signing mechanism, `jazz.sign.mldsa65-ed25519` v1.
pub const SIGNING: Mechanism<'static> = composite_signature::MECHANISM;
/// An X-Wing public key: the ML-KEM-768 key, then the X25519 key.
pub const SEALING_KEY_BYTES: usize = 1216;
/// A composite public key: the ML-DSA-65 key, then the Ed25519 key.
pub const SIGNING_KEY_BYTES: usize = 1984;

const DEVICE_SEED_LABEL: &[u8] = b"jazz.e2ee.device-pq-seed.v1\0";
const RECOVERY_SEED_LABEL: &[u8] = b"jazz.e2ee.recovery-pq-seed.v1\0";
const SEALING_LABEL: &[u8] = b"jazz.e2ee.pq-sealing-key.v1\0";
const SIGNING_LABEL: &[u8] = b"jazz.e2ee.pq-signing-key.v1\0";

/// The exact public key length of a post-quantum mechanism, or `None` for
/// any other mechanism.
pub fn key_length(mechanism: Mechanism<'_>) -> Option<usize> {
    if mechanism == SEALING {
        Some(SEALING_KEY_BYTES)
    } else if mechanism == SIGNING {
        Some(SIGNING_KEY_BYTES)
    } else {
        None
    }
}

/// A subject's post-quantum key pairs. Secrets are cleared on drop.
#[derive(Debug, Clone)]
pub struct PostQuantumKeys {
    /// `jazz.wrap.hpke-xwing` v1.
    pub sealing: KeyPair,
    /// `jazz.sign.mldsa65-ed25519` v1.
    pub signing: KeyPair,
}

impl PostQuantumKeys {
    /// From a subject seed `s`: the X-Wing pair from input keying material
    /// `BLAKE2b-256(key = s, "jazz.e2ee.pq-sealing-key.v1" ‖ 00)`, the
    /// composite pair from the seed `BLAKE2b-256(key = s,
    /// "jazz.e2ee.pq-signing-key.v1" ‖ 00)`.
    fn from_seed(seed: &[u8; 32]) -> ProtocolResult<Self> {
        let sealing = hash::keyed_hash(seed, SEALING_LABEL);
        let signing = hash::keyed_hash(seed, SIGNING_LABEL);
        Ok(Self {
            sealing: xwing::Builtin.derive_key_pair(&sealing[..])?,
            signing: composite_signature::BUILTIN.derive_key_pair(&signing[..])?,
        })
    }

    /// A device's keys, from its `jazz.sodium.sign` v1 signing key pair:
    /// the subject seed is `BLAKE2b-256(key = Ed25519 seed,
    /// "jazz.e2ee.device-pq-seed.v1" ‖ 00)`. A signing key of another
    /// mechanism has no post-quantum keys (`None`).
    pub fn for_device(signing: &KeyPair) -> ProtocolResult<Option<Self>> {
        if signing.public.mechanism != crate::mechanisms::signature::MECHANISM {
            return Ok(None);
        }
        let seed: &[u8; 32] = signing
            .secret
            .as_bytes()
            .get(..32)
            .and_then(|seed| seed.try_into().ok())
            .ok_or(ProtocolError::Crypto(crate::Error::InvalidInput))?;
        let subject = hash::keyed_hash(seed, DEVICE_SEED_LABEL);
        Self::from_seed(&subject).map(Some)
    }

    /// A recovery root's keys, from its recovery seed (§2.9): the subject
    /// seed is `BLAKE2b-256(key = recovery seed,
    /// "jazz.e2ee.recovery-pq-seed.v1" ‖ 00)`.
    pub(super) fn for_recovery(recovery_seed: &Zeroizing<[u8; 32]>) -> ProtocolResult<Self> {
        let subject = hash::keyed_hash(recovery_seed, RECOVERY_SEED_LABEL);
        Self::from_seed(&subject)
    }

    /// Both pairs, sealing first.
    pub fn pairs(&self) -> [&KeyPair; 2] {
        [&self.sealing, &self.signing]
    }
}

/// How much the app still trusts classical keys (`encryption.classicalKeys`),
/// with the accepted position at which each stricter stage began. Records
/// accepted before a cut keep the rules they were written under.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ClassicalKeys {
    /// Classical keys and signatures are accepted. New keys are sealed to a
    /// recipient's X-Wing key when it published one, else its classical
    /// key. Writers sign with Ed25519 so older clients verify them.
    #[default]
    Accept,
    /// From `from`, an Ed25519 signature is refused from a signer whose
    /// composite key was published before the record. Sealing is as under
    /// `Accept`.
    UnpublishedOnly { from: Position },
    /// From `unpublished_from` as under `UnpublishedOnly`; from `from`,
    /// every Ed25519 signature is refused, new keys are sealed only to
    /// X-Wing keys, and a device or recovery root whose classical keys were
    /// published before `from` without both post-quantum keys is frozen: it
    /// can no longer publish them, and gets nothing new.
    Refuse {
        unpublished_from: Position,
        from: Position,
    },
}

/// A stricter stage the app lowered (§2.13): it held for records accepted
/// from the previous lowered stage's `until` and strictly before its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EarlierStage {
    pub stage: ClassicalKeys,
    /// The first position the stage no longer judges: the one after the
    /// newest position the core had accepted when it lowered it.
    pub until: Position,
}

/// The stages a reader judges records under (§2.13): the current stage
/// and the stricter ones it was lowered from, oldest first. A chain
/// verified under one history is resumed only under the same one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StageHistory {
    pub current: ClassicalKeys,
    pub earlier: Vec<EarlierStage>,
}

/// The stage a record accepted at `position` is judged under: the first of
/// `earlier` (oldest first) still in force there, else `current`. Records
/// accepted at or before a cut keep the rules they were written under,
/// also after the stage is lowered.
pub fn stage_at(
    current: ClassicalKeys,
    earlier: &[EarlierStage],
    position: Position,
) -> ClassicalKeys {
    earlier
        .iter()
        .find(|earlier| position < earlier.until)
        .map_or(current, |earlier| earlier.stage)
}

impl ClassicalKeys {
    /// The column-style name: `accept`, `unpublished-only` or `refuse`.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Accept => "accept",
            Self::UnpublishedOnly { .. } => "unpublished-only",
            Self::Refuse { .. } => "refuse",
        }
    }

    /// The refuse cut, if the stage is `Refuse`.
    pub fn refuse_cut(&self) -> Option<Position> {
        match self {
            Self::Refuse { from, .. } => Some(*from),
            _ => None,
        }
    }

    /// The sealing mechanisms a new key may be sealed with, preferred first:
    /// X-Wing, then (except under `Refuse`) the writer's `classical` sealer.
    pub fn sealing_preference<'m>(&self, classical: Mechanism<'m>) -> Vec<Mechanism<'m>> {
        match self {
            Self::Refuse { .. } => vec![SEALING],
            _ => vec![SEALING, classical],
        }
    }

    /// Whether a record accepted at `position`, signed with a classical
    /// (non-composite) signature, is acceptable from a signer whose
    /// composite key was (`signer_published`) or was not published before
    /// it.
    pub fn accepts_classical_signature(&self, position: Position, signer_published: bool) -> bool {
        match *self {
            Self::Accept => true,
            Self::UnpublishedOnly { from } => position < from || !signer_published,
            Self::Refuse {
                unpublished_from,
                from,
            } => position < from && (position < unpublished_from || !signer_published),
        }
    }

    /// Whether a subject whose classical keys were published at
    /// `keys_position` is frozen at the cut: under `Refuse`, keys published
    /// before the cut. Such a subject may not publish post-quantum keys at
    /// or after the cut.
    pub fn freezes(&self, keys_position: Position) -> bool {
        self.refuse_cut().is_some_and(|cut| keys_position < cut)
    }

    /// Whether a writer signs with its composite key, once it is published:
    /// under any stage but `Accept` (older clients cannot verify it).
    pub fn signs_with_composite(&self) -> bool {
        !matches!(self, Self::Accept)
    }
}
