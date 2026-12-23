//! Published post-quantum keys (`E2EE_PROTOCOL.md` §2.13, "Published
//! keys"): which `__e2ee_commitments` rows count as a device's or recovery
//! root's X-Wing or composite key, and the signature rule that uses them.
//! Rows of other mechanisms (a root's SLH-DSA commitment) are ignored.

use std::rc::Rc;

use crate::agility::PublicKey;
use crate::envelope::{self, Mechanism};

use super::super::error::{ProtocolError, ProtocolResult};
use super::super::position::{Accepted, Position, by_position_then_id};
use super::super::post_quantum::{self, ClassicalKeys};
use super::super::records::roster::{Commitment, SubjectKind};
use super::super::signing;
use super::replay::{AccountReplay, AccountState, collect_keys};

/// A counting post-quantum key and where it was accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedKey {
    pub row_id: String,
    pub position: Position,
    pub key: PublicKey,
}

/// A subject's counting post-quantum keys, and when its classical keys
/// were first published.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubjectKeys {
    /// The X-Wing key.
    pub sealing: Option<PublishedKey>,
    /// The composite signing key.
    pub signing: Option<PublishedKey>,
    /// The position of the subject's first classical key row (a device's
    /// key projection, a recovery root's registration), if it has one.
    pub classical_position: Option<Position>,
}

impl SubjectKeys {
    /// Both post-quantum keys count.
    pub fn is_published(&self) -> bool {
        self.sealing.is_some() && self.signing.is_some()
    }

    pub fn sealing_before(&self, position: Position) -> Option<&PublishedKey> {
        self.sealing.as_ref().filter(|key| key.position < position)
    }

    pub fn signing_before(&self, position: Position) -> Option<&PublishedKey> {
        self.signing.as_ref().filter(|key| key.position < position)
    }

    /// Under `stage`, whether the subject is frozen: its classical keys
    /// predate the refuse cut and it has not published both post-quantum
    /// keys. A frozen subject gets nothing new.
    pub fn is_frozen(&self, stage: &ClassicalKeys) -> bool {
        !self.is_published()
            && self
                .classical_position
                .is_some_and(|position| stage.freezes(position))
    }

    /// The keys counted strictly before `cut`.
    pub fn before(&self, cut: Position) -> Self {
        Self {
            sealing: self.sealing_before(cut).cloned(),
            signing: self.signing_before(cut).cloned(),
            classical_position: self.classical_position.filter(|position| *position < cut),
        }
    }
}

/// Whether `signature`, by a subject with post-quantum `keys` and
/// `classical` signing key, over `bytes` on a record accepted at
/// `position`, is valid under `stage` (§2.13): a composite signature
/// verifies under the composite key counted before `position`; any other
/// verifies under `classical` if the stage still accepts a classical
/// signature there from this subject.
pub fn verify_under(
    registry: &crate::registry::Registry,
    stage: &ClassicalKeys,
    keys: Option<&SubjectKeys>,
    classical: &PublicKey,
    position: Position,
    bytes: &[u8],
    signature: &[u8],
) -> ProtocolResult<bool> {
    let composite = keys.and_then(|keys| keys.signing_before(position));
    if is_composite_signature(signature) {
        return match composite {
            Some(key) => signing::verify(registry, &key.key, bytes, signature),
            None => Ok(false),
        };
    }
    if !stage.accepts_classical_signature(position, composite.is_some()) {
        return Ok(false);
    }
    signing::verify(registry, classical, bytes, signature)
}

/// Whether `signature` is a composite signature envelope.
pub fn is_composite_signature(signature: &[u8]) -> bool {
    envelope::parse(signature).is_ok_and(|(mechanism, _)| mechanism == post_quantum::SIGNING)
}

/// One subject's classical signing key and where it was first published,
/// as the row's own checks need them.
struct Subject {
    signing: PublicKey,
    position: Position,
}

impl AccountReplay<'_> {
    /// The counting post-quantum keys of a subject, memoised for the life
    /// of the replay. A row whose signer's signing mechanism this registry
    /// lacks cannot be judged: it is skipped, never counted.
    pub fn subject_keys(&self, kind: SubjectKind, id: &str) -> ProtocolResult<Rc<SubjectKeys>> {
        let memo_key = (kind, id.to_owned());
        if let Some(keys) = self.published.borrow().get(&memo_key) {
            return Ok(keys.clone());
        }
        let keys = Rc::new(self.compute_subject_keys(kind, id)?);
        self.published.borrow_mut().insert(memo_key, keys.clone());
        Ok(keys)
    }

    /// The device's counting keys.
    pub fn device_keys(&self, device_id: &str) -> ProtocolResult<Rc<SubjectKeys>> {
        self.subject_keys(SubjectKind::Device, device_id)
    }

    /// The recovery root's counting keys.
    pub fn root_keys(&self, root_id: &str) -> ProtocolResult<Rc<SubjectKeys>> {
        self.subject_keys(SubjectKind::RecoveryRoot, root_id)
    }

    /// The subject's classical signing key and first position, as of a row
    /// accepted at `before`: a device's key projection accepted strictly
    /// before it, or a recovery root registered strictly before it and
    /// valid at its registration.
    fn subject_at(
        &self,
        kind: SubjectKind,
        id: &str,
        before: Position,
    ) -> ProtocolResult<Option<Subject>> {
        match kind {
            SubjectKind::Device => {
                let rows = self
                    .ledger()
                    .keys
                    .iter()
                    .filter(|row| row.row.device_id == id && row.position < before);
                let Some(position) = rows.clone().map(|row| row.position).min() else {
                    return Ok(None);
                };
                let keys = collect_keys(rows)?;
                Ok(keys.get(id).map(|keys| Subject {
                    signing: keys.signing_key(),
                    position,
                }))
            }
            SubjectKind::RecoveryRoot => {
                let mut roots: Vec<_> = self
                    .ledger()
                    .recovery_roots
                    .iter()
                    .filter(|root| root.row.id == id && root.position < before)
                    .collect();
                by_position_then_id(&mut roots);
                for root in roots {
                    if self.recovery_valid_at_registration(root)? {
                        return Ok(Some(Subject {
                            signing: root.row.keys.signing_key(),
                            position: root.position,
                        }));
                    }
                }
                Ok(None)
            }
        }
    }

    fn compute_subject_keys(&self, kind: SubjectKind, id: &str) -> ProtocolResult<SubjectKeys> {
        let mut keys = SubjectKeys {
            classical_position: self
                .subject_at(kind, id, Position(u64::MAX))?
                .map(|subject| subject.position),
            ..SubjectKeys::default()
        };
        let mut rows: Vec<&Accepted<Commitment>> = self
            .ledger()
            .commitments
            .iter()
            .filter(|row| row.row.subject_kind == kind && row.row.subject_id == id)
            .collect();
        by_position_then_id(&mut rows);
        for row in rows {
            let mechanism = Mechanism::new(&row.row.mechanism, row.row.version);
            let slot = if mechanism == post_quantum::SEALING {
                &mut keys.sealing
            } else if mechanism == post_quantum::SIGNING {
                &mut keys.signing
            } else {
                continue;
            };
            if slot.is_some() {
                continue;
            }
            if let Some(key) = self.published_key(row)? {
                *slot = Some(key);
            }
        }
        Ok(keys)
    }

    /// The key a row publishes, if the row is valid (see the module docs).
    fn published_key(&self, row: &Accepted<Commitment>) -> ProtocolResult<Option<PublishedKey>> {
        let record = &row.row;
        let mechanism = Mechanism::new(&record.mechanism, record.version);
        if record.account_id != self.ledger().account_id
            || record.validate().is_err()
            || post_quantum::key_length(mechanism) != Some(record.commitment.len())
        {
            return Ok(None);
        }
        // The subject's key row or registration may be in the same
        // transaction: a new device publishes its keys with its request, a
        // new recovery root with its registration (§2.13).
        let until = Position(row.position.0.saturating_add(1));
        let Some(subject) = self.subject_at(record.subject_kind, &record.subject_id, until)? else {
            return Ok(None);
        };
        if let Some(cut) = self.stage_at(row.position).refuse_cut()
            && row.position >= cut
            && subject.position < cut
        {
            return Ok(None);
        }
        let generation = self.generation_before(row.position)?;
        let Ok(bytes) = record.signed_bytes(self.application(), generation) else {
            return Ok(None);
        };
        match signing::verify(self.registry(), &subject.signing, &bytes, &record.signature) {
            Ok(true) => Ok(Some(PublishedKey {
                row_id: record.id.clone(),
                position: row.position,
                key: PublicKey {
                    mechanism: mechanism.into(),
                    bytes: record.commitment.clone(),
                },
            })),
            Ok(false) | Err(ProtocolError::Unsupported(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The account's generation as of `position`: that of the canonical
    /// root accepted strictly before it, or 0 before the first root. A key
    /// row signs it in its context's epoch field.
    pub fn generation_before(&self, position: Position) -> ProtocolResult<u64> {
        Ok(self
            .select_roots(&self.ledger().before(position))?
            .chain
            .last()
            .map_or(0, |root| root.row.generation))
    }

    /// Whether `signature` by the subject over `bytes`, on a record accepted
    /// at `position`, is valid under the stage: a composite signature
    /// verifies under the subject's composite key counted before
    /// `position`; any other verifies under `classical` if the stage still
    /// accepts a classical signature there from this subject.
    pub fn verify_subject(
        &self,
        kind: SubjectKind,
        id: &str,
        classical: &PublicKey,
        position: Position,
        bytes: &[u8],
        signature: &[u8],
    ) -> ProtocolResult<bool> {
        let keys = self.subject_keys(kind, id)?;
        verify_under(
            self.registry(),
            &self.stage_at(position),
            Some(&keys),
            classical,
            position,
            bytes,
            signature,
        )
    }

    /// [`Self::verify_subject`] for a device.
    pub fn verify_device_signature(
        &self,
        device_id: &str,
        classical: &PublicKey,
        position: Position,
        bytes: &[u8],
        signature: &[u8],
    ) -> ProtocolResult<bool> {
        self.verify_subject(
            SubjectKind::Device,
            device_id,
            classical,
            position,
            bytes,
            signature,
        )
    }
}

impl AccountReplay<'_> {
    /// Whether the account should start a `rotate-keys` epoch (§2.13,
    /// "Upgrade"): under `unpublished-only` once every active device
    /// published, under `refuse` at once, never under `accept` (members on
    /// older releases do not follow that action), and only while the
    /// current epoch's key was reachable under a classical key. `state`
    /// must be this replay's current state.
    pub fn needs_key_rotation(&self, state: &AccountState) -> ProtocolResult<bool> {
        let ready = match state.stage {
            ClassicalKeys::Accept => false,
            ClassicalKeys::UnpublishedOnly { .. } => state.all_active_published(),
            ClassicalKeys::Refuse { .. } => true,
        };
        if !ready {
            return Ok(false);
        }
        let Some(keys) = self.sealing_keys()? else {
            return Ok(false);
        };
        if keys.current(post_quantum::SEALING).is_none() {
            return Ok(true);
        }
        let epoch = state.epoch_id();
        for approval in state
            .approvals
            .iter()
            .filter(|approval| approval.row.epoch_id == epoch)
        {
            if self
                .device_keys(&approval.row.device_id)?
                .sealing_before(approval.position)
                .is_none()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
