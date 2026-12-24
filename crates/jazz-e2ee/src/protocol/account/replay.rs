//! Public account replay (`E2EE_PROTOCOL.md` §2.4, §2.9 "Validity", §2.11).
//!
//! Replay is a pure function of one account's public rows at one cut. A
//! record that fails a check is skipped; a false signature verification is a
//! failed check. A provider failure, an unsupported capability and an
//! intrinsic contradiction stop replay with their own error.

use std::cell::{OnceCell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::registry::Registry;

use super::super::device_account;
use super::super::domain::{AccountDomain, AppDomain};
use super::super::error::{
    IntrinsicContradiction, ProtocolError, ProtocolResult, RootRejection, UnsupportedCapability,
};
use super::super::json;
use super::super::position::{Accepted, Position, by_position_then_id, sort_by_position_then_id};
use super::super::post_quantum::{self, ClassicalKeys, EarlierStage};
use super::super::records::KeyColumns;
use super::super::records::account::{
    AccountAction, AccountKind, AccountRoot, DeviceKeysRow, LEDGER_VERSION, PublicAccountSuccessor,
    PublicDeviceApproval, RecoveryRoot,
};
use super::super::records::roster::SubjectKind;
use super::ledger::PublicAccountLedger;
use super::published::SubjectKeys;

/// One epoch of the account's current chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountEpoch {
    pub epoch_id: String,
    pub position: Position,
    /// The accepted successor that opened this epoch; `None` for the root
    /// epoch.
    pub successor: Option<Accepted<PublicAccountSuccessor>>,
    /// The devices the epoch starts with: the root device, or the
    /// successor's membership.
    pub members: BTreeSet<String>,
}

/// A root that does not count, with the reason (§2.4 step 1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectedRoot {
    pub root_id: String,
    pub position: Position,
    pub reason: RootRejection,
}

/// The roots of one view: the counting root of each generation of the
/// chain, and the roots that do not count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootSelection {
    /// The canonical root of generation 0, 1, …; the last is the current
    /// root. Empty when the account has no counting root.
    pub chain: Vec<Accepted<AccountRoot>>,
    pub rejected: Vec<RejectedRoot>,
}

/// An account's verified state at a cut (or as of a position).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountState {
    pub account_id: String,
    /// The canonical root's generation (§2.11).
    pub generation: u64,
    pub root: Accepted<AccountRoot>,
    /// The canonical root of every generation up to the current one.
    pub roots: Vec<Accepted<AccountRoot>>,
    /// Roots of this view that do not count, for reporting.
    pub rejected_roots: Vec<RejectedRoot>,
    /// The epoch chain from the canonical root; the last is current.
    pub epochs: Vec<AccountEpoch>,
    /// Active devices of the current epoch.
    pub active: BTreeSet<String>,
    /// Devices removed in this generation; never reactivated.
    pub removed: BTreeSet<String>,
    /// Public approvals replay accepted, of every epoch, by position then ID.
    pub approvals: Vec<Accepted<PublicDeviceApproval>>,
    /// Valid, unretired recovery roots, by position then ID.
    pub recovery_roots: Vec<Accepted<RecoveryRoot>>,
    /// Valid roots retired by an accepted successor, with its position.
    pub retired_recovery_roots: BTreeMap<String, Position>,
    /// Device keys by device ID, as of the cut.
    pub keys: BTreeMap<String, KeyColumns>,
    /// Active devices with a pending removal request (§2.8): another active
    /// device completes each with a `remove-device` rotation.
    pub removal_requested: BTreeSet<String>,
    /// The stage the state was replayed under (§2.13).
    pub stage: ClassicalKeys,
    /// The counting post-quantum keys, as of the cut, of every device in
    /// `keys` and every recovery root in `recovery_roots` (§2.13).
    pub published: BTreeMap<(SubjectKind, String), SubjectKeys>,
}

impl AccountState {
    pub fn current_epoch(&self) -> &AccountEpoch {
        self.epochs.last().expect("a state has its root epoch")
    }

    pub fn epoch_id(&self) -> &str {
        &self.current_epoch().epoch_id
    }

    pub fn is_active(&self, device_id: &str) -> bool {
        self.active.contains(device_id)
    }

    /// Whether `device_id` is active with account epoch `epoch_id`: the
    /// author check of every signed governance record.
    pub fn is_active_in(&self, device_id: &str, epoch_id: &str) -> bool {
        self.is_active(device_id) && self.epoch_id() == epoch_id
    }

    /// IDs of the public approvals of the current epoch this state accepted.
    pub fn current_approval_ids(&self) -> BTreeSet<String> {
        let epoch = self.epoch_id();
        self.approvals
            .iter()
            .filter(|approval| approval.row.epoch_id == epoch)
            .map(|approval| approval.row.id.clone())
            .collect()
    }

    pub fn is_removed(&self, device_id: &str) -> bool {
        self.removed.contains(device_id)
    }

    /// A device's counting post-quantum keys.
    pub fn device_keys(&self, device_id: &str) -> Option<&SubjectKeys> {
        self.published
            .get(&(SubjectKind::Device, device_id.to_owned()))
    }

    /// A recovery root's counting post-quantum keys.
    pub fn root_keys(&self, root_id: &str) -> Option<&SubjectKeys> {
        self.published
            .get(&(SubjectKind::RecoveryRoot, root_id.to_owned()))
    }

    /// Whether `device_id` is frozen under the stage (§2.13): it gets
    /// nothing new, and a rotation leaves it out.
    pub fn is_frozen(&self, device_id: &str) -> bool {
        self.device_keys(device_id)
            .is_some_and(|keys| keys.is_frozen(&self.stage))
    }

    /// Whether every active device published both post-quantum keys.
    pub fn all_active_published(&self) -> bool {
        self.active.iter().all(|device| {
            self.device_keys(device)
                .is_some_and(SubjectKeys::is_published)
        })
    }

    /// Whether `signature` by device `device_id` over `bytes` is valid
    /// under the stage for a record accepted after this state (§2.13).
    pub fn verify_device(
        &self,
        registry: &Registry,
        device_id: &str,
        bytes: &[u8],
        signature: &[u8],
    ) -> ProtocolResult<bool> {
        let classical = self
            .keys
            .get(device_id)
            .ok_or(ProtocolError::Intrinsic(
                IntrinsicContradiction::MissingSignerKey,
            ))?
            .signing_key();
        super::published::verify_under(
            registry,
            &self.stage,
            self.device_keys(device_id),
            &classical,
            Position(u64::MAX),
            bytes,
            signature,
        )
    }

    pub fn recovery_root(&self, root_id: &str) -> Option<&Accepted<RecoveryRoot>> {
        self.recovery_roots
            .iter()
            .find(|root| root.row.id == root_id)
    }

    /// What a device keeps of this state to refuse older evidence later
    /// (§2.4, "Floors"): the read's cut, the generation, the root of that
    /// generation and the current epoch. `own_device` is this device's ID
    /// when the state is of its own account; the floor records it if it is
    /// active.
    pub fn floor(&self, through: Position, own_device: Option<&str>) -> AccountFloor {
        let epoch = self.current_epoch();
        AccountFloor {
            through,
            generation: self.generation,
            root_id: self.root.row.id.clone(),
            root_keys: self
                .keys
                .get(&self.root.row.device_id)
                .cloned()
                .expect("a state has its root device's keys"),
            epoch_id: epoch.epoch_id.clone(),
            epoch_position: epoch.position,
            active_device: own_device
                .filter(|device| self.is_active(device))
                .map(str::to_owned),
        }
    }

    /// Checks this state, replayed from a read at cut `through`, against a
    /// floor the device persisted earlier for the same account (§2.4,
    /// "Floors"), in this order:
    ///
    /// 1. Evidence older than the floor (an earlier cut or an earlier
    ///    generation) is [`ProtocolError::StaleState`].
    /// 2. A chain whose root of the floor's generation is not the floor's
    ///    root, or whose root device keys differ from the floor's, is
    ///    [`ProtocolError::RootNotMine`]: the root this device verified, or
    ///    its device's keys, were replaced.
    /// 3. At the floor's generation, a chain without the floor's epoch is
    ///    [`ProtocolError::StaleState`]. This comes after the root: another
    ///    root's chain never has that epoch, and the alert must not be lost.
    /// 4. When the floor records this device as active and it is not
    ///    active in this state (it was removed, or the account moved to a
    ///    generation it is not part of), the outcome is
    ///    [`ProtocolError::DeviceNoLongerActive`]: the device re-enrols. A
    ///    device that was offline while it was removed and the account was
    ///    then reset sees exactly this, so it is not a security alert.
    pub fn check_floor(&self, through: Position, floor: &AccountFloor) -> ProtocolResult<()> {
        if self.account_id.is_empty()
            || through < floor.through
            || self.generation < floor.generation
        {
            return Err(ProtocolError::StaleState);
        }
        let root = usize::try_from(floor.generation)
            .ok()
            .and_then(|generation| self.roots.get(generation));
        if root.is_none_or(|root| {
            root.row.id != floor.root_id
                || self.keys.get(&root.row.device_id) != Some(&floor.root_keys)
        }) {
            return Err(ProtocolError::RootNotMine);
        }
        if self.generation == floor.generation
            && !self.epochs.iter().any(|epoch| {
                epoch.epoch_id == floor.epoch_id && epoch.position == floor.epoch_position
            })
        {
            return Err(ProtocolError::StaleState);
        }
        if floor
            .active_device
            .as_deref()
            .is_some_and(|device| !self.is_active(device))
        {
            return Err(ProtocolError::DeviceNoLongerActive);
        }
        Ok(())
    }

    /// For a device holding the account's device-account identity: the
    /// canonical root must be a `device-account` root of that identity's key,
    /// or the root is not the account's own ([`ProtocolError::RootNotMine`]).
    pub fn check_device_account(
        &self,
        identity: &device_account::DeviceAccountIdentity,
    ) -> ProtocolResult<()> {
        let own = self.root.row.kind == AccountKind::DeviceAccount
            && self.root.row.device_account_public_key.as_deref() == Some(identity.public_key());
        if own {
            Ok(())
        } else {
            Err(ProtocolError::RootNotMine)
        }
    }
}

/// The newest account state a device has verified (§2.4, "Floors"), kept in
/// its private store. A later read is refused if it is older.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountFloor {
    pub through: Position,
    pub generation: u64,
    /// The canonical root of `generation`.
    pub root_id: String,
    /// That root's device keys as this device verified them. An `app` root
    /// is unsigned, so this is what catches a later substitution of its
    /// device's keys row after first contact (§2.4, "Floors").
    pub root_keys: KeyColumns,
    pub epoch_id: String,
    pub epoch_position: Position,
    /// This device, if the floor is of its own account and it was active.
    pub active_device: Option<String>,
}

/// Replays one account's ledger read, and its states as of earlier
/// positions. Recovery root validity and each state as of a position are
/// computed once and kept for the life of the replay, so checking many
/// records' authors against one account replays each prefix once.
pub struct AccountReplay<'a> {
    ledger: &'a PublicAccountLedger,
    registry: &'a Registry,
    application: AccountDomain,
    domain: AppDomain,
    recovery_validity: RefCell<BTreeMap<String, bool>>,
    root_checks: RefCell<BTreeMap<String, Option<RootRejection>>>,
    device_account_key: RefCell<Option<Option<Vec<u8>>>>,
    /// The ledger's row positions ([`PublicAccountLedger::row_positions`]),
    /// computed on the first [`Self::as_of`].
    row_positions: OnceCell<Vec<Position>>,
    /// States as of a position, keyed by the rows before it
    /// ([`Self::view_key`]). Every result but a provider failure is kept.
    states: RefCell<BTreeMap<Position, ProtocolResult<Option<AccountState>>>>,
    stage: ClassicalKeys,
    /// The stricter stages `stage` was lowered from, oldest first (§2.13).
    earlier: Vec<EarlierStage>,
    pub(super) published: RefCell<BTreeMap<(SubjectKind, String), Rc<SubjectKeys>>>,
}

/// A successor that passed every check but the same-transaction rule.
struct ValidSuccessor {
    candidate: Accepted<PublicAccountSuccessor>,
    accepted: Vec<Accepted<PublicDeviceApproval>>,
    target: String,
    also_retired: Vec<String>,
    members: BTreeSet<String>,
}

/// The set of devices active within one epoch, built batch by batch.
struct EpochMembers {
    active: BTreeSet<String>,
    accepted: Vec<Accepted<PublicDeviceApproval>>,
}

impl<'a> AccountReplay<'a> {
    pub fn new(
        ledger: &'a PublicAccountLedger,
        domain: &AppDomain,
        registry: &'a Registry,
    ) -> ProtocolResult<Self> {
        ledger.check()?;
        Ok(Self {
            application: domain.account(&ledger.account_id)?,
            domain: domain.clone(),
            ledger,
            registry,
            recovery_validity: RefCell::new(BTreeMap::new()),
            root_checks: RefCell::new(BTreeMap::new()),
            device_account_key: RefCell::new(None),
            row_positions: OnceCell::new(),
            states: RefCell::new(BTreeMap::new()),
            stage: ClassicalKeys::Accept,
            earlier: Vec::new(),
            published: RefCell::new(BTreeMap::new()),
        })
    }

    /// The replay under `stage` (§2.13), which decides which classical
    /// signatures and post-quantum key rows count. [`Self::new`] replays
    /// under `accept`.
    pub fn with_stage(mut self, stage: ClassicalKeys) -> Self {
        self.stage = stage;
        self
    }

    /// [`Self::with_stage`], with the stricter stages `stage` was lowered
    /// from, oldest first: a record accepted while one was in force is
    /// judged under it ([`Self::stage_at`]).
    pub fn with_stage_history(mut self, stage: ClassicalKeys, earlier: &[EarlierStage]) -> Self {
        self.stage = stage;
        self.earlier = earlier.to_vec();
        self
    }

    pub(crate) fn set_stage_history(&mut self, stage: ClassicalKeys, earlier: &[EarlierStage]) {
        self.stage = stage;
        self.earlier = earlier.to_vec();
        self.published.borrow_mut().clear();
        self.states.borrow_mut().clear();
        self.recovery_validity.borrow_mut().clear();
    }

    /// The stage this replay applies to new records.
    pub fn stage(&self) -> &ClassicalKeys {
        &self.stage
    }

    /// The stage a record accepted at `position` is judged under (§2.13).
    pub fn stage_at(&self, position: Position) -> ClassicalKeys {
        post_quantum::stage_at(self.stage, &self.earlier, position)
    }

    /// The account domain the replayed records are signed in.
    pub fn application(&self) -> &AccountDomain {
        &self.application
    }

    pub fn ledger(&self) -> &PublicAccountLedger {
        self.ledger
    }

    pub fn registry(&self) -> &Registry {
        self.registry
    }

    /// The current state at the cut, or `None` if the account has no counting
    /// root: the state as of the position after the cut, whose view is the
    /// whole read.
    pub fn current(&self) -> ProtocolResult<Option<AccountState>> {
        match self.ledger.through.0.checked_add(1) {
            Some(after) => self.as_of(Position(after)),
            None => self.replay(self.ledger),
        }
    }

    /// The state as of `position`: replay over the rows accepted strictly
    /// before it, with the generation chosen among the roots before it. A
    /// position beyond the cut (later than `through + 1`) needs rows this
    /// read does not have, and is [`ProtocolError::InconsistentEvidence`].
    pub fn as_of(&self, position: Position) -> ProtocolResult<Option<AccountState>> {
        if position.0 > self.ledger.through.0.saturating_add(1) {
            return Err(ProtocolError::InconsistentEvidence);
        }
        let key = self.view_key(position);
        if let Some(state) = self.states.borrow().get(&key) {
            return state.clone();
        }
        let state = self.replay(&self.ledger.before(position));
        // A provider failure says nothing about the rows: the next call
        // tries again. Every other result is a function of the rows alone.
        if state != Err(ProtocolError::ProviderFailure) {
            self.states.borrow_mut().insert(key, state.clone());
        }
        state
    }

    /// One past the last row position before `position` (0 if none): the
    /// smallest cut whose view has the same rows as `position`'s.
    ///
    /// Two positions with the same key have the same state. Replay reads
    /// only its view's rows, and its cut only to keep the published keys
    /// before it ([`super::published::SubjectKeys::before`]), whose
    /// positions are those of commitment, key and recovery root rows: none
    /// lies between the two positions. So a space chain whose successors
    /// all follow the author's last account row replays that account
    /// once, not once per successor.
    fn view_key(&self, position: Position) -> Position {
        let positions = self
            .row_positions
            .get_or_init(|| self.ledger.row_positions());
        let before = positions.partition_point(|row| *row < position);
        match before.checked_sub(1) {
            Some(last) => Position(positions[last].0.saturating_add(1)),
            None => Position(0),
        }
    }

    /// The roots at the cut that do not count, with their reasons.
    pub fn rejected_roots(&self) -> ProtocolResult<Vec<RejectedRoot>> {
        Ok(self.select_roots(self.ledger)?.rejected)
    }

    /// The device-account key of the account, if the cut has a valid
    /// `device-account` root (the earliest one's key). Decided once over the
    /// whole read, so every view of this replay agrees on the account's
    /// kind.
    fn account_device_key(&self) -> ProtocolResult<Option<Vec<u8>>> {
        if let Some(key) = self.device_account_key.borrow().as_ref() {
            return Ok(key.clone());
        }
        let mut roots: Vec<_> = self
            .ledger
            .roots
            .iter()
            .filter(|root| root.row.kind == AccountKind::DeviceAccount)
            .collect();
        by_position_then_id(&mut roots);
        let mut found = None;
        for root in roots {
            if self.device_account_check(root)?.is_none() {
                found = root.row.device_account_public_key.clone();
                break;
            }
        }
        *self.device_account_key.borrow_mut() = Some(found.clone());
        Ok(found)
    }

    /// The checks every root needs before its kind's own: well formed, of
    /// this account, and supported.
    fn common_root_check(&self, root: &AccountRoot) -> Option<RootRejection> {
        if root.validate().is_err() {
            Some(RootRejection::Malformed)
        } else if root.account_id != self.ledger.account_id {
            Some(RootRejection::ForeignAccount)
        } else {
            None
        }
    }

    /// A `device-account` root's own checks: its key derives the account ID,
    /// and its signature over the root and its device's keys verifies.
    fn device_account_check(
        &self,
        root: &Accepted<AccountRoot>,
    ) -> ProtocolResult<Option<RootRejection>> {
        if let Some(rejection) = self.common_root_check(&root.row) {
            return Ok(Some(rejection));
        }
        let (Some(public_key), Some(signature)) = (
            root.row.device_account_public_key.as_deref(),
            root.row.device_account_signature.as_deref(),
        ) else {
            return Ok(Some(RootRejection::Malformed));
        };
        if !device_account::derives_account(&self.domain, public_key, &root.row.account_id) {
            return Ok(Some(RootRejection::KeyMismatch));
        }
        // The signature binds the root device's published keys, accepted
        // at or before the root. A root naming a device without them cannot
        // verify, so it is rejected like any other row that fails its own
        // check; only a valid root can be a contradiction.
        let Some(device) = root_device_keys(self.ledger, root)? else {
            return Ok(Some(RootRejection::DeviceKeysMissing));
        };
        let Ok(bytes) = root.row.signed_bytes(&self.application, &device) else {
            return Ok(Some(RootRejection::Malformed));
        };
        if device_account::verify(self.registry, public_key, &bytes, signature)? {
            Ok(None)
        } else {
            Ok(Some(RootRejection::SignatureInvalid))
        }
    }

    /// Whether `root` may count (§2.4 step 1), memoised by root ID. Checked
    /// against the whole read, so the answer is the same in every view.
    fn root_check(&self, root: &Accepted<AccountRoot>) -> ProtocolResult<Option<RootRejection>> {
        if let Some(check) = self.root_checks.borrow().get(&root.row.id) {
            return Ok(*check);
        }
        let check = match root.row.kind {
            AccountKind::DeviceAccount => {
                let check = self.device_account_check(root)?;
                if check.is_none()
                    && self.account_device_key()?.as_deref()
                        != root.row.device_account_public_key.as_deref()
                {
                    // Two keys deriving one account ID: not reachable
                    // without a SHA-1 collision of the derivation.
                    return Err(ProtocolError::Intrinsic(
                        IntrinsicContradiction::ConflictingRoots,
                    ));
                }
                check
            }
            AccountKind::App => match self.common_root_check(&root.row) {
                Some(rejection) => Some(rejection),
                None if self.account_device_key()?.is_some() => Some(RootRejection::KindMismatch),
                None => None,
            },
        };
        self.root_checks
            .borrow_mut()
            .insert(root.row.id.clone(), check);
        Ok(check)
    }

    /// The root chain of `view` (§2.4 step 1). Only roots that pass every
    /// check count. Generation 0's counting roots are all valid roots of
    /// generation 0; generation `g > 0`'s are the valid roots of generation
    /// `g` accepted strictly after the canonical root of `g − 1`. The
    /// canonical root of each generation is its earliest counting root (ties
    /// by smallest ID), and any other counting root of that generation that
    /// differs in device or epoch is a contradiction, at every generation of
    /// the chain, so current replay and every state as of a later position
    /// agree. A root with another ledger version is an unsupported
    /// capability, valid or not.
    pub fn select_roots(&self, view: &PublicAccountLedger) -> ProtocolResult<RootSelection> {
        if view
            .roots
            .iter()
            .any(|root| root.row.ledger_version != LEDGER_VERSION)
        {
            return Err(ProtocolError::Unsupported(
                UnsupportedCapability::LedgerVersion,
            ));
        }
        let mut roots: Vec<_> = view.roots.iter().collect();
        by_position_then_id(&mut roots);
        let mut rejected = Vec::new();
        let mut valid = Vec::new();
        for root in roots {
            match self.root_check(root)? {
                Some(reason) => rejected.push(RejectedRoot {
                    root_id: root.row.id.clone(),
                    position: root.position,
                    reason,
                }),
                None => valid.push(root),
            }
        }
        let mut chain: Vec<Accepted<AccountRoot>> = Vec::new();
        let mut counted = BTreeSet::new();
        let mut generation = 0u64;
        loop {
            let floor = chain.last().map(|root| root.position);
            let counting: Vec<_> = valid
                .iter()
                .copied()
                .filter(|root| {
                    root.row.generation == generation && floor.is_none_or(|f| root.position > f)
                })
                .collect();
            let Some(canonical) = counting.first() else {
                break;
            };
            if counting.iter().any(|root| {
                root.row.device_id != canonical.row.device_id
                    || root.row.epoch_id != canonical.row.epoch_id
            }) {
                return Err(ProtocolError::Intrinsic(
                    IntrinsicContradiction::ConflictingRoots,
                ));
            }
            counted.extend(counting.iter().map(|root| root.row.id.clone()));
            chain.push((*canonical).clone());
            let Some(next) = generation.checked_add(1) else {
                break;
            };
            generation = next;
        }
        for root in valid {
            if !counted.contains(&root.row.id) {
                rejected.push(RejectedRoot {
                    root_id: root.row.id.clone(),
                    position: root.position,
                    reason: RootRejection::Unchained,
                });
            }
        }
        sort_by_position_then_id(&mut rejected, |row| (row.position, &row.root_id));
        Ok(RootSelection { chain, rejected })
    }

    /// Whether a successor `candidate` of `epoch` passes every check of
    /// §2.4 step 3 except the same-transaction rule, which the caller
    /// applies among the candidates that pass. Returns the members and the
    /// target on success.
    fn successor_valid(
        &self,
        run: &Run<'_, '_>,
        epoch: &AccountEpoch,
        used_epochs: &BTreeSet<String>,
        earlier_approvals: &[Accepted<PublicDeviceApproval>],
        candidate: &Accepted<PublicAccountSuccessor>,
    ) -> ProtocolResult<Option<ValidSuccessor>> {
        let successor = &candidate.row;
        let position = candidate.position;
        if successor.columns.account_id != run.account_id
            || successor.columns.predecessor != epoch.epoch_id
            || position <= epoch.position
            || used_epochs.contains(&successor.columns.epoch_id)
        {
            return Ok(None);
        }
        let Ok(membership) = successor.validate() else {
            return Ok(None);
        };
        let Ok(bytes) = successor.signed_bytes(&self.application) else {
            return Ok(None);
        };
        let members = run.members(epoch, Some(position))?;
        let revision = json::encode_revision(members.accepted.iter().map(|a| &a.row.id));
        if revision.as_deref() != Ok(successor.revision.as_slice()) {
            return Ok(None);
        }
        if !members.active.contains(&successor.columns.signer_id) {
            return Ok(None);
        }
        let Ok((target, also_retired)) = successor.columns.targets() else {
            return Ok(None);
        };
        let mut expected = members.active.clone();
        match successor.columns.action {
            AccountAction::RemoveDevice => {
                // A device never removes itself: it generated the new key.
                if target == successor.columns.signer_id || !expected.remove(&target) {
                    return Ok(None);
                }
                // In an app account, removing a device retires every still
                // active root it held the key pair of: the roots it
                // registered and the roots it recovered with (§2.8).
                let required =
                    run.held_roots(&target, position, earlier_approvals, &members.accepted)?;
                if !also_retired.iter().eq(required.iter()) {
                    return Ok(None);
                }
            }
            AccountAction::RetireRecoveryRoot => {
                let Some(root) = run
                    .view
                    .recovery_roots
                    .iter()
                    .find(|root| root.row.id == target)
                else {
                    return Ok(None);
                };
                if root.position >= position
                    || run.retired.contains_key(&target)
                    || !run.recovery_valid(root)?
                {
                    return Ok(None);
                }
            }
            AccountAction::RotateKeys => {}
        }
        // Under `refuse`, a rotation at or after the cut leaves out the
        // frozen devices (§2.13).
        let mut frozen = Vec::new();
        for device in &expected {
            if self.frozen_at(device, position)? {
                frozen.push(device.clone());
            }
        }
        for device in frozen {
            expected.remove(&device);
        }
        if !run.verify_device(
            &successor.columns.signer_id,
            position,
            &bytes,
            &successor.signature,
        )? {
            return Ok(None);
        }
        if membership.len() != expected.len()
            || membership.iter().any(|device| !expected.contains(device))
        {
            return Ok(None);
        }
        Ok(Some(ValidSuccessor {
            candidate: candidate.clone(),
            accepted: members.accepted,
            target,
            also_retired,
            members: expected,
        }))
    }

    fn replay(&self, view: &PublicAccountLedger) -> ProtocolResult<Option<AccountState>> {
        let RootSelection {
            chain: roots,
            rejected: rejected_roots,
        } = self.select_roots(view)?;
        let Some(root) = roots.last().cloned() else {
            return Ok(None);
        };
        let keys = collect_keys(view.keys.iter())?;
        if !keys.contains_key(&root.row.device_id) {
            return Err(ProtocolError::Intrinsic(
                IntrinsicContradiction::MissingRootKey,
            ));
        }
        let mut run = Run {
            replay: self,
            view,
            keys: &keys,
            account_id: &view.account_id,
            kind: root.row.kind,
            root_floor: root.position,
            removed: BTreeSet::new(),
            retired: BTreeMap::new(),
        };
        let mut epochs = vec![AccountEpoch {
            epoch_id: root.row.epoch_id.clone(),
            position: root.position,
            successor: None,
            members: BTreeSet::from([root.row.device_id.clone()]),
        }];
        let mut approvals = Vec::new();
        let mut used_epochs = BTreeSet::from([root.row.epoch_id.clone()]);

        let mut successors: Vec<_> = view.successors.iter().collect();
        by_position_then_id(&mut successors);
        // Successors are taken one transaction (position) at a time. Rows
        // accepted at one position were written in one transaction, which
        // only the account itself or the server can produce: if more than one
        // valid successor of the current epoch, or a successor and a valid
        // recovery root, share it, the order between them is undefined and
        // none of the successors is accepted. Invalid rows never take part.
        let mut index = 0;
        while index < successors.len() {
            let position = successors[index].position;
            let end = successors[index..]
                .iter()
                .position(|candidate| candidate.position != position)
                .map_or(successors.len(), |offset| index + offset);
            let batch = &successors[index..end];
            index = end;
            let epoch = epochs.last().expect("root epoch").clone();
            let mut valid = Vec::new();
            for candidate in batch {
                if let Some(found) =
                    self.successor_valid(&run, &epoch, &used_epochs, &approvals, candidate)?
                {
                    valid.push(found);
                }
            }
            if valid.len() != 1 {
                continue;
            }
            let mut tied = false;
            for root in view
                .recovery_roots
                .iter()
                .filter(|root| root.position == position)
            {
                if run.recovery_valid(root)? {
                    tied = true;
                    break;
                }
            }
            if tied {
                continue;
            }
            let ValidSuccessor {
                candidate,
                accepted,
                target,
                also_retired,
                members,
            } = valid.pop().expect("one valid successor");
            approvals.extend(accepted);
            match candidate.row.columns.action {
                AccountAction::RemoveDevice => {
                    run.removed.insert(target);
                    for root in also_retired {
                        run.retired.insert(root, position);
                    }
                }
                AccountAction::RetireRecoveryRoot => {
                    run.retired.insert(target, position);
                }
                AccountAction::RotateKeys => {}
            }
            used_epochs.insert(candidate.row.columns.epoch_id.clone());
            epochs.push(AccountEpoch {
                epoch_id: candidate.row.columns.epoch_id.clone(),
                position,
                successor: Some(candidate),
                members,
            });
        }

        let current = run.members(epochs.last().expect("root epoch"), None)?;
        approvals.extend(current.accepted);
        sort_by_position_then_id(&mut approvals, Accepted::position_and_id);

        let mut recovery: Vec<_> = view.recovery_roots.iter().collect();
        by_position_then_id(&mut recovery);
        let mut recovery_roots = Vec::new();
        for candidate in recovery {
            if !run.retired.contains_key(&candidate.row.id) && run.recovery_valid(candidate)? {
                recovery_roots.push(candidate.clone());
            }
        }

        let removal_requested = self.pending_removals(view, &epochs, &current.active)?;
        let cut = Position(view.through.0.saturating_add(1));
        let subjects = (keys.keys().map(|id| (SubjectKind::Device, id)))
            .chain((recovery_roots.iter()).map(|root| (SubjectKind::RecoveryRoot, &root.row.id)));
        let mut published = BTreeMap::new();
        for (kind, id) in subjects {
            let found = self.subject_keys(kind, id)?.before(cut);
            published.insert((kind, id.clone()), found);
        }
        Ok(Some(AccountState {
            account_id: view.account_id.clone(),
            generation: root.row.generation,
            root,
            roots,
            rejected_roots,
            epochs,
            active: current.active,
            removed: run.removed,
            approvals,
            recovery_roots,
            retired_recovery_roots: run.retired,
            keys,
            removal_requested,
            stage: self.stage,
            published,
        }))
    }

    /// Whether `device` is frozen for a record at `position` (§2.13): under
    /// `refuse`, at or after the cut, its classical keys predate the cut
    /// and it had not published both post-quantum keys before `position`.
    pub(super) fn frozen_at(&self, device: &str, position: Position) -> ProtocolResult<bool> {
        let stage = self.stage_at(position);
        let Some(cut) = stage.refuse_cut() else {
            return Ok(false);
        };
        if position < cut {
            return Ok(false);
        }
        Ok(self.device_keys(device)?.before(position).is_frozen(&stage))
    }

    /// The devices of `active` with a valid removal request in `view`
    /// (§2.8): signed by the device itself, active with the request's
    /// account epoch at its position, that epoch being of the current
    /// generation (`epochs`). A request that cannot be verified,
    /// including one signed with a mechanism this client lacks, is not
    /// pending: it is a request, not evidence anything else depends on.
    fn pending_removals(
        &self,
        view: &PublicAccountLedger,
        epochs: &[AccountEpoch],
        active: &BTreeSet<String>,
    ) -> ProtocolResult<BTreeSet<String>> {
        let mut pending = BTreeSet::new();
        for request in &view.removal_requests {
            let row = &request.row;
            // Scoped to the current generation: a request from before a
            // reset never removes a device approved again after it.
            if row.account_id != view.account_id
                || !epochs.iter().any(|epoch| epoch.epoch_id == row.epoch_id)
                || !active.contains(&row.device_id)
                || pending.contains(&row.device_id)
                || row.validate().is_err()
            {
                continue;
            }
            let Ok(bytes) = row.signed_bytes(&self.application) else {
                continue;
            };
            let Some(state) = self.as_of(request.position)? else {
                continue;
            };
            if !state.is_active_in(&row.device_id, &row.epoch_id) {
                continue;
            }
            let Some(key) = state.keys.get(&row.device_id) else {
                continue;
            };
            match self.verify_device_signature(
                &row.device_id,
                &key.signing_key(),
                request.position,
                &bytes,
                &row.signature,
            ) {
                Ok(true) => {
                    pending.insert(row.device_id.clone());
                }
                Ok(false) | Err(ProtocolError::Unsupported(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(pending)
    }

    /// Validity of a recovery root by itself (§2.9): its signer was active
    /// with account epoch `epochId` at its position, with a supported signing
    /// mechanism, and its signature verifies. Memoised by root ID.
    pub(super) fn recovery_valid_at_registration(
        &self,
        root: &Accepted<RecoveryRoot>,
    ) -> ProtocolResult<bool> {
        if let Some(valid) = self.recovery_validity.borrow().get(&root.row.id) {
            return Ok(*valid);
        }
        let valid = self.check_recovery_root(root)?;
        self.recovery_validity
            .borrow_mut()
            .insert(root.row.id.clone(), valid);
        Ok(valid)
    }

    fn check_recovery_root(&self, root: &Accepted<RecoveryRoot>) -> ProtocolResult<bool> {
        if root.row.account_id != self.ledger.account_id {
            return Ok(false);
        }
        if root.row.validate().is_err() {
            return Ok(false);
        }
        let Ok(bytes) = root.row.signed_bytes(&self.application) else {
            return Ok(false);
        };
        let Some(state) = self.as_of(root.position)? else {
            return Ok(false);
        };
        if !state.is_active_in(&root.row.signer_id, &root.row.epoch_id) {
            return Ok(false);
        }
        let key = state
            .keys
            .get(&root.row.signer_id)
            .ok_or(ProtocolError::Intrinsic(
                IntrinsicContradiction::MissingSignerKey,
            ))?;
        self.verify_device_signature(
            &root.row.signer_id,
            &key.signing_key(),
            root.position,
            &bytes,
            &root.row.signature,
        )
    }
}

/// The mutable part of one replay.
struct Run<'r, 'a> {
    replay: &'r AccountReplay<'a>,
    view: &'r PublicAccountLedger,
    keys: &'r BTreeMap<String, KeyColumns>,
    account_id: &'r str,
    kind: AccountKind,
    /// The canonical root's position: rows at or before it are of an
    /// earlier history.
    root_floor: Position,
    removed: BTreeSet<String>,
    retired: BTreeMap<String, Position>,
}

/// An app device holds the roots it registered and those it recovered with.
pub(super) fn roots_held_by<'a>(
    kind: AccountKind,
    device: &'a str,
    roots: &'a [Accepted<RecoveryRoot>],
    approvals: impl Iterator<Item = &'a Accepted<PublicDeviceApproval>>,
    before: Option<Position>,
) -> impl Iterator<Item = &'a Accepted<RecoveryRoot>> {
    let (roots, recovered) = if kind == AccountKind::App {
        let recovered = approvals
            .filter(|approval| approval.row.device_id == device)
            .filter_map(|approval| approval.row.recovery_root_id.as_deref())
            .collect::<BTreeSet<_>>();
        (roots, recovered)
    } else {
        (&[][..], BTreeSet::new())
    };
    roots.iter().filter(move |root| {
        (root.row.signer_id == device && before.is_none_or(|cut| root.position < cut))
            || recovered.contains(root.row.id.as_str())
    })
}

impl Run<'_, '_> {
    /// The recovery roots a removal of `device` at `position` must retire
    /// with it (§2.8): in an app account, every valid root of this
    /// generation, unretired before `position`, whose key pair the device
    /// held: each root it registered before `position`, and each root named
    /// by any of its accepted recovery approvals. Empty for a device
    /// account, whose roots derive from the secret every device holds.
    fn held_roots(
        &self,
        device: &str,
        position: Position,
        earlier: &[Accepted<PublicDeviceApproval>],
        current: &[Accepted<PublicDeviceApproval>],
    ) -> ProtocolResult<BTreeSet<String>> {
        let mut held = BTreeSet::new();
        for root in roots_held_by(
            self.kind,
            device,
            &self.view.recovery_roots,
            earlier.iter().chain(current),
            Some(position),
        ) {
            if !self.retired.contains_key(&root.row.id) && self.recovery_valid(root)? {
                held.insert(root.row.id.clone());
            }
        }
        Ok(held)
    }

    /// A root valid in this view: strictly after the canonical root (so of
    /// this generation) and valid at its registration.
    fn recovery_valid(&self, root: &Accepted<RecoveryRoot>) -> ProtocolResult<bool> {
        if root.position <= self.root_floor {
            return Ok(false);
        }
        self.replay.recovery_valid_at_registration(root)
    }

    /// Verifies a device's signature on a record accepted at `position`
    /// with its published keys, under the replay's stage (§2.13).
    fn verify_device(
        &self,
        device_id: &str,
        position: Position,
        bytes: &[u8],
        signature: &[u8],
    ) -> ProtocolResult<bool> {
        let key = self.keys.get(device_id).ok_or(ProtocolError::Intrinsic(
            IntrinsicContradiction::MissingSignerKey,
        ))?;
        self.replay.verify_device_signature(
            device_id,
            &key.signing_key(),
            position,
            bytes,
            signature,
        )
    }

    /// The active set of `epoch` before `cut` (or at the cut): its members
    /// plus the public approvals of the epoch strictly after its position,
    /// applied in batches of equal position (§2.4 step 2).
    fn members(&self, epoch: &AccountEpoch, cut: Option<Position>) -> ProtocolResult<EpochMembers> {
        let mut active = epoch.members.clone();
        let mut accepted = Vec::new();
        let mut candidates: Vec<_> = self
            .view
            .approvals
            .iter()
            .filter(|approval| {
                approval.row.account_id == self.account_id
                    && approval.row.epoch_id == epoch.epoch_id
                    && approval.position > epoch.position
                    && cut.is_none_or(|cut| approval.position < cut)
            })
            .collect();
        by_position_then_id(&mut candidates);
        let mut batch: Option<Position> = None;
        let mut before_batch = active.clone();
        for candidate in candidates {
            if batch != Some(candidate.position) {
                batch = Some(candidate.position);
                before_batch = active.clone();
            }
            if self.accept_approval(candidate, &before_batch)? {
                active.insert(candidate.row.device_id.clone());
                accepted.push(candidate.clone());
            }
        }
        Ok(EpochMembers { active, accepted })
    }

    fn accept_approval(
        &self,
        candidate: &Accepted<PublicDeviceApproval>,
        before_batch: &BTreeSet<String>,
    ) -> ProtocolResult<bool> {
        let approval = &candidate.row;
        if self.removed.contains(&approval.device_id) {
            return Ok(false);
        }
        // Refuses, among others, a non-recovery approval carrying a recovery
        // signature.
        if approval.validate().is_err() {
            return Ok(false);
        }
        // The approval signs the approved device's published keys (§2.5):
        // a device with no keys row, or a keys row other than the one the
        // signer saw, cannot verify. Such an approval is skipped, never a
        // contradiction, so a row nobody can verify never stops replay.
        let Some(device_keys) = self.keys.get(&approval.device_id) else {
            return Ok(false);
        };
        // Only keys accepted at or before the approval count for it, so a
        // later read decides it as every read since its position has.
        let published = self.view.keys.iter().any(|keys| {
            keys.position <= candidate.position
                && keys.row.device_id == approval.device_id
                && keys.row.validate().is_ok()
        });
        if !published {
            return Ok(false);
        }
        let Ok(bytes) = approval.signed_bytes(&self.replay.application, device_keys) else {
            return Ok(false);
        };
        match (&approval.recovery_root_id, &approval.recovery_signature) {
            (Some(root_id), Some(recovery_signature)) => {
                let Some(root) = self
                    .view
                    .recovery_roots
                    .iter()
                    .find(|root| &root.row.id == root_id)
                else {
                    return Ok(false);
                };
                let retired = self
                    .retired
                    .get(root_id)
                    .is_some_and(|at| *at <= candidate.position);
                if root.position >= candidate.position || retired || !self.recovery_valid(root)? {
                    return Ok(false);
                }
                let recovery_key = root.row.keys.signing_key();
                if !self.replay.verify_subject(
                    SubjectKind::RecoveryRoot,
                    root_id,
                    &recovery_key,
                    candidate.position,
                    &bytes,
                    recovery_signature,
                )? {
                    return Ok(false);
                }
            }
            _ => {
                if !before_batch.contains(&approval.signer_id) {
                    return Ok(false);
                }
            }
        }
        self.verify_device(
            &approval.signer_id,
            candidate.position,
            &bytes,
            &approval.signature,
        )
    }
}

/// The keys of `root`'s device accepted at or before the root, if any. Two
/// rows of the device with different keys are a contradiction.
fn root_device_keys(
    view: &PublicAccountLedger,
    root: &Accepted<AccountRoot>,
) -> ProtocolResult<Option<KeyColumns>> {
    let mut keys =
        collect_keys(view.keys.iter().filter(|row| {
            row.position <= root.position && row.row.device_id == root.row.device_id
        }))?;
    Ok(keys.remove(&root.row.device_id))
}

/// The account's device keys by device ID. Two rows of one device with
/// different keys are a contradiction.
pub(super) fn collect_keys<'a>(
    rows: impl Iterator<Item = &'a Accepted<DeviceKeysRow>>,
) -> ProtocolResult<BTreeMap<String, KeyColumns>> {
    let mut keys: BTreeMap<String, KeyColumns> = BTreeMap::new();
    for row in rows {
        if row.row.validate().is_err() {
            continue;
        }
        match keys.get(&row.row.device_id) {
            Some(existing) if *existing != row.row.keys => {
                return Err(ProtocolError::Intrinsic(
                    IntrinsicContradiction::ConflictingDeviceKeys,
                ));
            }
            Some(_) => {}
            None => {
                keys.insert(row.row.device_id.clone(), row.row.keys.clone());
            }
        }
    }
    Ok(keys)
}
