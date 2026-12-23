//! One account's rows from one ledger read (`E2EE_PROTOCOL.md` §0 item 3,
//! §2.4).

use super::super::error::{ProtocolError, ProtocolResult};
use super::super::ids::{self, IdForm};
use super::super::position::{Accepted, Position, before, check_read};
use super::super::records::account::{
    AccountIdentity, AccountRoot, AccountSealingKey, AccountSuccessor, DeviceApproval,
    DeviceChallenge, DeviceDelivery, DeviceKeysRow, DeviceProof, DeviceRemovalRequest,
    DeviceRequest, PublicAccountSuccessor, PublicDeviceApproval, RecoveryDelivery, RecoveryRoot,
};
use super::super::records::roster::Commitment;

/// The public rows of one account at cut `through` (R10). Device keys are
/// the account's `__e2ee_device_keys` rows; the other tables may hold rows
/// naming other accounts, which replay ignores or, for roots, rejects.
/// `account_keys` are the account's sealing key records; which are valid
/// (§2.12) is decided by [`super::AccountReplay::sealing_keys`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PublicAccountLedger {
    pub account_id: String,
    pub through: Position,
    pub roots: Vec<Accepted<AccountRoot>>,
    pub keys: Vec<Accepted<DeviceKeysRow>>,
    pub approvals: Vec<Accepted<PublicDeviceApproval>>,
    pub successors: Vec<Accepted<PublicAccountSuccessor>>,
    pub recovery_roots: Vec<Accepted<RecoveryRoot>>,
    pub account_keys: Vec<Accepted<AccountSealingKey>>,
    /// `__e2ee_device_removal_requests` (§2.8).
    pub removal_requests: Vec<Accepted<DeviceRemovalRequest>>,
    /// `__e2ee_commitments`: recovery root commitments (§2.9) and published
    /// post-quantum keys (§2.13).
    pub commitments: Vec<Accepted<Commitment>>,
}

impl PublicAccountLedger {
    /// An empty ledger read of `account_id` at `through`.
    pub fn new(account_id: &str, through: Position) -> Self {
        Self {
            account_id: account_id.to_owned(),
            through,
            ..Self::default()
        }
    }

    /// The account ID is a UUID, every row is at or before the cut, and no
    /// table repeats a row ID.
    pub fn check(&self) -> ProtocolResult<()> {
        if !ids::is_id(&self.account_id, IdForm::Any) {
            return Err(ProtocolError::InvalidRecord("invalid account ID"));
        }
        check_read(&self.roots, self.through)?;
        check_read(&self.keys, self.through)?;
        check_read(&self.approvals, self.through)?;
        check_read(&self.successors, self.through)?;
        check_read(&self.recovery_roots, self.through)?;
        check_read(&self.account_keys, self.through)?;
        check_read(&self.removal_requests, self.through)?;
        check_read(&self.commitments, self.through)
    }

    /// The rows accepted strictly before `cut` (§2.4, "State as of a
    /// position"). Device keys are filtered like every other row.
    pub fn before(&self, cut: Position) -> Self {
        Self {
            account_id: self.account_id.clone(),
            through: Position(cut.0.saturating_sub(1)).min(self.through),
            roots: before(&self.roots, cut),
            keys: before(&self.keys, cut),
            approvals: before(&self.approvals, cut),
            successors: before(&self.successors, cut),
            recovery_roots: before(&self.recovery_roots, cut),
            account_keys: before(&self.account_keys, cut),
            removal_requests: before(&self.removal_requests, cut),
            commitments: before(&self.commitments, cut),
        }
    }

    /// The position of every row of every table, sorted, without repeats:
    /// [`Self::before`] two cuts gives the same rows exactly when no
    /// position lies between them.
    pub fn row_positions(&self) -> Vec<Position> {
        fn positions<T>(rows: &[Accepted<T>]) -> impl Iterator<Item = Position> + '_ {
            rows.iter().map(|row| row.position)
        }
        let mut all: Vec<Position> = positions(&self.roots)
            .chain(positions(&self.keys))
            .chain(positions(&self.approvals))
            .chain(positions(&self.successors))
            .chain(positions(&self.recovery_roots))
            .chain(positions(&self.account_keys))
            .chain(positions(&self.removal_requests))
            .chain(positions(&self.commitments))
            .collect();
        all.sort_unstable();
        all.dedup();
        all
    }

    /// Whether the account has any of the public evidence that refuses a
    /// bootstrap (§2.3): roots, approvals, successors or recovery roots.
    pub fn is_empty(&self) -> bool {
        self.roots.is_empty()
            && self.approvals.is_empty()
            && self.successors.is_empty()
            && self.recovery_roots.is_empty()
    }
}

/// The private rows of one account, read at the same cut as its public
/// ledger (§2.4, "Private verification").
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PrivateAccountLedger {
    pub through: Position,
    pub identities: Vec<Accepted<AccountIdentity>>,
    pub requests: Vec<Accepted<DeviceRequest>>,
    pub challenges: Vec<Accepted<DeviceChallenge>>,
    pub proofs: Vec<Accepted<DeviceProof>>,
    pub approvals: Vec<Accepted<DeviceApproval>>,
    pub deliveries: Vec<Accepted<DeviceDelivery>>,
    pub successors: Vec<Accepted<AccountSuccessor>>,
    pub recovery_deliveries: Vec<Accepted<RecoveryDelivery>>,
}

impl PrivateAccountLedger {
    pub fn new(through: Position) -> Self {
        Self {
            through,
            ..Self::default()
        }
    }

    pub fn check(&self) -> ProtocolResult<()> {
        check_read(&self.identities, self.through)?;
        check_read(&self.requests, self.through)?;
        check_read(&self.challenges, self.through)?;
        check_read(&self.proofs, self.through)?;
        check_read(&self.approvals, self.through)?;
        check_read(&self.deliveries, self.through)?;
        check_read(&self.successors, self.through)?;
        check_read(&self.recovery_deliveries, self.through)
    }

    /// Whether the account has any private evidence besides requests.
    pub fn has_history(&self) -> bool {
        !(self.identities.is_empty()
            && self.challenges.is_empty()
            && self.proofs.is_empty()
            && self.approvals.is_empty()
            && self.deliveries.is_empty()
            && self.successors.is_empty())
    }
}
