//! Which deliveries of a superseded version may be deleted (delivery
//! compaction).
//!
//! A delivery of version `k` to account `R` may be deleted when, at one
//! cut:
//!
//! 1. **A newer version opens `k`.** `R` has an envelope of a version `j`
//!    after `k` such that every successor from `j` down to `k + 1` is an
//!    ordinary rotation (its `historyEpochId` is its `predecessor`) and the
//!    compactor holds the key of each of those versions, so it has
//!    unwrapped every `history` link from `j` down to `k` and verified each
//!    marker on the way.
//! 2. **`R` holds that newer version, or is gone.** The envelope of `j` is
//!    the `accountEnvelope` of `j`'s own successor or a delivery of `j`,
//!    and names an account epoch of `R`'s current generation: the same test
//!    as "who lacks a key" (§3.4). Or `R` has no member row.
//! 3. **`k` is not a skipped version** (§3.5): holders deliver a skipped
//!    version to every member without an envelope of it, so deleting one
//!    would be undone by the next delivery pass.
//!
//! The current version is never compacted: it has no successor. Nor is a
//! version that a recovery rotation follows: its successor's `history`
//! wraps an older version, so no link opens it. Whatever is deleted, `R`'s
//! newest envelope of the ordinary run above `k` is kept (no envelope above
//! it in the run allows its deletion), so a device of `R` with no local
//! state still reaches every version it reached before.
//!
//! Like every rule over envelope metadata, this cannot tell whether `R`'s
//! newer envelope opens: an accepted envelope counts as held (§3.4).
//!
//! Everything here is a pure function of one read: the chain, the member
//! rows, the deliveries of `k` and of the versions above it in that run,
//! and the public account histories of the members those deliveries name.

use std::collections::{BTreeMap, BTreeSet};

use super::super::error::{ProtocolError, ProtocolResult};
use super::chain::SpaceChain;
use super::keys::SpaceKeys;
use super::ledger::{AccountDirectory, SpaceLedger};
use super::members::{BrokenMember, UnsupportedMember};

/// Why no delivery of a version may be deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeptVersion {
    /// The current version: the needs-rotation mark, key holders and who
    /// lacks a key read its deliveries (§3.4, §3.5).
    Current,
    /// A version a recovery rotation skipped (§3.5).
    Skipped,
    /// The next version is a recovery rotation: its `history` wraps an
    /// older version, so nothing newer opens this one.
    RecoveryFollowed,
    /// The compactor does not hold the next version, so it has not verified
    /// the `history` link that would open this one (for example a link that
    /// does not open, §3.4 `broken-history`).
    LinkNotVerified,
}

/// A delivery the rule allows deleting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletableDelivery {
    pub delivery_id: String,
    pub recipient_account_id: String,
}

/// The rule applied to the deliveries of one version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionCompaction {
    /// The version's epoch.
    pub epoch_id: String,
    /// Why every delivery of the version is kept; `None` when the rule was
    /// applied to each delivery.
    pub kept: Option<KeptVersion>,
    /// The deliveries that may be deleted, by position then ID.
    pub deletable: Vec<DeletableDelivery>,
    /// Members with a delivery of the version that hold no newer version
    /// the run reaches: their deliveries are kept, by account ID.
    pub waiting: Vec<String>,
    /// Members whose account history needs a capability this client lacks:
    /// their deliveries are kept, and they are reported, never treated as
    /// invalid.
    pub unsupported: Vec<UnsupportedMember>,
    /// Members whose account history contradicts itself: their deliveries
    /// are kept, and they are reported.
    pub broken: Vec<BrokenMember>,
}

impl VersionCompaction {
    fn kept(epoch_id: &str, reason: KeptVersion) -> Self {
        Self {
            epoch_id: epoch_id.to_owned(),
            kept: Some(reason),
            deletable: Vec::new(),
            waiting: Vec::new(),
            unsupported: Vec::new(),
            broken: Vec::new(),
        }
    }
}

/// The versions after `depth` whose envelopes can stand in for a delivery
/// of `depth`: from `depth + 1` up, while each successor is ordinary and
/// its key is held. Empty, with the reason, when nothing can.
fn ordinary_run(
    chain: &SpaceChain,
    keys: &SpaceKeys,
    depth: usize,
) -> ProtocolResult<Result<Vec<usize>, KeptVersion>> {
    let current = chain.current_depth()?;
    if depth > current {
        return Err(ProtocolError::InvalidRecord("depth beyond the chain"));
    }
    if depth == current {
        return Ok(Err(KeptVersion::Current));
    }
    if chain.skipped().contains(&depth) {
        return Ok(Err(KeptVersion::Skipped));
    }
    let mut run = Vec::new();
    for above in depth + 1..=current {
        let version = &chain.versions[above];
        let successor = &version
            .successor
            .as_ref()
            .expect("every version after the root has a successor")
            .row;
        if successor.history_epoch_id != chain.versions[above - 1].epoch_id {
            break;
        }
        if !keys.holds(&version.epoch_id) {
            if run.is_empty() {
                return Ok(Err(KeptVersion::LinkNotVerified));
            }
            break;
        }
        run.push(above);
    }
    if run.is_empty() {
        return Ok(Err(KeptVersion::RecoveryFollowed));
    }
    Ok(Ok(run))
}

/// The epochs a compaction of the version at `depth` reads the deliveries
/// of: that version and the versions of the ordinary run above it whose
/// keys `keys` holds. Restrict a read with
/// [`SpaceLedger::for_epochs`] to these and pass it to [`compactable`].
/// Only the version itself when nothing of it can be deleted.
pub fn compaction_epochs(
    chain: &SpaceChain,
    keys: &SpaceKeys,
    depth: usize,
) -> ProtocolResult<BTreeSet<String>> {
    keys.check_chain(chain)?;
    let mut epochs = BTreeSet::new();
    epochs.insert(
        chain
            .version(depth)
            .ok_or(ProtocolError::InvalidRecord("depth beyond the chain"))?
            .epoch_id
            .clone(),
    );
    if let Ok(run) = ordinary_run(chain, keys, depth)? {
        epochs.extend(
            run.into_iter()
                .map(|at| chain.versions[at].epoch_id.clone()),
        );
    }
    Ok(epochs)
}

/// The deliveries of the version at `depth` that the compaction rule allows
/// deleting (module documentation), by the compactor holding `keys`.
///
/// `ledger` is the read `chain` was replayed from, unfiltered by account,
/// covering every member row and the deliveries of every epoch
/// [`compaction_epochs`] names (a read of the whole space also does);
/// `accounts` holds, from the same read, the public ledgers of every member
/// with a delivery of the version. Evidence missing from either is
/// [`ProtocolError::InconsistentEvidence`]. Over an unresolved chain the
/// current version is unknown, and the call fails with the unsupported
/// capability. A member this client cannot evaluate keeps its deliveries
/// and is reported, and the rest of the version is compacted. A provider
/// failure fails the call.
///
/// The caller deletes the result in serializable transactions whose read
/// set includes, at the same cut, the space's chain, its member rows, the
/// deliveries of those epochs and the public account rows of the
/// recipients, so a rotation, a membership change or an account reset
/// after the cut refuses the transaction and the caller reads again.
pub fn compactable(
    chain: &SpaceChain,
    ledger: &SpaceLedger,
    accounts: &AccountDirectory<'_>,
    keys: &SpaceKeys,
    depth: usize,
) -> ProtocolResult<VersionCompaction> {
    chain.check_read(ledger, Some(accounts))?;
    keys.check_chain(chain)?;
    if ledger.filtered_for().is_some() {
        return Err(ProtocolError::InconsistentEvidence);
    }
    let epoch_id = &chain
        .version(depth)
        .ok_or(ProtocolError::InvalidRecord("depth beyond the chain"))?
        .epoch_id;
    let run = match ordinary_run(chain, keys, depth)? {
        Ok(run) => run,
        Err(reason) => return Ok(VersionCompaction::kept(epoch_id, reason)),
    };
    ledger.require_epoch(epoch_id)?;
    // Each version's own `accountEnvelope`, then its deliveries after the
    // root's position, which acquisition skips (§3.3): (account, epoch).
    let mut newer: Vec<(&str, &str)> = Vec::new();
    for at in &run {
        let version = &chain.versions[*at];
        ledger.require_epoch(&version.epoch_id)?;
        newer.push(version.writer(&chain.root.row));
        newer.extend(
            ledger
                .deliveries_of(&version.epoch_id)
                .into_iter()
                .filter(|delivery| delivery.position > chain.root.position)
                .map(|delivery| {
                    (
                        delivery.row.recipient_account_id.as_str(),
                        delivery.row.recipient_account_epoch_id.as_str(),
                    )
                }),
        );
    }
    let members = ledger.member_accounts();
    let mut out = VersionCompaction {
        epoch_id: epoch_id.clone(),
        kept: None,
        deletable: Vec::new(),
        waiting: Vec::new(),
        unsupported: Vec::new(),
        broken: Vec::new(),
    };
    // Whether each recipient may lose its deliveries of this version.
    let mut decided: BTreeMap<&str, bool> = BTreeMap::new();
    for delivery in ledger.deliveries_of(epoch_id) {
        let recipient = delivery.row.recipient_account_id.as_str();
        let allowed = match decided.get(recipient) {
            Some(allowed) => *allowed,
            None => {
                let allowed = recipient_allows(recipient, &members, &newer, accounts, &mut out)?;
                decided.insert(recipient, allowed);
                allowed
            }
        };
        if allowed {
            out.deletable.push(DeletableDelivery {
                delivery_id: delivery.row.id.clone(),
                recipient_account_id: recipient.to_owned(),
            });
        }
    }
    Ok(out)
}

/// Condition 2 for one recipient; a member that cannot be evaluated, or
/// that holds no newer version of the run, is recorded in `out` and keeps
/// its deliveries.
fn recipient_allows(
    recipient: &str,
    members: &BTreeSet<String>,
    newer: &[(&str, &str)],
    accounts: &AccountDirectory<'_>,
    out: &mut VersionCompaction,
) -> ProtocolResult<bool> {
    if !members.contains(recipient) {
        return Ok(true);
    }
    if !accounts.has_ledger(recipient) {
        return Err(ProtocolError::InconsistentEvidence);
    }
    let state = match accounts.current(recipient) {
        Ok(state) => state,
        Err(ProtocolError::Unsupported(capability)) => {
            out.unsupported.push(UnsupportedMember {
                account_id: recipient.to_owned(),
                capability,
            });
            return Ok(false);
        }
        Err(ProtocolError::Intrinsic(contradiction)) => {
            out.broken.push(BrokenMember {
                account_id: recipient.to_owned(),
                contradiction,
            });
            return Ok(false);
        }
        Err(error) => return Err(error),
    };
    let generation: BTreeSet<&str> = state
        .iter()
        .flat_map(|state| state.epochs.iter().map(|epoch| epoch.epoch_id.as_str()))
        .collect();
    let holds = newer
        .iter()
        .any(|(account, epoch)| *account == recipient && generation.contains(epoch));
    if !holds {
        out.waiting.push(recipient.to_owned());
    }
    Ok(holds)
}
