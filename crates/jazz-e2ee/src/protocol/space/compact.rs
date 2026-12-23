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
//! A narrow read is enough for the same answer: the deliveries of `k` and
//! of the first version of the run for every recipient, and the rest of the
//! run only for the members that first version leaves waiting
//! ([`compactable_narrow`]). Reading a long backlog then costs two versions
//! per version compacted, not the whole run above it.

use std::collections::{BTreeMap, BTreeSet};

use super::super::Accepted;
use super::super::error::{ProtocolError, ProtocolResult};
use super::super::records::space::SpaceDelivery;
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

/// What [`compactable_narrow`] needs beyond a read of a version and the
/// first version of its run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FurtherRead {
    /// Members with a delivery of the version that hold no version the read
    /// reached: read each one's deliveries of `epochs`.
    pub accounts: BTreeSet<String>,
    /// The versions of the run after its first, by epoch.
    pub epochs: BTreeSet<String>,
}

/// What [`compactable_narrow`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NarrowCompaction {
    /// The rule applied to every delivery of the version: the same answer
    /// as [`compactable`] over a read of the whole run.
    Decided(VersionCompaction),
    /// The read does not settle these members: call again with their
    /// deliveries of the rest of the run.
    Further(FurtherRead),
}

#[cfg(feature = "conformance")]
std::thread_local! {
    static LINK_COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Takes the number of successor comparisons made on this thread by compaction.
#[cfg(feature = "conformance")]
#[doc(hidden)]
pub fn take_compaction_link_comparisons() -> usize {
    LINK_COMPARISONS.replace(0)
}

/// The versions after `depth` whose envelopes can stand in for a delivery
/// of `depth`: from `depth + 1` up, while each successor is ordinary and
/// its key is held. Empty, with the reason, when nothing can.
fn ordinary_run<'a>(
    chain: &'a SpaceChain,
    keys: &'a SpaceKeys,
    depth: usize,
) -> ProtocolResult<Result<impl Iterator<Item = usize> + 'a, KeptVersion>> {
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
    let link = move |above: usize| {
        let version = &chain.versions[above];
        let successor = &version
            .successor
            .as_ref()
            .expect("every version after the root has a successor")
            .row;
        #[cfg(feature = "conformance")]
        LINK_COMPARISONS.set(LINK_COMPARISONS.get() + 1);
        if successor.history_epoch_id != chain.versions[above - 1].epoch_id {
            return Err(KeptVersion::RecoveryFollowed);
        }
        if !keys.holds(&version.epoch_id) {
            return Err(KeptVersion::LinkNotVerified);
        }
        Ok(())
    };
    let first = depth + 1;
    if let Err(reason) = link(first) {
        return Ok(Err(reason));
    }
    Ok(Ok(std::iter::once(first).chain(
        (first + 1..=current).take_while(move |at| link(*at).is_ok()),
    )))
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
    epochs_up_to(chain, keys, depth, usize::MAX)
}

/// The epochs a narrow compaction of the version at `depth` reads for
/// every recipient: that version and the first version of the ordinary run
/// above it. Restrict a read with [`SpaceLedger::for_epochs`] to these and
/// pass it to [`compactable_narrow`]. Only the version itself when nothing
/// of it can be deleted.
pub fn narrow_compaction_epochs(
    chain: &SpaceChain,
    keys: &SpaceKeys,
    depth: usize,
) -> ProtocolResult<BTreeSet<String>> {
    epochs_up_to(chain, keys, depth, 1)
}

/// The version at `depth` and at most `limit` versions of its run.
fn epochs_up_to(
    chain: &SpaceChain,
    keys: &SpaceKeys,
    depth: usize,
    limit: usize,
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
            run.take(limit)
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
    match decide(chain, ledger, &[], accounts, keys, depth, ReadRun::Whole)? {
        NarrowCompaction::Decided(found) => Ok(found),
        NarrowCompaction::Further(_) => Err(ProtocolError::InconsistentEvidence),
    }
}

/// [`compactable`] over a narrow read: `first` covers, for every
/// recipient, the epochs [`narrow_compaction_epochs`] names, with the same
/// requirements as `ledger` there. When members of the version hold no
/// envelope of the run's first version, the answer is
/// [`NarrowCompaction::Further`]: read each named member's deliveries of
/// the named epochs at the same cut into a ledger filtered for that member
/// ([`SpaceLedger::one_account`], optionally restricted with
/// [`SpaceLedger::for_epochs`]) and call again with them as `further`.
/// The second answer is the one [`compactable`] gives over a read of the
/// whole run; a `further` read that does not cover its member's deliveries
/// of those epochs, or is not of the same cut, is
/// [`ProtocolError::InconsistentEvidence`].
///
/// The caller's read set must hold every row read, `further` included, as
/// for [`compactable`].
pub fn compactable_narrow(
    chain: &SpaceChain,
    first: &SpaceLedger,
    further: &[SpaceLedger],
    accounts: &AccountDirectory<'_>,
    keys: &SpaceKeys,
    depth: usize,
) -> ProtocolResult<NarrowCompaction> {
    if further.is_empty() {
        let first_only = decide(chain, first, further, accounts, keys, depth, ReadRun::First)?;
        if matches!(&first_only, NarrowCompaction::Decided(found) if found.waiting.is_empty()) {
            return Ok(first_only);
        }
    }
    decide(
        chain,
        first,
        further,
        accounts,
        keys,
        depth,
        ReadRun::Narrow,
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadRun {
    First,
    Narrow,
    Whole,
}

/// The rule over `ledger`, which covers the version and the run's first
/// version for every recipient (every version for a whole-run read),
/// and over `further`, each the rest of the run for one account.
fn decide(
    chain: &SpaceChain,
    ledger: &SpaceLedger,
    further: &[SpaceLedger],
    accounts: &AccountDirectory<'_>,
    keys: &SpaceKeys,
    depth: usize,
    coverage: ReadRun,
) -> ProtocolResult<NarrowCompaction> {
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
        Ok(run) => run
            .take(if coverage == ReadRun::First {
                1
            } else {
                usize::MAX
            })
            .collect::<Vec<_>>(),
        Err(reason) => {
            return Ok(NarrowCompaction::Decided(VersionCompaction::kept(
                epoch_id, reason,
            )));
        }
    };
    ledger.require_epoch(epoch_id)?;
    // Deliveries after the root's position, which acquisition skips (§3.3),
    // as (account, epoch).
    let envelope = |delivery: &&Accepted<SpaceDelivery>| delivery.position > chain.root.position;
    // Each version's own `accountEnvelope`, from the chain, then the
    // deliveries the read holds of the run's versions.
    let mut newer: Vec<(&str, &str)> = run
        .iter()
        .map(|at| chain.versions[*at].writer(&chain.root.row))
        .collect();
    let rest: BTreeSet<String> = run[1..]
        .iter()
        .map(|at| chain.versions[*at].epoch_id.clone())
        .collect();
    let mut whole = true;
    for (index, at) in run.iter().enumerate() {
        let version = &chain.versions[*at].epoch_id;
        if index == 0 || coverage == ReadRun::Whole {
            ledger.require_epoch(version)?;
        } else if ledger.require_epoch(version).is_err() {
            whole = false;
            continue;
        }
        newer.extend(
            ledger
                .deliveries_of(version)
                .into_iter()
                .filter(envelope)
                .map(named),
        );
    }
    // The rest of the run for single members.
    let mut read_for = BTreeSet::new();
    for read in further {
        chain.check_read(read, Some(accounts))?;
        let account = read
            .filtered_for()
            .ok_or(ProtocolError::InconsistentEvidence)?;
        if rest.iter().any(|epoch| !read.covers(account, epoch)) {
            return Err(ProtocolError::InconsistentEvidence);
        }
        read_for.insert(account);
        for epoch in &rest {
            newer.extend(
                read.deliveries_of(epoch)
                    .into_iter()
                    .filter(envelope)
                    .filter(|delivery| delivery.row.recipient_account_id == account)
                    .map(named),
            );
        }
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
    if !whole {
        // A member the read leaves waiting may hold a later version of the
        // run: only its own deliveries of the rest decide.
        let accounts: BTreeSet<String> = out
            .waiting
            .iter()
            .filter(|account| !read_for.contains(account.as_str()))
            .cloned()
            .collect();
        if !accounts.is_empty() {
            return Ok(NarrowCompaction::Further(FurtherRead {
                accounts,
                epochs: rest,
            }));
        }
    }
    Ok(NarrowCompaction::Decided(out))
}

/// The account and account epoch a delivery names.
fn named(delivery: &Accepted<SpaceDelivery>) -> (&str, &str) {
    (
        delivery.row.recipient_account_id.as_str(),
        delivery.row.recipient_account_epoch_id.as_str(),
    )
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
