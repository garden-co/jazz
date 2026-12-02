//! The space's root and its chain of versions (`E2EE_PROTOCOL.md` §3.2
//! "Several roots", §3.3 "Chain rule" and "Unresolved history").
//!
//! One rule decides the root and the current version for every member:
//! root validity and each successor's validity depend only on the space's
//! rows and on account state as of each record's position, so every client
//! reading the same rows reaches the same chain.

use std::collections::{BTreeMap, BTreeSet};

use crate::agility::MechanismId;

use super::super::domain::AccountDomain;
use super::super::error::{ProtocolError, ProtocolResult, UnsupportedCapability};
use super::super::position::{Accepted, Position};
use super::super::records::space::{SpaceAddress, SpaceRoot, SpaceScope, SpaceSuccessor};
use super::ledger::{AccountDirectory, AuthorCheck, SpaceLedger};

/// Why a root of the address is not valid (§3.2). A diagnostic only: the
/// protocol reports no code for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InvalidSpaceRoot {
    /// The row does not satisfy its own format.
    Malformed,
    /// The creator account had no counting root strictly before the root.
    NoAccountRoot,
    /// The root's device was not active with account epoch
    /// `accountEpochId` at the root's position.
    NotActive,
    /// The signature does not verify under the device's signing key.
    SignatureInvalid,
    /// The creator's account history is an intrinsic contradiction (§7).
    AccountBroken,
}

/// A root of the address that is not the space's root: a **lost
/// creation** (§3.2). Its creator's device repairs the rows it wrote under
/// its key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LostRoot {
    pub root_id: String,
    pub position: Position,
    pub creator_account_id: String,
    pub device_id: String,
    pub epoch_id: String,
    /// Why the root is not valid, for roots ordered before the space's
    /// root (or every root, when the address has no valid root). `None`
    /// for a root after the space's root, which is lost whether or not it
    /// is valid, and is not checked.
    pub invalid: Option<InvalidSpaceRoot>,
}

/// The roots of an address (§3.2): the space's root, if any, and every
/// other root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpaceRoots {
    /// The first valid root of the address (position, then ID).
    pub root: Option<Accepted<SpaceRoot>>,
    /// Every other root of the address, by position then ID.
    pub lost: Vec<LostRoot>,
}

fn lost(root: &Accepted<SpaceRoot>, invalid: Option<InvalidSpaceRoot>) -> LostRoot {
    LostRoot {
        root_id: root.row.id.clone(),
        position: root.position,
        creator_account_id: root.row.creator_account_id.clone(),
        device_id: root.row.device_id.clone(),
        epoch_id: root.row.epoch_id.clone(),
        invalid,
    }
}

/// Chooses the space's root (§3.2, "Several roots"): a root is valid iff it
/// is well formed and of this address, its creator had an account root
/// strictly before it, its device was active with account epoch
/// `accountEpochId` at its position (§2.4), and its signature verifies in
/// the creator's domain. The space's root is the first valid root
/// (position, then ID); an invalid earlier root never blocks a valid later
/// one. A root whose check needs a capability this client lacks, before
/// any valid root, leaves the choice unresolved
/// ([`ProtocolError::Unsupported`]): the client does not skip it.
pub fn select_root(
    ledger: &SpaceLedger,
    accounts: &AccountDirectory<'_>,
) -> ProtocolResult<SpaceRoots> {
    check_read(ledger, Some(accounts))?;
    let mut roots: Vec<_> = ledger.address_roots().collect();
    super::by_position_then_id(&mut roots);
    let mut chosen = None;
    let mut lost_roots = Vec::new();
    for root in roots {
        if chosen.is_some() {
            lost_roots.push(lost(root, None));
            continue;
        }
        match check_root(root, &ledger.address, accounts)? {
            None => chosen = Some(root.clone()),
            Some(reason) => lost_roots.push(lost(root, Some(reason))),
        }
    }
    Ok(SpaceRoots {
        root: chosen,
        lost: lost_roots,
    })
}

/// Fails with [`ProtocolError::InconsistentEvidence`] unless `ledger` is
/// one read (every row at or before its cut, no row ID repeated in a table)
/// and `accounts`, when given, was read at the same cut.
fn check_read(ledger: &SpaceLedger, accounts: Option<&AccountDirectory<'_>>) -> ProtocolResult<()> {
    ledger.check()?;
    match accounts {
        Some(accounts) if accounts.through() != ledger.through => {
            Err(ProtocolError::InconsistentEvidence)
        }
        _ => Ok(()),
    }
}

/// The read a chain was replayed from: the space's address and the cut,
/// and the signing mechanisms the reader routed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Source {
    address: SpaceAddress,
    through: Position,
    signers: Vec<MechanismId>,
}

/// The root's own checks; `None` when it is valid.
fn check_root(
    root: &Accepted<SpaceRoot>,
    address: &SpaceAddress,
    accounts: &AccountDirectory<'_>,
) -> ProtocolResult<Option<InvalidSpaceRoot>> {
    let row = &root.row;
    if row.validate().is_err() || row.address().ok().as_ref() != Some(address) {
        return Ok(Some(InvalidSpaceRoot::Malformed));
    }
    let application = accounts.domain().account(&row.creator_account_id)?;
    let Ok(bytes) = row.signed_bytes(&application) else {
        return Ok(Some(InvalidSpaceRoot::Malformed));
    };
    Ok(
        match accounts.verify_author(
            &row.creator_account_id,
            &row.device_id,
            &row.account_epoch_id,
            root.position,
            &bytes,
            &row.signature,
        )? {
            AuthorCheck::Valid => None,
            AuthorCheck::NoAccountRoot => Some(InvalidSpaceRoot::NoAccountRoot),
            AuthorCheck::NotActive => Some(InvalidSpaceRoot::NotActive),
            AuthorCheck::SignatureInvalid => Some(InvalidSpaceRoot::SignatureInvalid),
            AuthorCheck::AccountBroken(_) => Some(InvalidSpaceRoot::AccountBroken),
        },
    )
}

/// One key version of the chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpaceVersion {
    pub epoch_id: String,
    pub position: Position,
    /// The accepted successor that opened this version; `None` for the
    /// root version.
    pub successor: Option<Accepted<SpaceSuccessor>>,
}

impl SpaceVersion {
    pub(crate) fn record_id<'v>(&'v self, root: &'v SpaceRoot) -> &'v str {
        self.successor
            .as_ref()
            .map_or(&root.id, |successor| &successor.row.id)
    }

    pub(crate) fn account_envelope<'v>(
        &'v self,
        chain: &'v SpaceChain,
    ) -> ProtocolResult<(Vec<u8>, &'v [u8])> {
        match &self.successor {
            None => Ok((
                chain
                    .root
                    .row
                    .account_envelope_context(&chain.application)?,
                &chain.root.row.account_envelope,
            )),
            Some(successor) => Ok((
                successor
                    .row
                    .account_envelope_context(&chain.application, &chain.scope)?,
                &successor.row.account_envelope,
            )),
        }
    }

    /// The account that wrote this version's record, and the account epoch
    /// its `accountEnvelope` is sealed to.
    pub fn writer<'v>(&'v self, root: &'v SpaceRoot) -> (&'v str, &'v str) {
        match &self.successor {
            None => (&root.creator_account_id, &root.account_epoch_id),
            Some(successor) => (
                &successor.row.author_account_id,
                &successor.row.author_epoch_id,
            ),
        }
    }
}

/// Where the chain stops being decidable (§3.3, "Unresolved history"): a
/// successor that passes every other check needs a capability this client
/// lacks. The chain is not extended past it and has no current version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unresolved {
    pub successor_id: String,
    pub position: Position,
    pub capability: UnsupportedCapability,
}

/// A prefix of a space's chain this device verified: the root and the
/// successors to some depth, with their positions, the cut of the read it
/// verified them in, the signing mechanisms it routed then, and the
/// application domain the chain's records are signed in. Made only
/// by [`SpaceChain::verified_prefix`] from a replayed or resumed chain, or
/// from a stored record this device signed (§6.2), so a caller cannot
/// assemble one from rows it did not verify.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedPrefix {
    root: Accepted<SpaceRoot>,
    successors: Vec<Accepted<SpaceSuccessor>>,
    through: Position,
    signers: Vec<MechanismId>,
    application: AccountDomain,
}

impl VerifiedPrefix {
    /// A prefix from a stored record: `None` unless the positions strictly
    /// increase, none is after `through`, and each successor names the
    /// previous version as `predecessor`. The caller has checked the
    /// record's signature and binding, and that the rows hash to its
    /// prefix; `application` is the domain of the root's creator in the
    /// application the record is bound to.
    pub(crate) fn from_stored(
        root: Accepted<SpaceRoot>,
        successors: Vec<Accepted<SpaceSuccessor>>,
        through: Position,
        signers: Vec<MechanismId>,
        application: AccountDomain,
    ) -> Option<Self> {
        let mut previous = (&root.row.epoch_id, root.position);
        for successor in &successors {
            if successor.row.predecessor != *previous.0 || successor.position <= previous.1 {
                return None;
            }
            previous = (&successor.row.epoch_id, successor.position);
        }
        (previous.1 <= through).then_some(Self {
            root,
            successors,
            through,
            signers,
            application,
        })
    }

    pub fn root(&self) -> &Accepted<SpaceRoot> {
        &self.root
    }

    /// The successors of the prefix, in chain order.
    pub fn successors(&self) -> &[Accepted<SpaceSuccessor>] {
        &self.successors
    }

    /// The depth of the prefix's last version (root = 0).
    pub fn depth(&self) -> usize {
        self.successors.len()
    }

    /// The ID of the prefix's last record: its last successor's, or the
    /// root's.
    pub fn tip_id(&self) -> &str {
        self.successors
            .last()
            .map_or(&self.root.row.id, |successor| &successor.row.id)
    }

    /// The cut of the read the prefix was verified in.
    pub fn through(&self) -> Position {
        self.through
    }

    /// The signing mechanisms the verifier routed, by ID then version.
    pub fn signing_mechanisms(&self) -> &[MechanismId] {
        &self.signers
    }

    /// The domain the chain's records are signed in: its root creator's,
    /// `Dₐ(creatorAccountId)`, in the application it was verified in.
    pub fn application(&self) -> &AccountDomain {
        &self.application
    }
}

/// What [`SpaceChain::resume`] makes of a read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resumed {
    /// The chain: what a full replay of the same rows gives.
    Chain(Box<SpaceChain>),
    /// The read does not hold the verified prefix as it was verified, or
    /// cannot be resumed from it: the caller replays in full.
    Diverged(Divergence),
}

/// Why a read could not be resumed from a verified prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Divergence {
    /// The read's cut is earlier than the one the prefix was verified in.
    Stale,
    /// The reader routes other signing mechanisms than the verifier did.
    Mechanisms,
    /// The prefix's root is missing, or its row or position changed.
    Root,
    /// A root ordered before the prefix's root is now valid.
    EarlierRoot,
    /// The prefix's last successor is missing, or its row or position
    /// changed.
    Tip,
    /// Another successor of the prefix is missing, or its row or position
    /// changed (seen only in a read of every successor).
    Prefix,
    /// A successor ordered before a recorded one names the same version and
    /// is valid, or needs a capability this reader lacks: a replay would
    /// not follow the recorded versions (seen only in a read of every
    /// successor).
    Sibling,
}

/// A space's root and its authenticated chain at one cut (§3.3). Built
/// only by [`SpaceChain::replay`] and [`SpaceChain::resume`], which record
/// the read it came from:
/// every function that takes the chain together with a space ledger or an
/// account directory refuses evidence from another read.
///
/// The root, versions and application domain are read-only outside this
/// crate, because [`SpaceChain::verified_prefix`] trusts them as verified:
///
/// ```
/// # use jazz_e2ee::protocol::space::SpaceChain;
/// fn tip(chain: &SpaceChain) -> (&str, usize) {
///     (&chain.root().row.id, chain.versions().len())
/// }
/// ```
///
/// ```compile_fail,E0616
/// # use jazz_e2ee::protocol::space::SpaceChain;
/// fn relabel(chain: &mut SpaceChain, other: &SpaceChain) {
///     chain.application = other.application().clone();
/// }
/// ```
///
/// ```compile_fail,E0616
/// # use jazz_e2ee::protocol::space::SpaceChain;
/// fn drop_tip(chain: &mut SpaceChain) {
///     chain.versions.pop();
/// }
/// ```
///
/// ```compile_fail,E0616
/// # use jazz_e2ee::protocol::space::SpaceChain;
/// fn swap_root(chain: &mut SpaceChain, other: &SpaceChain) {
///     chain.root = other.root().clone();
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpaceChain {
    /// The domain of the root's creator, `Dₐ(creatorAccountId)`, in which
    /// every record of the space is signed, sealed and wrapped. Read-only
    /// outside this crate, like `root` and `versions`:
    /// [`SpaceChain::verified_prefix`] trusts it as verified.
    pub(crate) application: AccountDomain,
    /// The address and root ID every record's context binds.
    pub scope: SpaceScope,
    /// Read-only outside this crate, like `versions`:
    /// [`SpaceChain::verified_prefix`] trusts both as verified.
    pub(crate) root: Accepted<SpaceRoot>,
    /// The root version, then each accepted successor's, in chain order.
    pub(crate) versions: Vec<SpaceVersion>,
    pub unresolved: Option<Unresolved>,
    /// The other roots of the address (§3.2).
    pub lost: Vec<LostRoot>,
    source: Source,
}

impl SpaceChain {
    /// Chooses the root ([`select_root`]) and replays the chain from it.
    /// `None` when the address has no valid root: the space does not exist
    /// yet.
    ///
    /// The chain rule: from the root's version, the next version is the
    /// first successor of the address, in position order then ID, that
    /// names the current version as `predecessor`, is strictly later than
    /// it, has an epoch not used before, is well formed, whose
    /// `historyEpochId` is the predecessor or an earlier version of the
    /// chain, whose author device was active with account epoch
    /// `authorEpochId` at its position, and whose signature verifies. A
    /// successor that would be next but needs a capability this client
    /// lacks leaves the chain [`Unresolved`] there.
    pub fn replay(
        ledger: &SpaceLedger,
        accounts: &AccountDirectory<'_>,
    ) -> ProtocolResult<Option<Self>> {
        ledger.require_all_successors()?;
        let SpaceRoots { root, lost } = select_root(ledger, accounts)?;
        let Some(root) = root else {
            return Ok(None);
        };
        let application = accounts.domain().account(&root.row.creator_account_id)?;
        let scope = root.row.scope()?;
        let mut chain = Self {
            application,
            scope,
            versions: vec![SpaceVersion {
                epoch_id: root.row.epoch_id.clone(),
                position: root.position,
                successor: None,
            }],
            root,
            unresolved: None,
            lost,
            source: Source {
                address: ledger.address.clone(),
                through: ledger.through,
                signers: accounts.registry().signing_mechanisms(),
            },
        };
        chain.extend(ledger, accounts)?;
        Ok(Some(chain))
    }

    /// Resumes the chain from a prefix this device verified before
    /// ([`VerifiedPrefix`]), checking only what follows it: the result is
    /// the chain [`SpaceChain::replay`] gives for the same rows.
    ///
    /// The read pins the prefix: the root must be there with the same row
    /// and position, every root of the address ordered before it must
    /// still be invalid, and the prefix's last successor must be there with
    /// the same row and position (with a read of every successor, every
    /// successor of the prefix). Then the chain rule runs from the prefix's
    /// last version, unchanged. With a read of every successor it also runs
    /// over the prefix: each recorded successor is taken without checking
    /// it again, every successor ordered before it that names the same
    /// version is checked, and one that is valid or unsupported diverges
    /// ([`Divergence::Sibling`]). Any other read, a read at an earlier cut,
    /// or a reader routing other signing mechanisms than the verifier is
    /// [`Resumed::Diverged`]: the caller replays in full. A read of another
    /// address, or whose account directory is of another application
    /// domain than the prefix was verified in, is
    /// [`ProtocolError::InconsistentEvidence`].
    ///
    /// The read is either the whole space's or one made with
    /// [`SpaceLedger::successors_from`] the prefix's last record. That read
    /// holds every root of the address, the prefix's last successor, and
    /// every successor naming as `predecessor` the last version's epoch or
    /// the epoch of a successor it holds; the account directory holds the
    /// creators of the roots ordered before the space's root and the
    /// authors of the successors it holds. Neither needs the prefix's other
    /// rows or their authors' histories: they are not checked again. With a
    /// read of only the suffix, a server that changes successors strictly
    /// inside the prefix is not noticed.
    pub fn resume(
        prefix: &VerifiedPrefix,
        ledger: &SpaceLedger,
        accounts: &AccountDirectory<'_>,
    ) -> ProtocolResult<Resumed> {
        check_read(ledger, Some(accounts))?;
        let scope = prefix.root.row.scope()?;
        if scope.address != ledger.address
            || accounts
                .domain()
                .account(&prefix.root.row.creator_account_id)?
                != prefix.application
        {
            return Err(ProtocolError::InconsistentEvidence);
        }
        let suffix_only = match ledger.successors_read_from() {
            None => false,
            Some(tip) if tip == prefix.tip_id() => true,
            Some(_) => return Err(ProtocolError::InconsistentEvidence),
        };
        if ledger.through < prefix.through {
            return Ok(Resumed::Diverged(Divergence::Stale));
        }
        let signers = accounts.registry().signing_mechanisms();
        if signers != prefix.signers {
            return Ok(Resumed::Diverged(Divergence::Mechanisms));
        }

        let mut roots: Vec<_> = ledger.address_roots().collect();
        super::by_position_then_id(&mut roots);
        let mut pinned = false;
        let mut lost_roots = Vec::new();
        for root in roots {
            if pinned {
                lost_roots.push(lost(root, None));
            } else if root.row.id == prefix.root.row.id {
                if *root != prefix.root {
                    return Ok(Resumed::Diverged(Divergence::Root));
                }
                pinned = true;
            } else {
                match check_root(root, &ledger.address, accounts)? {
                    None => return Ok(Resumed::Diverged(Divergence::EarlierRoot)),
                    Some(reason) => lost_roots.push(lost(root, Some(reason))),
                }
            }
        }
        if !pinned {
            return Ok(Resumed::Diverged(Divergence::Root));
        }

        let read: BTreeMap<&str, &Accepted<SpaceSuccessor>> = ledger
            .address_successors()
            .map(|successor| (successor.row.id.as_str(), successor))
            .collect();
        let pinned_rows = if suffix_only {
            prefix.successors.len().saturating_sub(1)
        } else {
            0
        };
        for (depth, successor) in prefix.successors.iter().enumerate().skip(pinned_rows) {
            if read.get(successor.row.id.as_str()) != Some(&successor) {
                return Ok(Resumed::Diverged(if depth + 1 == prefix.successors.len() {
                    Divergence::Tip
                } else {
                    Divergence::Prefix
                }));
            }
        }

        let mut versions = Vec::with_capacity(prefix.successors.len() + 1);
        versions.push(SpaceVersion {
            epoch_id: prefix.root.row.epoch_id.clone(),
            position: prefix.root.position,
            successor: None,
        });
        // With only the suffix read, the recorded versions are taken as
        // they are. With every successor read, the chain rule runs over the
        // recorded versions too: each recorded successor is taken without
        // checking it again, but every successor ordered before it that
        // names the same version is checked, as a replay checks it.
        let pinned: &[Accepted<SpaceSuccessor>] = if suffix_only {
            versions.extend(prefix.successors.iter().map(|successor| SpaceVersion {
                epoch_id: successor.row.epoch_id.clone(),
                position: successor.position,
                successor: Some(successor.clone()),
            }));
            &[]
        } else {
            &prefix.successors
        };
        let mut chain = Self {
            application: accounts
                .domain()
                .account(&prefix.root.row.creator_account_id)?,
            scope,
            root: prefix.root.clone(),
            versions,
            unresolved: None,
            lost: lost_roots,
            source: Source {
                address: ledger.address.clone(),
                through: ledger.through,
                signers,
            },
        };
        chain.extend_from(ledger, accounts, pinned)?;
        let followed = chain
            .versions
            .iter()
            .skip(1)
            .map(|version| version.successor.as_ref());
        if !pinned.iter().map(Some).eq(followed.take(pinned.len())) {
            return Ok(Resumed::Diverged(Divergence::Sibling));
        }
        Ok(Resumed::Chain(Box::new(chain)))
    }

    /// The chain rule from the last version on (§3.3): the next version is
    /// the first successor of the address, in position order then ID, that
    /// names the last version as `predecessor`, is strictly later than it,
    /// has an epoch not used before, is well formed, whose
    /// `historyEpochId` is a version of the chain, whose author device was
    /// active with account epoch `authorEpochId` at its position, and whose
    /// signature verifies. A successor that would be next but needs a
    /// capability this client lacks leaves the chain [`Unresolved`] there.
    ///
    /// Every successor that could follow a version names it and is
    /// strictly later, so taking them per predecessor in position order
    /// picks what one pass over all successors in position order picks.
    fn extend(
        &mut self,
        ledger: &SpaceLedger,
        accounts: &AccountDirectory<'_>,
    ) -> ProtocolResult<()> {
        self.extend_from(ledger, accounts, &[])
    }

    /// [`SpaceChain::extend`], taking `pinned[d - 1]` as version `d` without
    /// checking it again once every successor ordered before it was found
    /// not to be next. Stops where the chain leaves `pinned`.
    fn extend_from(
        &mut self,
        ledger: &SpaceLedger,
        accounts: &AccountDirectory<'_>,
        pinned: &[Accepted<SpaceSuccessor>],
    ) -> ProtocolResult<()> {
        let mut by_predecessor: BTreeMap<&str, Vec<&Accepted<SpaceSuccessor>>> = BTreeMap::new();
        for candidate in ledger.address_successors() {
            by_predecessor
                .entry(candidate.row.predecessor.as_str())
                .or_default()
                .push(candidate);
        }
        for candidates in by_predecessor.values_mut() {
            super::by_position_then_id(candidates);
        }
        let mut used: BTreeSet<String> = self
            .versions
            .iter()
            .map(|version| version.epoch_id.clone())
            .collect();
        loop {
            let tip = self.last();
            let Some(candidates) = by_predecessor.get(tip.epoch_id.as_str()) else {
                return Ok(());
            };
            let tip_position = tip.position;
            let trusted = pinned.get(self.versions.len() - 1);
            let mut next = None;
            for candidate in candidates {
                if trusted.is_some_and(|trusted| *candidate == trusted) {
                    next = Some(*candidate);
                    break;
                }
                let successor = &candidate.row;
                if candidate.position <= tip_position
                    || used.contains(&successor.epoch_id)
                    || successor.validate(&self.scope).is_err()
                    || !used.contains(&successor.history_epoch_id)
                {
                    continue;
                }
                let Ok(bytes) = successor.signed_bytes(&self.application, &self.scope) else {
                    continue;
                };
                let check = accounts.verify_author(
                    &successor.author_account_id,
                    &successor.author_device_id,
                    &successor.author_epoch_id,
                    candidate.position,
                    &bytes,
                    &successor.signature,
                );
                match check {
                    Ok(AuthorCheck::Valid) => {
                        next = Some(*candidate);
                        break;
                    }
                    Ok(_) => continue,
                    Err(ProtocolError::Unsupported(capability)) => {
                        self.unresolved = Some(Unresolved {
                            successor_id: successor.id.clone(),
                            position: candidate.position,
                            capability,
                        });
                        return Ok(());
                    }
                    Err(error) => return Err(error),
                }
            }
            let Some(next) = next else {
                return Ok(());
            };
            if trusted.is_some_and(|trusted| next != trusted) {
                // The chain leaves the recorded versions: the caller sees it.
                self.versions.push(SpaceVersion {
                    epoch_id: next.row.epoch_id.clone(),
                    position: next.position,
                    successor: Some(next.clone()),
                });
                return Ok(());
            }
            used.insert(next.row.epoch_id.clone());
            self.versions.push(SpaceVersion {
                epoch_id: next.row.epoch_id.clone(),
                position: next.position,
                successor: Some(next.clone()),
            });
        }
    }

    /// What this device verified of the chain, to version `depth`: the
    /// root, the successors to `depth` with their positions, the cut of
    /// the read, and the signing mechanisms the reader routed. `None` past
    /// the last authenticated version.
    pub fn verified_prefix(&self, depth: usize) -> Option<VerifiedPrefix> {
        let versions = self.versions.get(1..=depth)?;
        Some(VerifiedPrefix {
            root: self.root.clone(),
            successors: versions
                .iter()
                .map(|version| version.successor.clone())
                .collect::<Option<_>>()?,
            through: self.source.through,
            signers: self.source.signers.clone(),
            application: self.application.clone(),
        })
    }

    pub fn address(&self) -> &SpaceAddress {
        &self.scope.address
    }

    /// The domain of the root's creator, `Dₐ(creatorAccountId)`, in which
    /// every record of the space is signed, sealed and wrapped.
    pub fn application(&self) -> &AccountDomain {
        &self.application
    }

    /// The chosen root, as the replay accepted it.
    pub fn root(&self) -> &Accepted<SpaceRoot> {
        &self.root
    }

    /// The root version, then each accepted successor's, in chain order.
    pub fn versions(&self) -> &[SpaceVersion] {
        &self.versions
    }

    /// The cut of the read this chain was replayed from.
    pub fn through(&self) -> Position {
        self.source.through
    }

    pub(super) fn at_matching_read(
        &self,
        ledger: &SpaceLedger,
        accounts: &AccountDirectory<'_>,
    ) -> ProtocolResult<Self> {
        check_read(ledger, Some(accounts))?;
        let mut chain = self.clone();
        chain.source.through = ledger.through;
        Ok(chain)
    }

    /// Fails with [`ProtocolError::InconsistentEvidence`] unless `ledger`
    /// is the read this chain was replayed from (same address and cut) and
    /// passes its own check, and `accounts`, when given, was read at the
    /// same cut. Every function that combines a chain with a space ledger
    /// or an account directory checks this first.
    pub(crate) fn check_read(
        &self,
        ledger: &SpaceLedger,
        accounts: Option<&AccountDirectory<'_>>,
    ) -> ProtocolResult<()> {
        check_read(ledger, accounts)?;
        if ledger.address != self.source.address || ledger.through != self.source.through {
            return Err(ProtocolError::InconsistentEvidence);
        }
        Ok(())
    }

    /// The account that created the space's root, whose domain the space's
    /// records use.
    pub fn creator(&self) -> &str {
        &self.root.row.creator_account_id
    }

    /// The current version, or the unsupported capability that leaves it
    /// unresolved.
    pub fn current(&self) -> ProtocolResult<&SpaceVersion> {
        match &self.unresolved {
            Some(unresolved) => Err(ProtocolError::Unsupported(unresolved.capability)),
            None => Ok(self.last()),
        }
    }

    /// The depth of the current version (root = 0), or the unsupported
    /// capability that leaves it unresolved.
    pub fn current_depth(&self) -> ProtocolResult<usize> {
        self.current().map(|_| self.versions.len() - 1)
    }

    /// The last authenticated version, whether or not the chain is
    /// resolved past it.
    pub fn last(&self) -> &SpaceVersion {
        self.versions.last().expect("a chain has its root version")
    }

    /// The depth of `epoch_id` in the chain (root = 0), if it is a version
    /// of this space.
    pub fn depth_of(&self, epoch_id: &str) -> Option<usize> {
        self.versions.iter().position(|version| {
            #[cfg(test)]
            HISTORY_EPOCH_PROBES.set(HISTORY_EPOCH_PROBES.get() + 1);
            version.epoch_id == epoch_id
        })
    }

    /// The depth of each epoch of the chain, for a history walk.
    pub(super) fn epoch_depths(&self) -> BTreeMap<&str, usize> {
        let mut depths = BTreeMap::new();
        for (depth, version) in self.versions.iter().enumerate() {
            depths.entry(version.epoch_id.as_str()).or_insert(depth);
        }
        depths
    }

    pub fn version(&self, depth: usize) -> Option<&SpaceVersion> {
        self.versions.get(depth)
    }

    /// The depth of the version whose key the `history` of the version at
    /// `depth` wraps: its predecessor's, except after a recovery rotation
    /// (§3.5). `None` for the root version.
    pub fn history_depth(&self, depth: usize) -> Option<usize> {
        self.depth_of(self.history_epoch(depth)?)
    }

    pub(super) fn indexed_history_depth(
        &self,
        depth: usize,
        depths: &BTreeMap<&str, usize>,
    ) -> Option<usize> {
        let epoch = self.history_epoch(depth)?;
        #[cfg(test)]
        HISTORY_EPOCH_PROBES.set(HISTORY_EPOCH_PROBES.get() + 1);
        depths.get(epoch).copied()
    }

    fn history_epoch(&self, depth: usize) -> Option<&str> {
        let successor = self.versions.get(depth)?.successor.as_ref()?;
        Some(&successor.row.history_epoch_id)
    }

    /// The depths whose keys the key of the version at `depth` opens
    /// through the `history` links, starting with `depth` itself and ending
    /// at the root.
    pub fn history_path(&self, depth: usize) -> Vec<usize> {
        let depths = self.epoch_depths();
        let mut path = vec![depth];
        let mut at = depth;
        while let Some(previous) = self.indexed_history_depth(at, &depths) {
            path.push(previous);
            at = previous;
        }
        path
    }

    /// The versions no `history` link from the last version reaches (§3.3,
    /// §3.5): skipped by a recovery rotation, so the chain gives no key for
    /// them and a device obtains them only from its own account envelope or
    /// a delivery of that version. By depth.
    pub fn skipped(&self) -> Vec<usize> {
        let reached: BTreeSet<usize> = self
            .history_path(self.versions.len() - 1)
            .into_iter()
            .collect();
        (0..self.versions.len())
            .filter(|depth| !reached.contains(depth))
            .collect()
    }

    /// The versions concerned by delivery (§3.4): the current version and
    /// the skipped versions, by depth, current last.
    pub fn concerned(&self) -> ProtocolResult<Vec<usize>> {
        let current = self.current_depth()?;
        let mut depths = self.skipped();
        depths.push(current);
        Ok(depths)
    }

    /// The root and the successors up to `depth`, in chain order: the
    /// lineage a held key of the version at `depth` is stored with (§6.2).
    pub fn lineage(&self, depth: usize) -> Option<(&SpaceRoot, Vec<&SpaceSuccessor>)> {
        let versions = self.versions.get(..=depth)?;
        Some((
            &self.root.row,
            versions
                .iter()
                .filter_map(|version| version.successor.as_ref().map(|successor| &successor.row))
                .collect(),
        ))
    }
}

#[cfg(test)]
std::thread_local! {
    static HISTORY_EPOCH_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agility::MechanismConfig;
    use crate::protocol::account::build::{
        self as account_build, AccountWriter, LocalDevice, RootAuthority,
    };
    use crate::protocol::account::{
        AccountKeyEvidence, PrivateAccountLedger, PublicAccountLedger, verify_private,
    };
    use crate::protocol::domain::AppDomain;
    use crate::protocol::space::build::{self as space_build, Author, SpaceWriter};
    use crate::protocol::space::{KeyCheck, SpaceKeys, acquire};
    use crate::random::OsRandom;
    use crate::registry::Registry;

    /// Alice follows the history of her rotated space. Count epoch lookups
    /// here because the public API exposes only the resulting path.
    #[test]
    fn rotated_history_looks_up_each_link_once() {
        let id = |number: usize| format!("00000000-0000-4000-8000-{number:012x}");
        let root = SpaceRoot {
            id: id(1),
            scope_id: id(2),
            identifier: id(3),
            creator_account_id: id(4),
            device_id: id(5),
            account_epoch_id: id(6),
            epoch_id: id(1000),
            mechanism: "test".into(),
            version: 1,
            verification: Vec::new(),
            account_envelope: Vec::new(),
            signature: Vec::new(),
        };
        let scope = root.scope().unwrap();
        let source = Source {
            address: scope.address.clone(),
            through: Position(101),
            signers: Vec::new(),
        };
        let versions = (0..=100)
            .map(|depth: usize| {
                let epoch_id = id(1000 + depth);
                let position = Position(1 + depth as u64);
                let successor = depth.checked_sub(1).map(|previous| {
                    Accepted::new(
                        position,
                        SpaceSuccessor {
                            id: id(100 + depth),
                            scope_id: root.scope_id.clone(),
                            identifier: root.identifier.clone(),
                            predecessor: id(1000 + previous),
                            history_epoch_id: id(1000 + previous),
                            epoch_id: epoch_id.clone(),
                            author_account_id: root.creator_account_id.clone(),
                            author_device_id: root.device_id.clone(),
                            author_epoch_id: root.account_epoch_id.clone(),
                            verification: Vec::new(),
                            history: Vec::new(),
                            account_envelope: Vec::new(),
                            signature: Vec::new(),
                        },
                    )
                });
                SpaceVersion {
                    epoch_id,
                    position,
                    successor,
                }
            })
            .collect();
        let application = AppDomain::new(&id(7), None)
            .unwrap()
            .account(&root.creator_account_id)
            .unwrap();
        let chain = SpaceChain {
            application,
            scope,
            root: Accepted::new(Position(1), root),
            versions,
            unresolved: None,
            lost: Vec::new(),
            source,
        };

        HISTORY_EPOCH_PROBES.set(0);
        assert_eq!(chain.history_path(100), (0..=100).rev().collect::<Vec<_>>());
        assert_eq!(HISTORY_EPOCH_PROBES.get(), 100);
    }

    /// Alice's device verified her space at 100 rotations and resumes
    /// after one more: it reads only the last verified successor and the
    /// new one, and checks one author where a full replay checks 102.
    /// Counted here because the public result is the same chain either
    /// way; only the work differs.
    #[test]
    fn resuming_at_depth_100_checks_only_the_suffix() {
        use crate::protocol::space::ledger::AUTHOR_CHECKS;
        const DEPTH: usize = 100;
        let alice = "a11ce000-0000-5000-8000-00000000a11c";
        let domain = AppDomain::new("0f8e3a4c-1d2b-4c5d-8e6f-7a8b9c0d1e2f", None).unwrap();
        let registry = Registry::builtin();
        let suite = registry.select(&MechanismConfig::default()).unwrap();
        let mut rng = OsRandom;
        let device =
            LocalDevice::generate(&suite, &registry, &domain.account(alice).unwrap(), &mut rng)
                .unwrap();
        let account_writer = AccountWriter {
            account_secret_root_id: None,
            suite,
            registry: &registry,
            domain: &domain,
            account_id: alice,
        };
        let mut public = PublicAccountLedger::new(alice, Position(1));
        let mut private = PrivateAccountLedger::new(Position(1));
        public.keys.push(Accepted::new(
            Position(1),
            device.keys_row(&mut rng).unwrap(),
        ));
        private
            .requests
            .push(Accepted::new(Position(1), device.request()));
        let permit =
            account_build::check_bootstrap(&account_writer, &device, &public, &private).unwrap();
        let account = account_build::account_root(
            &account_writer,
            &device,
            &permit,
            RootAuthority::App,
            &mut rng,
        )
        .unwrap();
        public.roots.push(Accepted::new(Position(2), account.root));
        public
            .account_keys
            .push(Accepted::new(Position(2), account.account_key));
        private
            .identities
            .push(Accepted::new(Position(2), account.identity));

        let through = Position(4 + DEPTH as u64);
        public.through = through;
        private.through = through;
        let accounts =
            AccountDirectory::new(std::slice::from_ref(&public), &domain, &registry, through)
                .unwrap();
        let replay = accounts.replay(alice).unwrap();
        let state = replay.current().unwrap().unwrap();
        let private = verify_private(replay, &state, &private).unwrap();
        let evidence = AccountKeyEvidence::new(replay, &state, &private).unwrap();
        let account_key = evidence
            .acquire(&device.id, std::slice::from_ref(&device.sealing))
            .unwrap();

        let address = SpaceAddress::new(
            "5c0e1d2a-3b4c-7d5e-8f60-718293a4b5c6",
            "018f2e3d-4c5b-7a69-8877-665544332211",
        )
        .unwrap();
        let writer = SpaceWriter {
            suite,
            registry: &registry,
            domain: &domain,
            account_id: alice,
        };
        let author = Author::new(&accounts, alice, &account_key, &device).unwrap();
        let root = space_build::space_root(&writer, &address, &author, &mut rng).unwrap();
        let mut ledger = SpaceLedger::whole_space(address.clone(), through);
        ledger.roots.push(Accepted::new(Position(3), root.root));
        let mut chain = SpaceChain::replay(&ledger, &accounts).unwrap().unwrap();
        let mut newest_key = root.key;
        let mut held = SpaceKeys::new(&chain);
        for depth in 1..=DEPTH + 1 {
            assert_eq!(
                held.authenticate(&chain, &registry, &chain.last().epoch_id, &newest_key)
                    .unwrap(),
                KeyCheck::Accepted,
            );
            let rotation =
                space_build::rotate(&writer, &chain, &held, &author, &[], &mut rng).unwrap();
            newest_key = rotation.key;
            let successor = Accepted::new(Position(3 + depth as u64), rotation.successor);
            ledger.successors.push(successor.clone());
            chain.versions.push(SpaceVersion {
                epoch_id: successor.row.epoch_id.clone(),
                position: successor.position,
                successor: Some(successor),
            });
        }

        // Verified at the cut before the last rotation.
        let earlier = Position(3 + DEPTH as u64);
        let mut verified_read = ledger.clone();
        verified_read.through = earlier;
        verified_read.successors.pop();
        let mut verified_public = public.before(through);
        verified_public.through = earlier;
        let verified_accounts = AccountDirectory::new(
            std::slice::from_ref(&verified_public),
            &domain,
            &registry,
            earlier,
        )
        .unwrap();
        let verified = SpaceChain::replay(&verified_read, &verified_accounts)
            .unwrap()
            .unwrap()
            .verified_prefix(DEPTH)
            .unwrap();

        AUTHOR_CHECKS.set(0);
        let full = SpaceChain::replay(&ledger, &accounts).unwrap().unwrap();
        let replay_checks = AUTHOR_CHECKS.get();

        let mut suffix =
            SpaceLedger::whole_space(address, through).successors_from(verified.tip_id());
        suffix.roots = ledger.roots.clone();
        suffix.successors = ledger.successors[DEPTH - 1..].to_vec();
        AUTHOR_CHECKS.set(0);
        let resumed = SpaceChain::resume(&verified, &suffix, &accounts).unwrap();
        let resume_checks = AUTHOR_CHECKS.get();

        assert_eq!(resumed, Resumed::Chain(Box::new(full)));
        assert_eq!(suffix.successors.len(), 2, "rows read past the root");
        assert_eq!(
            (replay_checks, resume_checks),
            (DEPTH + 2, 1),
            "author checks in a full replay and in a resume"
        );
    }

    /// Alice authenticates a held key and acquires it from her account
    /// envelope after 100 rotations. Both walks recover every key with
    /// one epoch lookup per history link. The public results expose the
    /// recovered keys, so count lookups here to catch repeated scans.
    #[test]
    fn space_key_authentication_and_acquisition_look_up_each_link_once() {
        const DEPTH: usize = 100;
        let alice = "a11ce000-0000-5000-8000-00000000a11c";
        let domain = AppDomain::new("0f8e3a4c-1d2b-4c5d-8e6f-7a8b9c0d1e2f", None).unwrap();
        let registry = Registry::builtin();
        let suite = registry.select(&MechanismConfig::default()).unwrap();
        let mut rng = OsRandom;
        let device =
            LocalDevice::generate(&suite, &registry, &domain.account(alice).unwrap(), &mut rng)
                .unwrap();
        let account_writer = AccountWriter {
            account_secret_root_id: None,
            suite,
            registry: &registry,
            domain: &domain,
            account_id: alice,
        };
        let mut public = PublicAccountLedger::new(alice, Position(1));
        let mut private = PrivateAccountLedger::new(Position(1));
        public.keys.push(Accepted::new(
            Position(1),
            device.keys_row(&mut rng).unwrap(),
        ));
        private
            .requests
            .push(Accepted::new(Position(1), device.request()));
        let permit =
            account_build::check_bootstrap(&account_writer, &device, &public, &private).unwrap();
        let account = account_build::account_root(
            &account_writer,
            &device,
            &permit,
            RootAuthority::App,
            &mut rng,
        )
        .unwrap();
        public.roots.push(Accepted::new(Position(2), account.root));
        public
            .account_keys
            .push(Accepted::new(Position(2), account.account_key));
        private
            .identities
            .push(Accepted::new(Position(2), account.identity));

        let through = Position(3 + DEPTH as u64);
        public.through = through;
        private.through = through;
        let accounts =
            AccountDirectory::new(std::slice::from_ref(&public), &domain, &registry, through)
                .unwrap();
        let replay = accounts.replay(alice).unwrap();
        let state = replay.current().unwrap().unwrap();
        let private = verify_private(replay, &state, &private).unwrap();
        let evidence = AccountKeyEvidence::new(replay, &state, &private).unwrap();
        let account_key = evidence
            .acquire(&device.id, std::slice::from_ref(&device.sealing))
            .unwrap();
        let own = evidence.epoch_keys(&account_key).unwrap();

        let address = SpaceAddress::new(
            "5c0e1d2a-3b4c-7d5e-8f60-718293a4b5c6",
            "018f2e3d-4c5b-7a69-8877-665544332211",
        )
        .unwrap();
        let writer = SpaceWriter {
            suite,
            registry: &registry,
            domain: &domain,
            account_id: alice,
        };
        let author = Author::new(&accounts, alice, &account_key, &device).unwrap();
        let root = space_build::space_root(&writer, &address, &author, &mut rng).unwrap();
        let mut ledger = SpaceLedger::whole_space(address, through);
        ledger.roots.push(Accepted::new(Position(3), root.root));
        let mut chain = SpaceChain::replay(&ledger, &accounts).unwrap().unwrap();
        let mut newest_key = root.key;
        let mut held = SpaceKeys::new(&chain);
        for depth in 1..=DEPTH {
            assert_eq!(
                held.authenticate(&chain, &registry, &chain.last().epoch_id, &newest_key)
                    .unwrap(),
                KeyCheck::Accepted,
            );
            let rotation =
                space_build::rotate(&writer, &chain, &held, &author, &[], &mut rng).unwrap();
            newest_key = rotation.key;
            let successor = Accepted::new(Position(3 + depth as u64), rotation.successor);
            ledger.successors.push(successor.clone());
            chain.versions.push(SpaceVersion {
                epoch_id: successor.row.epoch_id.clone(),
                position: successor.position,
                successor: Some(successor),
            });
        }
        let chain = SpaceChain::replay(&ledger, &accounts).unwrap().unwrap();
        assert_eq!(chain.current_depth().unwrap(), DEPTH);

        let mut authenticated = SpaceKeys::new(&chain);
        HISTORY_EPOCH_PROBES.set(0);
        assert_eq!(
            authenticated
                .authenticate(&chain, &registry, &chain.last().epoch_id, &newest_key)
                .unwrap(),
            KeyCheck::Accepted,
        );
        let authentication_probes = HISTORY_EPOCH_PROBES.get();

        HISTORY_EPOCH_PROBES.set(0);
        let acquired = acquire(&chain, &ledger, &accounts, &own).unwrap();
        let acquisition_probes = HISTORY_EPOCH_PROBES.get();

        assert!(authenticated.depths().eq(0..=DEPTH));
        assert!(acquired.keys.depths().eq(0..=DEPTH));
        assert_eq!(
            (authentication_probes, acquisition_probes),
            (DEPTH, DEPTH),
            "epoch probes during held-key authentication and envelope acquisition",
        );
    }
}
