//! The space keys a device holds (`E2EE_PROTOCOL.md` §4.2, §5.2, §5.4,
//! §6.2), and the choices made over them.
//!
//! Keys are held per **space root**, not per address (§6.1): the key of a
//! refused or lost creation and the keys of the address's real root are
//! kept side by side. Each [`HeldSpace`] stores its root and the successors
//! up to its deepest held key (its lineage) and one key per held depth.
//! The root key of this device's own creation carries a [`KeyMark`]:
//! `unpublished` until the creation is accepted as the space's root,
//! `refused` for good once it is not (§3.2, §5.4).
//!
//! - A write uses the held key of greatest depth that is not `refused`, of
//!   one root only: the root of the chain the device read, or before any
//!   read the one root it holds such keys of (§5.2, §5.4).
//! - A read uses any held key of the epoch its cell names, of any mark
//!   (§4.2, §3.2): a refused key always opens the cells this device wrote
//!   under it. Only a key of the address's own root (the root of the chain
//!   the device last read, or before any read a key that is not `refused`)
//!   decides that a cell is invalid, or counts as holding its version.
//! - What an acquisition shows about a version a read needs settles into a
//!   data error (§4.2, §4.3); an epoch the acquisition shows is not in the
//!   space's chain is remembered until the chain the device knows advances
//!   ([`KnownChain`]).

use std::collections::{BTreeMap, BTreeSet};

use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use crate::registry::Registry;

use super::super::domain::{AccountDomain, AppDomain};
use super::super::error::{ProtocolError, ProtocolResult, UnsupportedCapability};
use super::super::json;
use super::super::records::space::{SpaceAddress, SpaceRoot, SpaceScope, SpaceSuccessor};
use super::super::space::build::RootRecords;
use super::super::space::keys::{Outcome, marker};
use super::super::space::{SpaceChain, SpaceKeys};
use super::DataError;

/// The state of one held key (§5.4, §6.2).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum KeyMark {
    /// Acquired from the space's chain, or this device's creation accepted
    /// as the space's root.
    Published,
    /// This device's creation, not yet accepted as the space's root. Carries
    /// the creation's durable transaction identity, by which it is
    /// reconciled after a restart.
    Unpublished { transaction: String },
    /// This device's creation, refused, failed, cancelled or lost to
    /// another root. Kept for good; never used for a new write (§3.2).
    Refused,
}

/// What became of the transaction that carried this device's space root
/// (§3.2, §5.4), as the runtime knows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CreationFate {
    /// The transaction was accepted.
    Accepted,
    /// The root was refused, its transaction failed otherwise (at Local or
    /// Global), or it was cancelled before possible submission.
    NotAccepted,
    /// Pending, or of unknown outcome.
    Undecided,
    /// After a restart, the store does not know the transaction identity.
    UnknownToStore,
}

#[derive(Clone)]
pub(crate) struct HeldEntry {
    pub(crate) key: Zeroizing<[u8; 32]>,
    pub(crate) mark: KeyMark,
}

/// The keys this device holds under one space root, with the root and the
/// successors up to the deepest of them (§6.2). Built only from an
/// authenticated acquisition ([`HeldSpace::from_acquisition`]), this
/// device's own creation ([`HeldSpace::from_creation`]) or held-key records
/// that pass their load-time checks and the keys their `history` links open
/// ([`super::store`]), so every key passed its version's marker. Keys are cleared on drop and never printed; a
/// clone holds its own copies, cleared on its own drop.
#[derive(Clone)]
pub struct HeldSpace {
    pub(crate) application: AccountDomain,
    pub(crate) scope: SpaceScope,
    pub(crate) root: SpaceRoot,
    pub(crate) successors: Vec<SpaceSuccessor>,
    pub(crate) keys: BTreeMap<usize, HeldEntry>,
    /// The inclusive depth of the published prefix checked on reopen.
    pub(super) verified_through: Option<usize>,
}

impl core::fmt::Debug for HeldSpace {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("HeldSpace")
            .field("scope", &self.scope)
            .field(
                "held",
                &self
                    .keys
                    .iter()
                    .map(|(depth, entry)| (depth, &entry.mark))
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl HeldSpace {
    /// Whether sealing either space would store the same lineage, keys and
    /// verification marker.
    pub fn same_stored_state(&self, other: &Self) -> bool {
        self.application == other.application
            && self.scope == other.scope
            && self.root == other.root
            && self.successors == other.successors
            && self.verified_through == other.verified_through
            && self.keys.len() == other.keys.len()
            && self
                .keys
                .iter()
                .zip(&other.keys)
                .all(|((depth, a), (other_depth, b))| {
                    depth == other_depth && a.mark == b.mark && bool::from(a.key.ct_eq(&*b.key))
                })
    }

    /// The keys of an acquisition (§3.3, §4.2: every key it accepted,
    /// earlier versions included, becomes a held key), with the lineage of
    /// `chain` up to the deepest of them. `keys` must have been
    /// authenticated against `chain`. `None` when it holds no key.
    pub fn from_acquisition(chain: &SpaceChain, keys: &SpaceKeys) -> ProtocolResult<Option<Self>> {
        keys.check_chain(chain)?;
        let Some(deepest) = keys.depths().last() else {
            return Ok(None);
        };
        let (root, successors) = chain
            .lineage(deepest)
            .ok_or(ProtocolError::InconsistentEvidence)?;
        let mut held = BTreeMap::new();
        for depth in keys.depths() {
            let epoch_id = &chain.versions[depth].epoch_id;
            let key = keys
                .key(epoch_id)
                .ok_or(ProtocolError::InconsistentEvidence)?;
            held.insert(
                depth,
                HeldEntry {
                    key: Zeroizing::new(*key),
                    mark: KeyMark::Published,
                },
            );
        }
        Ok(Some(Self {
            application: chain.application.clone(),
            scope: chain.scope.clone(),
            root: root.clone(),
            successors: successors.into_iter().cloned().collect(),
            keys: held,
            verified_through: None,
        }))
    }

    /// This device's new root and its key `K₀`, held `unpublished` with the
    /// creation's durable transaction identity before the transaction
    /// commits (§5.4). The key must pass the root's marker.
    pub fn from_creation(
        registry: &Registry,
        domain: &AppDomain,
        records: &RootRecords,
        transaction: &str,
    ) -> ProtocolResult<Self> {
        let root = &records.root;
        root.validate()?;
        if transaction.is_empty() {
            return Err(ProtocolError::InvalidRecord("empty creation transaction"));
        }
        let application = domain.account(&root.creator_account_id)?;
        let scope = root.scope()?;
        match marker(registry, &records.key, &application, &scope, root, None)? {
            Outcome::Ok(()) => {}
            Outcome::Invalid | Outcome::Unsupported => {
                return Err(ProtocolError::InvalidRecord("key fails its root's marker"));
            }
        }
        Ok(Self {
            application,
            scope,
            root: root.clone(),
            successors: Vec::new(),
            keys: BTreeMap::from([(
                0,
                HeldEntry {
                    key: Zeroizing::new(*records.key),
                    mark: KeyMark::Unpublished {
                        transaction: transaction.to_owned(),
                    },
                },
            )]),
            verified_through: None,
        })
    }

    pub fn root_id(&self) -> &str {
        &self.root.id
    }

    pub fn address(&self) -> &SpaceAddress {
        &self.scope.address
    }

    pub fn scope(&self) -> &SpaceScope {
        &self.scope
    }

    pub fn root(&self) -> &SpaceRoot {
        &self.root
    }

    /// The successors from the root onwards, in chain order, as far as the
    /// deepest held key at least.
    pub fn successors(&self) -> &[SpaceSuccessor] {
        &self.successors
    }

    /// The domain of the root's creator, in which the space's records are
    /// wrapped and sealed.
    pub fn application(&self) -> &AccountDomain {
        &self.application
    }

    /// The epoch at `depth` of the lineage (the root's at depth 0).
    pub fn epoch_at(&self, depth: usize) -> Option<&str> {
        match depth {
            0 => Some(&self.root.epoch_id),
            _ => self
                .successors
                .get(depth - 1)
                .map(|successor| successor.epoch_id.as_str()),
        }
    }

    pub fn depth_of(&self, epoch_id: &str) -> Option<usize> {
        if self.root.epoch_id == epoch_id {
            return Some(0);
        }
        let position = self
            .successors
            .iter()
            .position(|successor| successor.epoch_id == epoch_id);
        #[cfg(test)]
        super::store::EPOCHS_VISITED.set(
            super::store::EPOCHS_VISITED.get()
                + position.map_or(self.successors.len(), |at| at + 1),
        );
        position.map(|index| index + 1)
    }

    /// The held depths, ascending, with their marks.
    /// Whether the space holds no key entries, including refused keys.
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    pub fn held(&self) -> impl Iterator<Item = (usize, &KeyMark)> {
        self.keys.iter().map(|(depth, entry)| (*depth, &entry.mark))
    }

    pub fn mark(&self, depth: usize) -> Option<&KeyMark> {
        self.keys.get(&depth).map(|entry| &entry.mark)
    }

    pub(crate) fn key_at(&self, depth: usize) -> Option<&[u8; 32]> {
        self.keys.get(&depth).map(|entry| &*entry.key)
    }

    /// The consecutive published run from the shallowest held key: a
    /// member who joined after rotations holds nothing below it, and a key
    /// found there later lowers the depth (`keep_entry`).
    pub(super) fn published_run(&self) -> Option<usize> {
        let first = self.held().next().map(|(depth, _)| depth)?;
        self.held()
            .enumerate()
            .take_while(|(offset, (depth, mark))| {
                first + *offset == *depth && **mark == KeyMark::Published
            })
            .last()
            .map(|(_, (depth, _))| depth)
    }

    /// Marks the space checked through its published run, the depth its
    /// stored document is then authenticated through
    /// ([`super::store`]'s `seal_stored_document`), as a load that checked
    /// every record does. Only for a space whose every key passed its
    /// checks on this device: its own creation, or records checked on
    /// load or acquisition, as every key a held space holds does.
    pub fn mark_checked(&mut self) {
        self.verified_through = self.published_run();
    }

    /// Whether the space is marked checked: its stored document is
    /// authenticated.
    pub fn is_checked(&self) -> bool {
        self.verified_through.is_some()
    }

    /// Forgets that the space was checked: its stored document is sealed
    /// without its authenticator, and its next load checks every record.
    pub fn clear_checked(&mut self) {
        self.verified_through = None;
    }

    pub(super) fn keep_entry(&mut self, depth: usize, entry: HeldEntry) {
        if self.mark(depth) != Some(&KeyMark::Refused) {
            if let Some(verified) = self.verified_through {
                if self
                    .keys
                    .last_key_value()
                    .is_some_and(|(&last, _)| depth > last + 1)
                {
                    self.verified_through = None;
                } else if depth <= verified
                    && self
                        .keys
                        .get(&depth)
                        .is_none_or(|held| held.key != entry.key || held.mark != entry.mark)
                {
                    self.verified_through = depth.checked_sub(1);
                }
            }
            self.keys.insert(depth, entry);
        }
    }

    /// Keeps `other`, a later holding of the same root: the longer lineage
    /// is kept (one must extend the other), and each of its keys replaces
    /// the record of the same epoch (§6.2), except that a `refused` mark is
    /// final (§3.2): a refused key never becomes usable for writes again.
    pub fn keep(&mut self, other: HeldSpace) -> ProtocolResult<()> {
        if other.root != self.root {
            return Err(ProtocolError::InconsistentEvidence);
        }
        let (short, long) = if other.successors.len() > self.successors.len() {
            (&self.successors, &other.successors)
        } else {
            (&other.successors, &self.successors)
        };
        if long[..short.len()] != short[..] {
            return Err(ProtocolError::InconsistentEvidence);
        }
        if other.successors.len() > self.successors.len() {
            self.successors = other.successors;
        }
        for (depth, entry) in other.keys {
            self.keep_entry(depth, entry);
        }
        Ok(())
    }

    /// Applies a creation's outcome to the `unpublished` keys of this root
    /// (§5.4). `space_root_id` is the root of the space's chain at a read
    /// that includes the transaction's outcome, if a valid root is readable.
    ///
    /// - Accepted, or unknown to the store after a restart: the mark is
    ///   cleared when this is the space's root, and set to `refused` when
    ///   another root is; with no valid root readable it is kept.
    /// - Not accepted: `refused`.
    /// - Pending or unknown: kept.
    ///
    /// Published and refused keys are never changed.
    pub fn settle(&mut self, fate: CreationFate, space_root_id: Option<&str>) {
        let next = match (fate, space_root_id) {
            (CreationFate::NotAccepted, _) => KeyMark::Refused,
            (CreationFate::Undecided, _) | (_, None) => return,
            (_, Some(root_id)) if root_id == self.root.id => KeyMark::Published,
            (_, Some(_)) => KeyMark::Refused,
        };
        for (&depth, entry) in &mut self.keys {
            if matches!(entry.mark, KeyMark::Unpublished { .. }) {
                if self
                    .verified_through
                    .is_some_and(|verified| depth <= verified)
                {
                    self.verified_through = depth.checked_sub(1);
                }
                entry.mark = next.clone();
            }
        }
    }
}

/// The key a write uses (§5.2): a held key of the row's space.
#[derive(Clone, Copy)]
pub struct WriteKey<'k> {
    pub(crate) space: &'k HeldSpace,
    pub(crate) depth: usize,
}

impl core::fmt::Debug for WriteKey<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("WriteKey")
            .field("scope", &self.space.scope)
            .field("depth", &self.depth)
            .finish()
    }
}

impl<'k> WriteKey<'k> {
    pub fn address(&self) -> &'k SpaceAddress {
        self.space.address()
    }

    pub fn root_id(&self) -> &'k str {
        self.space.root_id()
    }

    pub fn epoch_id(&self) -> &'k str {
        self.space
            .epoch_at(self.depth)
            .expect("a held depth is in the lineage")
    }

    pub fn depth(&self) -> usize {
        self.depth
    }

    pub fn mark(&self) -> &'k KeyMark {
        &self.space.keys[&self.depth].mark
    }

    pub(crate) fn key(&self) -> &'k [u8; 32] {
        &self.space.keys[&self.depth].key
    }
}

/// What a write to a space can do with the keys held (§5.1, §5.2, §3.2).
#[derive(Debug, Clone, Copy)]
pub enum WriteChoice<'k> {
    /// Seal under this key.
    Key(WriteKey<'k>),
    /// No usable key: the runtime acquires one, or prepares the space's
    /// root, and the write is staged again (H2 `NeedsKey`).
    NeedsKey,
    /// The space has no known valid root and this device's creation of it
    /// was refused while the client runs: the write fails `space-pending`
    /// without staging a root.
    SpacePending,
    /// Keys of more than one root of the address are held and not
    /// `refused`, and this session has read no chain of it, so the device
    /// cannot tell which root is the space's (the chain read is kept in
    /// memory only). The runtime reads the space's chain
    /// ([`HeldKeys::observe_chain`]) and stages the write again at once;
    /// when it cannot read it (offline), the write is reported
    /// `space-pending` without staging a root.
    NeedsChainRead,
}

/// The space's chain as the device last read it, for one address: which
/// epochs it has, and which epochs an acquisition showed are not in it
/// (§4.2). A cell of such an epoch is `invalid-ciphertext` without
/// acquiring again, until the chain the device knows advances.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KnownChain {
    root_id: String,
    epochs: Vec<String>,
    /// The capability the chain is unresolved for, past its last version.
    unresolved: Option<UnsupportedCapability>,
    absent: BTreeSet<String>,
}

impl KnownChain {
    pub fn epochs(&self) -> &[String] {
        &self.epochs
    }

    pub fn root_id(&self) -> &str {
        &self.root_id
    }

    /// Whether an acquisition showed that `epoch_id` is not in the chain
    /// the device still knows.
    pub fn is_absent(&self, epoch_id: &str) -> bool {
        self.absent.contains(epoch_id)
    }

    /// Takes a read of the chain. The cut a read claims is not trusted
    /// (the server gives it); what the read shows decides. It replaces the
    /// known chain, forgetting the epochs remembered as absent, when it
    /// names another root; when its versions are not a prefix of the known
    /// ones (it extends them, or forks from them where both have a
    /// version); or when it is unresolved and does not show exactly the
    /// known versions already unresolved there: an unresolved read cannot
    /// confirm absence past its unresolved point. Any other read (a prefix
    /// of the known versions that is resolved, or the same read again) is
    /// older or shows less, and changes nothing. Honest reads only ever
    /// extend the chain or become unresolved at its end.
    fn observe(&mut self, chain: &SpaceChain) {
        let epochs: Vec<String> = chain
            .versions
            .iter()
            .map(|version| version.epoch_id.clone())
            .collect();
        let other_root = self.root_id != chain.root.row.id;
        let not_prefix = !self.epochs.starts_with(&epochs);
        let same_unresolved = epochs == self.epochs && self.unresolved.is_some();
        let unresolved = chain.unresolved.is_some() && !same_unresolved;
        if other_root || not_prefix || unresolved {
            self.root_id = chain.root.row.id.clone();
            self.epochs = epochs;
            self.unresolved = chain
                .unresolved
                .as_ref()
                .map(|unresolved| unresolved.capability);
            self.absent.clear();
        }
    }
}

/// What an acquisition showed about a version a read needs (§4.2, §4.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingKey {
    /// The device now holds the version: open the cell again.
    Held,
    /// Report the cell (`invalid-ciphertext`, `key-unavailable`) or the
    /// space (`key-pending`, `space-pending`).
    Report(DataError),
    /// The chain is unresolved before the version, for a capability this
    /// client lacks (§3.3): the cell is neither invalid nor known to be
    /// pending.
    Unresolved(UnsupportedCapability),
}

/// Every key this device holds, across spaces, with the chain it last read
/// for each address. The runtime builds it from its held-key documents and
/// acquisitions and keeps it in memory.
#[derive(Debug, Default)]
pub struct HeldKeys {
    spaces: Vec<HeldSpace>,
    known: BTreeMap<SpaceAddress, KnownChain>,
    /// The roots this run waits for no longer ([`Self::give_up_for_now`]).
    given_up: BTreeSet<String>,
    /// Keys that only open cells ([`Self::open_with`]).
    reading: Vec<HeldSpace>,
}

impl HeldKeys {
    pub fn new() -> Self {
        Self::default()
    }

    /// Holds `space`, keeping it with what is already held under the same
    /// root ([`HeldSpace::keep`]).
    pub fn hold(&mut self, space: HeldSpace) -> ProtocolResult<()> {
        match self
            .spaces
            .iter_mut()
            .find(|held| held.root.id == space.root.id)
        {
            Some(held) => held.keep(space),
            None => {
                self.spaces.push(space);
                Ok(())
            }
        }
    }

    pub fn spaces(&self) -> &[HeldSpace] {
        &self.spaces
    }

    /// Opens cells with the keys of `space` while this run lasts, without
    /// holding them: its root does not count yet (§3.2), so nothing else
    /// takes them for the space's. Whether that is new.
    pub fn open_with(&mut self, space: HeldSpace) -> bool {
        let known = |held: &HeldSpace| held.root.id == space.root.id;
        if self.spaces.iter().chain(&self.reading).any(known) {
            return false;
        }
        self.reading.push(space);
        true
    }

    /// The roots whose keys open cells of `address`, in root ID order: those
    /// held, then those that only open cells.
    fn opening<'s>(&'s self, address: &SpaceAddress) -> Vec<&'s HeldSpace> {
        let mut roots = self.roots_of(address);
        let only =
            |space: &&HeldSpace| space.address() == address && self.space(&space.root.id).is_none();
        roots.extend(self.reading.iter().filter(only));
        roots
    }

    /// Sets the checked depth of the held space of `stored`'s root to
    /// `stored`'s, after `stored` was saved as it is.
    pub fn set_checked_as(&mut self, stored: &HeldSpace) {
        if let Some(space) = self
            .spaces
            .iter_mut()
            .find(|space| space.root.id == stored.root.id)
        {
            space.verified_through = stored.verified_through;
        }
    }

    /// Discards reopen verification after an account lifecycle change.
    pub fn clear_verified_history(&mut self) {
        for space in &mut self.spaces {
            space.verified_through = None;
        }
    }

    /// Takes no write under the `unpublished` key of `root_id` while this run
    /// lasts, unless the space's chain turns out to have that root. Its mark
    /// stays: only the authority's answer changes it (§5.4).
    pub fn give_up_for_now(&mut self, root_id: &str) {
        self.given_up.insert(root_id.to_owned());
    }

    /// A commit of `root_id` turned up after all: its key counts again.
    pub fn expect_again(&mut self, root_id: &str) {
        self.given_up.remove(root_id);
    }

    /// Whether the key of `space` is unsettled and was given up for now.
    pub fn is_given_up(&self, space: &HeldSpace) -> bool {
        self.given_up.contains(&space.root.id)
            && matches!(space.mark(0), Some(KeyMark::Unpublished { .. }))
    }

    pub fn space(&self, root_id: &str) -> Option<&HeldSpace> {
        self.spaces.iter().find(|space| space.root.id == root_id)
    }

    /// The roots held for `address`, in root ID order.
    pub fn roots_of<'s>(&'s self, address: &SpaceAddress) -> Vec<&'s HeldSpace> {
        let mut roots: Vec<_> = self
            .spaces
            .iter()
            .filter(|space| space.address() == address)
            .collect();
        roots.sort_by(|a, b| json::utf16_cmp(&a.root.id, &b.root.id));
        roots
    }

    /// Whether this device holds an `unpublished` key for `address`: while
    /// it does, it stages no second root for the space (§5.4).
    pub fn holds_unpublished(&self, address: &SpaceAddress) -> bool {
        self.roots_of(address).iter().any(|space| {
            space
                .held()
                .any(|(_, mark)| matches!(mark, KeyMark::Unpublished { .. }))
        })
    }

    /// The key a write to `address` uses (§5.2): the held key of greatest
    /// depth that is not `refused`, of one root. Once the device has read
    /// the address's chain, that is the chain's root: a creation that lost
    /// to it never takes a write. Before a read, keys of more than one root
    /// that are not `refused` take no write (the chain read is kept in
    /// memory only, so this holds after a restart until a read): the chain
    /// must be read first ([`WriteChoice::NeedsChainRead`]). Keys of one
    /// root alone write without a read; one given up for now does not count.
    /// Otherwise, with no key, the write fails
    /// `space-pending` when `creation_refused` (this device's creation of
    /// the space was refused while the client runs, §3.2) and no valid
    /// root of the address is known, and needs a key when not.
    pub fn write_key<'k>(
        &'k self,
        address: &SpaceAddress,
        creation_refused: bool,
    ) -> WriteChoice<'k> {
        let writable = |space: &&HeldSpace| space.held().any(|(_, mark)| *mark != KeyMark::Refused);
        let mut roots = self.roots_of(address).into_iter().filter(writable);
        let space = match self.known.get(address) {
            Some(known) => roots.find(|space| space.root.id == known.root_id),
            None => {
                let mut roots = roots.filter(|space| !self.is_given_up(space));
                let first = roots.next();
                if roots.next().is_some() {
                    return WriteChoice::NeedsChainRead;
                }
                first
            }
        };
        let best = space.and_then(|space| {
            let depth = space
                .held()
                .filter(|(_, mark)| **mark != KeyMark::Refused)
                .map(|(depth, _)| depth)
                .max()?;
            Some(WriteKey { space, depth })
        });
        match best {
            Some(key) => WriteChoice::Key(key),
            None if creation_refused && !self.known.contains_key(address) => {
                WriteChoice::SpacePending
            }
            None => WriteChoice::NeedsKey,
        }
    }

    /// One of several `unpublished` keys of `address`, if it has no other: a
    /// write sealed under it stays on this device until it is known which one
    /// counts, and is sealed again if that is another (§5.4).
    pub fn undecided_key<'k>(&'k self, address: &SpaceAddress) -> Option<WriteKey<'k>> {
        let live = |space: &&HeldSpace| {
            space.mark(0) != Some(&KeyMark::Refused) && !self.is_given_up(space)
        };
        let mut roots = self.roots_of(address).into_iter().filter(live).peekable();
        let space = *roots.peek()?;
        roots
            .all(|space| matches!(space.mark(0), Some(KeyMark::Unpublished { .. })))
            .then_some(WriteKey { space, depth: 0 })
    }

    /// A key of a creation of `address` that was refused or lost: a write
    /// sealed under it stays on this device until it is sealed again under
    /// the space's own key (§5.4).
    pub fn refused_key<'k>(&'k self, address: &SpaceAddress) -> Option<WriteKey<'k>> {
        self.roots_of(address)
            .into_iter()
            .find(|space| space.mark(0) == Some(&KeyMark::Refused))
            .map(|space| WriteKey { space, depth: 0 })
    }

    /// Whether the held key of `space` at `depth` is a key of its address's
    /// own root, which alone may decide that a cell is invalid and counts as
    /// holding the version (§4.2, §4.3): once the device has read the
    /// address's chain, a key of that chain's root; before, any key not
    /// `refused`. A key of another root may still open a cell this device
    /// wrote under it.
    fn decides(&self, space: &HeldSpace, depth: usize) -> bool {
        match self.known.get(space.address()) {
            Some(known) => known.root_id == space.root.id,
            None => space.mark(depth) != Some(&KeyMark::Refused),
        }
    }

    /// The keys of `epoch_id` that open cells of `address`, held ones first, each
    /// with whether it decides a cell ([`Self::decides`]): any mark opens a
    /// cell (§4.2). Normally one; two roots of one address may name the
    /// same epoch, and only the right key authenticates.
    pub(crate) fn keys_of<'k>(
        &'k self,
        address: &SpaceAddress,
        epoch_id: &str,
    ) -> Vec<(&'k HeldSpace, &'k [u8; 32], bool)> {
        self.opening(address)
            .into_iter()
            .filter_map(|space| {
                let depth = space.depth_of(epoch_id)?;
                let decides = self.space(&space.root.id).is_some() && self.decides(space, depth);
                Some((space, space.key_at(depth)?, decides))
            })
            .collect()
    }

    /// The held keys of `epoch_id` under every other address, by address
    /// then root ID: a cell of a row that moved between spaces may be
    /// sealed under one of them (protocol §4.3, `stale-space`).
    pub(crate) fn keys_elsewhere<'k>(
        &'k self,
        address: &SpaceAddress,
        epoch_id: &str,
    ) -> Vec<(&'k HeldSpace, &'k [u8; 32])> {
        let mut found: Vec<_> = self
            .spaces
            .iter()
            .filter(|space| space.address() != address)
            .filter_map(|space| {
                let depth = space.depth_of(epoch_id)?;
                Some((space, space.key_at(depth)?))
            })
            .collect();
        found.sort_by(|a, b| {
            a.0.address()
                .cmp(b.0.address())
                .then_with(|| json::utf16_cmp(&a.0.root.id, &b.0.root.id))
        });
        found
    }

    /// Every held version of `address`, of any mark, as `(epoch, key)` in
    /// root ID then depth order: an equality query computes one token per
    /// held version (§4.5).
    pub(crate) fn versions_of<'k>(
        &'k self,
        address: &SpaceAddress,
    ) -> Vec<(&'k str, &'k [u8; 32])> {
        self.opening(address)
            .into_iter()
            .flat_map(|space| {
                space.keys.iter().map(move |(depth, entry)| {
                    (
                        space
                            .epoch_at(*depth)
                            .expect("a held depth is in the lineage"),
                        &*entry.key,
                    )
                })
            })
            .collect()
    }

    /// Whether this device holds the key of `epoch_id` of the address's own
    /// root ([`Self::decides`]): a key of another root that names the same
    /// epoch is not that version's key, and does not stop its acquisition.
    pub fn holds(&self, address: &SpaceAddress, epoch_id: &str) -> bool {
        self.roots_of(address).iter().any(|space| {
            space
                .depth_of(epoch_id)
                .is_some_and(|depth| space.keys.contains_key(&depth) && self.decides(space, depth))
        })
    }

    /// The root of `address`: that of the chain last read, or before a read
    /// the only one this device holds a key of that the authority accepted.
    pub fn root_of(&self, address: &SpaceAddress) -> Option<&str> {
        if let Some(known) = self.known.get(address) {
            return Some(&known.root_id);
        }
        let accepted =
            |space: &&HeldSpace| space.held().any(|(_, mark)| *mark == KeyMark::Published);
        let mut roots = self.roots_of(address).into_iter().filter(accepted);
        let root = roots.next()?;
        roots.next().is_none().then_some(root.root_id())
    }

    /// The newest key of [`Self::root_of`] `address`, for a write that cannot
    /// read the chain now: what is sealed under it stays on this device until
    /// the authority answered (§5.4).
    pub fn accepted_key<'k>(&'k self, address: &SpaceAddress) -> Option<WriteKey<'k>> {
        let space = self.space(self.root_of(address)?)?;
        let live = space.held().filter(|(_, mark)| **mark != KeyMark::Refused);
        let depth = live.map(|(depth, _)| depth).max()?;
        Some(WriteKey { space, depth })
    }

    /// The chain last read for `address`, if any.
    pub fn known(&self, address: &SpaceAddress) -> Option<&KnownChain> {
        self.known.get(address)
    }

    /// Takes a read of `chain`: a later version, or another root, forgets
    /// the epochs remembered as absent (§4.2).
    pub fn observe_chain(&mut self, chain: &SpaceChain) {
        self.known
            .entry(chain.address().clone())
            .or_default()
            .observe(chain);
    }

    /// Whether a query's result may miss rows of `address`: the chain the
    /// device last read has a version it does not hold (§4.5,
    /// "Completeness").
    pub fn incomplete(&self, address: &SpaceAddress) -> bool {
        self.known.get(address).is_some_and(|known| {
            known
                .epochs
                .iter()
                .any(|epoch_id| !self.holds(address, epoch_id))
        })
    }

    /// Settles a read's missing version `epoch_id` of `address` after the
    /// acquisition it triggered (§4.2, §4.3). `chain` is the space's chain
    /// at the acquisition's read (`None`: no valid root), and `member`
    /// whether the account has a member row for the space.
    ///
    /// - Held now: open again.
    /// - Not in the chain the device knows after taking `chain` (an older
    ///   read never replaces it): `invalid-ciphertext`, remembered until
    ///   the chain advances; an unresolved chain leaves it
    ///   [`MissingKey::Unresolved`].
    /// - Otherwise, not a member: `key-unavailable`; a member with no valid
    ///   root: `space-pending`; a member awaiting a delivery: `key-pending`.
    pub fn settle_missing(
        &mut self,
        address: &SpaceAddress,
        epoch_id: &str,
        chain: Option<&SpaceChain>,
        member: bool,
    ) -> ProtocolResult<MissingKey> {
        if let Some(chain) = chain {
            if chain.address() != address {
                return Err(ProtocolError::InconsistentEvidence);
            }
            self.observe_chain(chain);
        }
        if self.holds(address, epoch_id) {
            return Ok(MissingKey::Held);
        }
        // Decided against the chain the device knows after taking this
        // read: an acquisition whose read is older than it decides nothing
        // about the chain.
        if chain.is_some() {
            let known = self.known.get_mut(address).expect("observed above");
            if !known.epochs.iter().any(|known| known == epoch_id) {
                if let Some(capability) = known.unresolved {
                    return Ok(MissingKey::Unresolved(capability));
                }
                known.absent.insert(epoch_id.to_owned());
                return Ok(MissingKey::Report(DataError::InvalidCiphertext));
            }
        }
        Ok(MissingKey::Report(if !member {
            DataError::KeyUnavailable
        } else if chain.is_none() {
            DataError::SpacePending
        } else {
            DataError::KeyPending
        }))
    }
}
