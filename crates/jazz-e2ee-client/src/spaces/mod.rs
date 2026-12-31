//! Spaces on this device (`E2EE_PROTOCOL.md` §3, §4.2, §4.3, §5.4; core
//! hooks note H2, H3, H6, H11): reading a space's rows at one cut, acquiring
//! its keys (§3.3), settling what reads could not open into the reports of
//! §4.3, and the runtime's wrappers around reads and writes that acquire
//! and retry once, as the hooks ask.
//!
//! The creation of spaces is in [`creation`], the watches in [`watch`].

mod compact;
mod creation;
mod delivery;
mod repair;
mod uploads;
mod watch;

use std::collections::{BTreeMap, BTreeSet};

use jazz::db::{Db, Error, ErrorCode};
use jazz::e2ee::{SpaceAddress as DbSpaceAddress, Unreadable, UnreadableCode};
use jazz::query::{Operand, OrderDirection, Predicate, Query, col, eq, lit, ne};
use jazz::tools::OpenTransactionId;
use jazz_e2ee::protocol::account::{AccountFloor, PublicAccountLedger};
use jazz_e2ee::protocol::content::{HeldSpace, KeyMark, MissingKey};
use jazz_e2ee::protocol::error::UnsupportedCapability;
use jazz_e2ee::protocol::records::space::{SpaceAddress, SpaceDelivery, SpaceSuccessor};
use jazz_e2ee::protocol::space::build::SpaceWriter;
use jazz_e2ee::protocol::space::chain::{InvalidSpaceRoot, select_root};
use jazz_e2ee::protocol::space::members::{CurrentVersion, DeliveryChain, ReplayedSpaceChain};
use jazz_e2ee::protocol::space::{
    AccountDirectory, SpaceChain, SpaceLedger, VerifiedPrefix, acquire,
};
use jazz_e2ee::protocol::{Accepted, Position, ProtocolError};

use crate::account::rows::{self, account_id_cell, uuid_cell};
use crate::account::{ReadTally, has_removed_devices};
use crate::client::E2eeClient;
use crate::error::ClientError;
use crate::hooks::code;
use crate::state::{Missing, Report, SettleBackoff, Shared, db_address};

pub use compact::{Compaction, SkippedRecipient};
pub use delivery::MEMBER_LIMIT;
use delivery::Rotation;
pub(crate) use delivery::{BackgroundSpace, PassOutcome, retry_delay};
pub(crate) use watch::local_members;
pub use watch::{SpaceWatch, account_watch_queries, watch_queries};

/// Reads that keep meeting concurrent writes give up after this many
/// attempts.
const ATTEMPTS: usize = 3;

/// Predecessor reads a resumed chain read makes before it reads every
/// successor instead.
const SUFFIX_STEPS: usize = 16;

/// Where this device stands with a space's keys after acquiring them
/// (protocol §3.3, §4.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SpaceKeyState {
    /// The device holds the current version's key, or its own creation's
    /// key while that creation is not accepted yet.
    Held,
    /// A member that lacks the current version: it waits for a delivery.
    KeyPending,
    /// Not a member, and the current version's key is not held.
    KeyUnavailable,
    /// The space has no valid root.
    NoRoot,
    /// The chain needs a capability this client lacks past its last
    /// resolved version (§3.3, "Unresolved history").
    Unresolved(UnsupportedCapability),
    /// The read held rows of the space this client cannot decode (a newer
    /// client's, or junk), so what it shows missing, a root, a member row,
    /// a successor, is not known to be missing: nothing is created and no
    /// key is declared unavailable (§3.3). The space is reported
    /// `unsupported-format`.
    Incomplete,
}

/// What replaying a space read gave.
pub(crate) struct Replayed {
    pub(crate) chain: Option<ReplayedSpaceChain>,
    pub(crate) held: Option<HeldSpace>,
    pub(crate) member: bool,
    pub(crate) acquisition: Option<jazz_e2ee::protocol::space::Acquisition>,
}

/// What one acquisition found.
pub(crate) struct Acquired {
    pub(crate) state: SpaceKeyState,
    pub(crate) chain: Option<ReplayedSpaceChain>,
    pub(crate) member: bool,
}

/// One space's rows and the public histories of the accounts they name, at
/// one cut.
pub(crate) struct SpaceRead {
    pub(super) chain: Option<ReplayedSpaceChain>,
    acquisition: Option<jazz_e2ee::protocol::space::Acquisition>,
    pub(crate) ledger: SpaceLedger,
    pub(crate) accounts: Vec<PublicAccountLedger>,
    /// Rows of the space's own tables (roots, successors, members,
    /// deliveries) that are not records of their table (a newer client's,
    /// or junk): what the read shows absent may not be. Rows of the named
    /// accounts' histories are not counted: they make an account invalid,
    /// not the space incomplete.
    pub(crate) skipped: usize,
    /// The members who made a root that this read cannot check, of a space
    /// without a valid one that counts ([`unchecked_creators`]).
    pub(super) unchecked: BTreeSet<String>,
    /// It left out a root of this device that may be the server's.
    left_out: bool,
    /// The roots of this device the read left out.
    waiting: BTreeSet<String>,
    /// The authority answered the read of the roots.
    roots_answered: bool,
    /// The rows whose commits waited for the space's key when it began.
    asked: BTreeSet<[u8; 16]>,
    /// The connection it began over ([`crate::state::Uploads::link`]).
    link: u64,
}

pub(super) enum SpaceReadPurpose<'a, 'registry> {
    Acquire,
    WriteCheck,
    Deliver(&'a mut Option<DeliveryChain<'registry>>),
    Rotate,
    RecoverRotation,
    RotationBatch(&'a [String]),
}

pub(crate) fn protocol_address(space: &DbSpaceAddress) -> Result<SpaceAddress, ClientError> {
    Ok(SpaceAddress::new(&space.scope_id, &space.identifier)?)
}

pub(crate) fn space_query(table: &str, address: &SpaceAddress) -> Result<Query, ClientError> {
    let id = |value| uuid_cell(value).ok_or(ProtocolError::InconsistentEvidence);
    Ok(Query::from(table)
        .filter(eq(col("scopeId"), lit(id(&address.scope_id)?)))
        .filter(eq(col("identifier"), lit(id(&address.identifier)?))))
}

pub(crate) fn by_id(table: &str, id: &str) -> Result<Query, ClientError> {
    Ok(Query::from(table).filter(eq(
        col("id"),
        lit(uuid_cell(id).ok_or(ProtocolError::InconsistentEvidence)?),
    )))
}

fn unreadable_report(
    table: String,
    id: Option<jazz::ids::RowUuid>,
    column: Option<String>,
    code: UnreadableCode,
    space: &SpaceAddress,
) -> Report {
    Report::Unreadable(Unreadable {
        table,
        id,
        column,
        code,
        space: Some(db_address(space)),
    })
}

#[doc(hidden)]
pub fn successor_probe(address: &SpaceAddress, epoch: &str) -> Result<Query, ClientError> {
    let id = |s| uuid_cell(s).ok_or(ProtocolError::InconsistentEvidence);
    Ok(space_query(rows::SPACE_SUCCESSORS, address)?
        .filter(eq(col("predecessor"), lit(id(epoch)?)))
        .limit(1))
}

/// Deliveries for one version, using the space and epoch index for both
/// acquisition by one account and decisions about all recipients.
#[doc(hidden)]
pub fn epoch_deliveries_query(
    address: &SpaceAddress,
    epoch: &str,
    account: Option<&str>,
) -> Result<Query, ClientError> {
    let id = |s| uuid_cell(s).ok_or(ProtocolError::InconsistentEvidence);
    let mut query = space_query(rows::SPACE_DELIVERIES, address)?
        .filter(eq(col("keyEpochId"), lit(id(epoch)?)));
    if let Some(account) = account {
        query = query.filter(eq(col("recipientAccountId"), lit(id(account)?)));
    }
    Ok(query)
}

/// The deliveries of `epochs` in one query, `None` for no epochs: an
/// equality for one epoch, a set for more.
pub fn epochs_deliveries_query(
    address: &SpaceAddress,
    epochs: &BTreeSet<String>,
    account: Option<&str>,
) -> Result<Option<Query>, ClientError> {
    let mut epochs_iter = epochs.iter();
    let (Some(first), None) = (epochs_iter.next(), epochs_iter.next()) else {
        if epochs.is_empty() {
            return Ok(None);
        }
        let id = |s: &str| uuid_cell(s).ok_or(ProtocolError::InconsistentEvidence);
        let ids = epochs
            .iter()
            .map(|epoch| Ok(Operand::Literal(id(epoch)?)))
            .collect::<Result<Vec<_>, ProtocolError>>()?;
        let mut query = space_query(rows::SPACE_DELIVERIES, address)?
            .filter(Predicate::In(Operand::Column("keyEpochId".to_owned()), ids));
        if let Some(account) = account {
            query = query.filter(eq(col("recipientAccountId"), lit(id(account)?)));
        }
        return Ok(Some(query));
    };
    epoch_deliveries_query(address, first, account).map(Some)
}

pub(crate) fn offline() -> ClientError {
    ClientError::Database(Error::new(
        ErrorCode::NotObserved,
        "acquiring a key needs the authority: this client is offline",
    ))
}

impl E2eeClient {
    pub(super) fn held_addresses(&self) -> Vec<SpaceAddress> {
        self.shared
            .keys
            .borrow()
            .held
            .spaces()
            .iter()
            .map(|space| space.address().clone())
            .collect()
    }

    pub(super) fn unpublished_addresses(&self) -> Vec<SpaceAddress> {
        self.shared
            .keys
            .borrow()
            .held
            .spaces()
            .iter()
            .filter(|space| has_unpublished(space))
            .map(|space| space.address().clone())
            .collect()
    }

    pub(crate) fn space_writer<'a>(
        &'a self,
        suite: jazz_e2ee::registry::Suite<'a>,
    ) -> SpaceWriter<'a> {
        SpaceWriter {
            suite,
            registry: &self.shared.registry,
            domain: &self.shared.domain,
            account_id: &self.shared.account_id,
        }
    }

    /// Read the chain evidence first, then select deliveries by authenticated
    /// epoch at the same serializable cut.
    ///
    /// A key acquisition of a space whose chain this device verified and
    /// recorded resumes from that prefix (§3.3): it reads every root, the
    /// prefix's last successor and the successors that follow it, in this
    /// transaction, and the accounts of the rows it checks. Any other read
    /// is replayed in full; one that does not start with the prefix is a
    /// fork, reported and refused.
    pub(crate) async fn read_space_of<'registry>(
        &'registry self,
        db: &Db,
        tx: OpenTransactionId,
        address: &SpaceAddress,
        mut purpose: SpaceReadPurpose<'_, 'registry>,
    ) -> Result<SpaceRead, ClientError> {
        let skipped = ReadTally::default();
        let asked = self.shared.uploads.borrow().asking.get(address).cloned();
        let asked = asked.unwrap_or_default();
        let link = self.link();
        let own = self.shared.account_id.clone();
        uuid_cell(&address.scope_id).ok_or(ProtocolError::InvalidRecord(
            "the space's scope is not a UUID",
        ))?;
        uuid_cell(&address.identifier).ok_or(ProtocolError::InvalidRecord(
            "the space's identifier is not a UUID",
        ))?;
        let account = account_id_cell(&own)?;
        let mut roots_query = space_query(rows::SPACE_ROOTS, address)?;
        // A root of this device that has not gone up is not the server's.
        let waiting = self.waiting_roots(address);
        let left_out = waiting.iter().any(|root| self.may_have_gone(root));
        for root in &waiting {
            let root = uuid_cell(root).ok_or(ProtocolError::InconsistentEvidence)?;
            roots_query = roots_query.filter(ne(col("id"), lit(root)));
        }
        type Root = jazz_e2ee::protocol::records::space::SpaceRoot;
        let mut read = self
            .read_rows::<Root>(db, tx, &skipped, roots_query.clone())
            .await?;
        // Checks who holds the key, which only the authority can tell.
        let checks = !matches!(purpose, SpaceReadPurpose::Acquire);
        if skipped.unanswered.get()
            && (checks
                || self.shared.authority_reads.borrow().contains(&tx)
                || self.lacks_settled_key(address))
        {
            // A tab's worker says so of any read of a table one of its own
            // commits waits in, such as this device's root. The first read
            // pinned the transaction's cut, and as of a cut it can answer.
            skipped.unanswered.set(false);
            skipped.rows.set(0);
            read = self
                .read_rows::<Root>(db, tx, &skipped, roots_query)
                .await?;
        }
        let (mut roots, through) = read;
        let roots_answered = !skipped.unanswered.get();
        self.server_view(&mut roots, &mut Vec::new());
        let mut members_query = self.members_query(db, address).await?;
        let rotating = matches!(
            purpose,
            SpaceReadPurpose::Rotate
                | SpaceReadPurpose::RecoverRotation
                | SpaceReadPurpose::RotationBatch(_)
        );
        let delivering = matches!(purpose, SpaceReadPurpose::Deliver(_));
        let all_members = rotating || delivering;
        if !all_members {
            members_query = members_query.filter(eq(col("accountId"), lit(account.clone())));
        }
        let prefix = if all_members {
            None
        } else {
            self.verified_prefix(address).await?
        };
        // A read that names only this account, the roots' creators and the
        // successors' authors reads the first two with the successors and
        // members, at the cut the root read pinned; only authors beyond
        // them need a read after. (One that names every member reads them
        // all in one read after, as that read waits for the members
        // anyway.) A failure is returned in the order of the reads one
        // after the other: successors, members, then accounts.
        let early: BTreeSet<String> = if all_members {
            BTreeSet::new()
        } else {
            std::iter::once(own.clone())
                .chain(roots.iter().map(|row| row.row.creator_account_id.clone()))
                .collect()
        };
        let early_ids: Vec<_> = early.into_iter().collect();
        let account_skipped = ReadTally::default();
        // The full read of the successors, which the withheld check judges:
        // apart from the reads that do not decide it.
        let versions_skipped = ReadTally::default();
        // The key a pass brings to its first member is that of the root this
        // device made: its deliveries are read with the members, not after
        // them and their accounts.
        let known_epochs = if delivering {
            self.epochs_to_share(address)
        } else {
            BTreeSet::new()
        };
        let (successors, members, early_accounts, known_deliveries) = futures::join!(
            async {
                match &prefix {
                    Some(prefix) => self.read_suffix(db, tx, &skipped, address, prefix).await,
                    None => Ok(Some(
                        self.read_successors(db, tx, &versions_skipped, address)
                            .await?,
                    )),
                }
            },
            self.read_rows(db, tx, &skipped, members_query),
            async {
                if early_ids.is_empty() {
                    return Ok(Vec::new());
                }
                self.read_public_many(db, tx, &account_skipped, &early_ids)
                    .await
            },
            async {
                let Some(query) = epochs_deliveries_query(address, &known_epochs, None)? else {
                    return Ok::<_, ClientError>(Vec::new());
                };
                let (rows, _) = self
                    .read_rows::<SpaceDelivery>(db, tx, &skipped, query)
                    .await?;
                Ok(rows)
            },
        );
        let (mut successors, (members, _)) = (successors?, members?);
        let mut read_accounts: BTreeMap<String, PublicAccountLedger> =
            early_ids.into_iter().zip(early_accounts?).collect();
        let known_deliveries = known_deliveries?;
        let mut ledger = if all_members {
            SpaceLedger::whole_space(address.clone(), Position(through))
        } else {
            SpaceLedger::one_account(address.clone(), Position(through), &own)
        };
        ledger.roots = roots;
        ledger.members = members;
        // Taken once, before any chain is checked: every directory below
        // replays accounts under the same stage.
        self.observe_stage(db);
        let (stage, earlier_stages) = (self.classical_keys(), self.earlier_classical_keys());
        let mut resumed = None;
        if let Some(prefix) = &prefix
            && let Some(suffix) = successors.take()
        {
            let mut read = ledger.clone().successors_from(prefix.tip_id());
            read.successors = suffix;
            // A resume checks the roots ordered before the recorded one and
            // the successors after the prefix.
            let root = prefix.root();
            let named: BTreeSet<String> = std::iter::once(own.clone())
                .chain(
                    read.roots
                        .iter()
                        .filter(|other| {
                            (other.position, &other.row.id) < (root.position, &root.row.id)
                        })
                        .map(|other| other.row.creator_account_id.clone()),
                )
                .chain(
                    read.successors
                        .iter()
                        .filter(|successor| successor.row.id != prefix.tip_id())
                        .map(|successor| successor.row.author_account_id.clone()),
                )
                .collect();
            let accounts = self
                .named_accounts(db, tx, &account_skipped, &named, &mut read_accounts)
                .await?;
            let directory = AccountDirectory::new(
                &accounts,
                &self.shared.domain,
                &self.shared.registry,
                read.through,
            )?
            .with_stage_history(stage, &earlier_stages);
            self.space_floors(&accounts, &directory).await?;
            if let Some(chain) = ReplayedSpaceChain::resume(prefix, &read, &directory)? {
                drop(directory);
                #[cfg(any(test, feature = "testing"))]
                {
                    self.shared
                        .member_watch
                        .borrow_mut()
                        .chain_read_counts
                        .resumed += 1;
                }
                resumed = Some((read, named, accounts, Some(chain)));
            } else {
                drop(directory);
                // The full replay below names these accounts again.
                read_accounts.extend(named.into_iter().zip(accounts));
            }
        }
        let (mut ledger, named, mut accounts, chain) = match resumed {
            Some(resumed) => resumed,
            None => {
                ledger.successors = match successors {
                    Some(successors) => successors,
                    None => {
                        self.read_successors(db, tx, &versions_skipped, address)
                            .await?
                    }
                };
                let mut named = BTreeSet::from([own.clone()]);
                named.extend(
                    ledger
                        .roots
                        .iter()
                        .map(|row| row.row.creator_account_id.clone()),
                );
                named.extend(
                    ledger
                        .successors
                        .iter()
                        .map(|row| row.row.author_account_id.clone()),
                );
                if let SpaceReadPurpose::RotationBatch(batch) = purpose {
                    // Recipient selection already ran. This transaction only needs
                    // the histories of its recipients who are still members.
                    let members = ledger.member_accounts();
                    named.extend(
                        batch
                            .iter()
                            .filter(|account| members.contains(*account))
                            .cloned(),
                    );
                } else if all_members {
                    named.extend(ledger.member_accounts());
                }
                let accounts = self
                    .named_accounts(db, tx, &account_skipped, &named, &mut read_accounts)
                    .await?;
                let directory = AccountDirectory::new(
                    &accounts,
                    &self.shared.domain,
                    &self.shared.registry,
                    ledger.through,
                )?
                .with_stage_history(stage, &earlier_stages);
                self.space_floors(&accounts, &directory).await?;
                #[cfg(any(test, feature = "testing"))]
                {
                    self.shared
                        .member_watch
                        .borrow_mut()
                        .chain_read_counts
                        .replayed += 1;
                }
                let chain = if let SpaceReadPurpose::Deliver(previous) = &mut purpose {
                    let reused = match previous.as_ref() {
                        Some(previous) => previous.reuse(&ledger, &directory)?,
                        None => None,
                    };
                    match reused {
                        Some(chain) => Some(chain),
                        None => {
                            #[cfg(any(test, feature = "testing"))]
                            {
                                self.shared.member_watch.borrow_mut().delivery_chain_replays += 1;
                            }
                            **previous =
                                DeliveryChain::replay(&ledger, &directory, &self.shared.registry)?;
                            previous.as_ref().map(DeliveryChain::verified)
                        }
                    }
                } else {
                    ReplayedSpaceChain::replay(&ledger, &directory)?
                };
                drop(directory);
                if let Some(prefix) = &prefix {
                    // Refused either way. Reported as a fork only when the
                    // authority answered the reads that decide the chain:
                    // without a row they leave out, another root or version
                    // can seem to come first (§3.3, "Forks").
                    let versions_answered = !versions_skipped.unanswered.get();
                    let answered =
                        roots_answered && versions_answered && !account_skipped.unanswered.get();
                    self.refuse_fork(address, prefix, chain.as_deref(), answered)?;
                    if versions_answered {
                        refuse_withheld(prefix, &ledger, chain.as_deref())?;
                    }
                }
                (ledger, named, accounts, chain)
            }
        };
        let directory = AccountDirectory::new(
            &accounts,
            &self.shared.domain,
            &self.shared.registry,
            ledger.through,
        )?
        .with_stage_history(stage, &earlier_stages);
        let acquire_read = |chain: &ReplayedSpaceChain, ledger: &SpaceLedger| {
            let own = self.account.borrow();
            let own = own.as_ref().ok_or_else(|| self.no_account())?;
            Ok::<_, ClientError>(acquire(chain, ledger, &directory, &own.epoch_keys)?)
        };
        // A valid root after one that cannot be checked counts once its maker
        // sent its key to another member, or rotated it: before that, only
        // its maker can have used it, and it waits too.
        let undecided = match &chain {
            None => !ledger.roots.is_empty(),
            Some(chain) => {
                let keys = self.shared.keys.borrow();
                let held = keys.held.space(&chain.root.row.id);
                ledger.roots.len() > 1
                    && chain.versions.len() == 1
                    && prefix.is_none()
                    && self.shared.commits_wait()
                    && held.map_or(!all_members, has_unpublished)
            }
        };
        let mut unchecked = if undecided {
            let missing = account_skipped.rows.get() > 0 || account_skipped.unanswered.get();
            let creators = unchecked_creators(&ledger, &directory, &accounts, &own, missing)?;
            if creators.is_empty() || all_members {
                let members = ledger.member_accounts();
                creators.intersection(&members).cloned().collect()
            } else {
                let (members, _) = self
                    .read_rows::<jazz_e2ee::protocol::records::space::SpaceMember>(
                        db,
                        tx,
                        &skipped,
                        self.members_query(db, address).await?,
                    )
                    .await?;
                members
                    .into_iter()
                    .map(|member| member.row.account_id)
                    .filter(|id| creators.contains(id))
                    .collect()
            }
        } else {
            BTreeSet::new()
        };
        if let Some(chain) = &chain
            && !unchecked.is_empty()
        {
            let root = &chain.root.row;
            let query = epoch_deliveries_query(address, &root.epoch_id, None)?;
            let (sent, _) = self
                .read_rows::<SpaceDelivery>(db, tx, &skipped, query)
                .await?;
            if (sent.iter()).any(|sent| sent.row.recipient_account_id != root.creator_account_id) {
                unchecked.clear();
            }
        }
        let mut acquisition = None;
        let mut rotation_epochs = None;
        if rotating {
            let mut epochs = BTreeSet::new();
            if let Some(chain) = &chain {
                let current = &chain.last().epoch_id;
                let batch = matches!(purpose, SpaceReadPurpose::RotationBatch(_));
                let own = Some(self.shared.account_id.as_str());
                let query =
                    epoch_deliveries_query(address, current, if batch { own } else { None })?;
                (ledger.deliveries, _) = self.read_rows(db, tx, &skipped, query).await?;
                if !batch {
                    epochs.insert(current.clone());
                }
                if matches!(purpose, SpaceReadPurpose::RecoverRotation) {
                    let acquired = acquire_read(chain, &ledger)?;
                    let first = acquired
                        .keys
                        .newest()
                        .map_or(0, |version| version.depth() + 1);
                    let last = chain.versions.len() - 1;
                    // Only a newer version can change which key recovery wraps.
                    if first < last {
                        // One read for every newer version, however far
                        // behind this device is.
                        let newer: BTreeSet<String> = chain.versions[first..last]
                            .iter()
                            .map(|version| version.epoch_id.clone())
                            .collect();
                        let query = epochs_deliveries_query(address, &newer, own)?
                            .ok_or(ProtocolError::InconsistentEvidence)?;
                        let (found, _) = self.read_rows(db, tx, &skipped, query).await?;
                        ledger.deliveries.extend(found);
                        acquisition = Some(acquire_read(chain, &ledger)?);
                    } else {
                        acquisition = Some(acquired);
                    }
                } else if batch {
                    acquisition = Some(acquire_read(chain, &ledger)?);
                }
            }
            rotation_epochs = Some(epochs);
        } else {
            let mut epochs = BTreeSet::new();
            // One read for all the epochs, however many versions behind.
            let epoch_deliveries = async |epochs: &BTreeSet<String>, own_only: bool| {
                if !epochs.is_empty() && epochs.is_subset(&known_epochs) {
                    let own = &self.shared.account_id;
                    return Ok::<_, ClientError>(
                        known_deliveries
                            .iter()
                            .filter(|delivery| {
                                epochs.contains(&delivery.row.key_epoch_id)
                                    && (!own_only || delivery.row.recipient_account_id == *own)
                            })
                            .cloned()
                            .collect(),
                    );
                }
                let Some(query) = epochs_deliveries_query(
                    address,
                    epochs,
                    own_only.then_some(&self.shared.account_id),
                )?
                else {
                    return Ok(Vec::new());
                };
                Ok(self.read_rows(db, tx, &skipped, query).await?.0)
            };
            if let Some(chain) = &chain {
                epochs.insert(chain.last().epoch_id.clone());
                if !matches!(purpose, SpaceReadPurpose::WriteCheck) {
                    epochs.extend(
                        chain
                            .skipped()
                            .into_iter()
                            .map(|depth| chain.versions[depth].epoch_id.clone()),
                    );
                }
                ledger.deliveries = epoch_deliveries(&epochs, true).await?;
                if !matches!(purpose, SpaceReadPurpose::WriteCheck) {
                    let acquired = acquire_read(chain, &ledger)?;
                    let held: BTreeSet<_> = acquired.keys.epoch_ids().collect();
                    if delivering {
                        // Only held versions can be delivered or mark a rotation.
                        epochs.retain(|id| held.contains(id.as_str()));
                        ledger.deliveries = epoch_deliveries(&epochs, false).await?;
                        acquisition = Some(acquired);
                    } else {
                        // If a newer key could not open its history, earlier
                        // deliveries may still give this device the missing keys.
                        let missing: BTreeSet<_> = chain
                            .versions
                            .iter()
                            .map(|v| &v.epoch_id)
                            .filter(|id| !epochs.contains(*id) && !held.contains(id.as_str()))
                            .cloned()
                            .collect();
                        if missing.is_empty() {
                            acquisition = Some(acquired);
                        } else {
                            // Epoch order lets the room-and-recipient index serve the whole read.
                            let query = space_query(rows::SPACE_DELIVERIES, address)?
                                .filter(eq(col("recipientAccountId"), lit(account.clone())))
                                .order_by("keyEpochId", OrderDirection::Asc);
                            let (own_deliveries, _) = self
                                .read_rows::<SpaceDelivery>(db, tx, &skipped, query)
                                .await?;
                            ledger.deliveries.extend(
                                own_deliveries.into_iter().filter(|delivery| {
                                    missing.contains(&delivery.row.key_epoch_id)
                                }),
                            );
                            epochs.extend(missing);
                        }
                    }
                }
            }
            ledger = ledger.for_epochs(epochs);
        }
        if all_members {
            // Check floors for accounts named by the evidence used here. A refusal
            // based only on unrelated historical deliveries protects none of it.
            let additional: BTreeSet<_> = ledger
                .deliveries
                .iter()
                .flat_map(|d| [&d.row.sender_account_id, &d.row.recipient_account_id])
                .filter(|id| !named.contains(*id))
                .cloned()
                .collect();
            if !additional.is_empty() {
                accounts.extend(
                    self.read_public_many(
                        db,
                        tx,
                        &account_skipped,
                        &additional.into_iter().collect::<Vec<_>>(),
                    )
                    .await?,
                );
            }
        }
        if let Some(epochs) = rotation_epochs {
            // Only these epochs were read for every recipient.
            ledger = ledger.for_epochs(epochs);
        }
        if checks {
            self.checks_who_shares(&[&skipped, &versions_skipped, &account_skipped]);
        }
        Ok(SpaceRead {
            chain,
            acquisition,
            ledger,
            accounts,
            unchecked,
            left_out,
            waiting,
            roots_answered,
            asked,
            link,
            skipped: skipped.rows.get() + versions_skipped.rows.get(),
        })
    }

    /// The public ledgers of `named`, in its order, as one read of them all
    /// gives them. Accounts already in `read` are taken from it; the rest
    /// are read at the cut of `tx`.
    async fn named_accounts(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        skipped: &ReadTally,
        named: &BTreeSet<String>,
        read: &mut BTreeMap<String, PublicAccountLedger>,
    ) -> Result<Vec<PublicAccountLedger>, ClientError> {
        let later: Vec<_> = named
            .iter()
            .filter(|id| !read.contains_key(*id))
            .cloned()
            .collect();
        if !later.is_empty() {
            let found = self.read_public_many(db, tx, skipped, &later).await?;
            read.extend(later.into_iter().zip(found));
        }
        Ok(named
            .iter()
            .map(|id| read.remove(id).expect("every named account was read"))
            .collect())
    }

    /// Every successor of `address`.
    async fn read_successors(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        skipped: &ReadTally,
        address: &SpaceAddress,
    ) -> Result<Vec<Accepted<SpaceSuccessor>>, ClientError> {
        self.read_successor_rows(
            db,
            tx,
            skipped,
            space_query(rows::SPACE_SUCCESSORS, address)?,
        )
        .await
    }

    /// The successors of `address` after `prefix`: its last successor, by
    /// ID, then those that follow it by `predecessor`, one read per
    /// version. `None` after [`SUFFIX_STEPS`] reads: the caller then reads
    /// every successor.
    async fn read_suffix(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        skipped: &ReadTally,
        address: &SpaceAddress,
        prefix: &VerifiedPrefix,
    ) -> Result<Option<Vec<Accepted<SpaceSuccessor>>>, ClientError> {
        let mut found = Vec::new();
        if prefix.depth() > 0 {
            let tip = by_id(rows::SPACE_SUCCESSORS, prefix.tip_id())?;
            found = self.read_successor_rows(db, tx, skipped, tip).await?;
        }
        let mut seen: BTreeSet<String> = std::iter::once(&prefix.root().row.epoch_id)
            .chain(prefix.successors().iter().map(|row| &row.row.epoch_id))
            .cloned()
            .collect();
        let last = prefix
            .successors()
            .last()
            .map_or(&prefix.root().row.epoch_id, |tip| &tip.row.epoch_id);
        let mut next = vec![last.clone()];
        for _ in 0..SUFFIX_STEPS {
            let epochs = next
                .iter()
                .map(|epoch| {
                    let epoch = uuid_cell(epoch).ok_or(ProtocolError::InconsistentEvidence)?;
                    Ok::<_, ProtocolError>(Operand::Literal(epoch))
                })
                .collect::<Result<_, _>>()?;
            let query = space_query(rows::SPACE_SUCCESSORS, address)?.filter(Predicate::In(
                Operand::Column("predecessor".to_owned()),
                epochs,
            ));
            let step = self.read_successor_rows(db, tx, skipped, query).await?;
            next = step
                .iter()
                .filter(|successor| seen.insert(successor.row.epoch_id.clone()))
                .map(|successor| successor.row.epoch_id.clone())
                .collect();
            found.extend(step);
            if next.is_empty() {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    async fn read_successor_rows(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        skipped: &ReadTally,
        query: Query,
    ) -> Result<Vec<Accepted<SpaceSuccessor>>, ClientError> {
        let (mut successors, _) = self.read_rows(db, tx, skipped, query).await?;
        self.server_view(&mut Vec::new(), &mut successors);
        #[cfg(any(test, feature = "testing"))]
        {
            self.shared
                .member_watch
                .borrow_mut()
                .chain_read_counts
                .successor_rows += successors.len();
        }
        Ok(successors)
    }

    /// Tests: lets a test rewrite what the server shows.
    #[cfg_attr(
        not(any(test, feature = "testing")),
        allow(unused_variables, clippy::ptr_arg)
    )]
    fn server_view(
        &self,
        roots: &mut Vec<Accepted<jazz_e2ee::protocol::records::space::SpaceRoot>>,
        successors: &mut Vec<Accepted<SpaceSuccessor>>,
    ) {
        #[cfg(any(test, feature = "testing"))]
        {
            let view = self.shared.member_watch.borrow().server_view.clone();
            if let Some(view) = view {
                view(roots, successors);
            }
        }
    }

    /// Refuses a chain replayed in full that does not start with `prefix`
    /// (§3.3, "Forks"): another root, or another version at a depth both
    /// have. A chain that stops sooner shows less, not another chain. With
    /// `answered` (the authority answered every read that decides the
    /// chain) it is reported and fails as [`ClientError::ChainFork`], else
    /// it fails as [`ClientError::ChainUnconfirmed`], unreported.
    fn refuse_fork(
        &self,
        address: &SpaceAddress,
        prefix: &VerifiedPrefix,
        chain: Option<&SpaceChain>,
        answered: bool,
    ) -> Result<(), ClientError> {
        let Some(chain) = chain else {
            return Ok(());
        };
        let fork = if chain.root != *prefix.root() {
            Some((0, &prefix.root().row.epoch_id, &chain.root.row.epoch_id))
        } else {
            prefix
                .successors()
                .iter()
                .zip(&chain.versions[1..])
                .position(|(held, shown)| shown.successor.as_ref() != Some(held))
                .map(|index| {
                    (
                        index + 1,
                        &prefix.successors()[index].row.epoch_id,
                        &chain.versions[index + 1].epoch_id,
                    )
                })
        };
        let Some((depth, held, shown)) = fork else {
            return Ok(());
        };
        if !answered {
            return Err(ClientError::ChainUnconfirmed);
        }
        self.shared.event(
            format!(
                "chain-fork:{}:{}:{depth}:{shown}",
                address.scope_id, address.identifier
            ),
            Report::ChainFork {
                space: db_address(address),
                depth,
                held_epoch_id: held.clone(),
                shown_epoch_id: shown.clone(),
            },
        );
        Err(ClientError::ChainFork)
    }

    /// Exposes the ledger's coverage to the rotation integration test.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub async fn rotation_read_for_test(
        &self,
        db: &Db,
        address: &DbSpaceAddress,
        batch: Option<&[String]>,
    ) -> Result<(Option<ReplayedSpaceChain>, SpaceLedger), ClientError> {
        let address = protocol_address(address)?;
        crate::account::serializable(db, ATTEMPTS, async |tx| {
            let purpose = batch.map_or(SpaceReadPurpose::Rotate, SpaceReadPurpose::RotationBatch);
            let read = self.read_space_of(db, tx, &address, purpose).await?;
            Ok((read.chain, read.ledger))
        })
        .await
    }

    /// Reuse a replay only while the live watch covers the space's roots and
    /// successors. Confirm the signed records and positions still match the
    /// authority and probe the predecessor index for an extension that has
    /// not reached the watch yet. Any discrepancy requires a fresh replay.
    async fn still_current(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        address: &SpaceAddress,
        version: &CurrentVersion,
    ) -> Result<bool, ClientError> {
        let skipped = ReadTally::default();
        let (roots, _) = self
            .read_rows(
                db,
                tx,
                &skipped,
                by_id(rows::SPACE_ROOTS, &version.root().row.id)?,
            )
            .await?;
        if roots.as_slice() != std::slice::from_ref(version.root()) {
            return Ok(false);
        }
        if let Some(tip) = version.successor() {
            let (successors, _) = self
                .read_rows(
                    db,
                    tx,
                    &skipped,
                    by_id(rows::SPACE_SUCCESSORS, &tip.row.id)?,
                )
                .await?;
            if successors.as_slice() != std::slice::from_ref(tip) {
                return Ok(false);
            }
        }
        let probe = successor_probe(address, version.epoch())?;
        let probe = db.prepare_query(&probe)?;
        let read = if self.shared.authority_reads.borrow().contains(&tx) {
            db.tx_ref(tx).ledger_read_from_authority(&probe).await?
        } else {
            db.tx_ref(tx).ledger_read(&probe).await?
        };
        if !read.authority {
            skipped.unanswered.set(true);
        }
        self.checks_who_shares(&[&skipped]);
        Ok(read.rows.is_empty())
    }

    /// Authenticate the chain using the normal acquisition read. The mark
    /// uses the same serializable cut and only the current version's
    /// envelopes. Former recipients of earlier versions need no account read.
    async fn check_write_version(
        &self,
        db: &Db,
        space: &SpaceAddress,
    ) -> Result<bool, ClientError> {
        if self.shared.keys.borrow().rotation_refused.contains(space) {
            return Ok(false);
        }
        // Going offline ends the check's wait for the authority; the write's
        // preparation then fails closed (the space is marked), as on any
        // failed check.
        let asked = self.asks_who_shares(space);
        self.while_online(crate::account::serializable(db, ATTEMPTS, async |tx| {
            let by_space = |table: &str| space_query(table, space).expect("validated address");
            let cached = self
                .shared
                .member_watch
                .borrow()
                .spaces
                .get(space)
                .and_then(|deps| deps.version.clone());
            let version = match cached {
                Some(version) if self.still_current(db, tx, space, &version).await? => version,
                _ => {
                    #[cfg(any(test, feature = "testing"))]
                    {
                        self.shared.member_watch.borrow_mut().chain_reads += 1;
                    }
                    let read = self
                        .read_space_of(db, tx, space, SpaceReadPurpose::WriteCheck)
                        .await?;
                    if read.skipped != 0 {
                        return Err(ProtocolError::InconsistentEvidence.into());
                    }
                    let acquired = self.take_space(db, space, read).await?;
                    let Some(chain) = acquired.chain else {
                        return Ok(false);
                    };
                    if !acquired.member || acquired.state != SpaceKeyState::Held {
                        return Ok(false);
                    }
                    CurrentVersion::from_chain(&chain)?
                }
            };
            let skipped = ReadTally::default();
            let (members, through) = self
                .read_rows::<jazz_e2ee::protocol::records::space::SpaceMember>(
                    db,
                    tx,
                    &skipped,
                    by_space(rows::SPACE_MEMBERS),
                )
                .await?;
            if !members
                .iter()
                .any(|member| member.row.account_id == self.shared.account_id)
            {
                if let Some(deps) = self.shared.member_watch.borrow_mut().spaces.get_mut(space) {
                    *deps = Default::default();
                }
                return Ok(false);
            }
            let query = epoch_deliveries_query(space, version.epoch(), None)?;
            let (deliveries, _) = self
                .read_rows::<SpaceDelivery>(db, tx, &skipped, query)
                .await?;
            let mut holders = BTreeSet::from([version.writer().to_owned()]);
            holders.extend(
                deliveries
                    .iter()
                    .map(|delivery| delivery.row.recipient_account_id.clone()),
            );
            let mut named = holders.clone();
            named.insert(version.root().row.creator_account_id.clone());
            let named: Vec<_> = named.into_iter().collect();
            let accounts = self.read_public_many(db, tx, &skipped, &named).await?;
            self.checks_who_shares(&[&skipped]);
            if skipped.rows.get() != 0 {
                return Err(ProtocolError::InconsistentEvidence.into());
            }
            #[cfg(any(test, feature = "testing"))]
            {
                let history = accounts
                    .iter()
                    .map(|a| {
                        a.roots.len()
                            + a.successors.len()
                            + a.approvals.len()
                            + a.keys.len()
                            + a.recovery_roots.len()
                            + a.account_keys.len()
                            + a.removal_requests.len()
                    })
                    .sum::<usize>();
                self.shared.member_watch.borrow_mut().last_check_rows =
                    members.len() + deliveries.len() + history;
            }
            let through = Position(through);
            self.observe_stage(db);
            let directory = AccountDirectory::new(
                &accounts,
                &self.shared.domain,
                &self.shared.registry,
                through,
            )?
            .with_stage_history(self.classical_keys(), &self.earlier_classical_keys());
            let floors = self.space_floors(&accounts, &directory).await?;
            let marked = version
                .rotation_mark(space, through, &members, &deliveries, &directory)?
                .needs_rotation();
            for (id, floor) in floors {
                self.advance_floor(&id, &floor).await?;
            }
            let members: BTreeSet<_> = members
                .iter()
                .map(|row| row.row.account_id.clone())
                .collect();
            let holders: BTreeSet<_> = holders.intersection(&members).cloned().collect();
            self.shared.members_seen(space, &members);
            let removals = holders
                .iter()
                .any(|account| match directory.current(account) {
                    Ok(Some(state)) => has_removed_devices(&state),
                    Ok(None) => false,
                    Err(_) => true,
                });
            let more = members.len() > 1;
            let others = holders.iter().any(|id| *id != self.shared.account_id);
            let covered = self.shared.member_watch.borrow().covered.contains(space);
            let epoch = version.epoch().to_owned();
            if let Some(deps) = self.shared.member_watch.borrow_mut().spaces.get_mut(space) {
                deps.version = covered.then_some(version);
                deps.waiting.retain(|account| members.contains(account));
                deps.members = members;
                deps.holders = holders;
            }
            self.shared
                .keys
                .borrow_mut()
                .mark_rotation(space, marked, Some(removals));
            // Another member holds it, or there is none.
            if (others || !more) && !marked {
                self.key_shared(space, &asked, Some(&epoch));
            } else {
                self.shared.uploads.borrow_mut().forget_shared(Some(space));
            }
            Ok(true)
        }))
        .await
    }

    /// Check the floors before authenticating the chain or opening a key.
    /// Check again when consuming the finished read, which can name extra recipients.
    async fn space_floors(
        &self,
        accounts: &[PublicAccountLedger],
        directory: &AccountDirectory<'_>,
    ) -> Result<Vec<(String, AccountFloor)>, ClientError> {
        let own = &self.shared.account_id;
        let through = directory.through();
        if directory.has_ledger(own)
            && let Some(floor) = self.floor(own).await
        {
            directory
                .replay(own)?
                .current()?
                .ok_or(ProtocolError::StaleState)?
                .check_floor(through, &floor)?;
        }
        self.check_others(accounts, through, directory).await
    }

    /// The chain of `read`, with the keys this account obtains from it, and
    /// whether it is a member. Every account history in the read is checked
    /// against this device's floor for that account first (§6.3a): a server
    /// that rolled one back (to show a removed device as active, or a
    /// member's epoch from before a device removal) is `stale-state`, and
    /// nothing of the read is used, so nothing is decrypted, written or
    /// delivered with it.
    ///
    /// Once the read has passed and its chain replayed, the floor of every
    /// other account whose current state the read verified is stored, or
    /// advanced if that state changed: the cut, generation, root and
    /// current epoch of the account's whole public history at this read's
    /// cut. A state equal to the stored floor writes nothing, so a device
    /// writes a floor once per account and then only when that account
    /// changes. The own account's floor is kept by account verification
    /// alone ([`E2eeClient::ensure_account`]).
    pub(crate) async fn replay_space<'a>(
        &'a self,
        chain: &mut Option<ReplayedSpaceChain>,
        acquisition: &mut Option<jazz_e2ee::protocol::space::Acquisition>,
        ledger: &SpaceLedger,
        accounts: &'a [PublicAccountLedger],
    ) -> Result<(Replayed, AccountDirectory<'a>), ClientError> {
        let own = &self.shared.account_id;
        let directory = AccountDirectory::new(
            accounts,
            &self.shared.domain,
            &self.shared.registry,
            ledger.through,
        )?
        .with_stage_history(self.classical_keys(), &self.earlier_classical_keys());
        let floors = self.space_floors(accounts, &directory).await?;
        let member = ledger.is_member(own);
        let replayed = {
            let account = self.account.borrow();
            let account = account.as_ref().ok_or_else(|| self.no_account())?;
            match chain.take() {
                None => Replayed {
                    chain: None,
                    held: None,
                    member,
                    acquisition: None,
                },
                Some(chain) => {
                    let acquisition = match acquisition.take() {
                        Some(acquired) => acquired,
                        None => acquire(&chain, ledger, &directory, &account.epoch_keys)?,
                    };
                    let held = HeldSpace::from_acquisition(&chain, &acquisition.keys)?;
                    Replayed {
                        chain: Some(chain),
                        held,
                        member,
                        acquisition: Some(acquisition),
                    }
                }
            }
        };
        for (account_id, floor) in &floors {
            self.advance_floor(account_id, floor).await?;
        }
        Ok((replayed, directory))
    }

    /// Checks the current state of every account in `read` but this
    /// device's own against its floor, if this device has one (§2.4,
    /// "Floors"): an account with a floor whose read shows no counting
    /// root, an earlier cut or generation, or a chain without the floor's
    /// epoch is `stale-state`; a replaced root is `root-not-mine`. Returns
    /// the floors to store once the read is used: those of the accounts
    /// with a current state that differs from their stored floor, or that
    /// have none yet. An account whose current state cannot be evaluated
    /// is neither checked nor floored: every use of that state (its
    /// sealing keys, its current epoch) fails the same way.
    async fn check_others(
        &self,
        accounts: &[PublicAccountLedger],
        through: Position,
        directory: &AccountDirectory<'_>,
    ) -> Result<Vec<(String, AccountFloor)>, ClientError> {
        let mut advance = Vec::new();
        for ledger in accounts {
            let account_id = &ledger.account_id;
            if *account_id == self.shared.account_id {
                continue;
            }
            let Ok(state) = directory.current(account_id) else {
                continue;
            };
            let stored = self.floor(account_id).await;
            let Some(state) = state else {
                if stored.is_some() {
                    return Err(ProtocolError::StaleState.into());
                }
                continue;
            };
            if let Some(stored) = &stored {
                state.check_floor(through, stored)?;
            }
            let floor = state.floor(through, None);
            let unchanged = stored.is_some_and(|stored| {
                AccountFloor {
                    through: stored.through,
                    ..floor.clone()
                } == stored
            });
            if !unchanged {
                advance.push((account_id.clone(), floor));
            }
        }
        Ok(advance)
    }

    /// Acquires the keys of `space` (protocol §3.3): reads its rows and
    /// the accounts they name at one cut, replays the chain, and keeps
    /// every key this account's own envelope or a delivery to it gives,
    /// earlier versions the history links reach included. Reads that left
    /// rows out for want of those keys are refreshed. Needs the authority,
    /// and the account verified in this run.
    pub async fn acquire(
        &self,
        db: &Db,
        space: &DbSpaceAddress,
    ) -> Result<SpaceKeyState, ClientError> {
        self.ensure_open()?;
        Ok(self
            .acquire_full(db, &protocol_address(space)?)
            .await?
            .state)
    }

    /// Every outcome, a failure included, then checks that another runtime
    /// has not wiped the store: a keep that changed nothing saved nothing,
    /// and a save is where a wipe was noticed (§6.4).
    pub(crate) async fn acquire_full(
        &self,
        db: &Db,
        space: &SpaceAddress,
    ) -> Result<Acquired, ClientError> {
        let acquired = self.acquire_unchecked(db, space).await;
        if matches!(acquired, Err(ClientError::Closed)) {
            return acquired;
        }
        match self.ensure_not_wiped().await {
            Ok(()) => acquired,
            Err(ClientError::Closed) => Err(ClientError::Closed),
            Err(error) => acquired.and(Err(error)),
        }
    }

    async fn acquire_unchecked(
        &self,
        db: &Db,
        space: &SpaceAddress,
    ) -> Result<Acquired, ClientError> {
        self.ensure_open()?;
        #[cfg(any(test, feature = "testing"))]
        {
            let mut watch = self.shared.member_watch.borrow_mut();
            watch.work.push(("acquire", space.clone()));
            if watch.fail_acquisitions > 0 {
                watch.fail_acquisitions -= 1;
                return Err(
                    crate::StoreError::Failed("acquisition failed for the test".into()).into(),
                );
            }
        }
        // A creation of this device that is neither accepted nor refused
        // yet has rows no ledger read can show: its own key serves.
        if self.settle_creations(db, space, None).await?
            && !self.root_waits(space)
            && !self.only_prepared(space)
            && !self.awaits_other_tab(space)
            && !self.holds_a_spare(space)
        {
            return Ok(Acquired {
                state: SpaceKeyState::Held,
                chain: None,
                member: true,
            });
        }
        if !self.shared.keys.borrow().online {
            return Err(offline());
        }
        // Going offline ends the read's wait for the authority, as in a
        // delivery pass.
        let read = self
            .while_online(crate::account::serializable(db, ATTEMPTS, async |tx| {
                let _authority = self
                    .lacks_settled_key(space)
                    .then(|| crate::account::AuthorityReads::new(&self.shared, tx));
                self.read_space_of(db, tx, space, SpaceReadPurpose::Acquire)
                    .await
                    .map_err(|error| self.forget_account_on(error))
            }))
            .await?;
        self.take_space(db, space, read).await
    }

    /// Takes what `read` shows of a space: the chain this device now knows,
    /// its keys, the creations it settles and the reports it withdraws.
    async fn take_space(
        &self,
        db: &Db,
        space: &SpaceAddress,
        mut read: SpaceRead,
    ) -> Result<Acquired, ClientError> {
        // What this store holds may lack a root the authority has, and so may
        // an answer from before the connection was lost: neither shows that
        // there is none, nor that one of this device is first.
        if (!read.roots_answered || read.link != self.link()) && self.lacks_settled_key(space) {
            return Err(ClientError::Database(jazz::db::Error::new(
                ErrorCode::NotObserved,
                "the authority has not said which key the space has",
            )));
        }
        // One of this device's roots went up meanwhile (another tab may let
        // it go): it may be the space's, and the read left it out.
        if !read.waiting.is_subset(&self.waiting_roots(space)) {
            return Err(ClientError::Database(jazz::db::Error::new(
                ErrorCode::NotObserved,
                "a key of this device went up while the space was read",
            )));
        }
        let (
            Replayed {
                chain,
                held,
                member,
                acquisition,
            },
            _,
        ) = match self
            .replay_space(
                &mut read.chain,
                &mut read.acquisition,
                &read.ledger,
                &read.accounts,
            )
            .await
        {
            Ok(replayed) => replayed,
            Err(error) => return Err(self.forget_account_on(error)),
        };
        if let Some(acquisition) = &acquisition {
            for delivery in &acquisition.non_derived_deliveries {
                self.shared.conflicting_account_key(&delivery.sealing_key);
            }
            for bad in &acquisition.invalid_deliveries {
                self.shared.event(
                    format!("delivery:{}", bad.delivery_id),
                    Report::InvalidDelivery {
                        space: db_address(space),
                        sender: bad.sender_account_id.clone(),
                        recipient: bad.recipient_account_id.clone(),
                        key_epoch_id: bad.key_epoch_id.clone(),
                    },
                );
            }
            for broken in &acquisition.broken_history {
                self.shared.event(
                    format!("history:{}", broken.successor_id),
                    Report::BrokenHistory {
                        space: db_address(space),
                        key_epoch_id: broken.key_epoch_id.clone(),
                        author: broken.author_account_id.clone(),
                    },
                );
            }
        }
        let incomplete = read.skipped > 0;
        let asked = std::mem::take(&mut read.asked);
        self.record_unchecked(space, std::mem::take(&mut read.unchecked));
        // Not taken for the space's root yet. One made here goes on holding
        // its rows back; for any other, the space has none.
        let undecided = self.is_unchecked(space);
        let made_here = |chain: &ReplayedSpaceChain| {
            let keys = self.shared.keys.borrow();
            keys.held.space(&chain.root.row.id).is_some()
        };
        let not_taken = undecided && chain.as_ref().is_some_and(|chain| !made_here(chain));
        // Its key may have been sent to this account, whose own devices
        // stored rows under it with an earlier version. Reading them decides
        // nothing about which key the space has.
        let reads_more = not_taken
            && held.as_ref().is_some_and(|held| {
                let mut keys = self.shared.keys.borrow_mut();
                keys.held.open_with(held.clone())
            });
        let chain = chain.filter(|_| !not_taken);
        if undecided && chain.is_some() {
            self.record_space_read(space, SpaceKeyState::Held, member, asked);
            db.recheck_held_uploads();
            return Ok(Acquired {
                state: SpaceKeyState::Held,
                chain: None,
                member,
            });
        }
        let Some(chain) = chain else {
            if !incomplete && self.root_should_go_alone(space, member) {
                self.waiting_roots_with_rows_lost(space).await?;
            }
            let undecided = self.settle_creations(db, space, None).await?;
            let state = if incomplete {
                SpaceKeyState::Incomplete
            } else {
                SpaceKeyState::NoRoot
            };
            if self.record_space_read(space, state, member, asked) {
                self.update_unreadable_reasons(db, space).await;
            }
            if !incomplete {
                self.let_roots_go(space, &read.waiting);
            }
            db.recheck_held_uploads();
            if reads_more {
                self.refresh_reads_of_space(db, space).await?;
            }
            return Ok(Acquired {
                // Its own key serves until its root is decided.
                state: if undecided {
                    SpaceKeyState::Held
                } else {
                    state
                },
                chain: None,
                member,
            });
        };
        let known = |client: &Self| {
            let keys = client.shared.keys.borrow();
            keys.held
                .roots_of(space)
                .iter()
                .map(|space| space.held().count())
                .sum::<usize>()
        };
        let before = known(self);
        if !read.left_out {
            // The space has a root: what waits here cannot become it.
            self.waiting_roots_lost(space).await?;
            self.prepared_root_lost(space).await?;
        }
        self.let_roots_go(space, &read.waiting);
        if read.left_out {
            // The space's root may be the one left out. That goes up, or is
            // answered for, and then the space is read again.
            db.recheck_held_uploads();
            return Ok(Acquired {
                state: SpaceKeyState::Held,
                chain: None,
                member,
            });
        }
        self.shared.keys.borrow_mut().held.observe_chain(&chain);
        if let Some(held) = held {
            self.keep(held).await?;
        }
        // The record only spares a later read work: one the store does not
        // take is reported and fails nothing, and the next acquisition
        // replays in full.
        self.record_verified_best_effort(db, &chain).await?;
        self.settle_creations(db, space, Some(&chain.root.row.id))
            .await?;
        let state = match chain.current() {
            Err(ProtocolError::Unsupported(capability)) => SpaceKeyState::Unresolved(capability),
            Err(error) => return Err(error.into()),
            Ok(current) => {
                if self
                    .shared
                    .keys
                    .borrow()
                    .held
                    .holds(space, &current.epoch_id)
                {
                    SpaceKeyState::Held
                } else if member {
                    SpaceKeyState::KeyPending
                } else {
                    SpaceKeyState::KeyUnavailable
                }
            }
        };
        let state = match state {
            SpaceKeyState::KeyPending | SpaceKeyState::KeyUnavailable if incomplete => {
                SpaceKeyState::Incomplete
            }
            other => other,
        };
        let reason_changed = self.record_space_read(space, state, member, asked);
        db.recheck_held_uploads();
        if known(self) != before {
            self.refresh_reads_of_space(db, space).await?;
        } else if reason_changed {
            self.update_unreadable_reasons(db, space).await;
        }
        Ok(Acquired {
            state,
            chain: Some(chain),
            member,
        })
    }

    /// Reads left rows of `space` out for want of keys that arrived.
    async fn refresh_reads_of_space(
        &self,
        db: &Db,
        space: &SpaceAddress,
    ) -> Result<(), ClientError> {
        self.shared.forget_missing_keys(space);
        let tables = self.tables_of(space);
        let tables: Vec<&str> = tables.iter().map(String::as_str).collect();
        Ok(db.refresh_reads_of(&tables).await?)
    }

    /// Records the read's reason for missing keys and whether it changed.
    /// Withdraws the waiting reports of `space` that the acquisition's
    /// `state` no longer gives (protocol §4.3): a space with a root is no
    /// longer `space-pending`, one whose key arrived is neither
    /// `key-pending` nor `key-unavailable`, a member is no longer
    /// `key-unavailable`.
    fn record_space_read(
        &self,
        space: &SpaceAddress,
        state: SpaceKeyState,
        member: bool,
        asked: BTreeSet<[u8; 16]>,
    ) -> bool {
        let (incomplete, reason_changed, current) = {
            let mut keys = self.shared.keys.borrow_mut();
            let previous = keys.missing_key_code(space);
            keys.space_reads.insert(space.clone(), (state, member));
            {
                let mut uploads = self.shared.uploads.borrow_mut();
                // While a root of this device waits, the row that makes it a
                // member may be on its way.
                let member = member || uploads.root_waits(space);
                uploads.showed_member(space, member, asked);
            }
            let incomplete = keys
                .held
                .incomplete(space)
                .then(|| keys.incomplete_query_code(space));
            let current = match state {
                SpaceKeyState::KeyPending
                | SpaceKeyState::KeyUnavailable
                | SpaceKeyState::NoRoot => Some(keys.missing_key_code(space)),
                _ => None,
            };
            (
                incomplete,
                previous != keys.missing_key_code(space),
                current,
            )
        };
        let gone: Vec<UnreadableCode> = [
            UnreadableCode::KeyPending,
            UnreadableCode::KeyUnavailable,
            UnreadableCode::SpacePending,
        ]
        .into_iter()
        .filter(|code| Some(*code) != current)
        .collect();
        self.shared.withdraw(space, &gone, incomplete);
        reason_changed
    }

    async fn update_unreadable_reasons(&self, db: &Db, space: &SpaceAddress) {
        db.update_unreadable_reasons(&db_address(space), |epoch| {
            let keys = self.shared.keys.borrow();
            if keys
                .held
                .known(space)
                .is_some_and(|known| known.is_absent(epoch))
            {
                UnreadableCode::InvalidCiphertext
            } else {
                keys.missing_key_code(space)
            }
        })
        .await;
    }

    /// The encrypted tables whose rows `space` holds the keys of.
    pub(crate) fn tables_of(&self, space: &SpaceAddress) -> Vec<String> {
        let keys = self.shared.keys.borrow();
        let Some(catalogue) = keys.catalogue.as_ref() else {
            return Vec::new();
        };
        self.shared
            .plans
            .iter()
            .filter(|(_, plan)| {
                catalogue
                    .table(&plan.entry.scope)
                    .is_ok_and(|scope| scope == space.scope_id)
            })
            .map(|(table, _)| table.clone())
            .collect()
    }

    /// Settles what a read left out for want of keys (protocol §4.2,
    /// §4.3), after one acquisition per space: `key-pending` and
    /// `space-pending` once per `(table, space)`, `key-unavailable` and
    /// `invalid-ciphertext` per row. Whether any version is now held.
    ///
    /// Every space is settled. One whose acquisition fails reports nothing
    /// (a failure is not a key's absence) and keeps its entries for the
    /// next settle; the first such error is returned once the others are
    /// reported. A space that failed is retried at the next settle, then
    /// after a wait that doubles with each failure in a row (see
    /// [`SettleBackoff`]): until then it is not read and fails nothing, so
    /// the other spaces' rows are still returned; its rows stay unresolved
    /// (left out, reported `MissingKey` by the read, their entries kept).
    /// A success ends the wait.
    async fn settle_missing(&self, db: &Db, missing: Vec<Missing>) -> Result<bool, ClientError> {
        let _settling = Settling::start(&self.shared, &missing);
        let mut by_space: BTreeMap<SpaceAddress, Vec<Missing>> = BTreeMap::new();
        for entry in missing {
            by_space.entry(entry.space.clone()).or_default().push(entry);
        }
        // A space no read waits on any more, neither this one nor the
        // entries kept for a later settle, has nothing to back off from.
        {
            let queued: BTreeSet<SpaceAddress> = self
                .shared
                .missing
                .borrow()
                .iter()
                .map(|entry| entry.space.clone())
                .collect();
            self.shared
                .settle_backoff
                .borrow_mut()
                .retain(|space, _| by_space.contains_key(space) || queued.contains(space));
        }
        let now = self.shared.now();
        let mut reports = Vec::new();
        let mut held = false;
        let mut failure = None;
        for (space, entries) in by_space {
            let backoff = self.shared.settle_backoff.borrow().get(&space).copied();
            if backoff.is_some_and(|backoff| now < backoff.retry_at) {
                // Its last fetch failed: the version is still missing.
                self.report_missing(&entries);
                for entry in entries {
                    self.shared.missing(entry);
                }
                continue;
            }
            let settled = self.settle_space(db, &space, &entries).await;
            self.report_missing(&entries);
            match settled {
                Ok((settled, any_held)) => {
                    self.shared.settle_backoff.borrow_mut().remove(&space);
                    reports.extend(settled);
                    held |= any_held;
                }
                Err(error) => {
                    let next = SettleBackoff::after_failure(backoff.as_ref(), now);
                    self.shared.settle_backoff.borrow_mut().insert(space, next);
                    for entry in entries {
                        self.shared.missing(entry);
                    }
                    failure.get_or_insert(error);
                }
            }
        }
        self.shared.flush(reports);
        match failure {
            Some(error) => Err(error),
            None => Ok(held),
        }
    }

    /// Settles the `entries` a read left out of `space`: the reports they
    /// get, and whether any version is now held.
    async fn settle_space(
        &self,
        db: &Db,
        space: &SpaceAddress,
        entries: &[Missing],
    ) -> Result<(Vec<Report>, bool), ClientError> {
        let acquired = self.acquire_full(db, space).await?;
        let mut reports = Vec::new();
        let mut held = false;
        if acquired.state == SpaceKeyState::Incomplete {
            // What the read shows missing may not be: neither a key's
            // absence nor a space's is reported.
            for table in entries
                .iter()
                .map(|entry| entry.table.clone())
                .collect::<BTreeSet<_>>()
            {
                reports.push(unreadable_report(
                    table,
                    None,
                    None,
                    UnreadableCode::UnsupportedFormat,
                    space,
                ));
            }
            return Ok((reports, held));
        }
        let mut invalid_epoch = false;
        for entry in entries {
            // Only what the authority accepted is final: a version sealed
            // under a key it refused is sealed again before it goes up.
            if !entry.accepted
                && acquired.member
                && !(self.shared.keys.borrow().held).holds(space, &entry.epoch_id)
            {
                reports.push(unreadable_report(
                    entry.table.clone(),
                    None,
                    None,
                    UnreadableCode::KeyPending,
                    space,
                ));
                continue;
            }
            let settled = self.shared.keys.borrow_mut().held.settle_missing(
                space,
                &entry.epoch_id,
                acquired.chain.as_deref(),
                acquired.member,
            )?;
            match settled {
                MissingKey::Held => held = true,
                MissingKey::Report(error) => {
                    let code = code(error);
                    invalid_epoch |= code == UnreadableCode::InvalidCiphertext;
                    let per_space = matches!(
                        code,
                        UnreadableCode::KeyPending | UnreadableCode::SpacePending
                    );
                    reports.push(unreadable_report(
                        entry.table.clone(),
                        (!per_space).then_some(entry.id),
                        (!per_space).then(|| entry.column.clone()),
                        code,
                        space,
                    ));
                }
                // Neither invalid nor known to be pending: no code of
                // its own (protocol §4.2).
                MissingKey::Unresolved(_) => {}
            }
        }
        if invalid_epoch {
            self.update_unreadable_reasons(db, space).await;
        }
        Ok((reports, held))
    }

    /// After host reads that left rows out for want of a key, acquires the
    /// keys of the spaces they named (once per space) and settles the
    /// reports to `key-pending`, `key-unavailable` or `space-pending`.
    /// Whether any key was obtained, so the reads are worth repeating.
    /// Nothing to do (and nothing read) when no read left a row out.
    pub async fn settle_reads(&self, db: &Db) -> Result<bool, ClientError> {
        self.ensure_open()?;
        let missing: Vec<Missing> = self.shared.missing.borrow_mut().drain(..).collect();
        if missing.is_empty() {
            return Ok(false);
        }
        if !self.shared.keys.borrow().online {
            // No fetch runs offline: the versions are missing now.
            self.report_missing(&missing);
            return Ok(false);
        }
        self.settle_missing(db, missing).await
    }

    /// For a read that waits for the server (`crate::waiting`): acquires
    /// the keys of the rows it left out, given as the entries its run
    /// queued (taken off the queue), and settles them with their reports,
    /// as [`E2eeClient::settle_reads`] would. Whether a key may have
    /// arrived, so the read is worth running once more. Offline, or once
    /// closed, nothing is fetched and the entries go back to the queue for
    /// the runtime to report. The read drops this when its deadline
    /// passes: the entries not yet settled go back to the queue then too.
    pub(crate) async fn establish_keys(&self, db: &Db, entries: Vec<Missing>) -> bool {
        let mut requeue = Requeue {
            shared: &self.shared,
            entries: entries.clone(),
        };
        if entries.is_empty() || self.ensure_open().is_err() || !self.shared.keys.borrow().online {
            return false;
        }
        // A failure keeps the failed space's entries for the next settle
        // and starts its back-off; another space may have settled.
        let held = self.settle_missing(db, entries).await.unwrap_or(true);
        requeue.entries.clear();
        held
    }

    /// Tells the listeners of each of `entries` whose version this device
    /// still does not hold: a read left its row out, and the fetch of the
    /// key finished or failed (or none can run) without it. While the
    /// fetch runs nothing is told, so a first read of a space whose key
    /// arrives is not reported (protocol §4.2).
    fn report_missing(&self, entries: &[Missing]) {
        // One report per table, space and version, not per row: a
        // settlement of thousands of rows must not push other reports (an
        // eviction's) out of the bounded queue before they are delivered.
        let reports: BTreeSet<(String, SpaceAddress, String)> = {
            let keys = self.shared.keys.borrow();
            entries
                .iter()
                .filter(|entry| !keys.held.holds(&entry.space, &entry.epoch_id))
                .map(|entry| {
                    (
                        entry.table.clone(),
                        entry.space.clone(),
                        entry.epoch_id.clone(),
                    )
                })
                .collect()
        };
        let reports = reports
            .into_iter()
            .map(|(table, space, epoch_id)| Report::MissingKey {
                table,
                space: db_address(&space),
                epoch_id,
            });
        for report in reports {
            self.shared.report(report);
        }
        self.shared.flush(Vec::new());
    }

    /// Whether one of the app's reads that wait for the server is in flight
    /// ([`crate::waiting`]).
    pub(crate) fn waiting_reads_in_flight(&self) -> bool {
        self.shared.waiting_reads.get() > 0
    }

    /// Whether a read that left rows out is due to be settled: online, and
    /// its space not waiting out a back-off after failed settles. A read in
    /// back-off holds back nothing (see [`E2eeClient::settle_reads`]).
    pub(crate) fn reads_due(&self) -> bool {
        if !self.shared.keys.borrow().online {
            return false;
        }
        let now = self.shared.now();
        let backoff = self.shared.settle_backoff.borrow();
        self.shared.missing.borrow().iter().any(|entry| {
            backoff
                .get(&entry.space)
                .is_none_or(|backoff| now >= backoff.retry_at)
        })
    }

    /// When a read in back-off is next due to be settled, if after now: the
    /// runtime wakes then instead of polling.
    pub(crate) fn next_settle_retry(&self) -> Option<web_time::Instant> {
        let now = self.shared.now();
        let backoff = self.shared.settle_backoff.borrow();
        self.shared
            .missing
            .borrow()
            .iter()
            .filter_map(|entry| backoff.get(&entry.space).map(|backoff| backoff.retry_at))
            .filter(|at| *at > now)
            .min()
    }

    /// Keep rotation marks private while preparing. Grant the host its
    /// retry only if it is still waiting when preparation finishes.
    pub async fn prepare_host_write(
        &self,
        db: &Db,
        space: &DbSpaceAddress,
        deadline: Option<web_time::Instant>,
    ) -> Result<bool, ClientError> {
        self.ensure_open()?;
        let expired = || deadline.is_some_and(|end| web_time::Instant::now() >= end);
        if expired() {
            return Ok(false);
        }
        let call = WritePreparation::enter(&self.shared);
        let address = protocol_address(space)?;
        self.reconcile_once(db, &address).await?;
        self.begin_attempt(db).await?;
        if !self
            .make_ready(db, &address, Some(call.id), deadline)
            .await?
            || expired()
        {
            return Ok(false);
        }
        let mut keys = self.shared.keys.borrow_mut();
        if keys
            .rotation_tried
            .remove(&(Some(call.id), address.clone()))
        {
            keys.rotation_tried.insert((None, address));
        }
        Ok(true)
    }

    /// Grant a host's next retry the current key if a rotation still needs
    /// attention, once the store is known not to be wiped (§6.4). The
    /// normal seal checks the key again and consumes the mark.
    pub async fn retry_with_checked_key(
        &self,
        space: &DbSpaceAddress,
        failure: &str,
    ) -> Result<bool, ClientError> {
        self.ensure_not_wiped().await?;
        self.grant_current_key(space, failure)
    }

    /// [`Self::retry_with_checked_key`] without the wipe check, for tests of
    /// the grant itself.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn retry_with_current_key(
        &self,
        space: &DbSpaceAddress,
        failure: &str,
    ) -> Result<bool, ClientError> {
        self.grant_current_key(space, failure)
    }

    /// The grant of [`Self::retry_with_checked_key`]; the host's fallback
    /// takes it unchecked when the device read does not answer in time.
    pub(crate) fn grant_current_key(
        &self,
        space: &DbSpaceAddress,
        failure: &str,
    ) -> Result<bool, ClientError> {
        self.ensure_open()?;
        let address = protocol_address(space)?;
        let mut keys = self.shared.keys.borrow_mut();
        let pending = keys.rotation_pending.contains_key(&address)
            || keys.needs_evaluation(&address)
            || !self.shared.member_removals.borrow().is_empty();
        if !pending
            || crate::hooks::write_key(
                &keys,
                &self.shared.creations.borrow(),
                self.shared.commits_wait(),
                &address,
            )
            .is_err()
        {
            return Ok(false);
        }
        keys.rotation_tried.insert((None, address));
        drop(keys);
        self.shared.flush(vec![Report::RotationFailed {
            space: space.clone(),
            reason: failure.to_owned(),
        }]);
        Ok(true)
    }

    /// Abandons creations whose staged root the database dropped before
    /// preparing the next host retry.
    async fn begin_attempt(&self, db: &Db) -> Result<(), ClientError> {
        let dropped: Vec<String> = self
            .shared
            .creations
            .borrow()
            .dropped
            .iter()
            .cloned()
            .collect();
        for root_id in &dropped {
            self.abandon_creation(root_id).await?;
        }
        // A creation the authority refused since the last write stops
        // the automatic paths before this one stages anything.
        self.settle_pending(db).await?;
        // A member removal this client wrote is served before anything is
        // sealed: its pass marks the space for rotation, so the write that
        // follows rotates first (protocol §3.5).
        self.serve_removals(db).await?;
        Ok(())
    }

    /// The table `space` is a row of.
    fn space_table(&self, space: &SpaceAddress) -> Result<String, ClientError> {
        let keys = self.shared.keys.borrow();
        let catalogue = keys
            .catalogue
            .as_ref()
            .ok_or_else(crate::state::not_observed)?;
        Ok(self
            .shared
            .plans
            .values()
            .map(|plan| &plan.entry.scope)
            .find(|table| catalogue.table(table).is_ok_and(|id| id == space.scope_id))
            .ok_or_else(crate::state::not_observed)?
            .clone())
    }

    /// Only an observed tombstone ends administration. A missing row can
    /// simply be outside the local store's subscriptions.
    async fn space_deleted(&self, db: &Db, space: &SpaceAddress) -> Result<bool, ClientError> {
        let table = self.space_table(space)?;
        let id = uuid_cell(&space.identifier).ok_or(ProtocolError::InconsistentEvidence)?;
        let query = Query::from(&table)
            .select(["id"])
            .filter(eq(col("id"), lit(id)));
        let mut opts = jazz::db::ReadOpts::for_read_tier(jazz::db::ReadTier::LocalOnly);
        opts.read_view.include_deleted = true;
        Ok(db
            .all(&db.prepare_query(&query)?, opts)
            .await?
            .iter()
            .any(|row| row.is_deleted()))
    }

    /// Evaluates the rotation mark of `space` (§3.5) if this runtime has
    /// not: one pass over the space, with the account verified. A pass
    /// that fails marks the space (fail closed), as after a removal, and
    /// is reported. Whether the pass found the space's current version
    /// held and the mark evaluated.
    pub(crate) async fn evaluate_mark(&self, db: &Db, space: &SpaceAddress) -> bool {
        let unevaluated = || self.shared.keys.borrow().needs_evaluation(space);
        let mut ready = false;
        let unverified = self.account.borrow().is_none();
        let checked = async {
            if unverified {
                self.ensure_account(db).await?;
            }
            if unevaluated() {
                ready = self.check_write_version(db, space).await?;
            }
            Ok::<_, ClientError>(())
        }
        .await;
        // A failed check leaves the space unevaluated, and coming back
        // online invalidates every evaluation: the next online write
        // checks it again, and a read that shows no rotation is needed
        // clears this mark instead of rotating.
        if let Err(error) = checked {
            self.shared.flush(vec![Report::RotationCheckFailed {
                space: db_address(space),
                reason: error.to_string(),
            }]);
            let mut keys = self.shared.keys.borrow_mut();
            if !keys.rotation_refused.contains(space) {
                keys.mark_pending(space);
            }
        }
        ready
    }

    /// Gets a key ready for the host to retry a write to `space`. Rotation
    /// attempts use the preparation's mark.
    async fn make_ready(
        &self,
        db: &Db,
        space: &SpaceAddress,
        call: Option<u64>,
        deadline: Option<web_time::Instant>,
    ) -> Result<bool, ClientError> {
        let online = self.shared.keys.borrow().online;
        // A space whose mark this runtime has not evaluated, where a removed
        // device may hold its version (see `KeyState::needs_evaluation`), is
        // read first, with the account verified, by one pass over that
        // space: the mark of a removal made elsewhere (another device or
        // account, or this device before the runtime opened) is known only
        // once a pass has read it. A pass that fails marks the space (fail
        // closed), as after a removal.
        self.shared.note_write(space);
        self.shared.notice_member_changes();
        // A new row is stored first, as offline: under a key made here, and
        // its commit waits for the space's own (protocol §5.4).
        let for_row = (self.shared.creations.borrow_mut().for_rows).remove(space);
        if for_row
            && online
            && self.shared.commits_wait()
            && self.account.borrow().is_some()
            && !self.shared.keys.borrow().creation_refused.contains(space)
            && !self.holds_live_key(space)
        {
            self.ensure_not_wiped().await?;
            self.prepare_creation(space).await?;
            self.commit_root(db, space, false).await?;
            return Ok(true);
        }
        let mut ready = false;
        if online && self.shared.keys.borrow().needs_evaluation(space) {
            self.shared
                .keys
                .borrow_mut()
                .rotation_tried
                .insert((call, space.clone()));
            ready = self.evaluate_mark(db, space).await;
        }
        // A space that needs rotation is rotated before the write; refused,
        // offline or undecided, the write seals under the current version
        // (protocol §3.5).
        // A removal still queued here was staged by the failed call itself
        // (the attempt served the rest): the write tried again seals under
        // the current version, and the removal is served once it commits,
        // before the next write.
        let removal = !self.shared.member_removals.borrow().is_empty();
        let pending = {
            let mut keys = self.shared.keys.borrow_mut();
            let pending = keys.rotation_pending.contains_key(space);
            if pending || removal {
                keys.rotation_tried.insert((call, space.clone()));
            }
            pending
        };
        if pending {
            // A rotation that succeeded or was refused clears the mark; one
            // that failed for another reason leaves it for the next write.
            // Either way the app is told why: the write goes on under the
            // current version.
            if online
                && deadline.is_none_or(|end| web_time::Instant::now() < end)
                && !self.space_deleted(db, space).await?
                && let Err(error) = self
                    .rotate_with(db, space, Rotation::Ordinary, deadline)
                    .await
            {
                self.shared.flush(vec![Report::RotationFailed {
                    space: db_address(space),
                    reason: error.to_string(),
                }]);
            }
            // Only a device that holds the current version can write under
            // it. One that holds no key (a device awaiting approval, or a
            // member waiting for a delivery) gets one as any write does,
            // below: told to try again now, it would fail the same way.
            let holds_current = {
                let keys = self.shared.keys.borrow();
                crate::hooks::write_key(
                    &keys,
                    &self.shared.creations.borrow(),
                    self.shared.commits_wait(),
                    space,
                )
                .is_ok()
            };
            // Granted the held key without a save: checked for a wipe as
            // an acquisition is.
            if holds_current {
                self.ensure_not_wiped().await?;
                return Ok(true);
            }
            if !online {
                return Ok(false);
            }
        }
        if ready {
            self.ensure_not_wiped().await?;
            return Ok(true);
        }
        let (mut exists, mut looked) = (false, false);
        let link = self.link();
        if online {
            let acquired = match self.acquire_full(db, space).await {
                // The authority did not answer, as before this device is
                // told that its connection is gone: as offline, a root made
                // now waits for the next look.
                Err(ClientError::Database(error))
                    if error.code == ErrorCode::NotObserved && self.shared.commits_wait() =>
                {
                    None
                }
                acquired => Some(acquired?),
            };
            looked = acquired.is_some();
            exists = acquired.as_ref().is_some_and(|acquired| acquired.member);
            match acquired.map_or(SpaceKeyState::NoRoot, |acquired| acquired.state) {
                SpaceKeyState::Held => return Ok(true),
                SpaceKeyState::NoRoot => {}
                _ => return Ok(false),
            }
        }
        if self.shared.keys.borrow().creation_refused.contains(space) {
            return Ok(false);
        }
        // A read that shows no root while this device holds a key of the
        // space is a read that hides it: no second root.
        if self.holds_live_key(space) {
            return Ok(false);
        }
        self.prepare_creation(space).await?;
        if looked {
            self.root_was_looked_for(space, link);
        }
        self.commit_root(db, space, exists).await?;
        Ok(true)
    }

    /// Marks the key of a root this device staged and then failed to
    /// commit `refused`: the creation did not happen, and nothing stops
    /// the next write from trying again (protocol §3.2, "Transaction
    /// failed otherwise").
    async fn abandon_creation(&self, root_id: &str) -> Result<(), ClientError> {
        self.shared.creations.borrow_mut().staged.remove(root_id);
        let space = self.shared.keys.borrow().held.space(root_id).cloned();
        if let Some(mut space) = space {
            space.settle(
                jazz_e2ee::protocol::content::CreationFate::NotAccepted,
                None,
            );
            self.keep(space).await?;
        }
        // Refused and kept: the hooks need not hold the key back any more.
        self.shared.creations.borrow_mut().dropped.remove(root_id);
        Ok(())
    }
}

/// Whether `space` holds a key that is not `refused`.
pub(crate) fn has_live_key(space: &HeldSpace) -> bool {
    space.held().any(|(_, mark)| *mark != KeyMark::Refused)
}

/// Whether `space` holds a key of an unaccepted creation.
pub(crate) fn has_unpublished(space: &HeldSpace) -> bool {
    space
        .held()
        .any(|(_, mark)| matches!(mark, KeyMark::Unpublished { .. }))
}

/// Keeps rotation marks private to one host write preparation.
struct WritePreparation<'a> {
    shared: &'a Shared,
    id: u64,
}

impl<'a> WritePreparation<'a> {
    fn enter(shared: &'a Shared) -> Self {
        let id = shared.next_write.get();
        shared.next_write.set(id.wrapping_add(1));
        Self { shared, id }
    }
}
impl Drop for WritePreparation<'_> {
    fn drop(&mut self) {
        let id = self.id;
        self.shared
            .keys
            .borrow_mut()
            .rotation_tried
            .retain(|(call, _)| *call != Some(id));
    }
}

/// The entries a dropped [`E2eeClient::establish_keys`] took and had not
/// settled: queued again, but for the versions held since.
struct Requeue<'a> {
    shared: &'a Shared,
    entries: Vec<Missing>,
}

impl Drop for Requeue<'_> {
    fn drop(&mut self) {
        let unsettled: Vec<Missing> = {
            let keys = self.shared.keys.borrow();
            self.entries
                .drain(..)
                .filter(|entry| !keys.held.holds(&entry.space, &entry.epoch_id))
                .collect()
        };
        for entry in unsettled {
            self.shared.missing(entry);
        }
    }
}

/// The entries a settle in flight took ([`Shared::settling`]), withdrawn
/// when it ends, however it ends.
struct Settling<'a> {
    shared: &'a Shared,
    entries: Vec<Missing>,
}

impl<'a> Settling<'a> {
    fn start(shared: &'a Shared, entries: &[Missing]) -> Self {
        shared.settling.borrow_mut().extend(entries.iter().cloned());
        Self {
            shared,
            entries: entries.to_vec(),
        }
    }
}

impl Drop for Settling<'_> {
    fn drop(&mut self) {
        let mut settling = self.shared.settling.borrow_mut();
        for entry in &self.entries {
            if let Some(index) = settling.iter().position(|held| held == entry) {
                settling.swap_remove(index);
            }
        }
    }
}

/// Who created the roots of a space without a valid one that this read
/// cannot check (protocol §3.2, "A root that cannot be checked yet"): the
/// creator's account history contradicts itself, or it is not all there. A
/// root that is proven invalid is not among them.
fn unchecked_creators(
    ledger: &SpaceLedger,
    directory: &AccountDirectory<'_>,
    accounts: &[PublicAccountLedger],
    own: &str,
    missing: bool,
) -> Result<BTreeSet<String>, ProtocolError> {
    Ok(select_root(ledger, directory)?
        .lost
        .into_iter()
        .filter(|root| match root.invalid {
            Some(InvalidSpaceRoot::AccountBroken) => true,
            Some(InvalidSpaceRoot::NoAccountRoot) => {
                missing
                    || accounts.iter().any(|account| {
                        account.account_id == root.creator_account_id && account.roots.is_empty()
                    })
            }
            Some(InvalidSpaceRoot::NotActive) => missing,
            _ => false,
        })
        .map(|root| root.creator_account_id)
        .filter(|creator| creator != own)
        .collect())
}

/// Refuses as `stale-state` ([`ClientError::ChainWithheld`], which leaves
/// the account verified; §3.3, "Forks") a chain replayed in full over
/// the recorded root whose read lacks a recorded successor accepted at or
/// before the read's cut: a read at that cut shows every row accepted by
/// then, so the server withheld it. A successor accepted after the cut is
/// one an earlier cut does not show yet; one that is shown but no longer
/// valid (another stage, an unsupported mechanism) shows less, as does a
/// read with no chain (a reader that is no longer a member reads no root).
fn refuse_withheld(
    prefix: &VerifiedPrefix,
    ledger: &SpaceLedger,
    chain: Option<&SpaceChain>,
) -> Result<(), ClientError> {
    if chain.is_none_or(|chain| chain.root != *prefix.root()) {
        return Ok(());
    }
    let shown: BTreeSet<&str> = ledger
        .successors
        .iter()
        .map(|successor| successor.row.id.as_str())
        .collect();
    let withheld = prefix.successors().iter().any(|recorded| {
        recorded.position <= ledger.through && !shown.contains(recorded.row.id.as_str())
    });
    if withheld {
        return Err(ClientError::ChainWithheld);
    }
    Ok(())
}
