//! Delivery compaction on this device: deleting the deliveries of
//! superseded space versions that the compaction rule
//! ([`jazz_e2ee::protocol::space::compact`]) allows, so a space's live
//! deliveries grow with its members, not with members × rotations.
//!
//! Two moments compact, both online only:
//!
//! - **The author's step.** When every delivery of a rotation is sent (in
//!   the sync after the rotation, or after the batches of its rest), and
//!   when a delivery pass over a space ends with nothing left to deliver
//!   (every pass, including the one at start), the device of the account
//!   that wrote the current version's successor deletes what the rule
//!   allows of the version that successor replaced. Nothing is tracked:
//!   authorship comes from the chain, so an author that went offline
//!   finishes on its next pass. One account acts, so members do not race.
//! - **[`E2eeClient::compact`]**, for any member: every superseded version,
//!   oldest first, up to a bound per call. It clears existing spaces and
//!   what an author that never returned left behind.
//!
//! Each transaction is serializable and reads, at one cut, the chain, every
//! member row, the deliveries of the versions the rule looks at and the
//! public histories of the members. For a version, the rule looks at its
//! deliveries and the next version's, and further up the run only at the
//! deliveries of members the next version leaves waiting, so what a
//! transaction reads does not grow with the versions above it. A
//! rotation, a membership change or an account reset after that cut
//! refuses the commit, and the step reads again. Two compactors race
//! safely the same way: the second finds its read changed and then nothing
//! to delete. Deletes are never in the
//! transaction of the delivery or successor that justifies them, since the
//! authority checks a delete against the state before the transaction's own
//! writes. A refusal by the authority (an older server, or a policy that
//! does not allow it) stops the author's step for that space while the
//! client runs; an explicit call always attempts.
//!
//! Only an app on system policies version 2 or later
//! (`encryption.systemPolicies`) compacts: version 1's policies keep every
//! delivery. On version 1 the author's step does nothing and reports
//! nothing, and [`E2eeClient::compact`] returns
//! [`ClientError::Unsupported`] without reading or writing anything.

use std::collections::{BTreeMap, BTreeSet};

use jazz::db::{Db, DeleteOptions, ErrorCode};
use jazz::e2ee::SpaceAddress as DbSpaceAddress;
use jazz::ids::RowUuid;
use jazz::query::{OrderDirection, col, eq, lit};
use jazz::tools::OpenTransactionId;
use jazz::tools::deployment::artifact::system_tables::COMPACTION_SYSTEM_POLICIES;
use jazz_e2ee::protocol::ProtocolError;
use jazz_e2ee::protocol::error::RefusalCode;
use jazz_e2ee::protocol::records::space::{SpaceAddress, SpaceDelivery};
use jazz_e2ee::protocol::space::chain::SpaceChain;
use jazz_e2ee::protocol::space::compact::{
    NarrowCompaction, compactable_narrow, narrow_compaction_epochs,
};
use jazz_e2ee::protocol::space::members::{DELIVERY_BATCH, DeliveryChain, ReplayedSpaceChain};
use jazz_e2ee::protocol::space::{AccountDirectory, SpaceLedger};
use jazz_e2ee::protocol::{Accepted, Position};

use super::{
    ATTEMPTS, Replayed, epoch_deliveries_query, epochs_deliveries_query, offline, protocol_address,
    space_query,
};
use crate::account::ReadTally;
use crate::account::rows::{self, account_id_cell};
use crate::client::E2eeClient;
use crate::error::ClientError;
use crate::state::{ChainVersion, Report, db_address};

/// Deliveries one compaction transaction deletes at most: a rotation's
/// delivery batch, so a rotation of 1,000 members adds ten transactions.
const COMPACTION_BATCH: usize = DELIVERY_BATCH;

/// Transactions one compaction runs at most, a bound that stops a
/// misbehaving server from keeping it busy forever.
const MAX_COMPACTION_BATCHES: usize = 100;

/// What [`E2eeClient::compact`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Compaction {
    /// Deliveries deleted.
    pub deleted: usize,
    /// `true` when nothing the rule allows was left to delete; `false` when
    /// the call stopped at its bound and another call can delete more.
    pub complete: bool,
    /// Recipients whose account history could not be evaluated, with the protocol reason.
    pub skipped: BTreeSet<SkippedRecipient>,
}

/// A recipient whose old deliveries compaction retained.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SkippedRecipient {
    pub account_id: String,
    pub reason: &'static str,
}

/// Which versions a compaction looks at.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Target {
    /// The version the current successor replaced, when this account wrote
    /// that successor: the author's step.
    Replaced,
    /// Every superseded version, oldest first.
    All,
}

/// Whether this account wrote the current version's successor, an ordinary
/// rotation, so the author's step has a replaced version to compact.
fn replaced_by(chain: &SpaceChain, account_id: &str) -> bool {
    let Ok(current) = chain.current_depth() else {
        return false;
    };
    let Some(successor) = chain.versions[current].successor.as_ref() else {
        return false;
    };
    successor.row.author_account_id == account_id
        && successor.row.history_epoch_id == chain.versions[current - 1].epoch_id
}

/// Whether any of `chain`'s versions in `from..to` has a delivery at this
/// transaction's cut: one probe of the space/epoch index, fetching only a
/// row ID.
fn ledger_probe<'a>(
    db: &'a Db,
    tx: OpenTransactionId,
    space: &'a SpaceAddress,
    chain: &'a SpaceChain,
) -> impl AsyncFn(usize, usize) -> Result<bool, ClientError> + 'a {
    async move |from: usize, to: usize| -> Result<bool, ClientError> {
        let epochs = chain.versions[from..to]
            .iter()
            .map(|v| v.epoch_id.clone())
            .collect();
        let query = epochs_deliveries_query(space, &epochs, None)?
            .expect("non-empty probe")
            .select(["id"])
            .limit(1);
        Ok(!db
            .tx_ref(tx)
            .ledger_read_query(&query)
            .await?
            .rows
            .is_empty())
    }
}

/// Find the oldest occupied depth in `start..end`, asking `occupied`
/// about bounded sets of versions. A whole empty prefix needs no
/// deliveries, member histories or key comparisons. The first probe
/// covers `width` versions, each later one twice as many, up to
/// [`COMPACTION_BATCH`].
async fn first_live_depth(
    occupied: impl AsyncFn(usize, usize) -> Result<bool, ClientError>,
    mut start: usize,
    end: usize,
    mut width: usize,
) -> Result<Option<usize>, ClientError> {
    while start < end {
        let mut stop = (start + width).min(end);
        if occupied(start, stop).await? {
            while stop - start > 1 {
                let mid = start + (stop - start) / 2;
                if occupied(start, mid).await? {
                    stop = mid;
                } else {
                    start = mid;
                }
            }
            return Ok(Some(start));
        }
        start = stop;
        width = (width * 2).min(COMPACTION_BATCH);
    }
    Ok(None)
}

/// The author's step: the oldest occupied depth before `replaced`, the
/// version its rotation replaced. Those versions are usually empty, so it
/// probes [`COMPACTION_BATCH`] of them at a time.
async fn first_live_depth_before(
    occupied: impl AsyncFn(usize, usize) -> Result<bool, ClientError>,
    replaced: usize,
) -> Result<Option<usize>, ClientError> {
    first_live_depth(occupied, 0, replaced, COMPACTION_BATCH).await
}

impl E2eeClient {
    /// Deletes the deliveries of `space`'s superseded versions that the
    /// compaction rule allows, oldest version first, in serializable
    /// transactions of at most 100 deletes, up to a bound per call. Any
    /// member may call it: it clears spaces that existed before compaction
    /// and versions whose rotation's author never finished. Deliveries of
    /// the current version, of a version a recovery rotation follows or
    /// skipped, and of a member that holds nothing newer are kept.
    ///
    /// A space whose chain needs a capability this client lacks is left as
    /// it is. A refusal by the authority is returned; it also stops the
    /// automatic compaction of the space after rotations while the client
    /// runs. Needs the authority.
    ///
    /// An app on system policies version 1 cannot compact: the call returns
    /// [`ClientError::Unsupported`], naming the version it needs, and
    /// touches nothing.
    pub async fn compact(
        &self,
        db: &Db,
        space: &DbSpaceAddress,
    ) -> Result<Compaction, ClientError> {
        self.compact_in_turns(db, space, async |_| ()).await
    }

    /// The host supplies a new runtime turn for each serializable batch.
    pub(crate) async fn compact_in_turns<G>(
        &self,
        db: &Db,
        space: &DbSpaceAddress,
        enter: impl AsyncFnMut(usize) -> G,
    ) -> Result<Compaction, ClientError> {
        self.ensure_open()?;
        if !self.compaction_allowed() {
            return Err(ClientError::Unsupported(format!(
                "compacting key deliveries needs encryption.systemPolicies \
                 {COMPACTION_SYSTEM_POLICIES}, but this app is on {}: move the app to it with \
                 `migrations create`",
                self.system_policies().number()
            )));
        }
        self.compact_with(db, &protocol_address(space)?, Target::All, None, enter)
            .await
            .map(|(done, _)| done)
    }

    /// The author's step after a delivery pass over `space` that ended with
    /// nothing left to deliver; `chain` is the pass's last verified chain.
    /// Only the account that wrote the current version's successor acts. A
    /// failure is reported and leaves the pass's outcome alone: the next
    /// pass tries again, unless the authority refused.
    pub(super) async fn compact_after_pass(
        &self,
        db: &Db,
        space: &SpaceAddress,
        chain: Option<&DeliveryChain<'_>>,
    ) {
        let Some(chain) = chain else {
            return;
        };
        let verified = chain.verified();
        if !self.compaction_allowed() || !replaced_by(&verified, &self.shared.account_id) {
            return;
        }
        // Once the step completed for the current version (or a later
        // one of the same chain), later passes in this run usually skip it
        // until the next rotation, to save the reads. Skipping is a
        // saving, not a promise: a step that races it (a sync's), or runs
        // again for a version whose step already ran, may delete whatever
        // the rule allows at its own transaction's cut, an older delivery
        // that reached the server again included. What a skipped step
        // could have deleted otherwise waits for the next rotation's step,
        // which also looks at every older version, the next start, or an
        // explicit `compact`. The pass's chain only decides whether to
        // skip, here and again before each of the step's transactions;
        // what may be deleted is decided only inside each transaction,
        // from what it reads. What the step records is the version its own
        // last transaction read, which may be a later one.
        let Ok(current) = ChainVersion::current(&verified) else {
            return;
        };
        let seen = {
            let keys = self.shared.keys.borrow();
            if keys.compaction_refused.contains(space) || keys.author_step_covers(space, &current) {
                return;
            }
            keys.author_step_seen(space)
        };
        #[cfg(any(test, feature = "testing"))]
        std::future::poll_fn(|_| {
            let mut watch = self.shared.member_watch.borrow_mut();
            watch.author_step_held = watch.hold_pass_author_steps;
            if watch.author_step_held {
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(())
            }
        })
        .await;
        let done = self
            .compact_with(db, space, Target::Replaced, Some(&current), async |_| ())
            .await;
        self.author_step_done(space, seen, done);
    }

    /// The author's step for `space` after a rotation by this device whose
    /// deliveries are all sent, when no pass ran it: the step itself reads
    /// whether this account wrote the current successor. It runs unless a
    /// step completed at `version`, the rotation's version (`None`: not
    /// known), or at a later version of its chain, checked again before
    /// each of its transactions. `seen` is the step's state when the caller
    /// decided to run it ([`crate::state::KeyState::author_step_seen`]);
    /// its completion and failures are handled as after a pass.
    pub(super) async fn compact_after_rotation(
        &self,
        db: &Db,
        space: &SpaceAddress,
        version: Option<&ChainVersion>,
        seen: u64,
    ) {
        if !self.compaction_allowed()
            || self.shared.keys.borrow().compaction_refused.contains(space)
        {
            return;
        }
        #[cfg(any(test, feature = "testing"))]
        std::future::poll_fn(|_| {
            let mut watch = self.shared.member_watch.borrow_mut();
            watch.queued_author_step_held = watch.hold_queued_author_steps;
            if watch.queued_author_step_held {
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(())
            }
        })
        .await;
        let done = self
            .compact_with(db, space, Target::Replaced, version, async |_| ())
            .await;
        self.author_step_done(space, seen, done);
    }

    /// Records an author's step that completed for `current`, the current
    /// version its last transaction read, so later passes skip it until the
    /// next rotation (a saving of reads, not a promise that nothing more is
    /// deleted before then), unless a batch of this device's rest committed
    /// since `seen` or a step completed at that version or a later one
    /// meanwhile; or reports its failure.
    fn author_step_done(
        &self,
        space: &SpaceAddress,
        seen: u64,
        done: Result<(Compaction, Option<ChainVersion>), ClientError>,
    ) {
        match done {
            Ok((done, Some(current))) if done.complete => {
                self.shared
                    .keys
                    .borrow_mut()
                    .record_author_step(space, seen, current);
            }
            Ok(_) => {}
            Err(error) => self.shared.flush(vec![Report::CompactionFailed {
                space: db_address(space),
                reason: error.to_string(),
            }]),
        }
    }

    /// Runs `target`'s transactions until one deletes nothing. For the
    /// author's step, also the current version at the cut of the last
    /// transaction, when this account wrote its successor: the version the
    /// step completed for, never one read before it. With `unless_done`, it
    /// stops before any transaction once a step completed at that version
    /// or a later one of its chain, recording nothing: that step did the
    /// work.
    async fn compact_with<G>(
        &self,
        db: &Db,
        space: &SpaceAddress,
        target: Target,
        unless_done: Option<&ChainVersion>,
        mut enter: impl AsyncFnMut(usize) -> G,
    ) -> Result<(Compaction, Option<ChainVersion>), ClientError> {
        let mut result = Compaction::default();
        let mut current = None;
        for batch in 0..MAX_COMPACTION_BATCHES {
            let _turn = enter(batch).await;
            self.ensure_open()?;
            if !self.shared.keys.borrow().online {
                return Err(offline());
            }
            if unless_done
                .is_some_and(|version| self.shared.keys.borrow().author_step_covers(space, version))
            {
                return Ok((result, None));
            }
            // Each transaction reads the authority, which the core waits for
            // across reconnects. Going offline ends the wait: the
            // transaction is abandoned, and the step fails as one that
            // started offline does (see `E2eeClient::while_online`).
            let outcome = self
                .while_online(crate::account::serializable(db, ATTEMPTS, async |tx| {
                    let mut recipients = BTreeSet::new();
                    let mut authored = None;
                    let count = self
                        .compact_step(db, tx, space, target, &mut recipients, &mut authored)
                        .await?;
                    Ok((count, recipients, authored))
                }))
                .await;
            match outcome {
                Ok((count, recipients, authored)) => {
                    current = authored;
                    for recipient in recipients {
                        let reason = recipient.reason;
                        self.shared.event(
                            format!(
                                "compaction-skipped:{}:{}:{reason}",
                                space.scope_id, space.identifier
                            ),
                            Report::CompactionSkipped {
                                space: db_address(space),
                                reason,
                            },
                        );
                        result.skipped.insert(recipient);
                    }
                    result.deleted += count;
                    if count == 0 {
                        result.complete = true;
                        break;
                    }
                }
                // Any rejection but a conflict is a refusal: an older
                // authority refuses these deletes without a reason.
                Err(ClientError::Database(error))
                    if error.code == ErrorCode::WriteRejected && !error.is_conflict() =>
                {
                    self.shared
                        .keys
                        .borrow_mut()
                        .compaction_refused
                        .insert(space.clone());
                    return Err(ClientError::Database(error));
                }
                Err(error) => return Err(self.forget_account_on(error)),
            }
        }
        Ok((result, current))
    }

    /// One compaction transaction: reads the space at one cut, finds the
    /// first version of `target` with deliveries the rule allows deleting,
    /// and deletes at most [`COMPACTION_BATCH`] of them. How many it
    /// deleted; zero when nothing is left. For the author's step,
    /// `authored` is set to the current version once the chain shows this
    /// account wrote its successor.
    async fn compact_step(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        address: &SpaceAddress,
        target: Target,
        recipients: &mut BTreeSet<SkippedRecipient>,
        authored: &mut Option<ChainVersion>,
    ) -> Result<usize, ClientError> {
        let skipped = ReadTally::default();
        // Member rows this client cannot decode (a newer client's): an
        // account that seems to have no member row may still have one.
        let skipped_members = ReadTally::default();
        // Successor rows this client cannot decode (a newer client's): the
        // chain may go on past what it replays.
        let skipped_successors = ReadTally::default();
        let own = self.shared.account_id.clone();
        let (roots, through) = self
            .read_rows(db, tx, &skipped, space_query(rows::SPACE_ROOTS, address)?)
            .await?;
        let ((successors, _), (members, _)) = futures::try_join!(
            self.read_rows(
                db,
                tx,
                &skipped_successors,
                space_query(rows::SPACE_SUCCESSORS, address)?
            ),
            self.read_rows(
                db,
                tx,
                &skipped_members,
                space_query(rows::SPACE_MEMBERS, address)?
            ),
        )?;
        let mut whole = SpaceLedger::whole_space(address.clone(), Position(through));
        whole.roots = roots;
        whole.successors = successors;
        whole.members = members;
        if !whole.is_member(&own) {
            return match target {
                Target::All => Err(ProtocolError::Refused(RefusalCode::NotAMember).into()),
                Target::Replaced => Ok(0),
            };
        }
        // First the histories the chain needs: its own, the root's creator
        // and the successors' authors.
        let mut named = BTreeSet::from([own.clone()]);
        named.extend(
            whole
                .roots
                .iter()
                .map(|row| row.row.creator_account_id.clone()),
        );
        named.extend(
            whole
                .successors
                .iter()
                .map(|row| row.row.author_account_id.clone()),
        );
        let account_skipped = ReadTally::default();
        let mut accounts = self
            .read_public_many(
                db,
                tx,
                &account_skipped,
                &named.iter().cloned().collect::<Vec<_>>(),
            )
            .await?;
        let chain = {
            let directory = AccountDirectory::new(
                &accounts,
                &self.shared.domain,
                &self.shared.registry,
                whole.through,
            )?;
            self.space_floors(&accounts, &directory).await?;
            ReplayedSpaceChain::replay(&whole, &directory)?
        };
        // Past a successor this client cannot evaluate the current version
        // is unknown: the space is left as it is.
        // So it is past a successor row it cannot decode, which may be the
        // current version's or an older one's: either way the chain it
        // replayed may not be the space's.
        let Some(chain) = chain.filter(|chain| chain.unresolved.is_none()) else {
            return Ok(0);
        };
        if skipped_successors.rows.get() > 0 {
            return Ok(0);
        }
        // Each epoch's deliveries, read once per transaction.
        let mut read: BTreeMap<String, Vec<Accepted<SpaceDelivery>>> = BTreeMap::new();
        let current = chain.current_depth()?;
        let first_depth = if target == Target::Replaced {
            // The author's step reads nothing more unless this account wrote
            // the current successor and a superseded version has deliveries
            // left. The versions before the replaced one are usually empty:
            // one row-ID probe per 100 of them finds a delivery that reached
            // the server again after their step, or a recipient's that a
            // step kept while it waited. Then one indexed read of the
            // replaced version's deliveries.
            if !replaced_by(&chain, &own) {
                return Ok(0);
            }
            *authored = Some(ChainVersion::current(&chain)?);
            if let Some(depth) =
                first_live_depth_before(ledger_probe(db, tx, address, &chain), current - 1).await?
            {
                depth
            } else {
                let replaced = &chain.versions[current - 1].epoch_id;
                let query = epoch_deliveries_query(address, replaced, None)?;
                let (found, _) = self.read_rows(db, tx, &skipped, query).await?;
                if found.is_empty() {
                    return Ok(0);
                }
                read.insert(replaced.clone(), found);
                current - 1
            }
        } else if let Some(depth) =
            first_live_depth(ledger_probe(db, tx, address, &chain), 0, current, 1).await?
        {
            depth
        } else {
            return Ok(0);
        };
        // Then every member's history, which the rule reads to decide
        // whether a recipient holds a newer version.
        let others: Vec<_> = whole
            .member_accounts()
            .into_iter()
            .filter(|account| !named.contains(account))
            .collect();
        if !others.is_empty() {
            accounts.extend(
                self.read_public_many(db, tx, &account_skipped, &others)
                    .await?,
            );
        }
        // This device's keys, from its own envelopes: the successors it
        // wrote and its deliveries of every version, in one indexed read.
        let mut mine = SpaceLedger::one_account(address.clone(), whole.through, &own);
        mine.roots.clone_from(&whole.roots);
        mine.successors.clone_from(&whole.successors);
        mine.members = whole
            .members
            .iter()
            .filter(|member| member.row.account_id == own)
            .cloned()
            .collect();
        let query = space_query(rows::SPACE_DELIVERIES, address)?
            .filter(eq(col("recipientAccountId"), lit(account_id_cell(&own)?)))
            .order_by("keyEpochId", OrderDirection::Asc);
        (mine.deliveries, _) = self
            .read_rows::<SpaceDelivery>(db, tx, &skipped, query)
            .await?;
        let (
            Replayed {
                chain, acquisition, ..
            },
            directory,
        ) = self
            .replay_space(&mut Some(chain), &mut None, &mine, &accounts)
            .await?;
        let (Some(chain), Some(acquisition)) = (chain, acquisition) else {
            return Ok(0);
        };
        let keys = &acquisition.keys;
        let mut start = first_depth;
        while start < current {
            let depth = if start == first_depth {
                first_depth
            } else if let Some(depth) =
                first_live_depth(ledger_probe(db, tx, address, &chain), start, current, 1).await?
            {
                depth
            } else {
                break;
            };
            start = depth + 1;
            let epochs = narrow_compaction_epochs(&chain, keys, depth)?;
            if epochs.len() < 2 {
                // Kept whole: the current, a skipped or a recovery-followed
                // version, or one whose link this device has not verified.
                continue;
            }
            for epoch_id in &epochs {
                if !read.contains_key(epoch_id) {
                    let query = epoch_deliveries_query(address, epoch_id, None)?;
                    let (found, _) = self.read_rows(db, tx, &skipped, query).await?;
                    read.insert(epoch_id.clone(), found);
                }
            }
            let mut first = whole.clone();
            first.deliveries = epochs
                .iter()
                .flat_map(|epoch_id| read[epoch_id].iter().cloned())
                .collect();
            let first = first.for_epochs(epochs);
            let found = match compactable_narrow(&chain, &first, &[], &directory, keys, depth)? {
                NarrowCompaction::Decided(found) => found,
                NarrowCompaction::Further(further) => {
                    // Members the next version leaves waiting: each one's
                    // own deliveries of the space, in one indexed read per
                    // member.
                    let mut reads = Vec::with_capacity(further.accounts.len());
                    for account in &further.accounts {
                        let query = space_query(rows::SPACE_DELIVERIES, address)?.filter(eq(
                            col("recipientAccountId"),
                            lit(account_id_cell(account)?),
                        ));
                        let mut ledger =
                            SpaceLedger::one_account(address.clone(), whole.through, account);
                        (ledger.deliveries, _) = self
                            .read_rows::<SpaceDelivery>(db, tx, &skipped, query)
                            .await?;
                        reads.push(ledger.for_epochs(further.epochs.clone()));
                    }
                    match compactable_narrow(&chain, &first, &reads, &directory, keys, depth)? {
                        NarrowCompaction::Decided(found) => found,
                        NarrowCompaction::Further(_) => {
                            return Err(ProtocolError::InconsistentEvidence.into());
                        }
                    }
                }
            };
            recipients.extend(
                found
                    .unsupported
                    .into_iter()
                    .map(|member| SkippedRecipient {
                        account_id: member.account_id,
                        reason: member.capability.code(),
                    }),
            );
            recipients.extend(found.broken.into_iter().map(|member| SkippedRecipient {
                account_id: member.account_id,
                reason: member.contradiction.code(),
            }));
            let mut deletable = found.deletable;
            if skipped_members.rows.get() > 0 {
                // Only a recipient's newer envelope counts then, never the
                // absence of its member row.
                let members = whole.member_accounts();
                deletable.retain(|delivery| members.contains(&delivery.recipient_account_id));
            }
            if deletable.is_empty() {
                continue;
            }
            let batch = &deletable[..deletable.len().min(COMPACTION_BATCH)];
            for delivery in batch {
                let row = uuid::Uuid::parse_str(&delivery.delivery_id).map_err(|_| {
                    ProtocolError::InvalidRecord("a delivery ID that is not a UUID")
                })?;
                db.tx_ref(tx)
                    .delete(
                        rows::SPACE_DELIVERIES,
                        RowUuid(row),
                        DeleteOptions::default(),
                    )
                    .await?;
            }
            self.publish(db, tx).await?;
            return Ok(batch.len());
        }
        Ok(0)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use jazz::db::block_on;

    use super::*;

    /// The author's step over 200 empty versions before the one it
    /// replaced makes one probe per 100 versions, not one per version; a
    /// delivery left at version 150 costs only a binary search more.
    ///
    /// A unit test because the probes are raw ledger queries no public
    /// counter sees, and building 200 versions through Alice's rotations
    /// takes minutes.
    ///
    /// ```text
    /// v0 … v199 empty │ v200 replaced
    /// probes: [v0, v100) [v100, v200) → none
    /// ```
    #[test]
    fn the_authors_step_probes_an_empty_prefix_once_per_hundred_versions() {
        let probes = Cell::new(0);
        let occupied_at = |depth: Option<usize>| {
            let probes = &probes;
            async move |from: usize, to: usize| {
                probes.set(probes.get() + 1);
                Ok(depth.is_some_and(|depth| (from..to).contains(&depth)))
            }
        };

        assert_eq!(
            block_on(first_live_depth_before(occupied_at(None), 200)).unwrap(),
            None
        );
        assert_eq!(probes.replace(0), 2);

        assert_eq!(
            block_on(first_live_depth_before(occupied_at(Some(150)), 200)).unwrap(),
            Some(150)
        );
        assert!(probes.get() <= 2 + 7, "{} probes", probes.get());
    }
}
