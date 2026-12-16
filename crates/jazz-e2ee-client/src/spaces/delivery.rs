//! Delivering keys to members, rotating a space and removing members
//! (`E2EE_PROTOCOL.md` §3.4, §3.5, §3.8; core hooks note H11).
//!
//! A holder's **pass** over a space finds the members that lack a version it
//! holds and delivers it, in one serializable transaction that read the
//! space's deliveries: the first holder to commit wins, a later one finds
//! its read changed (a phantom), reads again and finds nothing to do. The
//! pass runs at natural moments, never on a timer: when the app asks
//! ([`E2eeClient::deliver_keys`]) and when
//! [`E2eeClient::sync_spaces`] sees a space's rows change. Rotation is by an
//! updater, lazily before an encrypted write to a space that needs it, or
//! at once by [`E2eeClient::rotate`].

use jazz::ids::RowUuid;
use std::collections::{BTreeMap, BTreeSet};

use jazz::db::{Db, Reason};
use jazz::e2ee::SpaceAddress as DbSpaceAddress;
use jazz::tools::OpenTransactionId;
use jazz_e2ee::protocol::ProtocolError;
use jazz_e2ee::protocol::error::RefusalCode;
use jazz_e2ee::protocol::records::space::SpaceAddress;
use jazz_e2ee::protocol::space::build::{Author, deliver, recover_rotation, rotate};
use jazz_e2ee::protocol::space::members::{
    DELIVERY_BATCH, DeliveryChain, lacking_held, rotation_mark, rotation_recipients_preferring,
};

use super::{ATTEMPTS, Replayed, SpaceReadPurpose, SpaceWatch, offline, protocol_address};
use crate::account::has_removed_devices;
use crate::client::{E2eeClient, SharedRandom};
use crate::error::ClientError;
use crate::state::{ChainVersion, PendingRotation, Report, db_address};

/// More member accounts than this in a space is beyond the first release's
/// design (protocol §3.8): reported once per space, and the runtime goes on.
pub const MEMBER_LIMIT: usize = 1_000;

/// Why a member is skipped whose published sealing key can never be sealed
/// to.
const UNSEALABLE: &str = "its sealing key cannot be sealed to";

/// Batches of deliveries one pass writes at most, a bound that stops a
/// misbehaving server from keeping a pass busy forever.
const MAX_BATCHES: usize = 100;

/// The most spaces one transaction of the session's background pass reads
/// (see [`E2eeClient::background_steps`]). Its spaces share the reads of
/// the accounts they name, so a returning device downloads those once per
/// batch, not once per space; the batch stays short enough that a read the
/// app makes meanwhile, which stops the step, loses little.
pub(crate) const BACKGROUND_BATCH: usize = 16;

/// What a batch of the background pass did for one of its spaces.
enum BatchServed {
    /// Its pass ran to the end in the batch: `premature` when it read this
    /// account's member row but no accepted root (see
    /// [`E2eeClient::background_step`]).
    Done { premature: bool },
    /// It wrote, or left a rotation's rest: its own step goes on with it.
    Own,
    /// The batch ended before it.
    NotReached,
}

/// How far a call of [`E2eeClient::background_steps`] got, which its
/// caller reads while it runs, and after it ends or was dropped: which step
/// runs now and since when, how long each step ran, and the outcome of each
/// step that ended. A step's time is its own: the time a batch spent on
/// the other spaces, or a stalled space, is not charged to it.
pub(crate) struct BatchProgress {
    running: Option<(usize, web_time::Instant)>,
    /// How long each step ran in this call, its running time excluded
    /// until it stops.
    pub(crate) ran: Vec<std::time::Duration>,
    /// Each step's outcome, as [`E2eeClient::background_step`] gives it;
    /// `None` while it has not ended.
    pub(crate) outcomes: Vec<Option<Result<bool, ClientError>>>,
}

impl BatchProgress {
    pub(crate) fn new(steps: usize) -> Self {
        Self {
            running: None,
            ran: vec![std::time::Duration::ZERO; steps],
            outcomes: (0..steps).map(|_| None).collect(),
        }
    }

    /// The step running now, and since when.
    pub(crate) fn running(&self) -> Option<(usize, web_time::Instant)> {
        self.running
    }

    /// Step `at` runs from `now`; the one running before stops.
    fn run(&mut self, at: usize, now: web_time::Instant) {
        self.stop(now);
        self.running = Some((at, now));
    }

    /// Step `at` ended with `outcome` at `now`.
    fn end(&mut self, at: usize, outcome: Result<bool, ClientError>, now: web_time::Instant) {
        if self.running.is_some_and(|(running, _)| running == at) {
            self.stop(now);
        }
        self.outcomes[at] = Some(outcome);
    }

    /// The running step stops at `now`: its time is counted.
    pub(crate) fn stop(&mut self, now: web_time::Instant) {
        if let Some((at, since)) = self.running.take() {
            self.ran[at] += now.saturating_duration_since(since);
        }
    }
}

/// The batch accounts of a transaction, cleared when the transaction's
/// attempt ends (see [`crate::state::Shared::batch_accounts`]).
struct BatchAccounts<'a>(&'a E2eeClient);

impl<'a> BatchAccounts<'a> {
    fn begin(client: &'a E2eeClient, tx: OpenTransactionId) -> Self {
        *client.shared.batch_accounts.borrow_mut() = Some((tx, BTreeMap::new()));
        Self(client)
    }
}

impl Drop for BatchAccounts<'_> {
    fn drop(&mut self) {
        self.0.shared.batch_accounts.borrow_mut().take();
    }
}

/// Failed attempts in a row after which the rest of a rotation is left to
/// this device's background pass and the pass of any holder (protocol
/// §3.4).
pub(crate) const ROTATION_ATTEMPTS: u32 = 6;

/// The wait before the rest of a rotation is tried again after `failures`
/// failed attempts in a row: 2 s, doubling to 32 s at the fifth; the sixth
/// gives up (see [`ROTATION_ATTEMPTS`]). An attempt that failed offline is
/// not counted, and waits as long as a first failure.
pub(crate) fn retry_delay(failures: u32) -> std::time::Duration {
    std::time::Duration::from_secs(1u64 << failures.clamp(1, ROTATION_ATTEMPTS - 1))
}

/// Counts one more failed attempt after `failures` in a row: the wait
/// before the next, or `None` at the [`ROTATION_ATTEMPTS`]th, which gives
/// up. An attempt that failed offline is not counted, and waits as long as
/// a first failure, however many online failures came before it.
fn attempt_failed(failures: &mut u32, online: bool) -> Option<std::time::Duration> {
    if !online {
        return Some(retry_delay(1));
    }
    *failures += 1;
    (*failures < ROTATION_ATTEMPTS).then(|| retry_delay(*failures))
}

/// A space of the session's background pass (see
/// [`E2eeClient::background_spaces`]).
#[derive(Clone)]
pub(crate) struct BackgroundSpace {
    pub space: SpaceAddress,
    /// This device held keys of it when the pass began.
    pub held: bool,
    /// A stored delivery to this account is of a version it does not hold.
    pub newer: bool,
}

/// What a pass over a space did, for a space whose members this client
/// changed (protocol §3.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PassOutcome {
    /// Its read showed this device a member of a space with an accepted
    /// root, and it delivered to every member it found lacking.
    Served,
    /// Its read showed this device a member of a space whose root the
    /// authority has not accepted yet: it served nothing, and a later pass
    /// has members to serve.
    Premature,
    /// Its read showed no member row of this account at the authority
    /// (never added, or removed or left): only a member delivers (R17), so
    /// it served nothing and has nothing to serve until a member row is
    /// accepted.
    NotMember,
    /// It wrote its most batches with members still to serve: the next
    /// pass goes on with the rest. `lacking` is how many members its first
    /// read found lacking a version this device delivers, by which the
    /// next pass tells whether this one made net progress.
    Partial { lacking: usize },
}

/// The accounts a targeted pass delivers to (the ones member rows of this
/// client's writes added), and what its last batch found of each.
#[derive(Debug, Default)]
pub(crate) struct Targets {
    pub accounts: BTreeSet<String>,
    /// The space's member accounts, as the last batch read them.
    pub members: BTreeSet<String>,
    /// Targets the last batch left to later, with why.
    pub pending: BTreeMap<String, String>,
}

impl Targets {
    fn left(&mut self, account: &str, reason: impl Into<String>) {
        if self.accounts.contains(account) {
            self.pending.insert(account.to_owned(), reason.into());
        }
    }
}

/// What a targeted pass over a space did (see
/// [`E2eeClient::deliver_to_added`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TargetedOutcome {
    /// Each target's delivery settled.
    Settled(BTreeMap<String, crate::state::MemberDelivery>),
    /// As [`PassOutcome::Premature`]: a later pass delivers.
    Premature,
    /// As [`PassOutcome::NotMember`].
    NotMember,
    /// It wrote its most batches with targets still lacking.
    Partial,
}

/// Which rotation to make.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Rotation {
    Ordinary,
    Recovery,
}

/// A finisher's claim on the rest of a rotation while its batch is in
/// flight ([`PendingRotation::sending`]), released when the batch's outcome
/// is settled or the finisher is dropped. Only the claim it set is
/// released: a newer rotation's rest is left alone.
struct RestClaim<'a> {
    client: &'a E2eeClient,
    space: &'a SpaceAddress,
    claim: u64,
}

impl Drop for RestClaim<'_> {
    fn drop(&mut self) {
        let mut watch = self.client.shared.member_watch.borrow_mut();
        if let Some(pending) = watch.pending_deliveries.get_mut(self.space)
            && pending.sending == Some(self.claim)
        {
            pending.sending = None;
        }
    }
}

impl E2eeClient {
    /// The deliveries one transaction writes for `address`: to every member
    /// that lacks a version this device holds, at most
    /// [`DELIVERY_BATCH`], read and committed in `tx`. Also evaluates the
    /// needs-rotation mark from the same read. How many deliveries it
    /// wrote; what the read showed: [`PassOutcome::Served`] when it showed
    /// this device a member of a space with an accepted root, so that what
    /// it wrote is all it had to write, else [`PassOutcome::Premature`] or
    /// [`PassOutcome::NotMember`]; and how many members lacked a version
    /// this device delivers.
    async fn deliver_step<'a>(
        &'a self,
        db: &Db,
        tx: OpenTransactionId,
        space: &SpaceAddress,
        previous: &mut Option<DeliveryChain<'a>>,
        resume: bool,
        mut targets: Option<&mut Targets>,
    ) -> Result<(usize, PassOutcome, usize), ClientError> {
        #[cfg(any(test, feature = "testing"))]
        if self.shared.member_watch.borrow().fail_passes_of.as_ref() == Some(space) {
            return Err(crate::StoreError::Failed("pass failed for the test".into()).into());
        }
        #[cfg(any(test, feature = "testing"))]
        if self.shared.member_watch.borrow().stall_passes_of.as_ref() == Some(space) {
            std::future::pending::<()>().await;
        }
        if let Some(targets) = targets.as_deref_mut() {
            targets.members.clear();
            targets.pending.clear();
        }
        let mut read = self
            .read_space_of(db, tx, space, SpaceReadPurpose::Deliver(previous))
            .await?;
        let members = read.ledger.member_accounts().len();
        if members > MEMBER_LIMIT {
            self.shared.event(
                format!("members:{}/{}", space.scope_id, space.identifier),
                Report::SpaceOverMemberLimit {
                    space: db_address(space),
                    members,
                },
            );
        }
        let (
            Replayed {
                chain,
                member,
                acquisition,
                ..
            },
            directory,
        ) = self
            .replay_space(
                &mut read.chain,
                &mut read.acquisition,
                &read.ledger,
                &read.accounts,
            )
            .await?;
        // Only a member delivers (R17). What it delivers is what it holds of
        // this chain, which can be a skipped version without the current one
        // (protocol §3.4).
        if !member {
            if let Some(deps) = self.shared.member_watch.borrow_mut().spaces.get_mut(space) {
                *deps = Default::default();
            }
            return Ok((0, PassOutcome::NotMember, 0));
        }
        // A member whose current generation is above 0 was reset
        // (protocol §2.11): told once per space, account and generation.
        let mut deps = crate::state::WatchedMembers {
            members: read.ledger.member_accounts(),
            ..Default::default()
        };
        for account in &deps.members {
            let state = match directory.current(account) {
                Err(ProtocolError::Unsupported(_) | ProtocolError::Intrinsic(_)) => continue,
                result => result?,
            };
            if let Some(state) = state
                && state.generation > 0
            {
                self.shared.event(
                    format!(
                        "reset:{}/{}:{account}:{}",
                        space.scope_id, space.identifier, state.generation
                    ),
                    Report::AccountReset {
                        account: account.clone(),
                        space: db_address(space),
                        generation: state.generation,
                    },
                );
            }
        }
        let (Some(chain), Some(acquisition)) = (chain, acquisition) else {
            if let Some(watched) = self.shared.member_watch.borrow_mut().spaces.get_mut(space) {
                *watched = deps;
            }
            return Ok((0, PassOutcome::Premature, 0));
        };
        let eligible = acquisition.has_current(&chain)
            && !self.shared.keys.borrow().rotation_refused.contains(space);
        if eligible {
            if self.shared.member_watch.borrow().covered.contains(space) {
                deps.version =
                    Some(jazz_e2ee::protocol::space::members::CurrentVersion::from_chain(&chain)?);
            }
            #[cfg(any(test, feature = "testing"))]
            {
                self.shared.member_watch.borrow_mut().delivery_mark_checks += 1;
            }
            let marked = rotation_mark(&chain, &read.ledger, &directory)?.needs_rotation();
            deps.holders = jazz_e2ee::protocol::space::members::holders(
                &chain,
                &read.ledger,
                chain.current_depth()?,
            )?
            .intersection(&deps.members)
            .cloned()
            .collect();
            let removals = deps
                .holders
                .iter()
                .any(|account| match directory.current(account) {
                    Ok(Some(state)) => has_removed_devices(&state),
                    Ok(None) => false,
                    Err(_) => true,
                });
            // Only a watched space keeps this answer, since only its watch
            // reports later removals; the first-write and 60 s re-checks in
            // `note_write` also make an unwatched space's write re-read it.
            let watched = self.shared.member_watch.borrow().spaces.contains_key(space);
            self.shared
                .keys
                .borrow_mut()
                .mark_rotation(space, marked, watched.then_some(removals));
        } else {
            self.shared.keys.borrow_mut().rotation_pending.remove(space);
        }
        let lacking = lacking_held(&chain, &read.ledger, &directory, &acquisition.keys)?;
        self.tell_unevaluable(space, &lacking.unsupported, &lacking.broken);
        if let Some(targets) = targets.as_deref_mut() {
            targets.members.clone_from(&deps.members);
            for member in &lacking.unsupported {
                targets.left(
                    &member.account_id,
                    "unsupported: the member's account history needs a capability this client lacks",
                );
            }
            for member in &lacking.broken {
                targets.left(
                    &member.account_id,
                    "undeliverable: the member's account history contradicts itself",
                );
            }
        }
        let due = lacking
            .lacking
            .iter()
            .filter(|member| {
                member.account_id != self.shared.account_id
                    && member
                        .epoch_ids
                        .iter()
                        .any(|epoch| acquisition.keys.version(epoch).is_some())
            })
            .count();
        let suite = self.shared.registry.select(&self.shared.selected)?;
        let preference = self
            .classical_keys()
            .sealing_preference(suite.key_seal.mechanism());
        let writer = self.space_writer(suite);
        let batch = self.delivery_batch();
        let mut written = 0;
        'members: for member in &lacking.lacking {
            if member.account_id == self.shared.account_id {
                continue;
            }
            // A targeted pass delivers only to its targets.
            if targets
                .as_deref()
                .is_some_and(|targets| !targets.accounts.contains(&member.account_id))
            {
                continue;
            }
            if !member
                .epoch_ids
                .iter()
                .any(|epoch| acquisition.keys.version(epoch).is_some())
            {
                if let Some(targets) = targets.as_deref_mut() {
                    targets.left(
                        &member.account_id,
                        "not-a-holder: this device holds none of the versions the member lacks",
                    );
                }
                continue;
            }
            // A member with no sealing key yet waits for a later pass.
            let Some(recipient) = directory.preferred_recipient(&member.account_id, &preference)?
            else {
                self.tell_if_unsealable(
                    space,
                    &directory,
                    &member.account_id,
                    suite.key_seal.mechanism(),
                )?;
                if let Some(targets) = targets.as_deref_mut() {
                    targets.left(
                        &member.account_id,
                        "no-sealing-key: the member has no sealing key this client can seal to yet",
                    );
                }
                deps.waiting.insert(member.account_id.clone());
                continue;
            };
            for epoch in &member.epoch_ids {
                // Only versions this device holds are its to deliver.
                let Some(version) = acquisition.keys.version(epoch) else {
                    continue;
                };
                if written == batch {
                    break 'members;
                }
                let delivery = match deliver(
                    &writer,
                    &chain,
                    &version,
                    &recipient,
                    &mut SharedRandom(&self.shared.random),
                ) {
                    Ok(delivery) => delivery,
                    Err(error) if error.is_recipient_key_failure() => {
                        self.tell_undeliverable(space, &member.account_id, &error.to_string());
                        if let Some(targets) = targets.as_deref_mut() {
                            targets.left(&member.account_id, format!("undeliverable: {error}"));
                        }
                        deps.waiting.insert(member.account_id.clone());
                        continue 'members;
                    }
                    Err(error) => return Err(error.into()),
                };
                self.stage(db, tx, &delivery).await?;
                written += 1;
            }
        }
        if written > 0 {
            // Tests may drop the writes, as a server that hides them would
            // make them look.
            #[cfg(any(test, feature = "testing"))]
            let publish = !self.shared.member_watch.borrow().hide_pass_writes;
            #[cfg(not(any(test, feature = "testing")))]
            let publish = true;
            // Committed but not seen accepted before the client went
            // offline: the pass fails as an offline one does, with its own
            // reason. The commit reaches the authority with the next
            // connection, and the next pass reads the authority again, so it
            // delivers to no member twice.
            if publish && !self.publish_unless_offline(db, tx).await? {
                return Err(crate::account::unconfirmed().into());
            }
        } else if resume {
            self.resume_rotation(
                space,
                &chain,
                &read.ledger,
                &acquisition.keys,
                &deps.members,
            )?;
        }
        // A targeted pass saw only its targets' waiting: the full pass that
        // follows it keeps what the watch needs.
        if targets.is_none()
            && let Some(watched) = self.shared.member_watch.borrow_mut().spaces.get_mut(space)
        {
            *watched = deps;
        }
        Ok((written, PassOutcome::Served, due))
    }

    /// The rest of this device's last rotation of `space`, found again after
    /// a restart from what the pass read, with nothing stored (protocol
    /// §3.5): when this device signed the successor of the current version
    /// and holds it, every other member without a delivery of it from this
    /// account is left for [`E2eeClient::finish_rotation`], whatever other
    /// members sent. Called once the pass has nothing more to write, so
    /// the members it served are not counted. A rest already pending in
    /// this session is kept.
    fn resume_rotation(
        &self,
        space: &SpaceAddress,
        chain: &jazz_e2ee::protocol::space::SpaceChain,
        ledger: &jazz_e2ee::protocol::space::SpaceLedger,
        keys: &jazz_e2ee::protocol::space::SpaceKeys,
        members: &BTreeSet<String>,
    ) -> Result<(), ClientError> {
        let current = &chain.current()?.epoch_id;
        let version = ChainVersion::current(chain)?;
        let device = self.shared.device()?.id.clone();
        let rotator = ledger
            .successors
            .iter()
            .any(|row| row.row.epoch_id == *current && row.row.author_device_id == device);
        if !rotator || keys.version(current).is_none() {
            return Ok(());
        }
        let own = &self.shared.account_id;
        let served: BTreeSet<&String> = ledger
            .deliveries
            .iter()
            .filter(|row| row.row.key_epoch_id == *current && row.row.sender_account_id == *own)
            .map(|row| &row.row.recipient_account_id)
            .collect();
        let accounts: Vec<String> = members
            .iter()
            .filter(|account| *account != own && !served.contains(account))
            .cloned()
            .collect();
        if !accounts.is_empty() {
            self.shared
                .member_watch
                .borrow_mut()
                .pending_deliveries
                .entry(space.clone())
                .or_insert(PendingRotation {
                    epoch_id: current.clone(),
                    depth: chain.current_depth()?,
                    accounts,
                    version: Some(version),
                    ..Default::default()
                });
        }
        Ok(())
    }

    /// The pass over `space`.
    pub(crate) async fn deliver_pass(
        &self,
        db: &Db,
        space: &SpaceAddress,
    ) -> Result<usize, ClientError> {
        self.deliver_pass_with(db, space, false).await
    }

    /// The pass over `space`, and whether it served the space: its read
    /// showed this device a member of a space with an accepted root, so the
    /// members it found lacking were all delivered to. A pass that ran
    /// before the authority accepted the space's root, or whose read showed
    /// no member row of this account, wrote nothing and served nothing; one that
    /// wrote its most batches with members left served only part of it.
    pub(crate) async fn deliver_pass_served(
        &self,
        db: &Db,
        space: &SpaceAddress,
    ) -> Result<PassOutcome, ClientError> {
        Ok(self.deliver_pass_outcome(db, space, false).await?.1)
    }

    /// The pass over `space`; with `resume`, it also finds the rest of this
    /// device's last rotation of it (see [`E2eeClient::resume_rotation`]).
    async fn deliver_pass_with(
        &self,
        db: &Db,
        space: &SpaceAddress,
        resume: bool,
    ) -> Result<usize, ClientError> {
        Ok(self.deliver_pass_outcome(db, space, resume).await?.0)
    }

    /// The pass over `space`: how many deliveries it wrote, and what it
    /// served (see [`E2eeClient::deliver_pass_served`]). A pass that serves
    /// the space, whichever moment ran it (the app's call, a reconnect, the
    /// background pass, a watched space's change), also takes the member
    /// change this client queued for it off the queue, so no further pass
    /// runs for it (protocol §3.4).
    async fn deliver_pass_outcome(
        &self,
        db: &Db,
        space: &SpaceAddress,
        resume: bool,
    ) -> Result<(usize, PassOutcome), ClientError> {
        // Only a change queued before this pass's reads is served by it.
        // One queued later (its commit seen after a read began) waits for a
        // pass of its own.
        let queued = self
            .shared
            .member_watch
            .borrow()
            .member_passes
            .get(space)
            .map(|pending| pending.queued);
        let outcome = self.deliver_pass_batches(db, space, resume).await?;
        #[cfg(any(test, feature = "testing"))]
        std::future::poll_fn(|_| {
            let mut watch = self.shared.member_watch.borrow_mut();
            watch.pass_held = watch.hold_passes_after_read;
            if watch.pass_held {
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(())
            }
        })
        .await;
        if outcome.1 == PassOutcome::Served && queued.is_some() {
            let mut watch = self.shared.member_watch.borrow_mut();
            if watch.member_passes.get(space).map(|pending| pending.queued) == queued {
                watch.member_passes.remove(space);
            }
        }
        Ok(outcome)
    }

    /// The batches of the pass over `space` (see
    /// [`E2eeClient::deliver_pass_outcome`]).
    async fn deliver_pass_batches(
        &self,
        db: &Db,
        space: &SpaceAddress,
        resume: bool,
    ) -> Result<(usize, PassOutcome), ClientError> {
        self.ensure_open()?;
        #[cfg(any(test, feature = "testing"))]
        self.shared
            .member_watch
            .borrow_mut()
            .work
            .push(("pass", space.clone()));
        if !self.shared.keys.borrow().online {
            return Err(offline());
        }
        #[cfg(any(test, feature = "testing"))]
        {
            let mut watch = self.shared.member_watch.borrow_mut();
            if watch.fail_passes > 0 {
                watch.fail_passes -= 1;
                return Err(crate::StoreError::Failed("pass failed for the test".into()).into());
            }
        }
        let mut total = 0;
        let mut previous = None;
        let mut first_lacking = None;
        for _ in 0..self.max_batches() {
            // Each batch reads the authority, which the core waits for
            // across reconnects. Going offline ends the wait: the batch's
            // transaction is abandoned, and the pass fails as one that
            // started offline does, to be tried again online.
            let outcome = self
                .while_online(crate::account::serializable(db, ATTEMPTS, async |tx| {
                    // What the pass finds lacking is the authority's to
                    // say: offline, it fails rather than answer from the
                    // replica (see `Shared::authority_reads`).
                    let _authority = crate::account::AuthorityReads::new(&self.shared, tx);
                    self.deliver_step(db, tx, space, &mut previous, resume, None)
                        .await
                }))
                .await;
            match outcome {
                Ok((0, read, _)) => {
                    // Nothing left to deliver: the rotation's author removes
                    // what the version it replaced no longer needs.
                    self.compact_after_pass(db, space, previous.as_ref()).await;
                    return Ok((total, read));
                }
                Ok((written, _, lacking)) => {
                    first_lacking.get_or_insert(lacking);
                    total += written;
                }
                Err(error) => return Err(self.forget_account_on(error)),
            }
        }
        // Every batch was full: members may be left, and only a pass that
        // finds none to serve served the space.
        Ok((
            total,
            PassOutcome::Partial {
                lacking: first_lacking.unwrap_or_default(),
            },
        ))
    }

    /// The pass over `space` for the accounts member rows of this client's
    /// writes added (`targets`), before the space's full pass: only they are
    /// delivered to, at most [`DELIVERY_BATCH`] deliveries per transaction,
    /// so whoever waits for those rows at the global tier waits for as many
    /// batches as they need, whatever else the space lacks. Each batch's
    /// read is the full pass's. Settled once a batch finds nothing more to
    /// deliver to them: each target is then delivered to (the authority
    /// accepted it), or left to later with why.
    pub(crate) async fn deliver_to_added(
        &self,
        db: &Db,
        space: &SpaceAddress,
        accounts: BTreeSet<String>,
    ) -> Result<TargetedOutcome, ClientError> {
        use crate::state::MemberDelivery;
        self.ensure_open()?;
        if !self.shared.keys.borrow().online {
            return Err(offline());
        }
        #[cfg(any(test, feature = "testing"))]
        {
            let mut watch = self.shared.member_watch.borrow_mut();
            if watch.fail_passes > 0 {
                watch.fail_passes -= 1;
                return Err(crate::StoreError::Failed("pass failed for the test".into()).into());
            }
        }
        let mut targets = Targets {
            accounts,
            ..Default::default()
        };
        let mut previous = None;
        for _ in 0..self.max_batches() {
            let outcome = self
                .while_online(crate::account::serializable(db, ATTEMPTS, async |tx| {
                    // What the pass finds lacking is the authority's to
                    // say: offline, it fails rather than answer from the
                    // replica (see `Shared::authority_reads`).
                    let _authority = crate::account::AuthorityReads::new(&self.shared, tx);
                    self.deliver_step(db, tx, space, &mut previous, false, Some(&mut targets))
                        .await
                }))
                .await;
            match outcome {
                Ok((0, PassOutcome::Served, _)) => {
                    #[cfg(any(test, feature = "testing"))]
                    self.shared
                        .member_watch
                        .borrow_mut()
                        .targeted_batches
                        .push(0);
                    #[cfg(any(test, feature = "testing"))]
                    std::future::poll_fn(|_| {
                        let mut watch = self.shared.member_watch.borrow_mut();
                        watch.targeted_held = watch.hold_targeted_passes;
                        if watch.targeted_held {
                            std::task::Poll::Pending
                        } else {
                            std::task::Poll::Ready(())
                        }
                    })
                    .await;
                    let settled = targets
                        .accounts
                        .iter()
                        .map(|account| {
                            let outcome = if let Some(reason) = targets.pending.get(account) {
                                MemberDelivery::Pending(reason.clone())
                            } else if !targets.members.contains(account) {
                                MemberDelivery::Pending(
                                    "not-member: the account is not a member of the space at the authority"
                                        .to_owned(),
                                )
                            } else {
                                MemberDelivery::Delivered
                            };
                            (account.clone(), outcome)
                        })
                        .collect();
                    return Ok(TargetedOutcome::Settled(settled));
                }
                Ok((0, PassOutcome::Premature, _)) => return Ok(TargetedOutcome::Premature),
                Ok((0, PassOutcome::NotMember, _)) => return Ok(TargetedOutcome::NotMember),
                #[cfg(any(test, feature = "testing"))]
                Ok((written, _, _)) => {
                    self.shared
                        .member_watch
                        .borrow_mut()
                        .targeted_batches
                        .push(written);
                }
                #[cfg(not(any(test, feature = "testing")))]
                Ok(_) => {}
                Err(error) => return Err(self.forget_account_on(error)),
            }
        }
        Ok(TargetedOutcome::Partial)
    }

    /// Settles the accounts member rows of this client's writes added to
    /// `space` that a sync serves, given the space's key state: their
    /// targeted pass when this device can deliver, else each is left to
    /// later with why. Only the rows waited for when it begins are settled,
    /// and returned; rows waited for meanwhile get a pass of their own. A
    /// space with no root has nothing to deliver yet. A pass that ran
    /// before the authority accepted the space's root leaves them waiting
    /// for the space's retry. The targeted pass's error, if it failed: the
    /// space's pass failed, and is retried as any failed pass is.
    pub(crate) async fn serve_added(
        &self,
        db: &Db,
        space: &SpaceAddress,
        state: &Result<super::SpaceKeyState, ClientError>,
        needs_pass: bool,
    ) -> (Option<ClientError>, BTreeMap<RowUuid, String>) {
        use crate::state::MemberDelivery;
        // The rows waited for when the pass begins: only they are settled
        // by it. Rows waited for meanwhile get a pass of their own.
        let rows = {
            let mut added = self.shared.added_members.borrow_mut();
            added.tried(space);
            added.targets(space)
        };
        let settle = |outcome: &dyn Fn(&str) -> MemberDelivery| {
            self.shared
                .added_members
                .borrow_mut()
                .settle_rows(&rows, outcome);
        };
        let leave = |reason: String| settle(&|_| MemberDelivery::Pending(reason.clone()));
        match state {
            Err(error) => {
                leave(error.describe());
                return (None, rows);
            }
            // No root: the space has no key yet, so there is nothing to
            // deliver until a write creates one.
            Ok(super::SpaceKeyState::NoRoot) => {
                settle(&|_| MemberDelivery::NothingToDeliverYet);
                return (None, rows);
            }
            Ok(super::SpaceKeyState::Incomplete) => {
                leave(
                    "unsupported-format: the space holds rows this client cannot decode, so it serves no deliveries"
                        .to_owned(),
                );
                return (None, rows);
            }
            Ok(_) if !needs_pass => {
                leave(
                    "not-a-holder: this device holds no key of the space; another holder delivers"
                        .to_owned(),
                );
                return (None, rows);
            }
            Ok(_) => {}
        }
        let accounts = rows.values().cloned().collect();
        match self.deliver_to_added(db, space, accounts).await {
            Ok(TargetedOutcome::Settled(outcomes)) => settle(&|account| {
                outcomes.get(account).cloned().unwrap_or_else(|| {
                    MemberDelivery::Pending(
                        "database: the delivery pass did not reach the member".to_owned(),
                    )
                })
            }),
            // Too early: the space's retry runs the next.
            Ok(TargetedOutcome::Premature) => {}
            Ok(TargetedOutcome::NotMember) => leave(
                "not-member: this account is not a member of the space at the authority".to_owned(),
            ),
            Ok(TargetedOutcome::Partial) => leave(
                "database: the delivery pass wrote its most batches with members left".to_owned(),
            ),
            Err(error) => {
                leave(error.describe());
                return (Some(error), rows);
            }
        }
        (None, rows)
    }

    /// A pass over `space` is owed now, for rows the app waits for: due
    /// at once, the runtime woken for it.
    pub(crate) fn owe_member_pass(&self, space: &SpaceAddress) {
        let mut watch = self.shared.member_watch.borrow_mut();
        if !watch.member_passes.contains_key(space) {
            watch.member_pass_seq += 1;
            let queued = watch.member_pass_seq;
            watch.member_passes.insert(
                space.clone(),
                crate::state::PendingPass {
                    queued,
                    ..Default::default()
                },
            );
        }
        let pending = watch.member_passes.get_mut(space).expect("inserted above");
        pending.retry_at = None;
        pending.wake = true;
        pending.hurried = true;
    }

    /// The most batches one pass writes: [`MAX_BATCHES`], or fewer in a
    /// test.
    fn max_batches(&self) -> usize {
        #[cfg(any(test, feature = "testing"))]
        if let Some((batches, _)) = self.shared.member_watch.borrow().pass_limits {
            return batches;
        }
        MAX_BATCHES
    }

    /// The most deliveries one batch of a pass writes: [`DELIVERY_BATCH`],
    /// or fewer in a test.
    fn delivery_batch(&self) -> usize {
        #[cfg(any(test, feature = "testing"))]
        if let Some((_, deliveries)) = self.shared.member_watch.borrow().pass_limits {
            return deliveries;
        }
        DELIVERY_BATCH
    }

    /// The pass over every held space when the app starts or asks to serve
    /// new members now. Each pass reads the authority, so it can see members
    /// added to an unwatched space. A failure in one space leaves the others
    /// free to run.
    pub async fn deliver_keys(
        &self,
        db: &Db,
    ) -> Result<Vec<(DbSpaceAddress, Result<usize, ClientError>)>, ClientError> {
        self.deliver_keys_outside_watch(db, None, false).await
    }

    /// Retained watches catch up on reconnect. Read the authority for held
    /// spaces without a watch-driven pass, including failed passes. At
    /// startup (`resume`), a space whose current version this device made
    /// also gets the rest of that rotation, in batches (protocol §3.5).
    pub(crate) async fn deliver_keys_outside_watch(
        &self,
        db: &Db,
        watch: Option<&SpaceWatch>,
        resume: bool,
    ) -> Result<Vec<(DbSpaceAddress, Result<usize, ClientError>)>, ClientError> {
        let held: BTreeSet<SpaceAddress> = self.held_addresses().into_iter().collect();
        let mut results = Vec::new();
        for space in held {
            if watch.is_some_and(|watch| watch.covers_delivery(&space)) {
                continue;
            }
            let outcome = self.pass_outside_watch(db, &space, resume).await;
            results.push((db_address(&space), outcome.map(|(written, _)| written)));
        }
        Ok(results)
    }

    /// One space's pass outside the watch: with `resume`, also the rest of
    /// this device's last rotation of it; then the repair of rows written
    /// under a refused creation's key. How many deliveries it wrote, and
    /// whether the pass ran while this device is a member of a space whose
    /// root the authority has not accepted yet, so that it served nothing
    /// and a later pass has members to serve.
    async fn pass_outside_watch(
        &self,
        db: &Db,
        space: &SpaceAddress,
        resume: bool,
    ) -> Result<(usize, bool), ClientError> {
        let mut premature = false;
        let mut outcome =
            self.deliver_pass_outcome(db, space, resume)
                .await
                .map(|(written, served)| {
                    premature = served == PassOutcome::Premature;
                    // A pass that stopped at its most batches is the runtime's
                    // to go on with (see `MemberWatch::capped_passes`).
                    let mut watch = self.shared.member_watch.borrow_mut();
                    match served {
                        PassOutcome::Partial { lacking } => {
                            watch.capped_passes.insert(space.clone(), lacking);
                        }
                        PassOutcome::Served | PassOutcome::Premature | PassOutcome::NotMember => {
                            watch.capped_passes.remove(space);
                        }
                    }
                    written
                });
        if resume
            && let Ok(written) = outcome
            && self
                .shared
                .member_watch
                .borrow()
                .pending_deliveries
                .contains_key(space)
        {
            outcome = self.finish_rotation(db, space).await.map(|rest| {
                // The pass ran before the rest was sent.
                self.queue_author_step(space, rest);
                written + rest
            });
        }
        if outcome.is_ok()
            && self.holds_refused_key(space)
            && let Err(error) = self.repair_auto(db, space).await
        {
            outcome = Err(error);
        }
        outcome.map(|written| (written, premature))
    }

    /// The spaces of the session's background pass (protocol §3.4): every
    /// held space and every space a delivery to this account names, in the
    /// local store or in `opening` (the rows the watch of these deliveries
    /// opened with), each with whether one of those deliveries is of a
    /// version this device does not hold. Read from the local store only,
    /// and the held keys looked up once.
    pub(crate) async fn background_spaces(
        &self,
        db: &Db,
        opening: &[jazz::db::CurrentRow],
    ) -> Result<Vec<BackgroundSpace>, ClientError> {
        #[cfg(any(test, feature = "testing"))]
        {
            let mut watch = self.shared.member_watch.borrow_mut();
            if watch.fail_background_lists > 0 {
                watch.fail_background_lists -= 1;
                return Err(crate::StoreError::Failed("listing failed for the test".into()).into());
            }
        }
        // Deliveries of settled versions are of held versions, which mark
        // no space as newer: they are not read.
        let query = self.own_deliveries()?;
        let stored = db
            .all(
                &db.prepare_query(&query)?,
                jazz::db::ReadOpts::for_read_tier(jazz::db::ReadTier::LocalOnly),
            )
            .await?;
        let mut spaces: std::collections::BTreeMap<SpaceAddress, BTreeSet<String>> =
            Default::default();
        {
            let keys = self.shared.keys.borrow();
            for root in keys.held.spaces() {
                let epochs = spaces.entry(root.address().clone()).or_default();
                for (depth, _) in root.held() {
                    epochs.extend(root.epoch_at(depth).map(str::to_owned));
                }
            }
        }
        let held: BTreeSet<SpaceAddress> = spaces.keys().cloned().collect();
        let mut newer = BTreeSet::new();
        for row in stored.iter().chain(opening) {
            let (Some(space), Some(jazz::records::Value::Uuid(epoch))) =
                (crate::state::row_space(row), row.cell("keyEpochId"))
            else {
                continue;
            };
            let Ok(space) = SpaceAddress::new(&space.scope_id, &space.identifier) else {
                continue;
            };
            if !spaces
                .get(&space)
                .is_some_and(|epochs| epochs.contains(&epoch.to_string()))
            {
                newer.insert(space.clone());
            }
            spaces.entry(space).or_default();
        }
        Ok(spaces
            .into_keys()
            .filter(|space| held.contains(space) || newer.contains(space))
            .map(|space| BackgroundSpace {
                held: held.contains(&space),
                newer: newer.contains(&space),
                space,
            })
            .collect())
    }

    /// One step of the session's background pass: acquires the space when
    /// a stored delivery is of a version this device does not hold, then
    /// runs its pass, with the rest of this device's last rotation of it,
    /// if it holds keys of it. A failed acquisition does not stop the pass
    /// with the keys already held; the first error is returned. Whether
    /// the step is done with the space: not when its pass read this
    /// account's member row at the authority but no accepted root, so that
    /// a later step retries it (protocol §3.4). A pass whose read shows no
    /// member row of this account at the authority (it was removed or
    /// left, whether or not a root was ever accepted) has nothing to
    /// deliver, so done.
    pub(crate) async fn background_step(
        &self,
        db: &Db,
        step: &BackgroundSpace,
    ) -> Result<bool, ClientError> {
        self.background_step_with(db, step, true).await
    }

    /// [`Self::background_step`]; `announce`: the step's start is recorded
    /// for tests, unless a batch already recorded it.
    async fn background_step_with(
        &self,
        db: &Db,
        step: &BackgroundSpace,
        #[cfg_attr(not(any(test, feature = "testing")), allow(unused_variables))] announce: bool,
    ) -> Result<bool, ClientError> {
        let space = &step.space;
        #[cfg(any(test, feature = "testing"))]
        if announce {
            self.shared
                .member_watch
                .borrow_mut()
                .work
                .push(("background", space.clone()));
        }
        #[cfg(any(test, feature = "testing"))]
        if self.shared.member_watch.borrow().hold_background
            || self
                .shared
                .member_watch
                .borrow()
                .hold_background_space
                .as_ref()
                == Some(space)
        {
            std::future::pending::<()>().await;
        }
        let mut held = step.held;
        let mut acquired = Ok(());
        if step.newer {
            match self.acquire_full(db, space).await {
                Ok(done) => held |= done.state == super::SpaceKeyState::Held,
                Err(error) => acquired = Err(error),
            }
        }
        let passed = if held {
            self.pass_outside_watch(db, space, true)
                .await
                .map(|(_, premature)| !premature)
        } else {
            Ok(true)
        };
        acquired.and(passed)
    }

    /// Steps of the session's background pass over `steps`, each with
    /// the outcome [`E2eeClient::background_step`] gives it, recorded in
    /// `progress` as it ends; a step this call did not run has none, and
    /// is due again. `progress` also tells which step runs, and each step's
    /// time, so that a step that stalls is the only one bound and failed
    /// for it. One step runs on its own. Several, each
    /// [`Self::batchable`], run in one serializable transaction that reads
    /// every account their spaces name once (protocol §3.4: each
    /// delivery's read set still holds its recipient's account rows, at the
    /// transaction's cut). The batch ends at the first space that writes a
    /// delivery, so a transaction writes at most one space's batch of
    /// deliveries, as a single pass does; that space's own step goes on
    /// with it, and the spaces after it are not run. When the batch fails
    /// (offline, a refused read, a space whose history fails), each of its
    /// spaces runs its own step, so a failing space holds back no other
    /// one's deliveries, and offline each fails with the offline reason.
    /// A failed batch wrote nothing, unless the space that wrote published
    /// its commit and no confirmation came (`publish_unless_offline` gave
    /// it back unconfirmed): that commit may still reach the authority, and
    /// the spaces' own steps read it there like any other.
    pub(crate) async fn background_steps(
        &self,
        db: &Db,
        steps: &[BackgroundSpace],
        progress: &std::cell::RefCell<BatchProgress>,
    ) {
        if let [step] = steps {
            progress.borrow_mut().run(0, self.shared.now());
            let outcome = self.background_step(db, step).await;
            progress.borrow_mut().end(0, outcome, self.shared.now());
            return;
        }
        let spaces: Vec<&SpaceAddress> = steps.iter().map(|step| &step.space).collect();
        let Ok(served) = self.pass_batch(db, &spaces, progress).await else {
            for (at, step) in steps.iter().enumerate() {
                progress.borrow_mut().run(at, self.shared.now());
                let outcome = self.background_step(db, step).await;
                progress.borrow_mut().end(at, outcome, self.shared.now());
            }
            return;
        };
        for (at, (step, served)) in steps.iter().zip(served).enumerate() {
            let outcome = match served {
                BatchServed::Done { premature } => premature,
                BatchServed::Own => {
                    progress.borrow_mut().run(at, self.shared.now());
                    let outcome = self.background_step_with(db, step, false).await;
                    progress.borrow_mut().end(at, outcome, self.shared.now());
                    continue;
                }
                BatchServed::NotReached => continue,
            };
            // As the step's own pass does: a key of a refused creation
            // this device holds is repaired after it.
            progress.borrow_mut().run(at, self.shared.now());
            let repaired = if self.holds_refused_key(&step.space) {
                self.repair_auto(db, &step.space).await.map(|_| ())
            } else {
                Ok(())
            };
            progress
                .borrow_mut()
                .end(at, repaired.map(|()| !outcome), self.shared.now());
        }
    }

    /// Whether `step` may run in a batch of the background pass: only its
    /// pass is due, with nothing of a rotation of this device's to finish,
    /// and no test holds or fails passes.
    pub(crate) fn batchable(&self, step: &BackgroundSpace) -> bool {
        #[cfg(any(test, feature = "testing"))]
        {
            let watch = self.shared.member_watch.borrow();
            if watch.hold_background
                || watch.hold_background_space.is_some()
                || watch.fail_passes > 0
                || watch.hold_passes_after_read
                || watch.hold_pass_author_steps
                || watch.pass_limits.is_some()
                || watch.hide_pass_writes
            {
                return false;
            }
        }
        step.held
            && !step.newer
            && !self
                .shared
                .member_watch
                .borrow()
                .pending_deliveries
                .contains_key(&step.space)
    }

    /// One batch of the background pass over `spaces`, in one serializable
    /// transaction (see [`E2eeClient::background_steps`]): what it did for
    /// each space, in order; `progress` tells which space it is at. A
    /// failure fails the whole batch, and every space then runs its own
    /// step. The batch wrote nothing then, unless the space that wrote
    /// published its commit unconfirmed: that commit may still go out.
    /// Until the transaction reaches a space, its time (waiting for the
    /// transaction to begin, say) is its first space's.
    async fn pass_batch(
        &self,
        db: &Db,
        spaces: &[&SpaceAddress],
        progress: &std::cell::RefCell<BatchProgress>,
    ) -> Result<Vec<BatchServed>, ClientError> {
        progress.borrow_mut().run(0, self.shared.now());
        #[cfg(any(test, feature = "testing"))]
        {
            let stall = {
                let mut watch = self.shared.member_watch.borrow_mut();
                watch
                    .batched
                    .extend(spaces.iter().map(|space| (*space).clone()));
                watch.stall_batches
            };
            if stall {
                std::future::pending::<()>().await;
            }
        }
        self.ensure_open()?;
        if !self.shared.keys.borrow().online {
            return Err(offline());
        }
        // Only a change queued before this pass's reads is served by it.
        let queued: Vec<_> = {
            let watch = self.shared.member_watch.borrow();
            spaces
                .iter()
                .map(|space| {
                    watch
                        .member_passes
                        .get(*space)
                        .map(|pending| pending.queued)
                })
                .collect()
        };
        let mut previous: Vec<Option<DeliveryChain<'_>>> = spaces.iter().map(|_| None).collect();
        #[cfg(any(test, feature = "testing"))]
        let announced = std::cell::RefCell::new(BTreeSet::new());
        let read = self
            .while_online(crate::account::serializable(db, ATTEMPTS, async |tx| {
                let _batch = BatchAccounts::begin(self, tx);
                let mut read = Vec::with_capacity(spaces.len());
                for (at, (space, previous)) in spaces.iter().zip(previous.iter_mut()).enumerate() {
                    *previous = None;
                    progress.borrow_mut().run(at, self.shared.now());
                    // Its step and its pass begin, once per batch.
                    #[cfg(any(test, feature = "testing"))]
                    if announced.borrow_mut().insert((*space).clone()) {
                        let mut watch = self.shared.member_watch.borrow_mut();
                        watch.work.push(("background", (*space).clone()));
                        watch.work.push(("pass", (*space).clone()));
                    }
                    let (written, served, _) = self
                        .deliver_step(db, tx, space, previous, true, None)
                        .await?;
                    read.push((written, served));
                    // Its deliveries are committed with this transaction:
                    // the batch ends with them.
                    if written > 0 {
                        break;
                    }
                }
                Ok(read)
            }))
            .await
            .map_err(|error| self.forget_account_on(error))?;
        let mut served = Vec::with_capacity(spaces.len());
        for (at, space) in spaces.iter().enumerate() {
            let Some(&(written, outcome)) = read.get(at) else {
                served.push(BatchServed::NotReached);
                continue;
            };
            progress.borrow_mut().run(at, self.shared.now());
            // A space that wrote goes on with its own pass, which reads it
            // again until it finds nothing more to write. So does one whose
            // pass left a rotation rest to finish.
            if written > 0
                || self
                    .shared
                    .member_watch
                    .borrow()
                    .pending_deliveries
                    .contains_key(*space)
            {
                served.push(BatchServed::Own);
                continue;
            }
            self.compact_after_pass(db, space, previous[at].as_ref())
                .await;
            let mut watch = self.shared.member_watch.borrow_mut();
            watch.capped_passes.remove(*space);
            if outcome == PassOutcome::Served
                && let Some(queued) = queued[at]
                && watch
                    .member_passes
                    .get(*space)
                    .map(|pending| pending.queued)
                    == Some(queued)
            {
                watch.member_passes.remove(*space);
            }
            served.push(BatchServed::Done {
                premature: outcome == PassOutcome::Premature,
            });
        }
        progress.borrow_mut().stop(self.shared.now());
        Ok(served)
    }

    /// After a device removal this device made: the pass over every space
    /// it holds keys of, which marks each one whose current version the
    /// removed device could open (protocol §2.8, §3.5), so that this device's
    /// next write to it rotates first. A space whose pass fails (offline, a
    /// refused or failed read) is marked anyway, unless its rotation was
    /// refused: a needless rotation costs one rotation, but a write sealed
    /// under a version the removed device holds cannot be undone. A later
    /// pass that succeeds clears a mark the space does not need.
    pub(crate) async fn mark_after_device_removal(&self, db: &Db) {
        let held = self.held_addresses();
        for address in held {
            if self.deliver_pass(db, &address).await.is_err() {
                let mut keys = self.shared.keys.borrow_mut();
                if !keys.rotation_refused.contains(&address) {
                    keys.mark_pending(&address);
                }
            }
        }
    }

    /// Whether `space` needs rotation (protocol §3.5): its current version
    /// is held by an account that is no longer a member, or was sealed to an
    /// account epoch a removal superseded. A write to it is then preceded by
    /// a rotation. Evaluated by the pass, so after a removal it is known as
    /// soon as the pass has read the space.
    pub fn needs_rotation(&self, space: &DbSpaceAddress) -> Result<bool, ClientError> {
        let address = protocol_address(space)?;
        Ok(self
            .shared
            .keys
            .borrow()
            .rotation_pending
            .contains_key(&address))
    }

    /// Rotates `space` now (protocol §3.5): one successor and the first
    /// batch of deliveries in one transaction. The runtime delivers to
    /// the remaining members in the background. Call it right after removing
    /// a member. A refusal by the authority stops automatic rotation of
    /// the space while the client runs; an explicit call always attempts.
    /// Returns the number of deliveries in the first transaction, or zero
    /// if the space has no key yet. Needs the authority.
    pub async fn rotate(&self, db: &Db, space: &DbSpaceAddress) -> Result<usize, ClientError> {
        self.ensure_open()?;
        self.rotate_with(db, &protocol_address(space)?, Rotation::Ordinary, None)
            .await
    }

    /// The recovery rotation (protocol §3.5): a successor whose history
    /// wraps the newest version this device holds, for a space no online
    /// member holds the current version of or whose history is broken. The
    /// application calls it explicitly.
    pub async fn recover_rotation(
        &self,
        db: &Db,
        space: &DbSpaceAddress,
    ) -> Result<usize, ClientError> {
        self.ensure_open()?;
        self.rotate_with(db, &protocol_address(space)?, Rotation::Recovery, None)
            .await
    }

    pub(super) async fn rotate_with(
        &self,
        db: &Db,
        space: &SpaceAddress,
        kind: Rotation,
        deadline: Option<web_time::Instant>,
    ) -> Result<usize, ClientError> {
        self.ensure_open()?;
        if !self.shared.keys.borrow().online {
            return Err(offline());
        }
        // The mark this rotation serves: one set while it runs may be about
        // the version it makes, and is kept.
        let mark = self
            .shared
            .keys
            .borrow()
            .rotation_pending
            .get(space)
            .copied();
        // Going offline ends the rotation's wait for the authority, as in a
        // delivery pass.
        let rotated = self
            .while_online(crate::account::serializable(db, ATTEMPTS, async |tx| {
                self.rotate_step(db, tx, space, kind, deadline).await
            }))
            .await;
        let (first, rest) = match rotated {
            Ok(Some(done)) => done,
            Ok(None) => return Ok(0),
            Err(ClientError::Database(error))
                if error.reason == Some(Reason::AuthorizationDenied) =>
            {
                let mut keys = self.shared.keys.borrow_mut();
                if let Some(deps) = self.shared.member_watch.borrow_mut().spaces.get_mut(space) {
                    deps.holders.clear();
                }
                keys.rotation_refused.insert(space.clone());
                keys.rotation_pending.remove(space);
                return Err(ClientError::Database(error));
            }
            Err(error) => return Err(self.forget_account_on(error)),
        };
        if kind == Rotation::Ordinary {
            // The rest is delivered in the background; a newer rotation by
            // this device replaces an older one's rest. A newer rotation
            // may have committed and stored its rest while this one waited
            // for its commit: that rest is kept, as it owes every member
            // the newer version, and its author's step covers this one's;
            // this one's is dropped. So is this one's when a background pass
            // found it again meanwhile: that rest is the same, less the
            // members it served, and a batch of it may be in flight. A
            // rotation that delivered to every member at once is queued with
            // no rest: the next sync runs only the author's step. An app
            // whose system policies don't compact has no step to run, so
            // such a rotation queues nothing.
            let mut watch = self.shared.member_watch.borrow_mut();
            let kept = watch
                .pending_deliveries
                .get(space)
                .is_some_and(|queued| queued.depth >= rest.depth);
            if !kept {
                if rest.accounts.is_empty() && !self.compaction_allowed() {
                    watch.pending_deliveries.remove(space);
                } else {
                    watch.pending_deliveries.insert(space.clone(), rest.clone());
                }
            }
        }
        // Learn and keep the new version before returning. The mark is
        // cleared once the new version is held: until then a write
        // to the space waits for it instead of sealing under the version the
        // removed member holds. Only the mark this rotation began with is
        // cleared: one a pass set meanwhile (after a removal it read) may
        // be about this rotation's version, so the next write rotates again.
        // Offline before the new version is held, the mark stays (fail
        // closed). Coming back online invalidates every space's evaluation,
        // so the next write reads the space again before rotating: finding
        // this rotation landed, it clears the mark instead.
        self.acquire_full(db, space).await?;
        {
            let mut keys = self.shared.keys.borrow_mut();
            if keys.rotation_pending.get(space).copied() == mark {
                keys.rotation_pending.remove(space);
            }
            // The new version is sealed to the members' current account
            // epochs: nothing a removal superseded holds it. As above, only a
            // watched space keeps this answer.
            if self.shared.member_watch.borrow().spaces.contains_key(space) {
                keys.rotation_evaluated.insert(space.clone());
            }
        }
        if kind == Rotation::Ordinary {
            return Ok(first);
        }
        let mut written = first;
        for batch in rest.accounts.chunks(DELIVERY_BATCH) {
            let Some(count) = self
                .while_online(crate::account::serializable(db, ATTEMPTS, async |tx| {
                    self.batch_step(db, tx, space, batch).await
                }))
                .await?
            else {
                break;
            };
            written += count;
        }
        Ok(written)
    }

    /// The rest of a rotation this device made (protocol §3.5): its
    /// remaining members get the current version from this device in
    /// batches of [`DELIVERY_BATCH`], each whether or not a delivery to it
    /// already exists, since another member's delivery may not open. Each
    /// batch reads only its accounts' histories. A failure keeps the members
    /// not yet served for a retry after [`retry_delay`]; after
    /// [`ROTATION_ATTEMPTS`] failures in a row they are left to this
    /// device's background pass, and once this device is no longer a
    /// member, to the pass of any holder (§3.4).
    /// How many deliveries it wrote; zero with nothing pending.
    pub(crate) async fn finish_rotation(
        &self,
        db: &Db,
        space: &SpaceAddress,
    ) -> Result<usize, ClientError> {
        self.ensure_open()?;
        let mut written = 0;
        loop {
            let (epoch_id, batch, version, claim): (
                String,
                Vec<String>,
                Option<ChainVersion>,
                RestClaim<'_>,
            ) = {
                let mut watch = self.shared.member_watch.borrow_mut();
                watch.rest_claims += 1;
                let claim = watch.rest_claims;
                let Some(pending) = watch.pending_deliveries.get_mut(space) else {
                    return Ok(written);
                };
                // Every delivery is sent: the entry is left with only the
                // author's step, for the caller to queue at the rotation's
                // version.
                if pending.accounts.is_empty() {
                    return Ok(written);
                }
                // Another finisher's batch of this rest is in flight (the
                // background pass's, a sync's): its members leave the rest
                // only once it has committed, so this one leaves the rest
                // to it rather than send them a second delivery.
                if pending.sending.is_some() {
                    return Ok(written);
                }
                pending.sending = Some(claim);
                (
                    pending.epoch_id.clone(),
                    pending
                        .accounts
                        .iter()
                        .take(DELIVERY_BATCH)
                        .cloned()
                        .collect(),
                    pending.version.clone(),
                    RestClaim {
                        client: self,
                        space,
                        claim,
                    },
                )
            };
            let outcome = if self.shared.keys.borrow().online {
                self.while_online(crate::account::serializable(db, ATTEMPTS, async |tx| {
                    self.batch_step(db, tx, space, &batch).await
                }))
                .await
            } else {
                Err(offline())
            };
            #[cfg(any(test, feature = "testing"))]
            std::future::poll_fn(|_| {
                let mut watch = self.shared.member_watch.borrow_mut();
                watch.rotation_batch_held = watch.hold_rotation_batches;
                if watch.rotation_batch_held {
                    std::task::Poll::Pending
                } else {
                    std::task::Poll::Ready(())
                }
            })
            .await;
            drop(claim);
            let mut watch = self.shared.member_watch.borrow_mut();
            let Some(pending) = watch.pending_deliveries.get_mut(space) else {
                // A rotation in the meantime replaced or ended this one.
                drop(watch);
                return outcome.map(|count| written + count.unwrap_or(0));
            };
            if pending.epoch_id != epoch_id {
                // A newer rotation by this device replaced the rest while
                // the batch ran. Its rest still owes every member, these
                // included, and this batch's outcome is not its own: neither
                // drained from it nor counted against it. The loop goes on
                // with the newer rest.
                drop(watch);
                match outcome {
                    Ok(count) => {
                        written += count.unwrap_or(0);
                        continue;
                    }
                    Err(error) => return Err(self.forget_account_on(error)),
                }
            }
            match outcome {
                Ok(Some(count)) => {
                    written += count;
                    // The same rotation's rest may have been given up and
                    // found again meanwhile, in another order.
                    if pending.accounts.starts_with(&batch) {
                        pending.accounts.drain(..batch.len());
                    }
                    pending.failures = 0;
                    pending.retry_at = None;
                    // Deliveries of this rotation committed: a step that
                    // completed at its version before them no longer
                    // counts, and one running now records nothing. Only
                    // this rotation's own batches do so: a newer rotation's
                    // rest is passed over above.
                    if count > 0 {
                        self.shared
                            .keys
                            .borrow_mut()
                            .reset_author_step(space, version.as_ref());
                    }
                }
                Ok(None) => {
                    watch.pending_deliveries.remove(space);
                    return Ok(written);
                }
                Err(error) => {
                    drop(watch);
                    self.rotation_attempt_failed(space);
                    return Err(self.forget_account_on(error));
                }
            }
        }
    }

    /// Counts a failed attempt at the rest of this device's rotation of
    /// `space`, wherever it failed: in a batch, or before it, in the
    /// acquisition that must succeed first. Online it is one more failure
    /// in a row; the next attempt waits [`retry_delay`], and the
    /// [`ROTATION_ATTEMPTS`]th failure leaves the rest to the runtime's
    /// background pass, whose step over the space resumes it (protocol
    /// §3.4). Offline it is not counted, and waits as long
    /// as a first failure. Nothing pending: nothing to count.
    pub(crate) fn rotation_attempt_failed(&self, space: &SpaceAddress) {
        let online = self.shared.keys.borrow().online;
        let now = self.shared.now();
        let mut watch = self.shared.member_watch.borrow_mut();
        let Some(pending) = watch.pending_deliveries.get_mut(space) else {
            return;
        };
        match attempt_failed(&mut pending.failures, online) {
            Some(wait) => pending.retry_at = Some(now + wait),
            None => {
                // Given up here, the members left are the background pass's:
                // its step over the space resumes this rotation's rest from
                // what it reads, retrying with a back-off and never giving up.
                watch.pending_deliveries.remove(space);
                watch.background_requests.insert(space.clone());
            }
        }
        drop(watch);
        #[cfg(any(test, feature = "testing"))]
        self.outlast_retry_wait(now);
    }

    /// The spaces whose last pass outside the watch stopped at its most
    /// batches, with how many members it found lacking (see
    /// `MemberWatch::capped_passes`), taken once; with `space`, only that
    /// space's.
    pub(crate) fn take_capped_passes(
        &self,
        space: Option<&SpaceAddress>,
    ) -> Vec<(SpaceAddress, usize)> {
        let mut watch = self.shared.member_watch.borrow_mut();
        match space {
            Some(space) => watch
                .capped_passes
                .remove(space)
                .map(|lacking| (space.clone(), lacking))
                .into_iter()
                .collect(),
            None => std::mem::take(&mut watch.capped_passes)
                .into_iter()
                .collect(),
        }
    }

    /// Leaves the author's step of this device's rotation of `space` for
    /// the next sync, once every delivery of it is sent, after a rest that
    /// sent `sent` deliveries; a newer rotation's rest is kept. A step that
    /// completed before is forgotten by each batch of the rotation as it
    /// commits (see [`E2eeClient::finish_rotation`]), never by this total,
    /// which may count an older rotation's batches: the queued step is
    /// done only once a step completes after them at the rotation's
    /// version or a later one of the same chain, whether a pass or the
    /// sync runs it. A rest that sent none (an entry left with only the
    /// step, or a batch whose members were all skipped) changes nothing:
    /// what a completed step could delete is the same.
    pub(crate) fn queue_author_step(&self, space: &SpaceAddress, sent: usize) {
        if sent == 0 || !self.compaction_allowed() {
            return;
        }
        self.shared
            .member_watch
            .borrow_mut()
            .pending_deliveries
            .entry(space.clone())
            .or_default();
    }

    /// Whether the next sync has an author's step to run, which the
    /// runtime runs without waiting for another trigger.
    pub(crate) fn author_step_due(&self) -> bool {
        self.shared.keys.borrow().online
            && self
                .shared
                .member_watch
                .borrow()
                .pending_deliveries
                .values()
                .any(|pending| pending.accounts.is_empty() && pending.retry_at.is_none())
    }

    /// Whether a pass left work for the runtime's background pass that it
    /// has not taken yet: a space whose pass outside the watch stopped at
    /// its most batches, or one a failed attempt left unserved.
    pub(crate) fn background_work_untaken(&self) -> bool {
        let watch = self.shared.member_watch.borrow();
        !watch.capped_passes.is_empty() || !watch.background_requests.is_empty()
    }

    /// The spaces a failed attempt left for the runtime's background pass
    /// (see `MemberWatch::background_requests`), taken once.
    pub(crate) fn take_background_requests(&self) -> Vec<BackgroundSpace> {
        std::mem::take(&mut self.shared.member_watch.borrow_mut().background_requests)
            .into_iter()
            .map(|space| BackgroundSpace {
                space,
                held: true,
                newer: false,
            })
            .collect()
    }

    /// Counts a failed or premature pass over `space`, a space whose
    /// members this client changed (protocol §3.4). Online it is one more
    /// in a row; the next pass waits [`retry_delay`], and the
    /// [`ROTATION_ATTEMPTS`]th hands the space to the background pass,
    /// which retries it with a back-off and never gives up, as when the
    /// rest of a rotation gives up. Offline it is not counted, and waits as
    /// long as a first failure. Nothing pending: nothing to count.
    pub(crate) fn member_pass_failed(&self, space: &SpaceAddress) {
        let online = self.shared.keys.borrow().online;
        let now = self.shared.now();
        let mut watch = self.shared.member_watch.borrow_mut();
        let Some(pending) = watch.member_passes.get_mut(space) else {
            return;
        };
        // The app waits for this space's added members, whose rows have
        // reached the authority since this pass began: the next pass runs at
        // once, and this one is not counted.
        if std::mem::take(&mut pending.hurried)
            && online
            && self.shared.added_members.borrow().has_targets(space)
        {
            pending.retry_at = None;
            pending.wake = true;
            return;
        }
        match attempt_failed(&mut pending.failures, online) {
            Some(wait) => pending.retry_at = Some(now + wait),
            None => {
                watch.member_passes.remove(space);
                watch.background_requests.insert(space.clone());
                // Whoever waits for the space's added members is told: the
                // background pass goes on with them.
                self.shared.added_members.borrow_mut().settle_space(
                    space,
                    crate::state::MemberDelivery::Pending(
                        "delivery-failed: the passes after the member change gave up; the background pass retries"
                            .to_owned(),
                    ),
                );
            }
        }
        drop(watch);
        #[cfg(any(test, feature = "testing"))]
        self.outlast_retry_wait(now);
    }

    /// Tests: the turn that set a retry's wait runs on past it (see
    /// [`E2eeClient::outlast_next_retry_wait_for_test`]).
    #[cfg(any(test, feature = "testing"))]
    fn outlast_retry_wait(&self, now: web_time::Instant) {
        let by = self
            .shared
            .member_watch
            .borrow_mut()
            .outlast_retry_wait
            .take();
        if let Some(by) = by
            && self.shared.held_clock.get().is_some()
        {
            self.shared.held_clock.set(Some(now + by));
        }
    }

    /// Settles a pass over `space`, a space whose members this client
    /// changed, that wrote its most batches with members left to serve
    /// (protocol §3.4), `lacking` of them when it began. While passes make
    /// net progress (each finds fewer members lacking than the one before)
    /// that is not a failure: the failures in a row start again, and the
    /// space is due again at once, the runtime woken for it. One that finds
    /// as many lacking as the last, as when a server or read keeps showing
    /// them, counts as a failed pass: it waits [`retry_delay`] and the
    /// passes give up after [`ROTATION_ATTEMPTS`], as for any failure.
    pub(crate) fn member_pass_partial(&self, space: &SpaceAddress, lacking: usize) {
        let progressed = {
            let mut watch = self.shared.member_watch.borrow_mut();
            let Some(pending) = watch.member_passes.get_mut(space) else {
                return;
            };
            let progressed = pending.lacking.is_none_or(|before| lacking < before);
            pending.lacking = Some(lacking);
            // No net progress withdraws the wake an earlier pass owed.
            pending.wake = progressed;
            if progressed {
                pending.failures = 0;
                pending.retry_at = None;
            }
            progressed
        };
        if !progressed {
            self.member_pass_failed(space);
        }
    }

    /// The spaces whose members this client changed with a pass due now:
    /// none offline, where a pass cannot run.
    pub(crate) fn due_member_passes(&self) -> BTreeSet<SpaceAddress> {
        if !self.shared.keys.borrow().online {
            return BTreeSet::new();
        }
        let now = self.shared.now();
        self.shared
            .member_watch
            .borrow()
            .member_passes
            .iter()
            .filter(|(_, pending)| pending.retry_at.is_none_or(|at| now >= at))
            .map(|(space, _)| space.clone())
            .collect()
    }

    /// Tells the app `undeliverable-member` for `account` in `space` when
    /// the account has no key to seal to because the key it published can
    /// never be sealed to (protocol §2.12); a member that has published no
    /// key yet just waits, untold.
    fn tell_if_unsealable(
        &self,
        space: &SpaceAddress,
        directory: &jazz_e2ee::protocol::space::AccountDirectory<'_>,
        account: &str,
        mechanism: jazz_e2ee::envelope::Mechanism<'_>,
    ) -> Result<(), ClientError> {
        if directory.unsealable(account, mechanism)?.is_some() {
            self.tell_undeliverable(space, account, UNSEALABLE);
        }
        Ok(())
    }

    /// Tells the app `undeliverable-member` for each member a pass or a
    /// rotation's own batch skipped because this client cannot evaluate its
    /// account history (a capability it lacks, or a contradiction), with the
    /// reason, as the rest of a rotation tells one it skips (protocol §3.4).
    fn tell_unevaluable(
        &self,
        space: &SpaceAddress,
        unsupported: &[jazz_e2ee::protocol::space::UnsupportedMember],
        broken: &[jazz_e2ee::protocol::space::BrokenMember],
    ) {
        for member in unsupported {
            let reason = ProtocolError::Unsupported(member.capability).to_string();
            self.tell_undeliverable(space, &member.account_id, &reason);
        }
        for member in broken {
            let reason = ProtocolError::Intrinsic(member.contradiction).to_string();
            self.tell_undeliverable(space, &member.account_id, &reason);
        }
    }

    /// Tells the app `undeliverable-member`: `account`, a member of
    /// `space`, was skipped because no delivery to it can be sealed, for
    /// `reason`. Once per space, account and reason.
    fn tell_undeliverable(&self, space: &SpaceAddress, account: &str, reason: &str) {
        self.shared.event(
            format!(
                "undeliverable:{}/{}:{account}:{reason}",
                space.scope_id, space.identifier
            ),
            Report::UndeliverableMember {
                space: db_address(space),
                account: account.to_owned(),
                reason: reason.to_owned(),
            },
        );
    }

    /// Tells the app `delivery-failed` for `space`, at most once per round:
    /// a sync of the watched spaces and the startup or reconnect sweep that
    /// follows it. The reason is [`ClientError::describe`]'s,
    /// `"<code>: <message>"`, as an explicit pass answers it.
    pub(crate) fn tell_delivery_failed(&self, space: &SpaceAddress, error: &ClientError) {
        if !self
            .shared
            .member_watch
            .borrow_mut()
            .delivery_failures_told
            .insert(space.clone())
        {
            return;
        }
        self.shared.flush(vec![Report::DeliveryFailed {
            space: db_address(space),
            reason: error.describe(),
        }]);
    }

    /// When the next rest of a rotation is due again after a failure. Only
    /// a retry time still ahead counts: one that passed while offline waits
    /// for the reconnect, and as the runtime's earliest deadline the host
    /// would drop it as past, and with it every later timer.
    pub(crate) fn next_rotation_retry(&self) -> Option<web_time::Instant> {
        let now = self.shared.now();
        self.shared
            .member_watch
            .borrow()
            .pending_deliveries
            .values()
            .filter_map(|pending| pending.retry_at)
            .filter(|at| *at > now)
            .min()
    }

    /// When the next pass over a space whose members this client changed
    /// is due again: now, after one that served part of the space, or
    /// after a failed or premature one. Only a retry time still ahead
    /// counts, as for [`E2eeClient::next_rotation_retry`]; the wake owed
    /// for a partial pass is asked for until the runtime takes it (see
    /// [`E2eeClient::take_member_pass_wake`]).
    pub(crate) fn next_member_pass_retry(&self) -> Option<web_time::Instant> {
        let now = self.shared.now();
        let watch = self.shared.member_watch.borrow();
        if watch.member_passes.values().any(|pending| pending.wake) {
            return Some(now);
        }
        watch
            .member_passes
            .values()
            .filter_map(|pending| pending.retry_at)
            .filter(|at| *at > now)
            .min()
    }

    /// Whether a retry wait that a failure set has already passed, online:
    /// of the rest of a rotation, or (with `passes`) of a pass over a space
    /// whose members this client changed. Such a retry is never published
    /// as a deadline (see [`E2eeClient::next_member_pass_retry`]), so when
    /// the turn that set it outlasts its wait, only a wake at the end of
    /// that turn runs it: an idle host would never tick for it again.
    pub(crate) fn failed_retry_due(&self, passes: bool) -> bool {
        if !self.shared.keys.borrow().online {
            return false;
        }
        let now = self.shared.now();
        let due = |at: Option<web_time::Instant>| at.is_some_and(|at| at <= now);
        let watch = self.shared.member_watch.borrow();
        watch
            .pending_deliveries
            .values()
            .any(|pending| due(pending.retry_at))
            || (passes
                && watch
                    .member_passes
                    .values()
                    .any(|pending| due(pending.retry_at)))
    }

    /// Whether a pass over a space whose members this client changed
    /// served only part of it since the last call, so the runtime owes it a
    /// turn now. Taken once: a turn that then fails before its pass (or
    /// runs none) asks for no other, and the space, still due, waits for
    /// the next trigger instead of keeping the runtime busy.
    pub(crate) fn take_member_pass_wake(&self) -> bool {
        let mut owed = false;
        for pending in self
            .shared
            .member_watch
            .borrow_mut()
            .member_passes
            .values_mut()
        {
            owed |= std::mem::take(&mut pending.wake);
        }
        owed
    }

    /// One rotation transaction: the successor and the first batch. Its
    /// first-batch size and the rest: the new version and the accounts left
    /// for the batches that follow. `None` when an ordinary rotation found no
    /// key to rotate. Past `deadline` before it publishes,
    /// [`ClientError::RotationTimedOut`].
    async fn rotate_step(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        address: &SpaceAddress,
        kind: Rotation,
        deadline: Option<web_time::Instant>,
    ) -> Result<Option<(usize, PendingRotation)>, ClientError> {
        let purpose = match kind {
            Rotation::Ordinary => SpaceReadPurpose::Rotate,
            Rotation::Recovery => SpaceReadPurpose::RecoverRotation,
        };
        let mut read = self.read_space_of(db, tx, address, purpose).await?;
        let (
            Replayed {
                chain,
                member,
                acquisition,
                ..
            },
            directory,
        ) = self
            .replay_space(
                &mut read.chain,
                &mut read.acquisition,
                &read.ledger,
                &read.accounts,
            )
            .await?;
        if !member {
            return Err(ProtocolError::Refused(RefusalCode::NotAMember).into());
        }
        // A current-version delivery row that cannot be decoded is skipped:
        // deliveries only order the first batch (holders first) and lead
        // this device to its own key, so a missing one costs at most that
        // order or a `rotation-needs-key`. Refusing instead would let one
        // malformed row stop every rotation of the space, the removal's
        // protection (protocol §3.5).
        if kind == Rotation::Ordinary && chain.is_none() {
            // A skipped row could be the root. A locally held key also
            // contradicts a read that shows membership but no root.
            if read.skipped > 0 || self.holds_live_key(address) {
                return Err(
                    ProtocolError::Refused(RefusalCode::RotationKeyStateUnconfirmed).into(),
                );
            }
            return Ok(None);
        }
        let (Some(chain), Some(acquisition)) = (chain, acquisition) else {
            return Err(ProtocolError::Refused(RefusalCode::RotationNeedsKey).into());
        };
        let suite = self.shared.registry.select(&self.shared.selected)?;
        let recipients = rotation_recipients_preferring(
            &chain,
            &read.ledger,
            &directory,
            &self.shared.account_id,
            &self
                .classical_keys()
                .sealing_preference(suite.key_seal.mechanism()),
            &mut SharedRandom(&self.shared.random),
        )?;
        #[cfg(any(test, feature = "testing"))]
        let recipients = {
            let mut recipients = recipients;
            let limit = self.shared.member_watch.borrow().rotation_first_batch;
            if let Some(limit) = limit
                && recipients.first.len() > limit
            {
                let mut rest: Vec<String> = recipients
                    .first
                    .split_off(limit)
                    .iter()
                    .map(|recipient| recipient.account_id().to_owned())
                    .collect();
                rest.append(&mut recipients.rest);
                recipients.rest = rest;
            }
            recipients
        };
        let writer = self.space_writer(suite);
        let records = {
            let account = self.account.borrow();
            let account = account.as_ref().ok_or(ClientError::NoAccount)?;
            let device = self.shared.device()?.clone();
            let author = Author::new(&directory, &self.shared.account_id, &account.key, &device)?;
            let make = match kind {
                Rotation::Ordinary => rotate,
                Rotation::Recovery => recover_rotation,
            };
            make(
                &writer,
                &chain,
                &acquisition.keys,
                &author,
                &recipients.first,
                &mut SharedRandom(&self.shared.random),
            )?
        };
        for account in &recipients.waiting {
            self.tell_if_unsealable(address, &directory, account, suite.key_seal.mechanism())?;
        }
        self.tell_unevaluable(address, &recipients.unsupported, &recipients.broken);
        for account in &records.skipped {
            self.tell_undeliverable(address, account, UNSEALABLE);
        }
        self.stage(db, tx, &records.successor).await?;
        for delivery in &records.deliveries {
            self.stage(db, tx, delivery).await?;
        }
        let past = deadline.is_some_and(|end| web_time::Instant::now() >= end);
        #[cfg(any(test, feature = "testing"))]
        let past =
            past || std::mem::take(&mut self.shared.member_watch.borrow_mut().expire_next_rotation);
        // Cut off by the write's deadline: a failure the write is told of,
        // not the "no key to rotate" of `Ok(None)` (protocol §3.5).
        if past {
            return Err(ClientError::RotationTimedOut);
        }
        let mut version = ChainVersion::current(&chain)?;
        version.epochs.push(records.successor.epoch_id.clone());
        // A rotation committed but not seen accepted before the client went
        // offline counts as made: it reaches the authority with the next
        // connection, and its rest is kept for it.
        self.publish_unless_offline(db, tx).await?;
        Ok(Some((
            records.deliveries.len(),
            PendingRotation {
                epoch_id: records.successor.epoch_id.clone(),
                depth: chain.versions.len(),
                accounts: recipients.rest,
                version: Some(version),
                ..Default::default()
            },
        )))
    }

    /// One batch of deliveries of the current version to `accounts`, each
    /// whether or not a delivery to it exists (protocol §3.5), read and
    /// committed in a transaction of its own that re-reads on a conflict.
    async fn batch_step(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        address: &SpaceAddress,
        accounts: &[String],
    ) -> Result<Option<usize>, ClientError> {
        // The batch reads only this device's own deliveries, to acquire the
        // key: a row it cannot decode is skipped like any unreadable row.
        let mut read = self
            .read_space_of(db, tx, address, SpaceReadPurpose::RotationBatch(accounts))
            .await?;
        #[cfg(any(test, feature = "testing"))]
        {
            let mut watch = self.shared.member_watch.borrow_mut();
            if watch.fail_rotation_batches > 0 {
                watch.fail_rotation_batches -= 1;
                return Err(
                    crate::StoreError::Failed("rotation batch failed for the test".into()).into(),
                );
            }
            if watch.leave_rotation_batches > 0 {
                watch.leave_rotation_batches -= 1;
                return Ok(None);
            }
        }
        let (
            Replayed {
                chain,
                member,
                acquisition,
                ..
            },
            directory,
        ) = self
            .replay_space(
                &mut read.chain,
                &mut read.acquisition,
                &read.ledger,
                &read.accounts,
            )
            .await?;
        // A device no longer a member, or without the key, leaves the rest
        // to the pass of any holder (§3.4).
        if !member {
            return Ok(None);
        }
        let (Some(chain), Some(acquisition)) = (chain, acquisition) else {
            return Ok(None);
        };
        let suite = self.shared.registry.select(&self.shared.selected)?;
        let writer = self.space_writer(suite);
        let current = chain.current()?.epoch_id.clone();
        let Some(version) = acquisition.keys.version(&current) else {
            return Ok(None);
        };
        let members = read.ledger.member_accounts();
        let mut written = 0;
        for account in accounts {
            // A member removed or without a sealing key since is skipped.
            if !members.contains(account) {
                continue;
            }
            // A member whose history this client cannot evaluate (a newer
            // mechanism, or a contradiction) is skipped and reported, as the
            // pass and the rotation's own batch skip it: one such member
            // never fails the batch for the others (§3.4).
            let preference = self
                .classical_keys()
                .sealing_preference(suite.key_seal.mechanism());
            let recipient = match directory.preferred_recipient(account, &preference) {
                Ok(Some(recipient)) => recipient,
                Ok(None) => {
                    self.tell_if_unsealable(
                        address,
                        &directory,
                        account,
                        suite.key_seal.mechanism(),
                    )?;
                    continue;
                }
                Err(error @ (ProtocolError::Unsupported(_) | ProtocolError::Intrinsic(_))) => {
                    self.tell_undeliverable(address, account, &error.to_string());
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let delivery = match deliver(
                &writer,
                &chain,
                &version,
                &recipient,
                &mut SharedRandom(&self.shared.random),
            ) {
                Ok(delivery) => delivery,
                Err(error) if error.is_recipient_key_failure() => {
                    self.tell_undeliverable(address, account, &error.to_string());
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            self.stage(db, tx, &delivery).await?;
            written += 1;
        }
        // A batch committed but not seen accepted before the client went
        // offline counts as sent: it reaches the authority with the next
        // connection, and its members leave the rest, so they are not sent
        // a second delivery. Should the authority refuse it then, the
        // background pass, which reads who still lacks the version, serves
        // them.
        if written > 0 {
            self.publish_unless_offline(db, tx).await?;
        }
        Ok(Some(written))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The rest of a rotation is tried again 2 s after its first failure,
    /// then 4, 8, 16 and 32 s, and left to the pass of any holder at the
    /// sixth failure in a row. An attempt that failed offline waits as long
    /// as a first failure.
    #[test]
    fn rotation_retries_wait_2_to_32_seconds_then_give_up() {
        let waits: Vec<u64> = (1..ROTATION_ATTEMPTS)
            .map(|failures| retry_delay(failures).as_secs())
            .collect();
        assert_eq!(waits, [2, 4, 8, 16, 32]);
        assert_eq!(ROTATION_ATTEMPTS, 6);
        assert_eq!(retry_delay(0), retry_delay(1));
    }

    /// An attempt that failed offline is not counted and waits 2 s, as a
    /// first failure does, even after online failures in a row; an online
    /// failure counts, waits its backoff, and the sixth gives up.
    #[test]
    fn an_offline_failure_waits_as_a_first_failure_after_online_ones() {
        let seconds = |wait: Option<std::time::Duration>| wait.map(|wait| wait.as_secs());
        let mut failures = 0;
        assert_eq!(seconds(attempt_failed(&mut failures, true)), Some(2));
        assert_eq!(seconds(attempt_failed(&mut failures, true)), Some(4));
        assert_eq!(seconds(attempt_failed(&mut failures, true)), Some(8));
        assert_eq!(seconds(attempt_failed(&mut failures, false)), Some(2));
        assert_eq!(failures, 3, "an offline failure is not counted");
        assert_eq!(seconds(attempt_failed(&mut failures, true)), Some(16));
        assert_eq!(seconds(attempt_failed(&mut failures, true)), Some(32));
        assert_eq!(seconds(attempt_failed(&mut failures, false)), Some(2));
        assert_eq!(attempt_failed(&mut failures, true), None);
        assert_eq!(failures, ROTATION_ATTEMPTS);
    }
}
