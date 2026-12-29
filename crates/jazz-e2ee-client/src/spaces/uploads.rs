//! Commits that wait for a space's key (protocol §5.4).
//!
//! The hooks hold a commit back while the key it is sealed under is not
//! settled ([`crate::hooks`]); the runtime settles the key and has the
//! database look at the commit again:
//!
//! - The space's root goes up alone, ahead of the first write: a lost or
//!   refused root then never takes a row with it.
//! - It goes up only after a read of the space's roots. While that shows one
//!   of another member that cannot be checked yet, everything waits.
//! - A root of this account frees the commits once another member was sent
//!   its key, or none can be sent it yet: rows only this device could open
//!   would otherwise be accepted.
//! - Under a root that lost, the commits wait for the space's own key.

use std::collections::{BTreeMap, BTreeSet};

use jazz::db::{Db, InsertOptions, ReadOpts, ReadTier};
use jazz::ids::RowUuid;
use jazz::query::{Query, col, eq, lit, ne};
use jazz::records::Value;
use jazz_e2ee::protocol::content::{CreationFate, HeldSpace, KeyMark};
use jazz_e2ee::protocol::error::ProtocolError;
use jazz_e2ee::protocol::records::space::SpaceAddress;
use jazz_e2ee::protocol::space::members::ReplayedSpaceChain;

use super::delivery::{BackgroundSpace, Rotation};
use super::watch::local_members;
use super::{SpaceKeyState, has_unpublished, offline, space_query};
use crate::account::rows::{self, Row, uuid_cell};
use crate::client::E2eeClient;
use crate::error::ClientError;
use crate::state::{Report, Uploads, WaitsFor, db_address};

/// How long the background pass looks often for a key another tab may have
/// made: well over the time until that key is given up.
const TAB_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// What a check of who holds a space's key is about.
pub(crate) struct Asked {
    unshared: u64,
    /// The newest versions this device knew of.
    epochs: BTreeSet<String>,
}

impl E2eeClient {
    /// The runtime's loop answers what commits wait for from now on.
    pub(crate) fn serve_uploads_from_now(&self) {
        let mut uploads = self.shared.uploads.borrow_mut();
        #[cfg(any(test, feature = "testing"))]
        if uploads.older {
            return;
        }
        uploads.loopless = false;
    }

    /// Has this client write as one of an earlier version, whose rows under
    /// a refused key the repair is for.
    #[cfg(any(test, feature = "testing"))]
    pub fn write_like_an_older_client_for_test(&self) {
        let mut uploads = self.shared.uploads.borrow_mut();
        (uploads.older, uploads.loopless) = (true, true);
    }

    /// Makes the next `times` a commit is sealed again fail.
    #[cfg(any(test, feature = "testing"))]
    pub fn fail_reseals_for_test(&self, times: u32) {
        self.shared.uploads.borrow_mut().fail_reseals = times;
    }

    /// Whether a root this device made was looked for at the authority and may
    /// go up.
    #[cfg(any(test, feature = "testing"))]
    pub fn root_may_go_up_for_test(&self) -> bool {
        !self.shared.uploads.borrow().looked.is_empty()
    }

    /// Has commits wait for the runtime's loop to start, as outside tests.
    #[cfg(any(test, feature = "testing"))]
    pub fn wait_for_runtime_loop(&self) {
        self.serve_uploads_from_now();
    }

    /// Whether a commit waits for a space nobody looked at since.
    pub(crate) fn uploads_requested(&self) -> bool {
        let uploads = self.shared.uploads.borrow();
        uploads.unsought || !uploads.requests.is_empty()
    }

    /// Looks at the spaces commits wait for. Those that need the authority
    /// (the space's chain, its key, a delivery to a member) are returned for
    /// the background pass, as are those with a new member.
    pub(crate) async fn serve_uploads(&self, db: &Db) -> Result<Vec<BackgroundSpace>, ClientError> {
        if std::mem::take(&mut self.shared.uploads.borrow_mut().unsought) {
            self.load_keys_of_other_tabs(db).await?;
        }
        let (requests, members_went) = {
            let mut uploads = self.shared.uploads.borrow_mut();
            let members_went = std::mem::take(&mut uploads.members_went);
            (std::mem::take(&mut uploads.requests), members_went)
        };
        let mut due = Vec::new();
        for space in requests {
            let settled = async {
                self.settle_creations(db, &space, None).await?;
                Ok::<_, ClientError>(self.settled(&space))
            }
            .await;
            // A failed look is the background pass's to try again.
            if !matches!(settled, Ok(true)) || members_went.contains(&space) {
                due.push(BackgroundSpace {
                    for_uploads: !members_went.contains(&space),
                    space,
                    held: true,
                    newer: true,
                });
            }
        }
        db.recheck_held_uploads();
        Ok(due)
    }

    /// Takes over the keys another runtime on this device's private store (a
    /// tab) added since this one opened.
    async fn load_keys_of_other_tabs(&self, db: &Db) -> Result<(), ClientError> {
        let spaces = self.load_added_keys().await?;
        let mut tables = BTreeSet::new();
        for space in &spaces {
            self.shared.forget_missing_keys(space);
            tables.extend(self.tables_of(space));
            // This tab would not read the space again: that settles the key.
            if self.holds_a_spare(space) {
                let mut uploads = self.shared.uploads.borrow_mut();
                uploads.requests.insert(space.clone());
            }
        }
        if !tables.is_empty() {
            let tables: Vec<&str> = tables.iter().map(String::as_str).collect();
            db.refresh_reads_of(&tables).await?;
        }
        Ok(())
    }

    /// Whether nothing is left to ask the authority before commits to `space`
    /// go up.
    fn settled(&self, space: &SpaceAddress) -> bool {
        let keys = self.shared.keys.borrow();
        let uploads = self.shared.uploads.borrow();
        !uploads.awaits_rotation(space)
            && !keys.held.roots_of(space).into_iter().any(|root| {
                has_unpublished(root)
                    || root.held().all(|(_, mark)| *mark == KeyMark::Refused)
                    || self.shared.unshared(root, &uploads)
            })
    }

    /// Rotates `space` if commits here wait for that before they are sealed
    /// again, as before a write (protocol §3.5). A rotation that fails for
    /// another reason than the connection is told, and leaves the current
    /// version to them.
    pub(super) async fn rotate_for_uploads(
        &self,
        db: &Db,
        space: &SpaceAddress,
    ) -> Result<(), ClientError> {
        if !self.shared.uploads.borrow().awaits_rotation(space) {
            return Ok(());
        }
        // The check below says nothing about rows stored while it runs.
        let rows = (self.shared.uploads.borrow().unproven.get(space))
            .cloned()
            .unwrap_or_default();
        self.serve_removals(db).await?;
        if !rows.is_subset(&self.shared.uploads.borrow().stored_here) {
            // Another tab stored some of them, which may know more.
            let mut keys = self.shared.keys.borrow_mut();
            keys.rotation_evaluated.remove(space);
            keys.space_removals.insert(space.clone(), true);
        }
        if self.shared.keys.borrow().needs_evaluation(space) {
            self.evaluate_mark(db, space).await;
        }
        let marked = self
            .shared
            .keys
            .borrow()
            .rotation_pending
            .contains_key(space);
        let rotated = if marked && !self.space_deleted(db, space).await? {
            self.rotate_with(db, space, Rotation::Ordinary, None).await
        } else {
            Ok(0)
        };
        if !self.shared.keys.borrow().online {
            return Err(offline());
        }
        if let Err(error) = rotated {
            self.shared.flush(vec![Report::RotationFailed {
                space: db_address(space),
                reason: error.to_string(),
            }]);
        }
        {
            let keys = self.shared.keys.borrow();
            let waits = crate::hooks::waits_for_rotation(&self.shared, &keys, space);
            let mut uploads = self.shared.uploads.borrow_mut();
            // Read, and nothing to rotate, though the mark may not last.
            let checked = !keys.rotation_pending.contains_key(space)
                && self.shared.member_removals.borrow().is_empty();
            if checked {
                if let Some(unproven) = uploads.unproven.get_mut(space) {
                    unproven.retain(|row| !rows.contains(row));
                }
                uploads.checked.insert(space.clone(), rows);
            } else if waits {
                uploads.rotation_failed.insert(space.clone(), rows);
            }
            uploads
                .waiting
                .retain(|(waits, _, what)| waits != space || *what != WaitsFor::Rotation);
        }
        db.recheck_held_uploads();
        Ok(())
    }

    /// The epochs of this account's roots of `space` no other member is
    /// known to hold.
    pub(super) fn epochs_to_share(&self, space: &SpaceAddress) -> BTreeSet<String> {
        let keys = self.shared.keys.borrow();
        let uploads = self.shared.uploads.borrow();
        keys.held
            .roots_of(space)
            .into_iter()
            .filter(|root| self.lacks_a_member(root, &uploads))
            .map(|root| root.root().epoch_id.clone())
            .collect()
    }

    /// Whether `root` is this account's, was not refused, and has only its
    /// first version, which no other member is known to hold.
    fn lacks_a_member(&self, root: &HeldSpace, uploads: &Uploads) -> bool {
        root.root().creator_account_id == self.shared.account_id
            && root.successors().is_empty()
            && (has_unpublished(root) || self.shared.unshared(root, uploads))
    }

    /// Whether all that commits to `space` wait for is a pass over it: the
    /// one key held of it is that of a root this account made, which is
    /// accepted and not settled. The pass reads whether it is the space's.
    pub(super) async fn only_lacks_a_member(
        &self,
        db: &Db,
        space: &SpaceAddress,
    ) -> Result<bool, ClientError> {
        let undecided = self.settle_creations(db, space, None).await?;
        let keys = self.shared.keys.borrow();
        let uploads = self.shared.uploads.borrow();
        let roots = keys.held.roots_of(space);
        Ok(!undecided
            && !uploads.root_waits(space)
            && !uploads.unchecked.contains_key(space)
            && matches!(roots.as_slice(), [root]
                if has_unpublished(root) && self.lacks_a_member(root, &uploads)))
    }

    /// Whether a read of `space` decides about a root of this device: it holds
    /// none that is settled and counts, or one that is not settled.
    pub(super) fn lacks_settled_key(&self, space: &SpaceAddress) -> bool {
        !self.holds_live_key(space) || !self.roots_settled(space) || self.root_waits(space)
    }

    /// Whether a root of `space` that another tab may have made is absent at
    /// the authority, and not given up yet.
    pub(super) fn awaits_other_tab(&self, space: &SpaceAddress) -> bool {
        let keys = self.shared.keys.borrow();
        let uploads = self.shared.uploads.borrow();
        let roots = keys.held.roots_of(space);
        (roots.into_iter()).any(|root| {
            uploads.absent_since.contains_key(root.root_id()) && !keys.held.is_given_up(root)
        })
    }

    /// Whether commits wait for a key of `space` that another tab may still
    /// hand over, and that was missing for no longer than [`TAB_WAIT`]. It is
    /// given up or settled soon, so the background pass looks again soon.
    pub(crate) fn awaits_other_tab_now(&self, space: &SpaceAddress) -> bool {
        let now = self.shared.now();
        let recent = {
            let keys = self.shared.keys.borrow();
            let uploads = self.shared.uploads.borrow();
            let roots = keys.held.roots_of(space);
            uploads.awaits_any(space)
                && (roots.into_iter())
                    .filter_map(|root| uploads.absent_since.get(root.root_id()))
                    .any(|since| now < *since + TAB_WAIT)
        };
        recent && self.awaits_other_tab(space)
    }

    /// Whether every root held of `space` is settled.
    pub(super) fn roots_settled(&self, space: &SpaceAddress) -> bool {
        let keys = self.shared.keys.borrow();
        !keys.held.roots_of(space).into_iter().any(has_unpublished)
    }

    /// Whether this device holds an undecided key of `space` although it knows
    /// that the space's is another.
    pub(super) fn holds_a_spare(&self, space: &SpaceAddress) -> bool {
        let held = &self.shared.keys.borrow().held;
        held.root_of(space).is_some_and(|known| {
            (held.roots_of(space).into_iter())
                .any(|root| root.root_id() != known && has_unpublished(root))
        })
    }

    /// A pass read `chain`: if its root is one this device made and has not
    /// settled, takes it over as an acquisition would. A root that lost
    /// against the chain's, or was rotated since, is left to the acquisition,
    /// which looks for the space's current key too.
    pub(super) async fn settle_own_root(
        &self,
        db: &Db,
        space: &SpaceAddress,
        chain: &ReplayedSpaceChain,
    ) -> Result<(), ClientError> {
        let root = &chain.root.row.id;
        let unsettled = {
            let keys = self.shared.keys.borrow();
            let uploads = self.shared.uploads.borrow();
            chain.versions.len() == 1
                && !uploads.root_waits(space)
                && !uploads.unchecked.contains_key(space)
                && keys.held.space(root).is_some_and(has_unpublished)
        };
        if !unsettled {
            return Ok(());
        }
        self.shared.keys.borrow_mut().held.observe_chain(chain);
        self.record_verified_best_effort(db, chain).await?;
        self.settle_creations(db, space, Some(root)).await?;
        if self.record_space_read(space, SpaceKeyState::Held, true, BTreeSet::new()) {
            self.update_unreadable_reasons(db, space).await;
        }
        Ok(())
    }

    /// The authority was asked who holds the newest key of `space`: another
    /// current member does, or it shows none that can be sent it. Commits
    /// under the key may go up, unless who the members are changed since
    /// `asked`. That is so of the key known then, and of the version the
    /// check was `about`: one learned meanwhile is asked about by itself.
    pub(crate) fn key_shared(&self, space: &SpaceAddress, asked: &Asked, about: Option<&str>) {
        let mut uploads = self.shared.uploads.borrow_mut();
        if uploads.unshared != asked.unshared {
            return;
        }
        let shared = uploads.shared.entry(space.clone()).or_default();
        shared.extend(asked.epochs.iter().cloned());
        shared.extend(about.map(str::to_owned));
        (uploads.waiting).retain(|(waits, _, what)| waits != space || *what != WaitsFor::Member);
    }

    /// What [`Self::key_shared`] takes, read before the check begins.
    pub(crate) fn asks_who_shares(&self, space: &SpaceAddress) -> Asked {
        let keys = self.shared.keys.borrow();
        // A root this store has not seen accepted yet may be the space's.
        let epochs = (keys.held.roots_of(space).into_iter())
            .filter(|root| root.held().any(|(_, mark)| *mark != KeyMark::Refused))
            .filter_map(crate::state::newest_epoch)
            .map(str::to_owned)
            .collect();
        Asked {
            unshared: self.shared.uploads.borrow().unshared,
            epochs,
        }
    }

    /// Reads of such a check ended. One the authority did not answer cannot
    /// show who holds a key.
    pub(super) fn checks_who_shares(&self, reads: &[&crate::account::ReadTally]) {
        if reads.iter().any(|read| read.unanswered.get()) {
            self.shared.uploads.borrow_mut().unshared += 1;
        }
    }

    /// Whether a root of this device for `space` waits until the device
    /// looked for one of another member.
    pub(crate) fn root_waits(&self, space: &SpaceAddress) -> bool {
        self.shared.uploads.borrow().root_waits(space)
    }

    /// The roots of this device for `space` whose commit was not sent or not
    /// answered: those that wait for that look, and those that lost.
    pub(super) fn waiting_roots(&self, space: &SpaceAddress) -> BTreeSet<String> {
        let uploads = self.shared.uploads.borrow();
        let waiting = [&uploads.unlooked, &uploads.lost_roots];
        let roots = waiting.into_iter().filter_map(|roots| roots.get(space));
        roots.flatten().cloned().collect()
    }

    /// The members of `space`, without those whose commit is held back: the
    /// authority has not seen them.
    pub(super) async fn members_query(
        &self,
        db: &Db,
        space: &SpaceAddress,
    ) -> Result<Query, ClientError> {
        let mut query = space_query(rows::SPACE_MEMBERS, space)?;
        let held: BTreeSet<RowUuid> = db
            .held_uploads()
            .into_iter()
            .flat_map(|held| held.rows)
            .filter(|(table, _)| table == rows::SPACE_MEMBERS)
            .map(|(_, row)| row)
            .collect();
        if held.is_empty() {
            return Ok(query);
        }
        for member in local_members(db, space).await? {
            let row = member.row_uuid();
            if held.contains(&row) {
                query = query.filter(ne(col("id"), lit(Value::Uuid(row.0))));
                let mut uploads = self.shared.uploads.borrow_mut();
                uploads.members.insert(row, space.clone());
            }
        }
        Ok(query)
    }

    /// Whether `root` waits in a commit that may have reached the authority.
    pub(super) fn may_have_gone(&self, root: &str) -> bool {
        self.shared.uploads.borrow().may_have_gone.contains(root)
    }

    /// The roots of `space` that wait for a look, which has shown that they
    /// cannot become the space's. None went up: the rows sealed under them are
    /// sealed again under the space's key.
    pub(super) async fn waiting_roots_lost(&self, space: &SpaceAddress) -> Result<(), ClientError> {
        let roots = {
            let uploads = self.shared.uploads.borrow();
            uploads.unlooked.get(space).cloned().unwrap_or_default()
        };
        self.give_up_roots(space, roots).await
    }

    /// The same for those that wait in one commit with rows, which should not
    /// become the space's: one that goes up alone may
    /// ([`Self::root_should_go_alone`]).
    pub(super) async fn waiting_roots_with_rows_lost(
        &self,
        space: &SpaceAddress,
    ) -> Result<(), ClientError> {
        let roots = {
            let uploads = self.shared.uploads.borrow();
            let unlooked = uploads.unlooked.get(space).into_iter().flatten();
            unlooked
                .filter(|root| uploads.with_rows.contains(*root))
                .cloned()
                .collect()
        };
        self.give_up_roots(space, roots).await
    }

    async fn give_up_roots(
        &self,
        space: &SpaceAddress,
        roots: BTreeSet<String>,
    ) -> Result<(), ClientError> {
        for root in roots {
            self.refuse_root(&root).await?;
            let mut uploads = self.shared.uploads.borrow_mut();
            if let Some(unlooked) = uploads.unlooked.get_mut(space) {
                unlooked.remove(&root);
            }
            let lost = uploads.lost_roots.entry(space.clone()).or_default();
            lost.insert(root);
        }
        let mut uploads = self.shared.uploads.borrow_mut();
        if uploads.unlooked.get(space).is_some_and(BTreeSet::is_empty) {
            uploads.unlooked.remove(space);
        }
        Ok(())
    }

    /// Takes the key of `root`, which no commit carried to the authority, for
    /// one that lost.
    async fn refuse_root(&self, root: &str) -> Result<(), ClientError> {
        let lost = {
            let keys = self.shared.keys.borrow();
            keys.held.space(root).cloned().map(|mut held| {
                held.settle(CreationFate::NotAccepted, None);
                held
            })
        };
        if let Some(lost) = lost {
            self.keep(lost).await?;
        }
        let mut creations = self.shared.creations.borrow_mut();
        creations.staged.remove(root);
        creations.prepared.retain(|_, prepared| prepared.id != root);
        Ok(())
    }

    /// Whether the one root of this device for `space` that is not settled is
    /// only prepared: no write carries it, and none may come.
    pub(super) fn only_prepared(&self, space: &SpaceAddress) -> bool {
        let keys = self.shared.keys.borrow();
        let creations = self.shared.creations.borrow();
        let prepared = creations.prepared.get(space).map(|root| root.id.as_str());
        let mut unsettled = (keys.held.roots_of(space).into_iter()).filter(|r| has_unpublished(r));
        prepared.is_some() && unsettled.all(|root| Some(root.root_id()) == prepared)
    }

    /// The space has another root than the one prepared here for the next
    /// write, which then waits for that one's key instead.
    pub(super) async fn prepared_root_lost(&self, space: &SpaceAddress) -> Result<(), ClientError> {
        let prepared = {
            let creations = self.shared.creations.borrow();
            creations.prepared.get(space).map(|root| root.id.clone())
        };
        match prepared {
            Some(root) => self.refuse_root(&root).await,
            None => Ok(()),
        }
    }

    /// Whether rows wait in one commit with a root of `space`, which has none
    /// at the authority although this account is a `member` there: its row
    /// exists, and another member could make its key before that commit
    /// arrives. So this device's goes up alone first.
    pub(super) fn root_should_go_alone(&self, space: &SpaceAddress, member: bool) -> bool {
        let uploads = self.shared.uploads.borrow();
        member
            && !uploads.unchecked.contains_key(space)
            && uploads.unlooked.get(space).is_some_and(|roots| {
                !roots.is_disjoint(&uploads.with_rows) && roots.is_disjoint(&uploads.may_have_gone)
            })
    }

    /// Notes the members whose root of `space` a read could not check, and
    /// tells the app of each.
    pub(super) fn record_unchecked(&self, space: &SpaceAddress, accounts: BTreeSet<String>) {
        let now = (!accounts.is_empty()).then(|| accounts.clone());
        let before = {
            let mut uploads = self.shared.uploads.borrow_mut();
            replace_entry(&mut uploads.unchecked, space, now)
        };
        self.tell_unchecked(space, before, accounts);
    }

    /// A pass read whether the root of `space` that this device took for the
    /// space's can still be checked: `None` if so, else its maker, if a
    /// member. Writes under it go up all the same (protocol §3.2).
    pub(super) fn record_unchecked_in_use(
        &self,
        space: &SpaceAddress,
        accounts: Option<BTreeSet<String>>,
    ) {
        let before = {
            let mut uploads = self.shared.uploads.borrow_mut();
            replace_entry(&mut uploads.unchecked_in_use, space, accounts.clone())
        };
        self.tell_unchecked(space, before, accounts.unwrap_or_default());
    }

    /// Whether the last pass could not check the root of `space` that this
    /// device took for the space's.
    pub(super) fn is_unchecked_in_use(&self, space: &SpaceAddress) -> bool {
        let uploads = self.shared.uploads.borrow();
        uploads.unchecked_in_use.contains_key(space)
    }

    /// Tells the app of each of `accounts` that was not among those `before`.
    fn tell_unchecked(
        &self,
        space: &SpaceAddress,
        before: Option<BTreeSet<String>>,
        accounts: BTreeSet<String>,
    ) {
        let told = |account: &str| {
            let SpaceAddress {
                scope_id,
                identifier,
            } = space;
            format!("unchecked:{scope_id}/{identifier}:{account}")
        };
        for account in before.unwrap_or_default().difference(&accounts) {
            self.shared
                .published
                .borrow_mut()
                .forget_event(&told(account));
        }
        for account in accounts {
            self.shared.event(
                told(&account),
                Report::UncheckedSpaceKey {
                    space: db_address(space),
                    account,
                },
            );
        }
    }

    /// Whether a member's root of `space` could not be checked at the last
    /// read that decides about one of this device.
    pub(super) fn is_unchecked(&self, space: &SpaceAddress) -> bool {
        self.shared.uploads.borrow().unchecked.contains_key(space)
    }

    /// The connection now ([`crate::state::Uploads::link`]).
    pub(super) fn link(&self) -> u64 {
        self.shared.uploads.borrow().link
    }

    /// After a read of `space`: its roots of this device that waited when it
    /// began may go up, unless a member has made one this device cannot check
    /// yet. That one may be the space's, and then what is sealed under this
    /// device's would be lost. For a root made since, the read may be too old:
    /// the space is read again.
    pub(super) fn let_roots_go(&self, space: &SpaceAddress, waited: &BTreeSet<String>) {
        let mut uploads = self.shared.uploads.borrow_mut();
        if !uploads.unchecked.contains_key(space)
            && let Some(roots) = uploads.unlooked.remove(space)
        {
            let (looked, later): (BTreeSet<_>, BTreeSet<_>) =
                (roots.into_iter()).partition(|root| waited.contains(root));
            uploads.looked.extend(looked);
            if !later.is_empty() {
                uploads.unlooked.insert(space.clone(), later);
                uploads.request(space);
            }
        }
    }

    /// The root just prepared for `space` follows a read that showed none and
    /// began over connection `link`.
    pub(super) fn root_was_looked_for(&self, space: &SpaceAddress, link: u64) {
        let creations = self.shared.creations.borrow();
        let mut uploads = self.shared.uploads.borrow_mut();
        if uploads.link == link
            && !uploads.unchecked.contains_key(space)
            && let Some(root) = creations.prepared.get(space)
        {
            uploads.looked.insert(root.id.clone());
        }
    }

    /// Commits the root just prepared for `space` alone, ahead of the write
    /// that needs it. A space whose row the write or its own transaction
    /// creates has its root staged with it: the authority would refuse one
    /// that came before the row. Not one that `exists`, whose members the
    /// authority showed: its row is there, whatever the write does to it.
    pub(super) async fn commit_root(
        &self,
        db: &Db,
        space: &SpaceAddress,
        exists: bool,
    ) -> Result<(), ClientError> {
        #[cfg(any(test, feature = "testing"))]
        if self.shared.uploads.borrow().older {
            return Ok(());
        }
        if !exists && self.created_by_the_write(db, space).await? {
            return Ok(());
        }
        let Some(root) = self.shared.creations.borrow_mut().prepared.remove(space) else {
            return Ok(());
        };
        let stage = async {
            let row = uuid_cell(&root.id).ok_or(ProtocolError::InvalidRecord(
                "a space root's ID is not a UUID",
            ))?;
            let cells: BTreeMap<String, Value> = root.cells().ok_or(
                ProtocolError::InvalidRecord("a space root's IDs are not UUIDs"),
            )?;
            let Value::Uuid(row) = row else {
                unreachable!("a UUID cell")
            };
            self.shared
                .creations
                .borrow_mut()
                .staged
                .insert(root.id.clone());
            db.insert(
                rows::SPACE_ROOTS,
                cells,
                InsertOptions {
                    row_id: Some(RowUuid(row)),
                    ..Default::default()
                },
            )
            .await?;
            Ok::<_, ClientError>(())
        }
        .await;
        if let Err(error) = stage {
            // Abandoned before the next write, as a root whose write failed.
            let mut creations = self.shared.creations.borrow_mut();
            creations.staged.remove(&root.id);
            creations.dropped.insert(root.id.clone());
            return Err(error);
        }
        self.shared
            .creations
            .borrow_mut()
            .alone
            .insert(root.id.clone());
        Ok(())
    }

    /// Tells the app that commits here wait for a key of `space`, after a look
    /// for it that did not bring one.
    pub(super) fn tell_writes_wait(&self, space: &SpaceAddress) {
        let waits = {
            let uploads = self.shared.uploads.borrow();
            uploads.awaits_key(space) && !uploads.unchecked.contains_key(space)
        };
        if waits && !self.holds_live_key(space) {
            self.shared.tell_writes_wait(space);
        }
    }

    /// Makes a key for `space`, which has none, if commits here wait for one:
    /// theirs was refused or never went up, and nobody may write here again.
    /// Once in a run if the authority refuses it. That it has none was read
    /// over connection `link`.
    pub(super) async fn make_awaited_root(
        &self,
        db: &Db,
        space: &SpaceAddress,
        link: u64,
    ) -> Result<(), ClientError> {
        let awaited = self.shared.uploads.borrow().awaits_key(space);
        if !awaited
            || self.shared.keys.borrow().creation_refused.contains(space)
            || self.holds_live_key(space)
        {
            return Ok(());
        }
        self.prepare_creation(space).await?;
        self.root_was_looked_for(space, link);
        self.commit_root(db, space, false).await
    }

    /// Whether the space's row may still be the coming write's to create: an
    /// open transaction writes it, or its table's rows are their own spaces
    /// and this store holds no such row. A row this store merely never read
    /// is someone else's.
    async fn created_by_the_write(
        &self,
        db: &Db,
        space: &SpaceAddress,
    ) -> Result<bool, ClientError> {
        let Ok(id) = uuid::Uuid::parse_str(&space.identifier) else {
            return Err(ProtocolError::InconsistentEvidence.into());
        };
        let table = self.space_table(space)?;
        let own_space = self
            .shared
            .plans
            .values()
            .any(|plan| plan.self_space() && plan.entry.scope == table);
        if !db.open_transaction_writes(RowUuid(id)) && !own_space {
            return Ok(false);
        }
        let query = Query::from(&table)
            .select(["id"])
            .filter(eq(col("id"), lit(Value::Uuid(id))));
        Ok(db
            .all(
                &db.prepare_query(&query)?,
                ReadOpts::for_read_tier(ReadTier::LocalOnly),
            )
            .await?
            .is_empty())
    }
}

/// Puts `now` at `space`, or removes what is there. What was there.
fn replace_entry<T>(
    map: &mut BTreeMap<SpaceAddress, T>,
    space: &SpaceAddress,
    now: Option<T>,
) -> Option<T> {
    match now {
        Some(now) => map.insert(space.clone(), now),
        None => map.remove(space),
    }
}
