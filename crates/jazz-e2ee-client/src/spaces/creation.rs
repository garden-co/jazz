//! Creating a space and settling the creations of this device (protocol
//! §3.2, §5.4; core hooks note H2, H11).
//!
//! A creation is optimistic: the runtime prepares a root and its key `K₀`,
//! keeps the key `unpublished` in the private store, and the next write to
//! the space stages the root in its own transaction (the hooks do that). The
//! authority decides. A creation's outcome settles the key: accepted as
//! the space's root clears the mark, anything else makes the key
//! `refused`, kept for good and never used for a write.
//!
//! The mark names the creation by its root row's ID, which the runtime
//! chose before the transaction existed: the transaction's own number is
//! drawn at commit, when the key has long been stored. The row is found in
//! this device's own store, whose commits it keeps across restarts.

use jazz::db::{Db, ErrorCode, Reason, WireWrite};
use jazz::e2ee::{Provisional, TransactionFate};
use jazz::query::{col, eq, lit};
use jazz::tools::OpenTransactionId;
use jazz_e2ee::protocol::ProtocolError;
use jazz_e2ee::protocol::content::{CreationFate, HeldSpace};
use jazz_e2ee::protocol::records::space::SpaceAddress;
use jazz_e2ee::protocol::space::AccountDirectory;
use jazz_e2ee::protocol::space::build::{Author, space_root};

use super::{by_id, has_live_key, has_unpublished};
use crate::account::ReadTally;
use crate::account::rows::{self, uuid_cell};
use crate::client::{E2eeClient, SharedRandom};
use crate::error::ClientError;

/// How long a root another tab may have made stays absent at the authority
/// before this one waits for it no longer: far longer than that tab takes to
/// hand its commit to their worker, unless it stands still.
const HANDED_OVER: std::time::Duration = std::time::Duration::from_secs(5);

impl E2eeClient {
    /// Prepares a root for `address` from this device's last verified
    /// account: its key is kept `unpublished` (and stored) before anything
    /// stages the root, so a write never rests on a key this device could
    /// lose. The next write to the space stages the root with itself.
    pub(crate) async fn prepare_creation(&self, address: &SpaceAddress) -> Result<(), ClientError> {
        let records = {
            let account = self.account.borrow();
            let account = account.as_ref().ok_or_else(|| self.no_account())?;
            let ledgers = [account.public.clone()];
            let directory = AccountDirectory::new(
                &ledgers,
                &self.shared.domain,
                &self.shared.registry,
                account.public.through,
            )?
            .with_stage_history(self.classical_keys(), &self.earlier_classical_keys());
            let device = self.shared.device()?.clone();
            let author = Author::new(&directory, &self.shared.account_id, &account.key, &device)?;
            let suite = self.shared.registry.select(&self.shared.selected)?;
            let writer = self.space_writer(suite);
            space_root(
                &writer,
                address,
                &author,
                &mut SharedRandom(&self.shared.random),
            )?
        };
        let held = HeldSpace::from_creation(
            &self.shared.registry,
            &self.shared.domain,
            &records,
            &records.root.id,
        )?;
        self.keep(held).await?;
        self.shared
            .creations
            .borrow_mut()
            .prepared
            .insert(address.clone(), records.root);
        Ok(())
    }

    /// Settles the keys of this device's creations of `address` whose fate
    /// is known (protocol §5.4), given the root of the address's chain at
    /// a read that includes the outcome, if one is readable. Whether a
    /// creation is still undecided.
    pub(crate) async fn settle_creations(
        &self,
        db: &Db,
        address: &SpaceAddress,
        root: Option<&str>,
    ) -> Result<bool, ClientError> {
        self.settle_creations_by(db, address, root, true).await
    }

    /// As [`Self::settle_creations`]; without `ask`, one that only the
    /// authority can tell stays undecided.
    async fn settle_creations_by(
        &self,
        db: &Db,
        address: &SpaceAddress,
        root: Option<&str>,
        ask: bool,
    ) -> Result<bool, ClientError> {
        let roots: Vec<String> = self
            .shared
            .keys
            .borrow()
            .held
            .roots_of(address)
            .into_iter()
            .filter(|space| has_unpublished(space))
            .map(|space| space.root_id().to_owned())
            .collect();
        let mut undecided = false;
        for root_id in roots {
            let other = root.is_some_and(|root| root != root_id);
            let fate = self
                .creation_fate(db, address, &root_id, other, ask)
                .await?;
            let settled = {
                let keys = self.shared.keys.borrow();
                keys.held.space(&root_id).cloned().map(|mut space| {
                    space.settle(fate, root);
                    space
                })
            };
            let Some(settled) = settled else { continue };
            if has_unpublished(&settled) {
                undecided |= fate == CreationFate::Undecided
                    && !(self.shared.keys.borrow().held).is_given_up(&settled);
                continue;
            }
            {
                let mut creations = self.shared.creations.borrow_mut();
                creations.staged.remove(&root_id);
                creations
                    .prepared
                    .retain(|_, prepared| prepared.id != root_id);
            }
            self.keep(settled).await?;
            self.shared.creations.borrow_mut().refused.remove(&root_id);
            (self.shared.uploads.borrow_mut())
                .absent_since
                .remove(&root_id);
        }
        Ok(undecided)
    }

    /// Whether this device holds a key of `address` that is not `refused` or
    /// given up for now.
    pub(crate) fn holds_live_key(&self, address: &SpaceAddress) -> bool {
        let held = &self.shared.keys.borrow().held;
        (held.roots_of(address).into_iter())
            .any(|space| has_live_key(space) && !held.is_given_up(space))
    }

    /// Stops the automatic paths for `address` when `error` is the
    /// authority refusing a transaction that carried this device's root
    /// (protocol §3.2).
    fn note_refusal(&self, address: &SpaceAddress, error: Option<&jazz::db::Error>) {
        if error.is_some_and(|error| error.reason == Some(Reason::AuthorizationDenied)) {
            self.shared
                .keys
                .borrow_mut()
                .creation_refused
                .insert(address.clone());
        }
    }

    /// Settles the creations of this run that the authority has since
    /// accepted or refused, as far as this device's store tells: a write
    /// does not wait for answers about other spaces.
    pub(crate) async fn settle_pending(&self, db: &Db) -> Result<(), ClientError> {
        let addresses = self.unpublished_addresses();
        for address in addresses {
            self.settle_creations_by(db, &address, None, false).await?;
        }
        Ok(())
    }

    /// Whether the authority shows the root `root_id` of `address`: an
    /// online ledger read, never the local store alone. `Undecided` when
    /// it cannot be read (offline, not answered by the authority, or rows
    /// this client cannot decode may hide the answer), and when it shows
    /// neither the root nor this account as a member: it shows a space's roots
    /// to its members only, so one it accepted looks absent until the account
    /// is a member again.
    async fn root_at_authority(
        &self,
        db: &Db,
        address: &SpaceAddress,
        root_id: &str,
    ) -> Result<CreationFate, ClientError> {
        if !self.shared.keys.borrow().online {
            return Ok(CreationFate::Undecided);
        }
        let query = by_id(rows::SPACE_ROOTS, root_id)?;
        let asked = self.shared.uploads.borrow().asking.get(address).cloned();
        let skipped = ReadTally::default();
        let tx = OpenTransactionId::new();
        // Going offline ends the read's wait for the authority: undecided,
        // as when it starts offline.
        let read = self
            .while_online(async {
                db.begin_serializable(tx).await?;
                let _abandon = crate::account::AbandonOnDrop(db, tx);
                let (roots, _) = self
                    .read_rows::<jazz_e2ee::protocol::records::space::SpaceRoot>(
                        db, tx, &skipped, query,
                    )
                    .await?;
                let shown = !roots.is_empty() || {
                    let account = lit(rows::account_id_cell(&self.shared.account_id)?);
                    let member = super::space_query(rows::SPACE_MEMBERS, address)?
                        .filter(eq(col("accountId"), account));
                    let read = db.tx_ref(tx).ledger_read_query(&member).await?;
                    if !read.authority {
                        skipped.unanswered.set(true);
                    }
                    !read.rows.is_empty()
                };
                Ok::<_, ClientError>((roots, shown))
            })
            .await;
        match read {
            Ok((roots, _))
                if roots.iter().any(|root| {
                    root.row.scope_id == address.scope_id
                        && root.row.identifier == address.identifier
                }) =>
            {
                Ok(CreationFate::Accepted)
            }
            Ok((_, shown)) if !shown || skipped.rows.get() > 0 => {
                // In a tab, another one may still hand over the commit that
                // makes this account a member, with the space and its root.
                let answered = skipped.rows.get() == 0 && !skipped.unanswered.get();
                if !shown && answered && !db.is_non_durable_client() {
                    // The key can never be settled; commits under it are
                    // refused like any other of someone who is no member.
                    let mut uploads = self.shared.uploads.borrow_mut();
                    uploads.untold.insert(root_id.to_owned());
                    uploads.showed_member(address, false, asked.unwrap_or_default());
                    drop(uploads);
                    db.recheck_held_uploads();
                }
                Ok(CreationFate::Undecided)
            }
            // Another tab's commit of it may wait in the worker, which then
            // does not call its answer the authority's.
            Ok(_) if skipped.unanswered.get() => Ok(CreationFate::Undecided),
            Ok(_) => Ok(CreationFate::NotAccepted),
            Err(ClientError::Database(error)) if error.code == ErrorCode::NotObserved => {
                Ok(CreationFate::Undecided)
            }
            Err(error) => Err(error),
        }
    }

    /// What became of the transaction that carries the root `root_id`
    /// (protocol §5.4): from this device's own store while the store has
    /// the row, otherwise from the authority, if it may `ask` it. One it
    /// does not show lost if it showed the space with an `other` root.
    async fn creation_fate(
        &self,
        db: &Db,
        address: &SpaceAddress,
        root_id: &str,
        other: bool,
        ask: bool,
    ) -> Result<CreationFate, ClientError> {
        let in_flight = {
            let creations = self.shared.creations.borrow();
            creations.staged.contains(root_id)
                || creations.prepared.values().any(|root| root.id == root_id)
        };
        uuid_cell(root_id).ok_or(ProtocolError::InvalidRecord(
            "a creation's root ID is not a UUID",
        ))?;
        let query = by_id(rows::SPACE_ROOTS, root_id)?;
        let read = match db.provisional_read(&db.prepare_query(&query)?).await {
            Ok(read) => read,
            // A store that has never had an upstream knows nothing yet.
            Err(error) if error.code == ErrorCode::NotObserved => {
                return Ok(CreationFate::Undecided);
            }
            Err(error) => return Err(error.into()),
        };
        if !read.rows.is_empty() {
            self.shared.keys.borrow_mut().held.expect_again(root_id);
        }
        Ok(match read.rows.first() {
            Some((_, Provisional::Accepted(_))) => CreationFate::Accepted,
            Some((_, Provisional::Own(tx))) => match db.transaction_fate(*tx).await? {
                TransactionFate::Accepted(_) => CreationFate::Accepted,
                TransactionFate::Refused(error) => {
                    // The host may have collected the refusal since the provisional read.
                    let creations = self.shared.creations.borrow();
                    self.note_refusal(
                        address,
                        error.as_ref().or_else(|| creations.refused.get(root_id)),
                    );
                    CreationFate::NotAccepted
                }
                _ => CreationFate::Undecided,
            },
            None => {
                if let Some(error) = self.refused_root(db, root_id).await? {
                    self.note_refusal(address, Some(&error));
                    return Ok(CreationFate::NotAccepted);
                }
                if in_flight {
                    return Ok(CreationFate::Undecided);
                }
                if other {
                    return Ok(CreationFate::NotAccepted);
                }
                if !ask {
                    return Ok(CreationFate::Undecided);
                }
                // Not in the store, and not a root this run is staging:
                // never committed, refused, or a store that lost the
                // commit. Only the authority says which.
                match self.root_at_authority(db, address, root_id).await? {
                    // A tab may hold a key another tab made, whose commit has
                    // not reached the worker they share. However long that
                    // takes, it may still come: only an answer about that
                    // commit settles the key.
                    CreationFate::NotAccepted if db.is_non_durable_client() => {
                        self.stop_waiting_for(root_id);
                        CreationFate::Undecided
                    }
                    fate => fate,
                }
            }
        })
    }

    /// The authority shows no root `root_id`, which another tab may have made:
    /// one that stays absent is given up for now, so that writes here get
    /// another key.
    fn stop_waiting_for(&self, root_id: &str) {
        let now = self.shared.now();
        let mut uploads = self.shared.uploads.borrow_mut();
        let since = uploads.absent_since.entry(root_id.to_owned());
        if now >= *since.or_insert(now) + HANDED_OVER {
            self.shared.keys.borrow_mut().held.give_up_for_now(root_id);
        }
    }

    /// The refusal of the commit that inserted this root, whether its
    /// payload is still in the retry store or the host has collected it.
    async fn refused_root(
        &self,
        db: &Db,
        root_id: &str,
    ) -> Result<Option<jazz::db::Error>, ClientError> {
        let collected = || self.shared.creations.borrow().refused.get(root_id).cloned();
        if let Some(error) = collected() {
            return Ok(Some(error));
        }
        let id = uuid::Uuid::parse_str(root_id)
            .map_err(|_| ProtocolError::InvalidRecord("a creation's root ID is not a UUID"))?;
        Ok(db
            .rejected_transactions()
            .await?
            .into_iter()
            .find(|rejected| {
                rejected.ops.iter().any(|op| {
                    matches!(
                        &op.write,
                        WireWrite::Insert { table, row, .. }
                            if table == rows::SPACE_ROOTS && row == id.as_bytes()
                    )
                })
            })
            .map(|rejected| rejected.error)
            // The host may have collected it while the store read was waiting.
            .or_else(collected))
    }

    /// Settles the creations this device's store holds from an earlier run
    /// (protocol §5.4): each `unpublished` key by its root's fate; a root
    /// that was accepted is looked up online, to see whether it is the
    /// space's root. Nothing is staged. A write runs it for its own space
    /// first (`reconcile_once`); it may be called again.
    pub async fn reconcile(&self, db: &Db) -> Result<(), ClientError> {
        self.ensure_open()?;
        for address in self.unpublished_addresses() {
            self.reconcile_space(db, &address).await?;
        }
        Ok(())
    }

    async fn reconcile_space(&self, db: &Db, address: &SpaceAddress) -> Result<(), ClientError> {
        if self.shared.keys.borrow().online {
            // Reads the space too, to learn whether an accepted root is the
            // space's root.
            self.acquire_full(db, address).await?;
        } else {
            self.settle_creations(db, address, None).await?;
        }
        self.reconciled.borrow_mut().insert(address.clone());
        Ok(())
    }

    /// Reconciles the creations of `address` an earlier run left, once per
    /// run: only those of the space written to, so the write waits for no
    /// other's.
    pub(crate) async fn reconcile_once(
        &self,
        db: &Db,
        address: &SpaceAddress,
    ) -> Result<(), ClientError> {
        if self.reconciled.borrow().contains(address) {
            return Ok(());
        }
        if self.unpublished_addresses().contains(address) {
            return self.reconcile_space(db, address).await;
        }
        self.reconciled.borrow_mut().insert(address.clone());
        Ok(())
    }
}
