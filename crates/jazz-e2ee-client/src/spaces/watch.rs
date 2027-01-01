//! What this device watches to acquire keys without waiting for a read
//! (protocol §4.2, §3.8; core hooks note H6): the deliveries addressed to
//! its account, its own member rows, and per space it holds keys of, or
//! has a report waiting for, the space's member rows, roots and
//! successors.
//!
//! Each watch opens before the decision it guards: a space joins the
//! watch, and only then is acquired, so a delivery that syncs in between
//! is seen. The shared watch also tracks member accounts and current
//! version deliveries.

use std::collections::{BTreeMap, BTreeSet};

use jazz::db::{Db, ReadOpts, ReadTier};
use jazz::e2ee::SpaceAddress as DbSpaceAddress;
use jazz::query::{Operand, Predicate, Query, col, eq, lit};
use jazz_e2ee::protocol::records::space::SpaceAddress;

use super::{PassOutcome, SpaceKeyState, space_query};
use crate::account::rows::{self, account_id_cell, row_account_id, uuid_cell};
use crate::client::E2eeClient;
use crate::error::ClientError;
use crate::state::{MEMBER_CHANGE_WAIT, WatchedRows, db_address, row_space, unchecked_address};

/// Live subscriptions to the rows that bring this device its keys: always
/// its own member rows and the deliveries addressed to it, and, for the
/// spaces in use, one subscription per system table over all of them.
pub struct SpaceWatch {
    own: Vec<(&'static str, WatchedRows<SpaceAddress>)>,
    /// The spaces the shared subscriptions cover now.
    watched: BTreeSet<SpaceAddress>,
    /// Spaces whose subscriptions or pending reports already had an acquisition pass.
    interest: BTreeSet<SpaceAddress>,
    /// Spaces whose latest watch-triggered check did not complete a delivery pass.
    unserved: BTreeSet<SpaceAddress>,
    /// The current versions whose deliveries the shared watch covers.
    epochs: BTreeSet<String>,
    /// How many open app subscriptions use each space.
    uses: std::collections::BTreeMap<SpaceAddress, usize>,
}

impl SpaceWatch {
    /// The deliveries to this account the watch opened with, once a sync
    /// read the opening; `None` until then. They are not changes, so the
    /// session's background pass lists their spaces: in a browser tab the
    /// opening comes from the worker after the pass would otherwise have
    /// listed an empty store, and it may hold deliveries made while the
    /// app was closed.
    pub(crate) fn delivery_opening(&self) -> Option<&[jazz::db::CurrentRow]> {
        self.own
            .iter()
            .find(|(table, _)| *table == rows::SPACE_DELIVERIES)
            .map_or(Some(&[][..]), |(_, rows)| rows.opening())
    }

    /// The background pass listed the deliveries' opening: drop it.
    pub(crate) fn forget_delivery_opening(&mut self) {
        for (_, rows) in &mut self.own {
            rows.forget_opening();
        }
    }

    /// Whether this device's own member rows or deliveries changed since
    /// the last sync read them.
    fn take_in(&mut self) -> bool {
        self.own.iter_mut().any(|(_, rows)| rows.take_in(row_space))
    }

    pub(super) fn covers_delivery(&self, space: &SpaceAddress) -> bool {
        self.interest.contains(space) && !self.unserved.contains(space)
    }

    /// An app subscription on an encrypted table opened and its rows are of
    /// `space`: the space joins the watched set (counted). The runtime
    /// cannot see subscriptions open and close, so the binding that
    /// opens them calls this and [`SpaceWatch::release_space`].
    pub fn use_space(&mut self, space: &DbSpaceAddress) {
        *self.uses.entry(unchecked_address(space)).or_default() += 1;
    }

    /// The last app subscription using `space` closed: it leaves the set.
    pub fn release_space(&mut self, space: &DbSpaceAddress) {
        let space = unchecked_address(space);
        if let Some(count) = self.uses.get_mut(&space) {
            *count -= 1;
            if *count == 0 {
                self.uses.remove(&space);
            }
        }
    }
}

/// The queries of the shared watch, one per system table, over `spaces`
/// and, for deliveries, their current `versions`. Both columns of the
/// address are filtered: the store serves `scopeId IN (…) AND identifier IN
/// (…)` from its `(scopeId, identifier, …)` indexes, and scans the table
/// for `identifier IN (…)` alone. Public only so that a test can ask the
/// store for the plan of what the runtime really subscribes to.
#[doc(hidden)]
pub fn watch_queries(spaces: &[DbSpaceAddress], versions: &[String]) -> Vec<(&'static str, Query)> {
    let spaces: Vec<_> = spaces.iter().map(unchecked_address).collect();
    space_queries(&spaces, versions)
}

fn space_queries(spaces: &[SpaceAddress], versions: &[String]) -> Vec<(&'static str, Query)> {
    if spaces.is_empty() {
        return Vec::new();
    }
    let operands = |ids: Vec<jazz::records::Value>| -> Vec<Operand> {
        ids.into_iter().map(Operand::Literal).collect()
    };
    let scopes: BTreeSet<&String> = spaces.iter().map(|space| &space.scope_id).collect();
    let scopes = operands(scopes.into_iter().filter_map(|id| uuid_cell(id)).collect());
    let identifiers = operands(
        spaces
            .iter()
            .filter_map(|space| uuid_cell(&space.identifier))
            .collect(),
    );
    let versions = operands(versions.iter().filter_map(|id| uuid_cell(id)).collect());
    let of_spaces = |table: &str| {
        Query::from(table)
            .filter(Predicate::In(
                Operand::Column("scopeId".to_owned()),
                scopes.clone(),
            ))
            .filter(Predicate::In(
                Operand::Column("identifier".to_owned()),
                identifiers.clone(),
            ))
    };
    let mut queries = vec![
        (rows::SPACE_ROOTS, of_spaces(rows::SPACE_ROOTS)),
        (rows::SPACE_SUCCESSORS, of_spaces(rows::SPACE_SUCCESSORS)),
        (rows::SPACE_MEMBERS, of_spaces(rows::SPACE_MEMBERS)),
    ];
    // Deliveries of the current versions only (protocol §3.8).
    if !versions.is_empty() {
        queries.push((
            rows::SPACE_DELIVERIES,
            of_spaces(rows::SPACE_DELIVERIES).filter(Predicate::In(
                Operand::Column("keyEpochId".to_owned()),
                versions,
            )),
        ));
    }
    queries
}

const WATCHED_ACCOUNT_TABLES: [&str; 3] = [
    rows::ACCOUNT_ROOTS,
    rows::PUBLIC_ACCOUNT_SUCCESSORS,
    rows::ACCOUNT_KEYS,
];

/// The queries of the account watch, one per table, over `accounts`:
/// `accountId IN (…)`, which the tables' `accountId` indexes serve. Public
/// only so that a test can ask the store for their plan.
#[doc(hidden)]
pub fn account_watch_queries(accounts: &[String]) -> Vec<(&'static str, Query)> {
    if accounts.is_empty() {
        return Vec::new();
    }
    WATCHED_ACCOUNT_TABLES
        .into_iter()
        .map(|table| (table, account_query(table, accounts)))
        .collect()
}

fn account_query(table: &str, accounts: &[String]) -> Query {
    let ids: Vec<Operand> = accounts
        .iter()
        .filter_map(|id| uuid_cell(id))
        .map(Operand::Literal)
        .collect();
    Query::from(table).filter(Predicate::In(Operand::Column("accountId".to_owned()), ids))
}

/// The deliveries addressed to `account` that the runtime may still use:
/// every one but those of a version a held root holds below the deepest
/// version it holds (`settled`). The newest key of a root opens the
/// versions before it, so such a delivery brings no key and no listing
/// counts it; every delivery of a version not held, or of a root's
/// deepest held version, is still asked for.
fn own_deliveries_query(
    account: jazz::records::Value,
    settled: &BTreeMap<SpaceAddress, BTreeSet<String>>,
) -> Query {
    let query =
        Query::from(rows::SPACE_DELIVERIES).filter(eq(col("recipientAccountId"), lit(account)));
    let parts: Vec<Predicate> = settled
        .iter()
        .filter_map(|(space, epochs)| {
            let scope = uuid_cell(&space.scope_id)?;
            let identifier = uuid_cell(&space.identifier)?;
            let epochs: Vec<Operand> = epochs
                .iter()
                .filter_map(|id| uuid_cell(id))
                .map(Operand::Literal)
                .collect();
            (!epochs.is_empty()).then(|| {
                Predicate::All(vec![
                    eq(col("scopeId"), lit(scope)),
                    eq(col("identifier"), lit(identifier)),
                    Predicate::In(Operand::Column("keyEpochId".to_owned()), epochs),
                ])
            })
        })
        .collect();
    if parts.is_empty() {
        query
    } else {
        query.filter(Predicate::Not(Box::new(Predicate::Any(parts))))
    }
}

pub(crate) async fn local_members(
    db: &Db,
    space: &SpaceAddress,
) -> Result<Vec<jazz::db::CurrentRow>, ClientError> {
    let query = space_query(rows::SPACE_MEMBERS, space)?;
    Ok(db
        .all(
            &db.prepare_query(&query)?,
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
        )
        .await?)
}

impl E2eeClient {
    /// Per space, the versions its held roots hold below the deepest each
    /// holds, less any root's deepest: the deliveries of these bring no key
    /// this device lacks (see [`own_deliveries_query`]). Held keys only
    /// grow while the client is open, so a set taken earlier is always
    /// within the one a later listing holds.
    pub(crate) fn settled_versions(&self) -> BTreeMap<SpaceAddress, BTreeSet<String>> {
        let keys = self.shared.keys.borrow();
        let mut older: BTreeMap<SpaceAddress, BTreeSet<String>> = BTreeMap::new();
        let mut deepest: BTreeMap<SpaceAddress, BTreeSet<String>> = BTreeMap::new();
        for root in keys.held.spaces() {
            let depths: Vec<usize> = root.held().map(|(depth, _)| depth).collect();
            let Some((&last, before)) = depths.split_last() else {
                continue;
            };
            let address = root.address().clone();
            if let Some(epoch) = root.epoch_at(last) {
                deepest
                    .entry(address.clone())
                    .or_default()
                    .insert(epoch.to_owned());
            }
            older.entry(address).or_default().extend(
                before
                    .iter()
                    .filter_map(|depth| root.epoch_at(*depth))
                    .map(str::to_owned),
            );
        }
        for (space, epochs) in &mut older {
            if let Some(kept) = deepest.get(space) {
                epochs.retain(|epoch| !kept.contains(epoch));
            }
        }
        older.retain(|_, epochs| !epochs.is_empty());
        older
    }

    /// The query of the deliveries to this account the runtime watches and
    /// lists: all but those of settled versions ([`Self::settled_versions`]).
    /// Public only so that a test can compare it with every delivery.
    #[doc(hidden)]
    pub fn own_deliveries(&self) -> Result<Query, ClientError> {
        Ok(own_deliveries_query(
            account_id_cell(&self.shared.account_id)?,
            &self.settled_versions(),
        ))
    }

    /// The current version of each of `spaces` as this device last read its
    /// chain: the deliveries of earlier versions are not watched, the newest
    /// key opens them (protocol §3.8).
    fn current_epochs(&self, spaces: &BTreeSet<SpaceAddress>) -> BTreeSet<String> {
        let keys = self.shared.keys.borrow();
        spaces
            .iter()
            .filter_map(|space| keys.held.known(space)?.epochs().last().cloned())
            .collect()
    }

    /// Updates the shared subscriptions when their space set changes, or
    /// only the delivery subscription when the current versions change.
    /// New streams open before the ones they replace close.
    pub(super) async fn refresh_shared(
        &self,
        db: &Db,
        watch: &mut SpaceWatch,
        interest: &BTreeSet<SpaceAddress>,
    ) -> Result<(), ClientError> {
        let mut covered = self.shared.recent_writes();
        covered.extend(interest.iter().cloned());
        let epochs = self.current_epochs(&covered);
        let replace_all =
            covered != watch.watched || self.shared.member_watch.borrow().covered != covered;
        if !replace_all && epochs == watch.epochs {
            self.refresh_accounts(db, watch).await?;
            return Ok(());
        }
        let spaces: Vec<SpaceAddress> = covered.iter().cloned().collect();
        let versions: Vec<String> = epochs.iter().cloned().collect();
        let mut streams = Vec::new();
        for (table, query) in space_queries(&spaces, &versions) {
            if !replace_all && table != rows::SPACE_DELIVERIES {
                continue;
            }
            streams.push((
                table,
                WatchedRows::new(
                    db.subscribe(&db.prepare_query(&query)?, Default::default())
                        .await?
                        .with_weak_store(),
                ),
            ));
        }
        self.shared.notice_member_changes();
        {
            let mut members = self.shared.member_watch.borrow_mut();
            // Compare the new streams' openings to the last observed rows.
            // A row at the same position is not a change in the ledger.
            for (table, stream) in &mut streams {
                if let Some((_, previous)) =
                    members.space_streams.iter_mut().find(|(t, _)| t == table)
                {
                    stream.rows = std::mem::take(&mut previous.rows);
                }
            }
            if replace_all {
                for deps in members.spaces.values_mut() {
                    deps.version = None;
                }
                members.space_streams.clear();
                members.covered = covered.clone();
            } else {
                // A retained stream may have closed while the new stream
                // opened. Leave its coverage invalidated for the next refresh.
                members
                    .space_streams
                    .retain(|(table, _)| *table != rows::SPACE_DELIVERIES);
            }
            members.space_streams.extend(streams);
        }
        watch.watched = covered;
        watch.epochs = epochs;
        self.refresh_accounts(db, watch).await?;
        Ok(())
    }

    /// Opens the shared subscriptions of the member accounts of the watched
    /// spaces (roots, public successors, sealing keys: what who lacks a key
    /// and the needs-rotation mark depend on, protocol §3.8), one per table
    /// over all the accounts, replaced with the new ones opened first when
    /// the set changes. The members come from this device's store, which the
    /// space watches keep current.
    async fn refresh_accounts(&self, db: &Db, watch: &mut SpaceWatch) -> Result<(), ClientError> {
        let mut active = self.shared.recent_writes();
        self.shared.notice_member_changes();
        let accounts_by_table = {
            let mut members = self.shared.member_watch.borrow_mut();
            let members = &mut *members;
            members.subscribed = watch.uses.keys().cloned().collect();
            active.extend(members.subscribed.iter().cloned());
            let mut keys = self.shared.keys.borrow_mut();
            members.spaces.retain(|space, _| {
                let keep = active.contains(space);
                if !keep {
                    keys.rotation_evaluated.remove(space);
                    keys.space_removals.remove(space);
                }
                keep
            });
            for space in &active {
                members.spaces.entry(space.clone()).or_default();
            }
            // The accounts to watch depend only on the watched spaces and
            // their accounts: unchanged since the last refresh, they are
            // what it built.
            let unchanged = members.by_account_inputs.as_ref().is_some_and(|inputs| {
                inputs.len() == members.spaces.len()
                    && inputs.iter().zip(&members.spaces).all(
                        |((space, accounts), (watched, deps))| {
                            space == watched && deps.accounts() == accounts.each_ref()
                        },
                    )
            });
            if !unchanged {
                let mut by_account = BTreeMap::<_, BTreeSet<_>>::new();
                for (space, deps) in &members.spaces {
                    for (table, accounts) in WATCHED_ACCOUNT_TABLES.into_iter().zip(deps.accounts())
                    {
                        for account in accounts {
                            by_account
                                .entry((table, account.clone()))
                                .or_default()
                                .insert(space.clone());
                        }
                    }
                }
                let by_table = WATCHED_ACCOUNT_TABLES.map(|table| {
                    by_account
                        .keys()
                        .filter(|(t, _)| *t == table)
                        .map(|(_, account)| account.clone())
                        .collect::<BTreeSet<_>>()
                });
                members.by_account = by_account;
                members.accounts_by_table = std::rc::Rc::new(by_table);
                members.by_account_inputs = Some(
                    members
                        .spaces
                        .iter()
                        .map(|(space, deps)| (space.clone(), deps.accounts().map(Clone::clone)))
                        .collect(),
                );
            }
            std::rc::Rc::clone(&members.accounts_by_table)
        };
        for (table, accounts) in WATCHED_ACCOUNT_TABLES.into_iter().zip(&*accounts_by_table) {
            if accounts.is_empty() {
                self.shared.member_watch.borrow_mut().streams.remove(table);
                continue;
            }
            if self
                .shared
                .member_watch
                .borrow()
                .streams
                .get(table)
                .is_some_and(|stream| stream.accounts == *accounts)
            {
                continue;
            }
            let listed = accounts.iter().cloned().collect::<Vec<_>>();
            let query = db.prepare_query(&account_query(table, &listed))?;
            let stream = db
                .subscribe(&query, Default::default())
                .await?
                .with_weak_store();
            self.shared.notice_member_changes();
            let mut members = self.shared.member_watch.borrow_mut();
            let mut rows = WatchedRows::new(stream);
            if let Some(previous) = members.streams.remove(table) {
                rows.rows = previous.rows.rows;
            }
            members.streams.insert(
                table,
                crate::state::AccountStream {
                    accounts: accounts.clone(),
                    rows,
                },
            );
        }
        Ok(())
    }

    /// Opens the watches of this account's own rows: its member rows and
    /// the deliveries addressed to it. Spaces join as
    /// [`E2eeClient::sync_spaces`] finds them.
    pub async fn watch_spaces(&self, db: &Db) -> Result<SpaceWatch, ClientError> {
        #[cfg(any(test, feature = "testing"))]
        {
            let mut watch = self.shared.member_watch.borrow_mut();
            if watch.fail_watch_opens > 0 {
                watch.fail_watch_opens -= 1;
                return Err(crate::StoreError::Failed("watch failed for the test".into()).into());
            }
        }
        let account = account_id_cell(&self.shared.account_id)?;
        let mut own = Vec::new();
        for table in [rows::SPACE_MEMBERS, rows::SPACE_DELIVERIES] {
            // Deliveries of settled versions bring nothing: not asked for,
            // so a page load does not take in every delivery ever made.
            let query = if table == rows::SPACE_DELIVERIES {
                self.own_deliveries()?
            } else {
                Query::from(table).filter(eq(col("accountId"), lit(account.clone())))
            };
            // The rows already stored when the app opens are not changes:
            // only what arrives or changes after the opening triggers work.
            // The deliveries' opening is kept for the session's background
            // pass, which acquires what it brings (see
            // [`SpaceWatch::delivery_opening`]).
            let stream = db
                .subscribe(&db.prepare_query(&query)?, Default::default())
                .await?;
            own.push((
                table,
                if table == rows::SPACE_DELIVERIES {
                    WatchedRows::from_baseline_keeping_opening(stream)
                } else {
                    WatchedRows::from_baseline(stream)
                },
            ));
        }
        Ok(SpaceWatch {
            own,
            watched: BTreeSet::new(),
            interest: BTreeSet::new(),
            unserved: BTreeSet::new(),
            epochs: BTreeSet::new(),
            uses: Default::default(),
        })
    }

    /// The spaces of the member rows this client's writes staged that have
    /// committed since (a row the local store shows), taken off the queue. A
    /// row still missing after the wait is a write that was rejected or
    /// abandoned: it is dropped too, so it costs no query on later turns.
    async fn committed_member_changes(
        &self,
        db: &Db,
    ) -> Result<BTreeSet<SpaceAddress>, ClientError> {
        let pending: Vec<_> = self
            .shared
            .member_changes
            .borrow()
            .iter()
            .cloned()
            .collect();
        let mut ready = BTreeSet::new();
        let mut done = Vec::new();
        for (row, space, staged) in pending {
            if ready.contains(&space) {
                done.push(row);
                continue;
            }
            let Ok(address) = SpaceAddress::new(&space.scope_id, &space.identifier) else {
                done.push(row);
                continue;
            };
            let read = local_members(db, &address).await?;
            if read.iter().any(|found| found.row_uuid() == row) {
                ready.insert(space);
                done.push(row);
            } else if self.shared.now().duration_since(staged) >= MEMBER_CHANGE_WAIT {
                // Never committed: nothing to deliver for it.
                self.shared.added_members.borrow_mut().settle_row(
                    row,
                    crate::state::MemberDelivery::Pending(
                        "database: the member row was not committed".to_owned(),
                    ),
                );
                done.push(row);
            }
        }
        self.shared
            .member_changes
            .borrow_mut()
            .retain(|(row, _, _)| !done.contains(row));
        // A check that began before them did not see them.
        for space in &ready {
            self.shared.uploads.borrow_mut().forget_shared(Some(space));
        }
        Ok(ready)
    }

    /// Serves the member removals this client wrote (protocol §3.4, §3.5):
    /// finds each deleted row's space in the local store and runs the pass
    /// over it, which sets the needs-rotation mark when the removed account
    /// held the current version, so the next write rotates first. A pass
    /// that fails marks the space anyway, as after a device removal, so the
    /// rotation still happens; it is told as `delivery-failed` and is the
    /// background pass's to retry, and a pass that succeeds later clears a
    /// mark the space does not need. A removal is taken off the queue once
    /// its space was served or marked, or when the wait passed without the
    /// row. Offline nothing is served: the queue waits for the client to be
    /// online. The spaces served.
    pub(crate) async fn serve_removals(
        &self,
        db: &Db,
    ) -> Result<BTreeSet<SpaceAddress>, ClientError> {
        let pending: Vec<_> = self
            .shared
            .member_removals
            .borrow()
            .iter()
            .cloned()
            .collect();
        let mut served = BTreeSet::new();
        if pending.is_empty() || !self.shared.keys.borrow().online {
            return Ok(served);
        }
        let mut opts = ReadOpts::for_read_tier(ReadTier::LocalOnly);
        opts.read_view.include_deleted = true;
        let mut done = Vec::new();
        let mut marked = BTreeSet::new();
        for (row, staged) in pending {
            let query = Query::from(rows::SPACE_MEMBERS)
                .filter(eq(col("id"), lit(jazz::records::Value::Uuid(row.0))));
            let read = db.all(&db.prepare_query(&query)?, opts.clone()).await?;
            let space = read
                .iter()
                .find(|found| found.row_uuid() == row)
                .and_then(row_space);
            let passed = match &space {
                Some(space) if served.contains(space) || marked.contains(space) => true,
                Some(space) => match SpaceAddress::new(&space.scope_id, &space.identifier) {
                    Ok(address) => match self.deliver_pass(db, &address).await {
                        Ok(_) => true,
                        Err(error) => {
                            {
                                let mut keys = self.shared.keys.borrow_mut();
                                if !keys.rotation_refused.contains(&address) {
                                    keys.mark_pending(&address);
                                }
                            }
                            self.tell_delivery_failed(&address, &error);
                            self.shared
                                .member_watch
                                .borrow_mut()
                                .background_requests
                                .entry(address.clone())
                                .or_default();
                            marked.insert(address);
                            done.push(row);
                            continue;
                        }
                    },
                    Err(_) => false,
                },
                None => false,
            };
            if passed {
                served.extend(space);
                done.push(row);
            } else if self.shared.now().duration_since(staged) >= MEMBER_CHANGE_WAIT {
                done.push(row);
            }
        }
        self.shared
            .member_removals
            .borrow_mut()
            .retain(|(row, _)| !done.contains(row));
        Ok(served)
    }

    /// `spaces` in the order they are served: first those a read waits
    /// for (a report waiting for a key or a root, or a read that left rows
    /// out and is not settled yet), then those an open subscription uses,
    /// then the rest; by address within each.
    fn by_priority(&self, spaces: BTreeSet<SpaceAddress>, watch: &SpaceWatch) -> Vec<SpaceAddress> {
        let mut waited = self.shared.published.borrow().pending_spaces();
        waited.extend(
            self.shared
                .missing
                .borrow()
                .iter()
                .map(|missing| missing.space.clone()),
        );
        let mut ordered: Vec<SpaceAddress> = spaces.into_iter().collect();
        ordered.sort_by_key(|space| {
            if waited.contains(space) {
                0
            } else if watch.uses.contains_key(space) {
                1
            } else {
                2
            }
        });
        ordered
    }

    /// The rest of each rotation of this device whose retry is due, as the
    /// sync serves it: the space's acquisition, then its batches. A failure
    /// counts as a failed attempt and is told, as in the sync. A rotation
    /// with every delivery sent keeps its author's step for the next sync,
    /// and one whose rest is sent here leaves it to that sync too: no pass
    /// follows.
    async fn serve_due_rotations(&self, db: &Db) {
        if !self.shared.keys.borrow().online {
            return;
        }
        let now = self.shared.now();
        let due: Vec<SpaceAddress> = self
            .shared
            .member_watch
            .borrow()
            .pending_deliveries
            .iter()
            .filter(|(_, pending)| {
                !pending.accounts.is_empty() && pending.retry_at.is_none_or(|at| now >= at)
            })
            .map(|(space, _)| space.clone())
            .collect();
        for space in due {
            let served = match self.acquire_full(db, &space).await {
                Ok(_) => self
                    .finish_rotation(db, &space)
                    .await
                    .map(|sent| self.queue_author_step(&space, sent)),
                Err(error) => {
                    self.rotation_attempt_failed(&space);
                    Err(error)
                }
            };
            if let Err(error) = served {
                self.tell_delivery_failed(&space, &error);
            }
        }
    }

    /// Whether something the next [`E2eeClient::sync_spaces`] serves arrived
    /// after the last one looked: a sync waits for the server's answers, and
    /// what comes in meanwhile (a delivery behind the position it reads at)
    /// wakes nothing by itself.
    pub(crate) fn sync_owed(&self, watch: &mut SpaceWatch) -> bool {
        self.shared.notice_member_changes();
        let members_changed = !self
            .shared
            .member_watch
            .borrow()
            .changed
            .is_disjoint(&watch.interest);
        watch.take_in() || members_changed
    }

    /// Acquires the keys of every space of interest (see
    /// [`E2eeClient::watch_spaces`]) when something the device watches
    /// changed, or a space joined the watch: a delivery or a new version
    /// that synced in is acquired without waiting for a read (protocol
    /// §4.2). Also delivers after a rotation this device committed, even
    /// for unwatched spaces. One space's failure does not stop the others.
    /// Each result is returned with its space. The caller can retry a failed
    /// acquisition with backoff.
    pub async fn sync_spaces(
        &self,
        db: &Db,
        watch: &mut SpaceWatch,
    ) -> Result<Vec<(DbSpaceAddress, Result<SpaceKeyState, ClientError>)>, ClientError> {
        // A new round of `delivery-failed` reports starts here, before
        // anything that can fail: a sync that stops early must not leave
        // the last round's spaces muted in this round's sweep. The background
        // pass's round spans its turns.
        {
            let mut watch = self.shared.member_watch.borrow_mut();
            if !watch.failure_round_held {
                watch.delivery_failures_told.clear();
            }
        }
        self.ensure_open()?;
        let mut interest = self.shared.published.borrow().pending_spaces();
        interest.extend(watch.uses.keys().cloned());
        interest.extend(self.shared.uploads.borrow().awaiting_key().cloned());
        let early = async {
            self.refresh_shared(db, watch, &interest).await?;
            #[cfg(any(test, feature = "testing"))]
            if std::mem::take(&mut self.shared.member_watch.borrow_mut().fail_next_sync) {
                return Err(crate::StoreError::Failed("sync failed for the test".into()).into());
            }
            // Member rows this client wrote that have committed: their
            // spaces are served now, in use or not (protocol §3.4).
            let committed = self.committed_member_changes(db).await?;
            // Each stays due until a pass over it succeeds with its root
            // accepted: one that runs before the authority accepted the
            // root (a member added in the space's creation) or that fails is
            // tried again with a backoff, with no other trigger (§3.4).
            {
                let watch = &mut *self.shared.member_watch.borrow_mut();
                for space in &committed {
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
            }
            // Member rows this client deleted: their spaces' passes run now,
            // so a removal marks its space for rotation (protocol §3.5).
            self.serve_removals(db).await?;
            Ok::<_, ClientError>(committed)
        }
        .await;
        // A sync that fails before it serves anything still runs the rest
        // of each rotation of this device whose retry is due: nothing else
        // would, and a retry already due publishes no wake (protocol §3.5).
        let committed = match early {
            Ok(committed) => committed,
            Err(error) => {
                self.serve_due_rotations(db).await;
                return Err(error);
            }
        };
        // The spaces this sync owes such a pass: those just changed (also
        // offline, where the pass fails and waits) and those due again.
        let mut member_passes = self.due_member_passes();
        member_passes.extend(committed.iter().cloned());
        self.shared.notice_member_changes();
        let members_changed = std::mem::take(&mut self.shared.member_watch.borrow_mut().changed);
        let mut served = committed;
        served.extend(member_passes.iter().cloned());
        // Spaces with added members the app waits for whose targeted pass
        // is due: rows waited for since the last one. One that settled
        // none waits for the space's retry.
        if self.shared.keys.borrow().online {
            served.extend(self.shared.added_members.borrow().due_spaces());
        }
        for (table, stream) in &mut watch.own {
            let (changed, _) = stream.changes(row_space);
            if *table == rows::SPACE_DELIVERIES {
                served.extend(changed);
            } else {
                served.extend(changed.intersection(&interest).cloned());
            }
        }
        served.extend(interest.difference(&watch.interest).cloned());
        watch.interest.clone_from(&interest);
        watch.unserved.retain(|space| interest.contains(space));
        served.extend(members_changed.intersection(&interest).cloned());
        // Rotations this device made, each due now or after its retry wait
        // (protocol §3.5): with members left to deliver to, or with all of
        // them served and only the author's step left.
        let (pending_deliveries, author_steps): (BTreeSet<SpaceAddress>, BTreeSet<SpaceAddress>) =
            if self.shared.keys.borrow().online {
                let now = self.shared.now();
                let watch = self.shared.member_watch.borrow();
                let due = watch
                    .pending_deliveries
                    .iter()
                    .filter(|(_, pending)| pending.retry_at.is_none_or(|at| now >= at));
                let (rest, done): (Vec<_>, Vec<_>) =
                    due.partition(|(_, pending)| !pending.accounts.is_empty());
                (
                    rest.into_iter().map(|(space, _)| space.clone()).collect(),
                    done.into_iter().map(|(space, _)| space.clone()).collect(),
                )
            } else {
                Default::default()
            };
        // A space served only because its rotation's retry came due runs
        // that batch alone, which reads only its accounts' histories: the
        // pass would read every member's (protocol §3.5).
        let retry_only: BTreeSet<SpaceAddress> =
            pending_deliveries.difference(&served).cloned().collect();
        served.extend(pending_deliveries.iter().cloned());
        let mut results = Vec::new();
        for space in self.by_priority(served, watch) {
            // Interest may include malformed coordinates registered by a
            // caller. Report that space's error and continue with the rest.
            let validated = self.ensure_open().and_then(|()| {
                SpaceAddress::new(&space.scope_id, &space.identifier).map_err(ClientError::from)
            });
            let mut acquisition_failed = false;
            let mut state = match validated {
                Ok(address) => match self.acquire_full(db, &address).await {
                    Ok(acquired) => Ok(acquired.state),
                    Err(error) => {
                        acquisition_failed = true;
                        Err(error)
                    }
                },
                Err(error) => Err(error),
            };
            // A subscriber waiting for its key still watches the members' roots.
            // The shared membership subscription supplies these rows locally.
            let needs_pass = matches!(state, Ok(SpaceKeyState::Held | SpaceKeyState::NoRoot));
            if state.is_ok()
                && !needs_pass
                && self
                    .shared
                    .member_watch
                    .borrow()
                    .spaces
                    .contains_key(&space)
            {
                match local_members(db, &space).await {
                    Ok(rows) => {
                        if let Some(deps) =
                            self.shared.member_watch.borrow_mut().spaces.get_mut(&space)
                        {
                            deps.members = rows.iter().filter_map(row_account_id).collect();
                            deps.holders.clear();
                            deps.waiting.retain(|id| deps.members.contains(id));
                            deps.version = None;
                        }
                    }
                    Err(error) => state = Err(error),
                }
            }
            // The rest of this device's rotation: every remaining member,
            // whether or not another member's delivery reached it. An
            // acquisition that failed first is a failed attempt too: it
            // waits its retry and counts toward giving up, or the rest
            // would wait for the next sync trigger and never give up.
            if pending_deliveries.contains(&space) {
                if state.is_ok() {
                    // The rest is sent: its author's step is queued, so a
                    // step that completed before it does not count once the
                    // rest sent a delivery. A pass that follows may run it;
                    // one that ran alone leaves it to the next sync.
                    match self.finish_rotation(db, &space).await {
                        Err(error) => state = Err(error),
                        Ok(sent) => self.queue_author_step(&space, sent),
                    }
                } else {
                    self.rotation_attempt_failed(&space);
                }
            }
            // The accounts member rows of this client's writes added get a
            // targeted pass of their own first, which settles whoever waits
            // for those rows at the global tier; the full pass follows.
            // Its failure is the space's pass failing: the full pass waits
            // for the retry.
            let mut targeted_failed = None;
            let mut targeted = BTreeMap::new();
            if !retry_only.contains(&space)
                && self.shared.added_members.borrow().has_targets(&space)
            {
                (targeted_failed, targeted) =
                    self.serve_added(db, &space, &state, needs_pass).await;
            }
            // The pass: members that lack a version this device holds.
            let pass = needs_pass && !retry_only.contains(&space);
            let mut passed = None;
            if pass && let Some(error) = targeted_failed {
                if state.is_ok() {
                    state = Err(error);
                }
            } else if pass {
                // The rows queued before the pass reads leave the queue
                // once it served the space.
                let queued = self.shared.added_members.borrow().queued_rows(&space);
                match self.deliver_pass_served(db, &space).await {
                    Ok(outcome) => {
                        if outcome == PassOutcome::Served {
                            self.shared.added_members.borrow_mut().pass_ran(&queued);
                        }
                        passed = Some(outcome);
                    }
                    Err(error) => {
                        if state.is_ok() {
                            state = Err(error);
                        }
                    }
                }
            }
            // A space whose members this client changed is done once a pass
            // served it, or when this device holds no key to deliver. That
            // last is a known limit: a member added to a space whose key
            // this device does not hold yet is left to the other holders'
            // passes, which serve it at their natural moments (protocol
            // §3.4). A pass that stopped at its most batches made progress:
            // it is not a failure, and the next runs at once.
            if member_passes.contains(&space) {
                match passed {
                    Some(PassOutcome::Partial { lacking }) => {
                        self.member_pass_partial(&space, lacking)
                    }
                    // The pass took the space off the queue itself.
                    Some(PassOutcome::Served) => {}
                    None if state.is_ok() && !needs_pass => {
                        self.shared
                            .member_watch
                            .borrow_mut()
                            .member_passes
                            .remove(&space);
                    }
                    Some(PassOutcome::Premature | PassOutcome::NotMember) | None => {
                        self.member_pass_failed(&space)
                    }
                }
            } else if let Some(PassOutcome::Partial { lacking }) = passed {
                // A pass over a space another member changed that stopped at
                // its most batches is the runtime's to go on with, as one
                // outside the watch is (see `MemberWatch::capped_passes`):
                // due again at once while each finds fewer members lacking,
                // else with a back-off.
                self.shared
                    .member_watch
                    .borrow_mut()
                    .capped_passes
                    .insert(space.clone(), lacking);
            }
            // Rows waited for while this space's passes ran wait for a
            // targeted pass of their own, now.
            if self
                .shared
                .added_members
                .borrow()
                .has_targets_beyond(&space, &targeted)
            {
                self.owe_member_pass(&space);
            }
            // An acquisition that failed before a pass this sync owed the
            // space (it was not served only for its rotation's retry) is a
            // failed pass: the pass never ran.
            let pass_failed =
                (pass && passed.is_none()) || (acquisition_failed && !retry_only.contains(&space));
            if (pass || pass_failed || pending_deliveries.contains(&space))
                && let Err(error) = &state
            {
                self.tell_delivery_failed(&space, error);
            }
            // A pass that failed is the background pass's to retry, with a
            // back-off and no give-up: nothing else runs it again until the
            // space changes, a reconnect or the next session. A space whose
            // members this client changed keeps its own retry while it has
            // one.
            if pass_failed
                && !self
                    .shared
                    .member_watch
                    .borrow()
                    .member_passes
                    .contains_key(&space)
            {
                *self
                    .shared
                    .member_watch
                    .borrow_mut()
                    .background_requests
                    .entry(space.clone())
                    .or_default() |= acquisition_failed;
            }
            // Rows written under a refused creation's key, now that the real
            // key may be held (protocol §3.2).
            if state.is_ok()
                && self.may_need_repair(&space)
                && let Err(error) = self.repair_auto(db, &space, false).await
            {
                state = Err(error);
            }
            if interest.contains(&space) && !retry_only.contains(&space) {
                if !needs_pass || state.is_err() {
                    watch.unserved.insert(space.clone());
                } else {
                    watch.unserved.remove(&space);
                }
            }
            results.push((db_address(&space), state));
        }
        // Rotations with every delivery sent: the author's step, unless one
        // completed since it was queued at the rotation's version or a later
        // one (a pass over the space may just have run it). A pass that
        // served the space without completing it (it skipped, failed or
        // stopped at its bound) does not count, nor does a step completed
        // for an earlier version or on another root or branch. It is not a
        // delivery, so it is not in the results, and it runs once: a
        // failure is reported and left to the next pass. The step stays
        // queued while it runs, so a sync dropped meanwhile leaves it to
        // the next one.
        for space in author_steps {
            let version = {
                // A rotation since then has a rest of its own to keep.
                let watch = self.shared.member_watch.borrow();
                match watch.pending_deliveries.get(&space) {
                    Some(pending) if pending.accounts.is_empty() => pending.version.clone(),
                    _ => continue,
                }
            };
            // A completion on another root or branch of the space never
            // counts, nor one when the rotation's version is not known.
            let (completed, seen) = {
                let keys = self.shared.keys.borrow();
                (
                    version
                        .as_ref()
                        .is_some_and(|version| keys.author_step_covers(&space, version)),
                    keys.author_step_seen(&space),
                )
            };
            if !completed {
                self.compact_after_rotation(db, &space, version.as_ref(), seen)
                    .await;
            }
            // Taken off only now, and only while it is the same step: a
            // newer rotation's entry, or one whose rest committed more
            // deliveries meanwhile, stays queued.
            let unchanged = self.shared.keys.borrow().author_step_seen(&space) == seen;
            let mut watch = self.shared.member_watch.borrow_mut();
            if unchanged
                && watch.pending_deliveries.get(&space).is_some_and(|pending| {
                    pending.accounts.is_empty() && pending.version == version
                })
            {
                watch.pending_deliveries.remove(&space);
            }
        }
        // What was acquired may have moved a space's current version.
        self.refresh_shared(db, watch, &interest).await?;
        Ok(results)
    }
}
