//! Repair of the rows a refused or lost creation left under its key
//! (`E2EE_PROTOCOL.md` §3.2).
//!
//! A creation whose root did not become the space's root leaves this device
//! with a key no other member will use, and with rows it wrote under it,
//! which every other member reports `invalid-ciphertext`. The device keeps
//! that key for good (it still opens those rows), obtains the space's real
//! key by delivery, and then rewrites the cells that still name the losing
//! epoch under the real key, in serializable batches that read the rows
//! they rewrite: a concurrent edit, move or delete, or a second repairer,
//! changes a row the batch read and the batch conflicts and starts again
//! from a fresh read, so nothing is ever overwritten.
//!
//! The rewrite is an ordinary update of the cell's plaintext, which the
//! hooks seal under the newest key of the chain's root with a fresh
//! equality token; which cells are still under the losing key is what the
//! read of that batch reports (the hooks note every cell that opened under a
//! refused creation's key). A repair that cannot proceed (no real key yet,
//! rows the authority has not accepted yet) does nothing and is tried again
//! at the next natural moment.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use futures::FutureExt;
use jazz::db::{Db, ErrorCode, ReadOpts, ReadTier, Reason};
use jazz::e2ee::{E2eeRefusal, SpaceAddress as DbSpaceAddress};
use jazz::ids::RowUuid;
use jazz::query::{Operand, Predicate, Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::OpenTransactionId;
use jazz::tx::DurabilityTier;
use jazz_e2ee::protocol::content::{KeyMark, WriteChoice};
use jazz_e2ee::protocol::records::space::SpaceAddress;
use jazz_e2ee::protocol::space::members::DELIVERY_BATCH;

use super::{ATTEMPTS, BackgroundSpace, protocol_address};
use crate::client::E2eeClient;
use crate::error::ClientError;
use crate::state::{KeyState, RepairAttempt, RepairState, Repairable, SentRepair, TableRepair};

/// Rows one repair transaction reads and rewrites (protocol §3.2).
const REPAIR_BATCH: usize = DELIVERY_BATCH;

/// Rounds of finding and rewriting one space gets in a call: a bound, so a
/// server that keeps changing the rows cannot keep a repair busy forever.
const ROUNDS: usize = 20;

/// Refusals, each under another context, after which the natural moments
/// wait [`REFUSED_WAIT`] before they try a table under one more: claims that
/// differ in every token cannot keep asking, nor use up the tries for good.
const REFUSALS: usize = 8;

/// See [`REFUSALS`].
const REFUSED_WAIT: std::time::Duration = std::time::Duration::from_secs(600);

/// How many halves of refused batches a repair goes on with for a table, to
/// find which rows the authority accepts, before the space's next table. A
/// pass that holds other work back leaves the rest due; the background pass,
/// which stops for other work, comes back to it after the other tables.
const SPLITS: usize = 64;

/// One call's repair, as far as it came.
#[derive(Default)]
struct Repairing {
    written: usize,
    /// The last refusal.
    refusal: Option<jazz::db::Error>,
    /// The rows refused, by table: left out of the rest of the call.
    refused: BTreeMap<String, BTreeSet<RowUuid>>,
    /// The tables with every row tried.
    finished: Vec<String>,
}

impl TableRepair {
    /// When the natural moments may repair the table again under `context`:
    /// at once if its last attempt was cut short, else never under one it
    /// was refused under, nor while it is unknown.
    fn retry_at(&self, context: Option<[u8; 32]>) -> Option<web_time::Instant> {
        if self.unfinished.is_some() {
            return Some(self.last);
        }
        if context.is_none() || self.contexts.contains(&context) {
            return None;
        }
        let wait = if self.contexts.len() < REFUSALS {
            std::time::Duration::ZERO
        } else {
            REFUSED_WAIT
        };
        Some(self.last + wait)
    }
}

impl E2eeClient {
    /// Whether this device holds a key of `space` that is `refused`.
    pub(crate) fn holds_refused_key(&self, space: &SpaceAddress) -> bool {
        self.holds_marked_key(space, |mark| *mark == KeyMark::Refused)
    }

    /// Whether this device holds a key of `space` that is `refused`, or may
    /// be: one whose creation is not settled.
    pub(crate) fn may_need_repair(&self, space: &SpaceAddress) -> bool {
        self.holds_marked_key(space, |mark| {
            matches!(mark, KeyMark::Refused | KeyMark::Unpublished { .. })
        })
    }

    fn holds_marked_key(&self, space: &SpaceAddress, marked: impl Fn(&KeyMark) -> bool) -> bool {
        self.shared
            .keys
            .borrow()
            .held
            .roots_of(space)
            .iter()
            .any(|held| held.held().any(|(_, mark)| marked(mark)))
    }

    /// Rewrites, under the space's real key, the cells of `space` that this
    /// device wrote under the key of a refused or lost creation (protocol
    /// §3.2). It reads this device's own store to find the rows (including
    /// its own writes not yet accepted), then rewrites them in serializable
    /// transactions of at most 100 rows that each read the rows they
    /// rewrite; only cells that still name the losing epoch are written. It
    /// waits, returning what it has written so far, while the device holds no
    /// real key of the space, while the authority has not accepted a row
    /// yet, or while it is offline. If the authority refuses the rewrite of a
    /// row (the device may not update a row it wrote: the application's rules
    /// decide) the space's other rows and tables are repaired all the same,
    /// the natural moments leave that table alone until the connection comes
    /// back under other permissions, and this call, which always attempts
    /// every table, returns the refusal. How many rows it rewrote.
    pub async fn repair_space(
        &self,
        db: &Db,
        space: &DbSpaceAddress,
    ) -> Result<usize, ClientError> {
        self.ensure_open()?;
        let Ok(space) = protocol_address(space) else {
            return Ok(0);
        };
        // Rows an attempt cut short found refused are tried again too.
        for ((of, _), repair) in &mut self.shared.keys.borrow_mut().repairs {
            if *of == space
                && let Some(attempt) = &mut repair.unfinished
            {
                attempt.refused.clear();
                attempt.halves.clear();
            }
        }
        let tables = self.tables_of(&space);
        self.repair(db, &space, tables, true).await
    }

    /// Repairs `tables` of `space`, each by itself: one whose rows cannot be
    /// rewritten now is left out of the rest of the call, and so is a row
    /// whose rewrite the authority refuses. The call returns the last
    /// refusal at its end. The app is told of the rows no other device can
    /// read, and of those that now are repaired.
    async fn repair(
        &self,
        db: &Db,
        space: &SpaceAddress,
        tables: Vec<String>,
        to_the_end: bool,
    ) -> Result<usize, ClientError> {
        self.ensure_open()?;
        if !self.holds_refused_key(space) {
            return Ok(0);
        }
        self.shared.keys.borrow_mut().repair_running = Some(space.clone());
        let mut repairing = Repairing::default();
        let outcome = self
            .repair_rounds(db, space, tables, to_the_end, &mut repairing)
            .await;
        for table in &repairing.finished {
            self.finish_repair(space, table);
        }
        for (table, rows) in &repairing.refused {
            self.tell_refused(db, space, table, rows).await;
        }
        self.shared.keys.borrow_mut().repair_running = None;
        outcome?;
        match repairing.refusal {
            Some(error) => Err(ClientError::Database(error)),
            None => Ok(repairing.written),
        }
    }

    /// Notes that an attempt on `table` of `space` begins, before anything
    /// can cut it short: until [`Self::finish_repair`] it is due again. The
    /// rows an attempt cut short under the same context found refused.
    fn begin_repair(&self, db: &Db, space: &SpaceAddress, table: &str) -> BTreeSet<RowUuid> {
        let (context, now) = (db.upstream_context(), self.shared.now());
        let mut keys = self.shared.keys.borrow_mut();
        let repair = keys
            .repairs
            .entry((space.clone(), table.to_owned()))
            .or_insert_with(|| TableRepair {
                contexts: BTreeSet::new(),
                last: now,
                unfinished: None,
            });
        repair.last = now;
        let attempt = match repair.unfinished.take() {
            Some(cut) if context.is_some() && cut.context == context => cut,
            _ => RepairAttempt {
                context,
                refused: BTreeSet::new(),
                halves: Vec::new(),
            },
        };
        repair.unfinished.insert(attempt).refused.clone()
    }

    /// The batches to repair `rows` of `table` in: the halves an attempt cut
    /// short was at, as far as they still hold such rows, after the others.
    fn batches(
        &self,
        space: &SpaceAddress,
        table: &str,
        rows: Vec<RowUuid>,
    ) -> VecDeque<Vec<RowUuid>> {
        let mut left: BTreeSet<RowUuid> = rows.iter().copied().collect();
        let mut halves = Vec::new();
        let mut keys = self.shared.keys.borrow_mut();
        let repair = keys.repairs.get_mut(&(space.clone(), table.to_owned()));
        if let Some(attempt) = repair.and_then(|repair| repair.unfinished.as_mut()) {
            for half in &mut attempt.halves {
                half.retain(|row| left.remove(row));
            }
            attempt.halves.retain(|half| !half.is_empty());
            halves.clone_from(&attempt.halves);
        }
        let others: Vec<RowUuid> = rows.into_iter().filter(|row| left.contains(row)).collect();
        let others = others.chunks(REPAIR_BATCH).map(<[RowUuid]>::to_vec);
        others.chain(halves).collect()
    }

    /// Notes, for the attempt and one that goes on after it, that the
    /// authority refused `batch`: its halves, or none if it is one row.
    fn note_refused(
        &self,
        space: &SpaceAddress,
        table: &str,
        batch: &[RowUuid],
    ) -> Vec<Vec<RowUuid>> {
        let halves = match batch.len() {
            1 => Vec::new(),
            rows => batch.chunks(rows.div_ceil(2)).map(<[_]>::to_vec).collect(),
        };
        let mut keys = self.shared.keys.borrow_mut();
        let repair = keys.repairs.get_mut(&(space.clone(), table.to_owned()));
        if let Some(attempt) = repair.and_then(|repair| repair.unfinished.as_mut()) {
            attempt.halves.retain(|half| half != batch);
            attempt.halves.extend(halves.iter().cloned());
            if halves.is_empty() {
                attempt.refused.extend(batch);
            }
        }
        halves
    }

    /// Every row of `table` was tried: with rows refused, the natural
    /// moments leave it alone under the context the attempt began under (a
    /// refusal that arrives after the permissions changed counts for the
    /// ones before).
    fn finish_repair(&self, space: &SpaceAddress, table: &str) {
        let now = self.shared.now();
        let mut keys = self.shared.keys.borrow_mut();
        let key = (space.clone(), table.to_owned());
        let Some(repair) = keys.repairs.get_mut(&key) else {
            return;
        };
        if let Some(attempt) = repair.unfinished.take()
            && !attempt.refused.is_empty()
        {
            repair.contexts.insert(attempt.context);
            repair.last = now;
        }
        if repair.contexts.is_empty() {
            keys.repairs.remove(&key);
        }
    }

    /// The rounds of [`Self::repair`]: they may end early, by an error or
    /// dropped, and `repairing` then says how far they came.
    async fn repair_rounds(
        &self,
        db: &Db,
        space: &SpaceAddress,
        mut tables: Vec<String>,
        to_the_end: bool,
        repairing: &mut Repairing,
    ) -> Result<(), ClientError> {
        for round in 0..ROUNDS {
            // Without a real key the rewrite would be refused: wait.
            let ready = {
                let keys = self.shared.keys.borrow();
                matches!(keys.held.write_key(space, false), WriteChoice::Key(_))
            };
            if !ready {
                for table in &tables {
                    self.tell_unreadable_to_others(db, space, table, RepairState::WaitingForKey)
                        .await;
                }
                return Ok(());
            }
            if round == 0 {
                for table in &tables {
                    let refused = self.begin_repair(db, space, table);
                    if !refused.is_empty() {
                        repairing.refused.insert(table.clone(), refused);
                    }
                }
            }
            if !self.shared.keys.borrow().online {
                return Ok(());
            }
            // What an earlier attempt sent is answered first: a refused
            // rewrite's rows are found again, an accepted one's are told.
            if self
                .while_online(self.sent_repairs_answered(db, space))
                .await
                .is_err()
            {
                return Ok(());
            }
            // A rewrite seals like any write: a space whose mark this runtime
            // has not evaluated is read first, and rotated if a removed device
            // may hold its version (protocol §3.5).
            let unevaluated = self.shared.keys.borrow().needs_evaluation(space);
            if unevaluated {
                self.make_ready(db, space, None, None).await?;
            }
            let mut found = self.repairable_rows(db, space, &tables).await?;
            // Nothing left to repair there.
            tables.retain(|table| {
                let left = found.contains_key(table);
                if !left {
                    let key = (space.clone(), table.clone());
                    let mut keys = self.shared.keys.borrow_mut();
                    keys.repairs.remove(&key);
                }
                left
            });
            for (table, rows) in &mut found {
                if let Some(refused) = repairing.refused.get(table) {
                    rows.retain(|row| !refused.contains(row));
                }
            }
            if found.values().all(Vec::is_empty) {
                break;
            }
            let mut progressed = false;
            let mut queue: VecDeque<_> = found
                .into_iter()
                .map(|(table, rows)| {
                    let batches = self.batches(space, &table, rows);
                    (table, batches)
                })
                .collect();
            // The table with the least to do first, also when a step cut
            // short goes on: a long search holds no other table back.
            queue
                .make_contiguous()
                .sort_by_key(|(_, batches)| batches.len());
            while let Some((table, mut batches)) = queue.pop_front() {
                // Halves go to the end: large batches that are accepted come
                // before the search in small ones.
                let mut splits = 0;
                while let Some(batch) = batches.pop_front() {
                    // Going offline ends the batch's wait for the authority
                    // (`NotObserved`, below): the table stays due.
                    match self
                        .while_online(crate::account::serializable(db, ATTEMPTS, async |tx| {
                            self.repair_step(db, tx, space, &table, &batch).await
                        }))
                        .await
                    {
                        Ok(rewritten) => {
                            repairing.written += rewritten;
                            progressed |= rewritten > 0;
                        }
                        // Rows not accepted yet, or a key still to come:
                        // the table stays due.
                        Err(ClientError::Database(error))
                            if error.code == ErrorCode::NotObserved
                                || E2eeRefusal::of(&error).is_some() =>
                        {
                            tables.retain(|other| *other != table);
                            break;
                        }
                        // The authority refuses the rewrite: this device may
                        // not update a row it wrote. One such row refuses
                        // its whole transaction, so the others are tried
                        // without it.
                        Err(ClientError::Database(error))
                            if error.reason == Some(Reason::AuthorizationDenied) =>
                        {
                            repairing.refusal = Some(error);
                            let halves = self.note_refused(space, &table, &batch);
                            if halves.is_empty() {
                                let refused = repairing.refused.entry(table.clone());
                                refused.or_default().extend(batch);
                                continue;
                            }
                            batches.extend(halves);
                            splits += 1;
                            if splits < SPLITS {
                                continue;
                            }
                            if to_the_end {
                                queue.push_back((table, batches));
                            } else {
                                // Rows left to try: the table stays due.
                                tables.retain(|other| *other != table);
                            }
                            break;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            if !progressed {
                break;
            }
        }
        repairing.finished = tables;
        Ok(())
    }

    /// [`E2eeClient::repair_space`] for the natural moments: a table whose
    /// repair the authority refused is tried again once under each other
    /// context the connection comes back under, and less often after
    /// [`REFUSALS`] of them. In the `background` pass, which stops for other
    /// work, it goes on until every row was tried.
    pub(crate) async fn repair_auto(
        &self,
        db: &Db,
        space: &SpaceAddress,
        background: bool,
    ) -> Result<usize, ClientError> {
        let mut tables = self.tables_of(space);
        {
            let keys = self.shared.keys.borrow();
            let (context, now) = (db.upstream_context(), self.shared.now());
            tables.retain(|table| {
                keys.repairs
                    .get(&(space.clone(), table.clone()))
                    .is_none_or(|repair| repair.retry_at(context).is_some_and(|at| at <= now))
            });
        }
        if tables.is_empty() {
            return Ok(0);
        }
        // A creation refused since the last write is settled here: the app
        // may not write to the space again.
        self.settle_creations(db, space, None).await?;
        self.repair(db, space, tables, background).await
    }

    /// The tables whose repair, cut short or refused, may be tried again
    /// under the connection's context, each with when: the watch does not
    /// serve their spaces when nothing in them changed. It reads memory
    /// only, and nothing at all while every repair is done, so the
    /// runtime asks every turn: the context is known only once the server's
    /// `Welcome` arrives, after the reconnect.
    fn repair_retries(&self, db: &Db) -> Vec<((SpaceAddress, String), web_time::Instant)> {
        let keys = self.shared.keys.borrow();
        if keys.repairs.is_empty() || !keys.online {
            return Vec::new();
        }
        // Unknown until the server's `Welcome`; one that names none leaves
        // a repair to the space's next pass.
        let Some(context) = db.upstream_context() else {
            return Vec::new();
        };
        keys.repairs
            .iter()
            .filter(|(table, _)| keys.repair_queued.get(*table) != Some(&context))
            .filter_map(|(table, repair)| Some((table.clone(), repair.retry_at(Some(context))?)))
            .collect()
    }

    /// Whether a repair cut short or refused may be tried again now.
    pub(crate) fn repair_due(&self, db: &Db) -> bool {
        let now = self.shared.now();
        self.repair_retries(db).iter().any(|(_, at)| *at <= now)
    }

    /// Whether the repair of a table of `space`, due under the connection's
    /// context, did not come to its end.
    pub(crate) fn repair_untried(&self, db: &Db, space: &SpaceAddress) -> bool {
        let (context, now) = (db.upstream_context(), self.shared.now());
        let keys = self.shared.keys.borrow();
        keys.repairs.iter().any(|((of, _), repair)| {
            of == space && repair.retry_at(context).is_some_and(|at| at <= now)
        })
    }

    /// When the next repair cut short or refused may be tried again, if after now: the
    /// runtime wakes then.
    pub(crate) fn next_repair_retry(&self, db: &Db) -> Option<web_time::Instant> {
        let now = self.shared.now();
        let retries = self.repair_retries(db).into_iter();
        retries.map(|(_, at)| at).filter(|at| *at > now).min()
    }

    /// The spaces with a repair that may be tried again now, for
    /// the background pass: each table counts once per context.
    pub(crate) fn take_due_repairs(&self, db: &Db) -> Vec<BackgroundSpace> {
        let Some(context) = db.upstream_context() else {
            return Vec::new();
        };
        let now = self.shared.now();
        {
            // A mark stands for a step that is still to do, not for a repair
            // that is done. One under another context counts for nothing.
            let KeyState {
                repairs,
                repair_queued,
                ..
            } = &mut *self.shared.keys.borrow_mut();
            repair_queued.retain(|table, _| {
                let repair = repairs.get(table);
                repair.is_some_and(|repair| repair.retry_at(Some(context)).is_some())
            });
        }
        let mut spaces = BTreeSet::new();
        for (table, at) in self.repair_retries(db) {
            if at <= now {
                spaces.insert(table.0.clone());
                let mut keys = self.shared.keys.borrow_mut();
                keys.repair_queued.insert(table, context);
            }
        }
        let step = |space| BackgroundSpace {
            for_uploads: false,
            space,
            held: true,
            newer: false,
        };
        spaces.into_iter().map(step).collect()
    }

    /// Tells the app which rows of `table` in `space` no other device can
    /// read, once per row and `repair` while the client runs. One the
    /// server has not accepted is not such a row: it waits here for the key
    /// (protocol §5.4). A failed read of the store tells nothing: the next
    /// natural moment reads it again.
    async fn tell_unreadable_to_others(
        &self,
        db: &Db,
        space: &SpaceAddress,
        table: &str,
        repair: RepairState,
    ) {
        let Ok(mut noted) = self.noted_rows(db, space, table).await else {
            return;
        };
        let pending = db.pending_upload_rows(table).unwrap_or_default();
        // In a tab, another tab's too.
        let held = db.held_uploads().into_iter().flat_map(|held| held.rows);
        for (table, row) in pending
            .into_iter()
            .map(|row| (table.to_owned(), row))
            .chain(held)
        {
            noted.remove(&(table, row));
        }
        for ((_, row), (_, columns)) in noted {
            self.shared
                .row_unreadable_to_others(space, table, row, columns, repair);
        }
    }

    /// Tells the app the rows of `table` whose repair was refused.
    async fn tell_refused(
        &self,
        db: &Db,
        space: &SpaceAddress,
        table: &str,
        rows: &BTreeSet<RowUuid>,
    ) {
        let Ok(mut noted) = self.noted_rows(db, space, table).await else {
            return;
        };
        noted.retain(|(_, row), _| rows.contains(row));
        for ((_, row), (_, columns)) in noted {
            self.shared
                .row_unreadable_to_others(space, table, row, columns, RepairState::Refused);
        }
    }

    /// The query for the rows of `table` that belong to `space`.
    fn rows_of_space(&self, table: &str, space: &SpaceAddress) -> Result<Query, ClientError> {
        let plan = self
            .shared
            .plans
            .get(table)
            .ok_or_else(|| ClientError::Unsupported(format!("`{table}` is not encrypted")))?;
        let column = plan.entry.space.as_str();
        let id = uuid::Uuid::parse_str(&space.identifier).map_err(|_| {
            ClientError::Unsupported("a space identifier that is not a UUID".to_owned())
        })?;
        Ok(Query::from(table).filter(eq(col(column), lit(Value::Uuid(id)))))
    }

    /// The rows of `tables` in `space` with a cell under a refused creation's
    /// key, as this device's own store shows them: a read that opens every
    /// cell it can, so the hooks note the ones under that key, table by table.
    async fn repairable_rows(
        &self,
        db: &Db,
        space: &SpaceAddress,
        tables: &[String],
    ) -> Result<BTreeMap<String, Vec<RowUuid>>, ClientError> {
        let mut found: BTreeMap<String, Vec<RowUuid>> = BTreeMap::new();
        for table in tables {
            let noted = self.noted_rows(db, space, table).await?;
            let rows: Vec<RowUuid> = noted.into_keys().map(|(_, row)| row).collect();
            if !rows.is_empty() {
                found.insert(table.clone(), rows);
            }
        }
        Ok(found)
    }

    /// The rows of `table` in `space` with a cell under a refused creation's
    /// key, each with those columns, as this device's own store shows them.
    async fn noted_rows(
        &self,
        db: &Db,
        space: &SpaceAddress,
        table: &str,
    ) -> Result<Repairable, ClientError> {
        let prepared = db.prepare_query(&self.rows_of_space(table, space)?)?;
        let read = db.all(&prepared, ReadOpts::for_read_tier(ReadTier::LocalOnly));
        let (read, mut noted) = self.shared.repairable.during(read).await;
        read?;
        noted.retain(|(noted_table, _), (noted_space, _)| {
            noted_table == table && noted_space == space
        });
        Ok(noted)
    }

    async fn repair_step(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        space: &SpaceAddress,
        table: &str,
        rows: &[RowUuid],
    ) -> Result<usize, ClientError> {
        #[cfg(any(test, feature = "testing"))]
        self.shared
            .member_watch
            .borrow_mut()
            .work
            .push(("repair", space.clone()));
        #[cfg(any(test, feature = "testing"))]
        if std::mem::take(&mut self.shared.member_watch.borrow_mut().fail_repair) {
            return Err(crate::StoreError::Failed("a test's failure".into()).into());
        }
        #[cfg(any(test, feature = "testing"))]
        if self.shared.member_watch.borrow().repair_waits.as_deref() == Some(table) {
            let why = "the test keeps this table's rows from being accepted";
            return Err(jazz::db::Error::new(ErrorCode::NotObserved, why).into());
        }
        let ids: Vec<Operand> = rows
            .iter()
            .map(|row| Operand::Literal(Value::Uuid(row.0)))
            .collect();
        let query = self
            .rows_of_space(table, space)?
            .filter(Predicate::In(Operand::Column("id".to_owned()), ids));
        let prepared = db.prepare_query(&query)?;
        let read = db.tx_ref(tx);
        let (read, noted) = self
            .shared
            .repairable
            .during(read.ledger_read(&prepared))
            .await;
        let read = read?;
        let mut rewritten = Vec::new();
        for (row, _) in &read.rows {
            let uuid = row.row_uuid();
            let Some((_, columns)) = noted.get(&(table.to_owned(), uuid)) else {
                continue;
            };
            let mut cells = BTreeMap::new();
            for column in columns {
                if let Some(value) = row.cell(column) {
                    cells.insert(column.clone(), value);
                }
            }
            if cells.is_empty() {
                continue;
            }
            db.tx_ref(tx)
                .update(table, uuid, cells, Default::default())
                .await?;
            rewritten.push((uuid, columns.clone()));
        }
        let written = rewritten.len();
        if written == 0 {
            return Ok(0);
        }
        self.check_stage(db)?;
        let receipt = db.commit_reseal_handle(tx).await?;
        self.shared.keys.borrow_mut().repairs_sent.push(SentRepair {
            tx: receipt.0,
            space: space.clone(),
            table: table.to_owned(),
            rows: rewritten,
        });
        // Rewritten but not seen accepted before the client went offline:
        // counted, as the rewrite reaches the authority with the next
        // connection; a later repair reads the rows again.
        let outcome = self.accepted_unless_offline(db, receipt).await;
        self.tell_sent_repairs(db);
        outcome?;
        Ok(written)
    }

    /// Whether a repair cut the background step over `space` short, not the
    /// delivery before it.
    pub(crate) fn cut_in_repair(&self, space: &SpaceAddress) -> bool {
        self.shared.keys.borrow().repair_running.as_ref() == Some(space)
    }

    async fn sent_repairs_answered(
        &self,
        db: &Db,
        space: &SpaceAddress,
    ) -> Result<(), ClientError> {
        let sent: Vec<u64> = {
            let keys = self.shared.keys.borrow();
            let of = keys.repairs_sent.iter().filter(|sent| sent.space == *space);
            of.map(|sent| sent.tx).collect()
        };
        for tx in sent {
            // A refusal is no error here: the rows are found again.
            let _ = db.wait_for_transaction(tx, DurabilityTier::Global).await;
        }
        self.tell_sent_repairs(db);
        Ok(())
    }

    /// Tells the app of the rows whose rewrite the authority has accepted,
    /// also of one that nobody waited for to the end.
    fn tell_sent_repairs(&self, db: &Db) {
        if self.shared.keys.borrow().repairs_sent.is_empty() {
            return;
        }
        let sent = std::mem::take(&mut self.shared.keys.borrow_mut().repairs_sent);
        for repair in sent {
            match db
                .observe_transaction(repair.tx, DurabilityTier::Global)
                .now_or_never()
            {
                Some(Ok(_)) => self
                    .shared
                    .rows_repaired(&repair.space, &repair.table, repair.rows),
                // Refused: its rows are found, or told, again.
                Some(Err(error)) if error.code != ErrorCode::NotObserved => {}
                _ => self.shared.keys.borrow_mut().repairs_sent.push(repair),
            }
        }
    }
}
