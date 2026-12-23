//! Storing fresh what a replica keeps of a truncated row (SPEC 4 §4.10).
//!
//! A replica drops the versions a truncation removed as it receives the
//! truncation, and keeps the oldest one the authority still has
//! ([`Image::floor`]). The authority stores the long values of that version
//! fresh; so does the replica, a few at a time, in the ticks that follow. It
//! notes the form it held them in, as the authority does: a tab's edits made
//! offline over that form still apply through it.
//!
//! An epoch the removed cells named may be shared with other rows (those
//! given the same value). It is then trimmed to the edits its cells use, as
//! on the authority, with the same search ([`RowRemoval`]). That goes for
//! every row that leaves the replica with its history.
//!
//! What is left to do is stored ([`TIDY_DDL`]) in the transaction that
//! received the change, so a replica that closes goes on when it reopens.

use super::row_history::{Removal, RowRemoval};
use super::sync::{PENDING, band_start};
use super::*;

/// `_jazz_lv_tidy_row` names the rows (stored table, id, branch key) whose
/// oldest version has long values to store fresh, `_jazz_lv_tidy_epoch` the
/// epochs to trim, each with a row that named it. Created when first needed;
/// a version that does not know them ignores them.
const TIDY_DDL: &str = "\
CREATE TABLE IF NOT EXISTS _jazz_lv_tidy_row (tbl TEXT NOT NULL, id BLOB NOT NULL, \
 key BLOB NOT NULL, PRIMARY KEY (tbl, id, key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _jazz_lv_tidy_epoch (id INTEGER PRIMARY KEY, tbl TEXT NOT NULL, \
 row BLOB NOT NULL);";

/// The rows a tick looks at, and the value bytes after which it stops.
const ROWS_PER_TICK: i64 = 64;
const BYTES_PER_TICK: u64 = 1024 * 1024;

/// The ticks a version that edits may need waits for its chunks.
const FETCH_TICKS: u32 = 100;

type Key = (String, RowUuid, Vec<u8>);

/// What the store keeps in memory of this work.
#[derive(Default)]
pub(crate) struct Tidy {
    /// Noted by the messages being applied, stored as they commit.
    rows: BTreeSet<Key>,
    epochs: BTreeMap<i64, (String, RowUuid)>,
    /// Whether something is queued; `None` until the first tick looked.
    queued: Option<bool>,
    /// The search under way, for these epochs.
    search: Option<(BTreeSet<i64>, RowRemoval)>,
    /// The connection's count of changed rows when other writes had come in
    /// between a search: the next one starts once a tick finds no more.
    disturbed: Option<u64>,
    /// Epochs trimmed as far as a row's unsent edits allow, with that row:
    /// they stay queued until these settle.
    held: BTreeMap<i64, (String, RowUuid)>,
    /// Ticks spent waiting for a row's chunks.
    waited: HashMap<Key, u32>,
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Row `row` is about to lose versions: note the epochs they name.
    pub(crate) async fn note_epochs(&self, table: &str, row: RowUuid) -> Result<(), Error> {
        if self.authority.get() {
            return Ok(());
        }
        let named = self.epochs_of(table, row).await?;
        let mut tidy = self.tidy.borrow_mut();
        for epoch in named.into_keys() {
            tidy.epochs.insert(epoch, (table.to_owned(), row));
        }
        Ok(())
    }

    /// Whether row `row` applies the last edit of `epoch`: then the epoch
    /// has none to trim.
    async fn ends_in(&self, epoch: i64, (table, row): &(String, RowUuid)) -> Result<bool, Error> {
        let Some((_, count)) = self.epoch_state(epoch).await? else {
            return Ok(false);
        };
        let named = self.epochs_of(table, *row).await?;
        Ok(named.get(&epoch).is_some_and(|(_, most)| *most >= count))
    }

    fn has_unsent(&self, (table, row): &(String, RowUuid)) -> bool {
        self.pending_on_row(&(table.clone(), *row, Vec::new()))
    }

    /// Which of `epochs` a row with unsent edits names, each with one of
    /// those rows: once these settle, the epoch can have edits to trim
    /// again. `work` found the rows that name them.
    async fn named_by_unsent(
        &self,
        epochs: &BTreeSet<i64>,
        work: &RowRemoval,
    ) -> Result<BTreeMap<i64, (String, RowUuid)>, Error> {
        let rows: Vec<(String, RowUuid)> = if work.counts_only() {
            self.client()
                .map(|client| client.pending.borrow().rows().cloned().collect())
                .unwrap_or_default()
        } else {
            let unsent = work.found_rows().filter(|row| self.has_unsent(row));
            unsent.cloned().collect()
        };
        let mut named = BTreeMap::new();
        for row in rows {
            for epoch in self.epochs_of(&row.0, row.1).await?.into_keys() {
                if epochs.contains(&epoch) {
                    named.insert(epoch, row.clone());
                }
            }
        }
        Ok(named)
    }

    /// Row `row` arrived with a history floor: note it.
    pub(crate) fn note_truncated(&self, table: &str, row: RowUuid, key: &[u8]) {
        self.tidy
            .borrow_mut()
            .rows
            .insert((table.to_owned(), row, key.to_vec()));
    }

    /// Forget what a failed tick noted.
    pub(crate) fn drop_noted(&self) {
        let tidy = &mut *self.tidy.borrow_mut();
        tidy.rows.clear();
        tidy.epochs.clear();
    }

    /// Queue what the messages just applied noted, in their transaction.
    pub(crate) async fn queue_noted(&self) -> Result<(), Error> {
        let (rows, epochs) = {
            let tidy = &mut *self.tidy.borrow_mut();
            (
                std::mem::take(&mut tidy.rows),
                std::mem::take(&mut tidy.epochs),
            )
        };
        let mut queue = Vec::new();
        for (table, row, key) in rows {
            if !self.kept_versions(&table, row, &key).await?.is_empty() {
                queue.push((table, row, key));
            }
        }
        let mut shared = Vec::new();
        for (epoch, from) in epochs {
            // With its last edit in an accepted version that stays as it is,
            // it has nothing to trim until the row loses that version, and
            // is noted then.
            let rewritten = queue
                .iter()
                .any(|(table, row, _)| (table, row) == (&from.0, &from.1));
            if self.epoch_state(epoch).await?.is_some()
                && (rewritten || self.has_unsent(&from) || !self.ends_in(epoch, &from).await?)
            {
                shared.push((epoch, from));
            }
        }
        if queue.is_empty() && shared.is_empty() {
            return Ok(());
        }
        self.conn.execute_batch(TIDY_DDL).await.map_err(storage)?;
        for (table, row, key) in queue {
            self.exec(
                "INSERT OR IGNORE INTO _jazz_lv_tidy_row (tbl, id, key) VALUES (?1, ?2, ?3)",
                crate::storage::params![table, row.0.as_bytes().to_vec(), key],
            )
            .await
            .map_err(storage)?;
        }
        self.queue_epochs(shared).await?;
        self.tidy.borrow_mut().queued = Some(true);
        Ok(())
    }

    async fn queue_epochs(
        &self,
        epochs: impl IntoIterator<Item = (i64, (String, RowUuid))>,
    ) -> Result<(), Error> {
        for (epoch, (table, row)) in epochs {
            self.exec(
                "INSERT OR REPLACE INTO _jazz_lv_tidy_epoch (id, tbl, row) VALUES (?1, ?2, ?3)",
                crate::storage::params![epoch, table, row.0.as_bytes().to_vec()],
            )
            .await
            .map_err(storage)?;
        }
        Ok(())
    }

    /// The `_clock`s of the versions in row `row`'s history that a truncation
    /// kept, the oldest accepted one and any of truncations, if they have
    /// long values with edits that the row's current version does not have
    /// too: with those, the authority did not store them fresh.
    async fn kept_versions(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<Vec<i64>, Error> {
        const TRUNCATED: i64 = STATE_HISTORY_DROPPED | STATE_NO_CONTENT;
        let columns = self.chunked_columns(table);
        if columns.is_empty() {
            return Ok(Vec::new());
        }
        let history = quote(&format!("{table}__h"));
        let edits: Vec<String> = columns
            .iter()
            .map(|column| {
                let name = quote(column);
                format!(
                    "(typeof(h.{name}) = 'integer' AND h.{name} % {span} > 0 AND NOT \
                     (typeof(c.{name}) = 'integer' AND c.{name} / {span} = h.{name} / {span} \
                     AND c.{name} >= h.{name}))",
                    span = row_history::CELL_SPAN
                )
            })
            .collect();
        let mut statement = self
            .conn
            .prepare(
                &format!(
                    "SELECT h._clock FROM {history} h JOIN {current} c \
                     ON c.id = h.id AND c._branch = h._branch \
                     WHERE h.id = ?1 AND h._branch = ?2 AND h._writer = X'' \
                     AND (h._state & {TRUNCATED} = {TRUNCATED} OR h._clock = \
                       (SELECT min(_clock) FROM {history} WHERE id = ?1 \
                         AND _branch = ?2 AND _writer = X'' AND _clock >= 0)) \
                     AND h._clock BETWEEN 0 AND ?3 - 1 AND ({edits})",
                    current = quote(table),
                    edits = edits.join(" OR ")
                ),
                true,
            )
            .map_err(storage)?;
        statement
            .query_map(
                crate::storage::params![row.0.as_bytes().to_vec(), key, band_start(PENDING)],
                |r| r.get::<_, i64>(0),
            )
            .await
            .map_err(storage)?
            .collect::<_>()
            .await
            .map_err(storage)
    }

    /// Do the next part of what is queued, some milliseconds long. Returns
    /// whether a tick should follow for more. A failure is logged, and the
    /// work waits for the next change that queues some, or the next open.
    pub(crate) async fn tidy_step(&self) -> bool {
        if self.client().is_none() || !self.conn.is_autocommit() {
            return false;
        }
        let queued = self.tidy.borrow().queued;
        let step = async {
            if queued.is_none() {
                let stored =
                    crate::schema_objects::has_table(&self.conn, "_jazz_lv_tidy_epoch").await?;
                self.tidy.borrow_mut().queued = Some(stored);
            }
            if self.tidy.borrow().queued != Some(true) {
                return Ok(false);
            }
            if let Some(more) = self.tidy_rows().await? {
                return Ok(more);
            }
            self.tidy_epochs().await
        };
        match step.await {
            Ok(more) => more,
            Err(error) => {
                self.tidy.borrow_mut().queued = Some(false);
                tracing::warn!(
                    target: "jazz::sync",
                    %error,
                    "could not store a truncated row's values fresh; it is tried again later"
                );
                false
            }
        }
    }

    /// The next queued rows. `None` once there are none; else whether more
    /// can go on without waiting.
    async fn tidy_rows(&self) -> Result<Option<bool>, Error> {
        let queued: Vec<(String, Vec<u8>, Vec<u8>)> = {
            let mut statement = self
                .conn
                .prepare("SELECT tbl, id, key FROM _jazz_lv_tidy_row LIMIT ?1", true)
                .map_err(storage)?;
            statement
                .query_map([ROWS_PER_TICK], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .await
                .map_err(storage)?
                .collect::<_>()
                .await
                .map_err(storage)?
        };
        if queued.is_empty() {
            return Ok(None);
        }
        let (mut bytes, mut done) = (0, false);
        for (table, id, key) in queued {
            if bytes >= BYTES_PER_TICK {
                break;
            }
            let Ok(id) = <[u8; 16]>::try_from(id.as_slice()) else {
                continue;
            };
            let at = (table, RowUuid::from_bytes(id), key);
            let conn = self.conn.clone();
            let stored = conn
                .db_scope("w", async || self.store_fresh(&at, false).await)
                .await;
            match stored {
                Ok(size) => {
                    bytes += size;
                    done = true;
                }
                Err(error) if crate::large::is_missing(&error) => {
                    // Asked for from upstream. A tab's or own unsent edits
                    // may need the version: then it waits, else it goes.
                    let needed = !self.sessions.borrow().is_empty() || self.pending_on_row(&at);
                    let waited = {
                        let tidy = &mut *self.tidy.borrow_mut();
                        let waited = tidy.waited.entry(at.clone()).or_default();
                        *waited += 1;
                        *waited
                    };
                    if needed && waited < FETCH_TICKS {
                        continue;
                    }
                    conn.db_scope("w", async || self.store_fresh(&at, !needed).await)
                        .await
                        .or_else(|error| {
                            if crate::large::is_missing(&error) {
                                Ok(0)
                            } else {
                                Err(error)
                            }
                        })?;
                    if needed {
                        self.dequeue(&at).await?;
                    }
                    done = true;
                }
                Err(error) => return Err(error),
            }
            self.tidy.borrow_mut().waited.remove(&at);
        }
        Ok(Some(done))
    }

    async fn dequeue(&self, (table, row, key): &Key) -> Result<(), Error> {
        self.exec(
            "DELETE FROM _jazz_lv_tidy_row WHERE tbl = ?1 AND id = ?2 AND key = ?3",
            crate::storage::params![table.clone(), row.0.as_bytes().to_vec(), key.clone()],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// Store the long values of the versions kept of a queued row fresh, or
    /// `forget` those versions. The epochs they name were queued with the row.
    async fn store_fresh(&self, at: &Key, forget: bool) -> Result<u64, Error> {
        let (stored, row, key) = at;
        self.dequeue(at).await?;
        let Some(table) = self.physical().tables.get(stored).cloned() else {
            return Ok(0);
        };
        let mut bytes = 0;
        for clock in self.kept_versions(stored, *row, key).await? {
            if !forget {
                bytes += self
                    .consolidate_cells(&table, *row, key, Some(clock))
                    .await?;
                continue;
            }
            self.exec(
                &format!(
                    "DELETE FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock = ?3 \
                     AND _writer = X''",
                    quote(&format!("{stored}__h"))
                ),
                crate::storage::params![row.0.as_bytes().to_vec(), key.clone(), clock],
            )
            .await
            .map_err(storage)?;
            self.note_removal(stored);
        }
        Ok(bytes)
    }

    /// Trim the queued epochs. Returns whether more can go on at once.
    async fn tidy_epochs(&self) -> Result<bool, Error> {
        if let Some((epochs, mut work)) = self.tidy_search() {
            if work.searching() {
                self.search_holders(&mut work).await?;
                self.tidy.borrow_mut().search = Some((epochs, work));
                return Ok(true);
            }
            return self.trim_queued(epochs, work, true).await;
        }
        let disturbed = self.tidy.borrow().disturbed;
        if disturbed.is_some() {
            let now = self.conn.total_changes().await.ok();
            let quiet = now == disturbed;
            self.tidy.borrow_mut().disturbed = now.filter(|_| !quiet);
            if !quiet {
                return Ok(true);
            }
        }
        let queued: Vec<(i64, String, Vec<u8>)> = {
            let mut statement = self
                .conn
                .prepare("SELECT id, tbl, row FROM _jazz_lv_tidy_epoch", true)
                .map_err(storage)?;
            statement
                .query_map(crate::storage::params![], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })
                .await
                .map_err(storage)?
                .collect::<_>()
                .await
                .map_err(storage)?
        };
        if queued.is_empty() {
            self.tidy.borrow_mut().queued = Some(false);
            return Ok(false);
        }
        let mut held = std::mem::take(&mut self.tidy.borrow_mut().held);
        held.retain(|_, row| self.has_unsent(row));
        let mut work = RowRemoval::new(Removal::Truncate, "", &[]);
        let mut epochs = BTreeSet::new();
        for (epoch, table, row) in queued {
            let Ok(row) = <[u8; 16]>::try_from(row.as_slice()) else {
                continue;
            };
            let from = (table, RowUuid::from_bytes(row));
            if held.contains_key(&epoch) {
                continue;
            }
            if self.has_unsent(&from) && self.ends_in(epoch, &from).await? {
                held.insert(epoch, from);
                continue;
            }
            epochs.insert(epoch);
            work.found(from.0, from.1);
        }
        self.tidy.borrow_mut().held = held;
        if epochs.is_empty() {
            return Ok(false);
        }
        // Often no other row names them.
        self.trim_queued(epochs, work, false).await
    }

    fn tidy_search(&self) -> Option<(BTreeSet<i64>, RowRemoval)> {
        self.tidy.borrow_mut().search.take()
    }

    /// Trim `epochs`, whose cells `work` found, or search for the rest.
    /// `searched`: `work` did that already.
    async fn trim_queued(
        &self,
        epochs: BTreeSet<i64>,
        mut work: RowRemoval,
        searched: bool,
    ) -> Result<bool, Error> {
        let conn = self.conn.clone();
        let mut unaccounted = false;
        let trimmed = conn
            .db_scope("w", async || {
                let trimmed = self
                    .trim_epochs(epochs.clone(), &mut work, &mut unaccounted)
                    .await?;
                let held = self.named_by_unsent(&epochs, &work).await?;
                for epoch in epochs.iter().filter(|epoch| !held.contains_key(*epoch)) {
                    self.exec(
                        "DELETE FROM _jazz_lv_tidy_epoch WHERE id = ?1",
                        crate::storage::params![*epoch],
                    )
                    .await
                    .map_err(storage)?;
                }
                Ok::<_, Error>((trimmed, held))
            })
            .await;
        match trimmed {
            Ok((trimmed, held)) => {
                self.chunks.trimmed(&trimmed);
                self.tidy.borrow_mut().held.extend(held);
                Ok(true)
            }
            Err(error) if unaccounted => {
                if searched {
                    let now = self.conn.total_changes().await.ok();
                    if now.is_none() || !work.disturbed(now) {
                        return Err(error);
                    }
                    self.tidy.borrow_mut().disturbed = now;
                    return Ok(true);
                }
                work.search_for(&epochs);
                self.begin_search(&mut work).await;
                self.tidy.borrow_mut().search = Some((epochs, work));
                Ok(true)
            }
            Err(error) => Err(error),
        }
    }
}
