//! Removing what a row's history holds, as admin operations of the global
//! authority (SPEC 4 §4.10, §4.11):
//!
//! - **truncating** a row's history ([`Db::truncate_history`]) keeps its
//!   current content and drops every older version;
//! - **erasing** a row ([`Db::erase_rows`]) drops every version of it and
//!   leaves a contentless tombstone that is never written again.
//!
//! Both are writes: each row gets a new version at the operation's own
//! position, so the change reaches every replica the way any write does
//! (live reads, resumed reads, relays), and nothing else has to remember
//! it. The version's `_state` says what happened:
//!
//! - [`STATE_HISTORY_DROPPED`] on a truncation's version, carried to every
//!   later version of the row: a write whose base or chain starts at a
//!   version the store no longer holds is then refused with
//!   [`Reason::BaseTruncated`] where it would merge over that version
//!   ([`Store::refuse_truncated_bases`]);
//! - [`STATE_PURGED`] on an erasure's tombstone: every later write,
//!   restore or re-insert of the row is refused with [`Reason::RowErased`]
//!   (`Store::existing_state` reads it with the row's other state).
//!
//! Reads at a past cut omit what was removed: the versions are gone.

use super::*;
use crate::db::sync::large_delta::{self, EarlierForm};
use crate::db::sync::{Built, WireBase, WireOp};
use jazz_types::large_values::{
    ConsolidationContinuation, LargeValueRef, NodeRef, epoch::EPOCH_CELL_SPAN,
};

pub(crate) const CELL_SPAN: i64 = EPOCH_CELL_SPAN;

/// The most earlier forms of a value kept for replicas' next edits: one is
/// added by each truncation whose value was edited since the one before.
const EARLIER_FORMS: usize = 16;

/// The value bytes one [`Db::removal_step`] rewrites before it stops:
/// some tens of milliseconds of work.
const STEP_BYTES: u64 = 2 * 1024 * 1024;

/// The size up to which a truncation reads a value whole and chunks it
/// anew. A larger one has only its edits worked in, to bound the memory.
const CHUNKED_ANEW_BYTES: u64 = 8 * 1024 * 1024;

/// The rows one [`Db::removal_step`] looks through for values that share an
/// epoch with the rows removed.
const SEARCH_ROWS: usize = 10_000;

/// The most rows its last step reads again. With more, it goes by what the
/// search counted, if no row that names the epoch was written meanwhile.
const HOLDERS: usize = 1_000;

/// How often a removal looks for them again because they changed meanwhile.
const SEARCHES: u32 = 5;

/// A truncation or erasure under way ([`Db::truncation`], [`Db::erasure`]).
/// It changes nothing readers see until its last [`Db::removal_step`],
/// which removes everything in one transaction; dropped before that, it
/// removed nothing, and the same call starts over.
pub struct RowRemoval {
    removal: Removal,
    table: String,
    /// The stored table's name, once prepared.
    stored: String,
    ids: Vec<RowUuid>,
    /// How many of `ids` are prepared.
    prepared: usize,
    /// Whether a row waits for its chunks to be fetched.
    fetching: bool,
    /// How many cells of each epoch with edits the prepared rows hold.
    named: BTreeMap<i64, i64>,
    /// The epochs other rows may share, and the rows (by stored table)
    /// found to name one. Found rows are only where to look: the last step
    /// checks that they account for every cell.
    shared: BTreeSet<i64>,
    holders: BTreeSet<(String, RowUuid)>,
    /// What the search counted: for each of those epochs, how many cells of
    /// rows not in `ids` name it, and the most edits one of them applies.
    counted: BTreeMap<i64, (i64, i64)>,
    /// Every write since the search began has a position above this one.
    since: i64,
    /// The connection's count of changed rows then.
    changes: Option<u64>,
    /// Where the search is: the table it reads next, after which row.
    search: Option<(usize, After)>,
    searches: u32,
}

/// How far a search is into a table: a current table goes by `rid`, its
/// order on disk, and a history table by its key's `id`.
#[derive(Clone)]
enum After {
    Start,
    Rid(i64),
    Id(Vec<u8>),
}

impl After {
    fn sql(self) -> Sql {
        match self {
            After::Start => Sql::Null,
            After::Rid(rid) => Sql::Integer(rid),
            After::Id(id) => Sql::Blob(id),
        }
    }
}

/// What a finished [`RowRemoval`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Removed {
    pub at: u64,
    pub rows: Vec<RowUuid>,
    pub versions_deleted: u64,
}

/// What [`Db::truncate_history`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryTruncation {
    /// The position of the new versions, or the authority's current position
    /// if the call wrote none.
    pub at: u64,
    /// The rows truncated: those of `ids` the table holds on some branch.
    pub rows: Vec<RowUuid>,
    /// Superseded versions deleted, over every row and branch.
    pub versions_deleted: u64,
}

/// What [`Db::erase_rows`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowErasure {
    /// The position of each erased row's tombstone.
    pub at: u64,
    /// The rows erased: those of `ids` the table holds and had not erased.
    pub rows: Vec<RowUuid>,
    /// Versions deleted, over every row and branch, its merge rows
    /// included; the tombstones replace the current versions.
    pub versions_deleted: u64,
}

/// A write built on a version a history truncation removed.
fn base_truncated(table: &str, row: RowUuid, seq: u64) -> Error {
    Error::with_reason(
        ErrorCode::WriteRejected,
        Reason::BaseTruncated,
        format!(
            "the write to row {} of `{table}` was built on version {seq}, which a history \
             truncation removed: its text merge or chunked edit has no base to apply over",
            row.0
        ),
    )
}

/// A row's chunks are being fetched: the same call finds them later.
fn chunks_wanted() -> Error {
    Error::with_reason(
        ErrorCode::Storage,
        Reason::MissingChunks,
        "long values of the rows are being read from the chunk store: retry".to_owned(),
    )
}

/// A write that puts back a chunk only versions or edits a truncation
/// removed still held.
pub(crate) fn chunk_truncated(column: &str) -> Error {
    Error::with_reason(
        ErrorCode::WriteRejected,
        Reason::BaseTruncated,
        format!(
            "`{column}`: the write reuses part of an earlier value, which a history truncation \
             removed"
        ),
    )
}

/// A write, restore or re-insert of an erased row.
pub(crate) fn row_erased(table: &str, row: RowUuid) -> Error {
    Error::with_reason(
        ErrorCode::WriteRejected,
        Reason::RowErased,
        format!(
            "row {} of `{table}` was erased: it is never written again",
            row.0
        ),
    )
}

/// Which of the two operations a call makes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Removal {
    Truncate,
    Erase,
}

impl Removal {
    fn verb(self) -> &'static str {
        match self {
            Removal::Truncate => "truncating the history of",
            Removal::Erase => "erasing rows of",
        }
    }
}

impl From<Removed> for HistoryTruncation {
    fn from(removed: Removed) -> Self {
        HistoryTruncation {
            at: removed.at,
            rows: removed.rows,
            versions_deleted: removed.versions_deleted,
        }
    }
}

impl From<Removed> for RowErasure {
    fn from(removed: Removed) -> Self {
        RowErasure {
            at: removed.at,
            rows: removed.rows,
            versions_deleted: removed.versions_deleted,
        }
    }
}

impl RowRemoval {
    pub(crate) fn new(removal: Removal, table: &str, ids: &[RowUuid]) -> Self {
        RowRemoval {
            removal,
            table: table.to_owned(),
            stored: String::new(),
            ids: ids.to_vec(),
            prepared: 0,
            fetching: false,
            named: BTreeMap::new(),
            shared: BTreeSet::new(),
            holders: BTreeSet::new(),
            counted: BTreeMap::new(),
            since: 0,
            changes: None,
            search: None,
            searches: 0,
        }
    }

    /// Row `row` of stored table `table` may name an epoch to trim.
    pub(crate) fn found(&mut self, table: String, row: RowUuid) {
        self.holders.insert((table, row));
    }

    /// Whether the search found too many rows to read again.
    pub(crate) fn counts_only(&self) -> bool {
        self.holders.len() > HOLDERS
    }

    pub(crate) fn found_rows(&self) -> impl Iterator<Item = &(String, RowUuid)> {
        self.holders.iter()
    }

    /// Look for the rows that name one of `epochs`.
    pub(crate) fn search_for(&mut self, epochs: &BTreeSet<i64>) {
        self.shared.extend(epochs);
    }

    pub(crate) fn searching(&self) -> bool {
        self.search.is_some()
    }

    /// Whether rows changed since the search began, at `now` as the
    /// connection counts them.
    pub(crate) fn disturbed(&self, now: Option<u64>) -> bool {
        self.changes != now
    }

    /// Whether this removes the same rows the same way as `other`.
    pub fn same_as(&self, other: &RowRemoval) -> bool {
        self.removal == other.removal && self.table == other.table && self.ids == other.ids
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Truncate the history of rows `ids` of table `table` (this handle's
    /// name for it), on every branch: each row gets a new version at this
    /// call's position, with the content it has now and no content of its
    /// own (`STATE_NO_CONTENT`), marked [`STATE_HISTORY_DROPPED`]. The
    /// version it supersedes stays, as the base of writes made over it;
    /// every older version is deleted, with the large-value chunks only
    /// those versions referenced (reclaimed by their refcounts, SPEC 19).
    /// Repeating the truncation before another write leaves it in place, or
    /// supersedes it if there are values left to store fresh. The base stays
    /// then, and the truncation's version with it.
    ///
    /// Chunked values kept as edits over a tree are stored as trees without
    /// edits, in the current version and its base. Replicas may hold the
    /// values as they were; their next edits still apply
    /// ([`Store::earlier_forms`]). A write that reuses a chunk only removed
    /// versions held is refused with [`Reason::BaseTruncated`]. A row whose
    /// values a repeated truncation rewrites gets another version then.
    ///
    /// Ids the table does not hold are skipped. All rows go in one
    /// transaction.
    ///
    /// Only the global authority truncates.
    ///
    /// # Errors
    ///
    /// - `Protocol` on a store that is not the authority;
    /// - `Schema` for an unknown table, a system table, or one that is not
    ///   supported yet: one with encrypted text-merge columns, whose current
    ///   cells may derive from merge inputs kept in history, or one with
    ///   `branchBy`, whose branch views read frozen bases from history;
    /// - `Backpressure` while a cross-shard commit holds one of the rows,
    ///   or one of them changed since sessions were last sent changes, or
    ///   rows sharing a long value with one keep changing: retry later.
    pub async fn truncate_history(
        &self,
        table: &str,
        ids: &[RowUuid],
    ) -> Result<HistoryTruncation, Error> {
        self.finish_removal(self.truncation(table, ids))
            .await
            .map(Into::into)
    }

    /// [`Self::truncate_history`], to run by [`Self::removal_step`].
    pub fn truncation(&self, table: &str, ids: &[RowUuid]) -> RowRemoval {
        RowRemoval::new(Removal::Truncate, table, ids)
    }

    /// [`Self::erase_rows`], to run by [`Self::removal_step`].
    pub fn erasure(&self, table: &str, ids: &[RowUuid]) -> RowRemoval {
        RowRemoval::new(Removal::Erase, table, ids)
    }

    async fn finish_removal(&self, mut work: RowRemoval) -> Result<Removed, Error> {
        loop {
            if let Some(removed) = self.removal_step(&mut work).await? {
                return Ok(removed);
            }
        }
    }

    /// The next part of `work`, some tens of milliseconds long, so that a
    /// host can serve other sessions in between; what it did once it is
    /// finished. The parts, in order:
    ///
    /// 1. A truncation rewrites long values stored as edits over a tree as
    ///    trees without edits, each row in its own transaction. No row
    ///    changes what it holds.
    /// 2. If other rows share an epoch with the ones removed (rows given
    ///    the same long value do), every table that may name it is searched
    ///    for them, some rows at a time: no index leads from an epoch to
    ///    its cells, and the last part has to know them all.
    /// 3. One transaction removes everything, unless a cell of a shared
    ///    epoch is in no row found: then the search starts over.
    ///
    /// With [`Self::deferring_chunk_fetches`] it fails with the
    /// missing-chunks error while chunks are fetched; the same `work` goes
    /// on afterwards.
    pub async fn removal_step(&self, work: &mut RowRemoval) -> Result<Option<Removed>, Error> {
        let declared = self.removal_table(work.removal, &work.table)?;
        work.stored.clone_from(&declared.stored);
        let inner = self.inner.without_overlay();
        let mut rewritten = 0;
        while let Some(id) = work.ids.get(work.prepared).copied() {
            if rewritten >= STEP_BYTES {
                return Ok(None);
            }
            let row = self
                .fetching(&[], async || {
                    inner.refuse_held(&[*id.0.as_bytes()])?;
                    let mut bytes = 0;
                    // A row that would then no longer name a shared epoch is
                    // rewritten with the rest instead.
                    if work.removal == Removal::Truncate
                        && !inner.would_leave_epoch(&declared, id).await?
                    {
                        let conn = inner.conn.clone();
                        bytes = conn
                            .db_scope("w", async || {
                                let mut bytes = 0;
                                for key in inner.branch_keys(&declared.stored, id).await? {
                                    bytes +=
                                        inner.consolidate_cells(&declared, id, &key, None).await?;
                                }
                                Ok::<_, Error>(bytes)
                            })
                            .await?;
                    }
                    let named = inner.epochs_of(&declared.stored, id).await?;
                    Ok::<_, Error>((bytes, named))
                })
                .await;
            match row {
                Ok((bytes, named)) => {
                    // At least a little for a row that needed nothing.
                    rewritten += bytes.max(1024);
                    for (epoch, (cells, _)) in named {
                        *work.named.entry(epoch).or_default() += cells;
                    }
                }
                Err(error) if crate::large::is_missing(&error) => work.fetching = true,
                Err(error) => return Err(error),
            }
            work.prepared += 1;
        }
        if std::mem::take(&mut work.fetching) {
            // Rows already rewritten are quick the next time.
            work.prepared = 0;
            work.named.clear();
            return Err(chunks_wanted());
        }
        if !work.named.is_empty() {
            let _operation = self.write_operation().await;
            for (epoch, cells) in std::mem::take(&mut work.named) {
                if inner
                    .epoch_state(epoch)
                    .await?
                    .is_some_and(|(refs, _)| refs > cells)
                {
                    work.shared.insert(epoch);
                }
            }
            if !work.shared.is_empty() {
                inner.begin_search(work).await;
                return Ok(None);
            }
        }
        if work.search.is_some() {
            let _operation = self.write_operation().await;
            inner.search_holders(work).await?;
            return Ok(None);
        }
        // A row edited since is rewritten with the rest.
        let removed = self
            .fetching(&[], async || self.run_history_removal(work).await)
            .await?;
        if removed.is_none() {
            work.searches += 1;
            if work.searches >= SEARCHES {
                return Err(Error::new(
                    ErrorCode::Backpressure,
                    format!(
                        "rows sharing long values with rows of `{}` keep changing: nothing was \
                         removed, retry later",
                        work.table
                    ),
                ));
            }
            inner.begin_search(work).await;
        }
        Ok(removed)
    }

    /// Erase rows `ids` of table `table` (this handle's name for it), on
    /// every branch: every version of each row is deleted, with the
    /// large-value chunks only they referenced, and its current version
    /// is replaced by a tombstone at this call's position whose cells are
    /// all NULL, marked [`STATE_PURGED`]. The row is never written again:
    /// an update, delete, restore or insert of its id is refused with
    /// [`Reason::RowErased`]. A row of a table with encrypted text-merge
    /// columns takes its merge rows (marks, copies and resolutions) with
    /// it. Ids the table does not hold, or erased already, are skipped.
    /// All rows go in one transaction.
    ///
    /// Only the global authority erases.
    ///
    /// # Errors
    ///
    /// - `Protocol` on a store that is not the authority;
    /// - `Schema` for an unknown table, a system table, or one with
    ///   `branchBy` (not supported yet: its branch views read frozen bases
    ///   from history);
    /// - `Backpressure` while a cross-shard commit holds one of the rows,
    ///   or one of them changed since sessions were last sent changes:
    ///   retry later.
    pub async fn erase_rows(&self, table: &str, ids: &[RowUuid]) -> Result<RowErasure, Error> {
        self.finish_removal(self.erasure(table, ids))
            .await
            .map(Into::into)
    }

    /// Table `table`, if this store may remove its rows' history.
    fn removal_table(&self, removal: Removal, table: &str) -> Result<Table, Error> {
        let inner = self.inner.without_overlay();
        if !inner.authority.get() {
            return Err(Error::new(
                ErrorCode::Protocol,
                format!("only the authority is {} a table", removal.verb()),
            ));
        }
        let schema = self.execution_schema(&inner.owner());
        if table.starts_with("__") || table.starts_with("_jazz") {
            return Err(unsupported(format!(
                "{} system table `{table}`",
                removal.verb()
            )));
        }
        let declared = schema
            .table(table)
            .map_err(|_| Error::new(ErrorCode::Schema, format!("unknown table `{table}`")))?
            .clone();
        // A branch view over a frozen base reads the base's row as it was
        // at the cut, from history (SPEC 11 §11.3).
        if !declared.branch_by.is_empty() {
            return Err(unsupported(format!(
                "{} table `{table}`, whose `branchBy` views read frozen bases from history",
                removal.verb()
            )));
        }
        // A current encrypted text cell may derive from marks whose inputs
        // are versions in history (E2EE core hooks, H12): truncating them
        // could leave it unopenable. An erasure removes the marks too.
        if removal == Removal::Truncate
            && let Some(column) = declared
                .columns
                .iter()
                .find(|column| super::text_marks::sealed_text(column))
        {
            return Err(unsupported(format!(
                "truncating the history of table `{table}`, whose encrypted text column `{}` \
                 merges over versions kept in history",
                column.name
            )));
        }
        Ok(declared)
    }

    /// Validate and apply a batch of row history changes in one authority
    /// transaction, or nothing (`None`) when an epoch the rows share is
    /// named by a cell of no row in `work.holders`: it is then in
    /// `work.shared`. The caller holds the write lease.
    async fn run_history_removal(&self, work: &mut RowRemoval) -> Result<Option<Removed>, Error> {
        let (removal, table) = (work.removal, work.table.clone());
        let (table, ids) = (table.as_str(), work.ids.clone());
        let inner = self.inner.without_overlay();
        let declared = self.removal_table(removal, table)?;
        let stored = declared.stored.clone();
        let rows: Vec<[u8; 16]> = ids.iter().map(|id| *id.0.as_bytes()).collect();
        inner.refuse_held(&rows)?;
        // Fanout to sessions, at the next tick, reads the version a write
        // superseded: wait until it has gone out.
        let pending = |changes: &[(String, RowUuid, Vec<u8>)]| {
            changes
                .iter()
                .any(|(changed, row, _)| *changed == stored && rows.contains(row.0.as_bytes()))
        };
        if pending(&inner.changed.borrow()) || pending(&inner.since_tick.borrow()) {
            return Err(Error::new(
                ErrorCode::Backpressure,
                format!(
                    "a row of `{table}` changed since sessions were last sent changes: retry \
                     after the next tick"
                ),
            ));
        }
        let seq = inner.fresh_seq();
        let mark = inner.changed.borrow().len();
        inner.cover_commit_seq().await?;
        let conn = inner.conn.clone();
        let mut unaccounted = false;
        let removed = conn
            .db_scope("w", async || {
                let mut removed = Removed {
                    at: seq,
                    rows: Vec::new(),
                    versions_deleted: 0,
                };
                let mut epochs = BTreeSet::new();
                for id in &ids {
                    let keys = inner.branch_keys(&stored, *id).await?;
                    epochs.extend(inner.epochs_of(&declared.stored, *id).await?.into_keys());
                    let mut any = false;
                    for key in keys {
                        let deleted = match removal {
                            Removal::Truncate => {
                                inner.truncate_version(&declared, *id, &key, seq).await?
                            }
                            Removal::Erase => {
                                inner.erase_version(&declared, *id, &key, seq).await?
                            }
                        };
                        if let Some(deleted) = deleted {
                            removed.versions_deleted += deleted;
                            any = true;
                        }
                    }
                    if any {
                        removed.rows.push(*id);
                    }
                }
                let trimmed = inner.trim_epochs(epochs, work, &mut unaccounted).await?;
                Ok::<_, Error>((removed, trimmed))
            })
            .await;
        match removed {
            Ok((mut removed, trimmed)) => {
                if inner.changed.borrow().len() > mark {
                    inner.seq.set(inner.seq.get().max(seq));
                } else if removal == Removal::Truncate {
                    removed.at = inner.seq.get();
                }
                inner.chunks.trimmed(&trimmed);
                self.notify().await;
                Ok(Some(removed))
            }
            Err(error) => {
                inner.changed.borrow_mut().truncate(mark);
                if unaccounted {
                    return Ok(None);
                }
                Err(error)
            }
        }
    }
}

/// The table that holds a row's current version, or its history if `past`
/// is the `_clock` of an accepted version there, and the condition that
/// picks the version.
fn version_at(table: &Table, past: Option<i64>) -> (String, String) {
    match past {
        None => (quote(&table.stored), String::new()),
        Some(clock) => (
            quote(&format!("{}__h", table.stored)),
            format!(" AND _writer = X'' AND _clock = {clock}"),
        ),
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// The branch keys stored table `stored` holds row `row` on.
    async fn branch_keys(&self, stored: &str, row: RowUuid) -> Result<Vec<Vec<u8>>, Error> {
        let sql = format!("SELECT _branch FROM {} WHERE id = ?1", quote(stored));
        let mut statement = self.conn.prepare(&sql, true).map_err(storage)?;
        statement
            .query_map([row.0.as_bytes().to_vec()], |r| r.get(0))
            .await
            .map_err(storage)?
            .collect::<_>()
            .await
            .map_err(storage)
    }

    /// The `_clock` and `_state` of row `row`'s current version on `key`.
    async fn current_state(
        &self,
        stored: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<Option<(i64, i64)>, Error> {
        self.conn
            .cached_row(
                &format!(
                    "SELECT _clock, _state FROM {} WHERE id = ?1 AND _branch = ?2",
                    quote(stored)
                ),
                crate::storage::params![row.0.as_bytes().to_vec(), key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .await
            .optional()
            .map_err(storage)
    }

    /// The columns of stored table `stored` that may hold chunked values.
    pub(crate) fn chunked_columns(&self, stored: &str) -> Vec<String> {
        self.physical()
            .tables
            .get(stored)
            .map_or(Vec::new(), |table| {
                table
                    .stored()
                    .filter(|column| crate::large::large_capable(column))
                    .map(|column| column.stored.clone())
                    .collect()
            })
    }

    /// The chunked cells of row `row`'s current version on `key`, or of the
    /// accepted version at `_clock` `past` in its history, that apply edits:
    /// each one's stored column and cell. Edits later in their epochs
    /// are dropped by [`Self::trim_epochs`].
    async fn edited_cells(
        &self,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        past: Option<i64>,
    ) -> Result<Vec<(String, i64)>, Error> {
        let (from, at) = version_at(table, past);
        let mut edited = Vec::new();
        for column in self.chunked_columns(&table.stored) {
            let name = quote(&column);
            let cell: Option<i64> = self
                .conn
                .cached_row(
                    &format!(
                        "SELECT CASE typeof({name}) WHEN 'integer' THEN \
                         nullif({name} % {EPOCH_CELL_SPAN}, 0) + \
                         {name} / {EPOCH_CELL_SPAN} * {EPOCH_CELL_SPAN} END \
                         FROM {from} WHERE id = ?1 AND _branch = ?2{at}"
                    ),
                    crate::storage::params![row.0.as_bytes().to_vec(), key],
                    |r| r.get(0),
                )
                .await
                .map_err(storage)?;
            if let Some(cell) = cell {
                edited.push((column, cell));
            }
        }
        Ok(edited)
    }

    /// `value`, stored with edits, as a cell without any: they are worked
    /// into a new tree.
    pub(crate) async fn consolidated_cell(
        &self,
        value: &LargeValueRef,
    ) -> Result<(i64, NodeRef), Error> {
        // Chunked as a new value is, the tree holds every chunk a replica
        // finds unchanged in its own copy, and may leave out of a write. An
        // edit worked into a tree can leave other chunks around it.
        let prepared = if value.byte_length <= CHUNKED_ANEW_BYTES {
            let bytes = self.chunks.value_bytes(value).await?;
            jazz_types::large_values::prepare(value.kind, &bytes).map_err(crate::large::corrupt)?
        } else {
            let mut continuation =
                ConsolidationContinuation::new(value.clone()).map_err(crate::large::corrupt)?;
            loop {
                if let Some(prepared) = self.chunks.run(|inputs| continuation.step(inputs)).await? {
                    break prepared;
                }
            }
        };
        for chunk in &prepared.staged_chunks {
            crate::large::store_chunk(&self.conn, &self.chunks, true, chunk).await?;
        }
        let cell = crate::large::intern(&self.conn, &self.chunks, &prepared.value_ref).await?;
        Ok((cell, prepared.value_ref.root))
    }

    /// Work the edits of row `row`'s chunked values on `key` into their
    /// trees, and note the forms replicas hold them in: their next edits
    /// still apply ([`Self::earlier_forms`]). `past` as for
    /// [`Self::edited_cells`]. Returns the size of the values rewritten.
    pub(crate) async fn consolidate_cells(
        &self,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        past: Option<i64>,
    ) -> Result<u64, Error> {
        let id = row.0.as_bytes().to_vec();
        let (from, at) = version_at(table, past);
        let mut bytes = 0;
        for (column, cell) in self.edited_cells(table, row, key, past).await? {
            let value = self.chunks.descriptor(cell).await?;
            bytes += value.byte_length;
            let count = value.edit_tail.len();
            let end = large_delta::last_end(&value).ok_or_else(|| {
                crate::large::corrupt(jazz_types::large_values::Error::MalformedScalar)
            })?;
            let mut forms = vec![EarlierForm { count, end }];
            // Forms from before an earlier truncation had these edits too.
            forms.extend(
                self.earlier_forms((&table.stored, row, key), &column, &value)
                    .await?
                    .into_iter()
                    .map(|form| EarlierForm {
                        count: form.count + count,
                        end,
                    }),
            );
            let (fresh, root) = self.consolidated_cell(&value).await?;
            self.exec(
                &format!(
                    "UPDATE {from} SET {} = ?1 WHERE id = ?2 AND _branch = ?3{at}",
                    quote(&column)
                ),
                crate::storage::params![fresh, id.clone(), key],
            )
            .await
            .map_err(storage)?;
            self.conn
                .execute_batch(crate::large::FORM_DDL)
                .await
                .map_err(storage)?;
            self.exec(
                "DELETE FROM _jazz_lv_form WHERE tbl = ?1 AND id = ?2 AND key = ?3 AND col = ?4",
                crate::storage::params![table.stored.clone(), id.clone(), key, column.clone()],
            )
            .await
            .map_err(storage)?;
            for form in forms.iter().take(EARLIER_FORMS) {
                self.exec(
                    "INSERT INTO _jazz_lv_form (tbl, id, key, col, count, root, last, last16) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    crate::storage::params![
                        table.stored.clone(),
                        id.clone(),
                        key,
                        column.clone(),
                        form.count as i64,
                        root.object_hash.0.to_vec(),
                        form.end.0 as i64,
                        form.end.1 as i64
                    ],
                )
                .await
                .map_err(storage)?;
            }
        }
        self.forget_current(&table.stored, row, key);
        Ok(bytes)
    }

    /// The references to epoch `id` and its edits, if both are above zero.
    pub(crate) async fn epoch_state(&self, id: i64) -> Result<Option<(i64, i64)>, Error> {
        self.conn
            .cached_row(
                "SELECT refs, count FROM _jazz_lv_epoch \
                 WHERE id = ?1 AND refs > 0 AND count > 0",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .await
            .optional()
            .map_err(storage)
    }

    /// Whether rewriting row `row`'s current version would leave an epoch
    /// that other rows share and no older version of this row names.
    async fn would_leave_epoch(&self, table: &Table, row: RowUuid) -> Result<bool, Error> {
        let history = format!("{}__h", table.stored);
        for (epoch, (cells, most)) in self.epochs_of(&table.stored, row).await? {
            if most == 0
                || self
                    .epoch_state(epoch)
                    .await?
                    .is_none_or(|(refs, _)| refs <= cells)
            {
                continue;
            }
            let mut held = false;
            for column in self.chunked_columns(&table.stored) {
                let name = quote(&column);
                held |= self
                    .conn
                    .cached_row(
                        &format!(
                            "SELECT EXISTS (SELECT 1 FROM {} WHERE id = ?1 \
                             AND typeof({name}) = 'integer' \
                             AND {name} / {EPOCH_CELL_SPAN} = ?2)",
                            quote(&history)
                        ),
                        crate::storage::params![row.0.as_bytes().to_vec(), epoch],
                        |r| r.get::<_, bool>(0),
                    )
                    .await
                    .map_err(storage)?;
            }
            if !held {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The epochs that row `row`'s versions in stored table `stored` name,
    /// on any branch: how many of its cells name each, and the most edits
    /// one of them applies.
    pub(crate) async fn epochs_of(
        &self,
        stored: &str,
        row: RowUuid,
    ) -> Result<BTreeMap<i64, (i64, i64)>, Error> {
        let mut epochs: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
        for table in [stored.to_owned(), format!("{stored}__h")] {
            for column in self.chunked_columns(stored) {
                let name = quote(&column);
                let mut statement = self
                    .conn
                    .prepare(
                        &format!(
                            "SELECT {name} / {EPOCH_CELL_SPAN}, count(*), \
                             max({name} % {EPOCH_CELL_SPAN}) FROM {} \
                             WHERE id = ?1 AND typeof({name}) = 'integer' GROUP BY 1",
                            quote(&table)
                        ),
                        true,
                    )
                    .map_err(storage)?;
                let found: Vec<(i64, i64, i64)> = statement
                    .query_map([row.0.as_bytes().to_vec()], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                    })
                    .await
                    .map_err(storage)?
                    .collect::<_>()
                    .await
                    .map_err(storage)?;
                for (epoch, cells, most) in found {
                    let entry = epochs.entry(epoch).or_default();
                    *entry = (entry.0 + cells, entry.1.max(most));
                }
            }
        }
        Ok(epochs)
    }

    pub(crate) async fn begin_search(&self, work: &mut RowRemoval) {
        work.changes = self.conn.total_changes().await.ok();
        work.search = Some((0, After::Start));
        work.holders.clear();
        work.counted.clear();
        // A part held for a cross-shard commit may still land at its hold.
        let held = self.shard.borrow().lowest_hold();
        work.since = held.map_or(self.seq.get(), |held| self.seq.get().min(held - 1)) as i64;
    }

    /// Look through the next [`SEARCH_ROWS`] rows for ones that name an
    /// epoch of `work.shared`.
    pub(crate) async fn search_holders(&self, work: &mut RowRemoval) -> Result<(), Error> {
        let Some((at, after)) = work.search.take() else {
            return Ok(());
        };
        let tables: Vec<String> = self.physical().tables.keys().cloned().collect();
        let Some(stored) = tables.get(at / 2) else {
            return Ok(());
        };
        let columns = self.chunked_columns(stored);
        let next = Some((at + 1, After::Start));
        if columns.is_empty() {
            work.search = next;
            return Ok(());
        }
        let current = at % 2 == 0;
        let (table, key) = if current {
            (quote(stored), "rid")
        } else {
            (quote(&format!("{stored}__h")), "id")
        };
        let after = match after {
            After::Start if current => After::sql(After::Rid(0)),
            After::Start => After::sql(After::Id(Vec::new())),
            after => After::sql(after),
        };
        // The rows removed are read once they are.
        let removed: BTreeSet<RowUuid> = if *stored == work.stored {
            work.ids.iter().copied().collect()
        } else {
            BTreeSet::new()
        };
        // The page ends with a row, whose versions stay together.
        let last: Option<After> = self
            .conn
            .cached_row(
                &format!(
                    "SELECT {key} FROM {table} WHERE {key} > ?1 ORDER BY {key} LIMIT 1 OFFSET ?2"
                ),
                crate::storage::params![after.clone(), SEARCH_ROWS as i64 - 1],
                |r| {
                    Ok(if current {
                        After::Rid(r.get(0)?)
                    } else {
                        After::Id(r.get(0)?)
                    })
                },
            )
            .await
            .optional()
            .map_err(storage)?;
        let to = if last.is_some() {
            format!("AND {key} <= ?2")
        } else {
            "AND ?2 IS NULL".to_owned()
        };
        let until = last.clone().map_or(Sql::Null, After::sql);
        for column in columns {
            let name = quote(&column);
            let mut statement = self
                .conn
                .prepare(
                    &format!(
                        "SELECT id, {name} / {EPOCH_CELL_SPAN}, {name} % {EPOCH_CELL_SPAN} \
                         FROM {table} \
                         WHERE {key} > ?1 {to} AND typeof({name}) = 'integer'"
                    ),
                    true,
                )
                .map_err(storage)?;
            let found: Vec<(Vec<u8>, i64, i64)> = statement
                .query_map(crate::storage::params![after.clone(), until.clone()], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })
                .await
                .map_err(storage)?
                .collect::<_>()
                .await
                .map_err(storage)?;
            for (id, epoch, edits) in found {
                if !work.shared.contains(&epoch) {
                    continue;
                }
                let Ok(id) = <[u8; 16]>::try_from(id.as_slice()) else {
                    continue;
                };
                let row = RowUuid::from_bytes(id);
                if removed.contains(&row) {
                    continue;
                }
                let entry = work.counted.entry(epoch).or_default();
                *entry = (entry.0 + 1, entry.1.max(edits));
                // One more than are read again says that there are more.
                if work.holders.len() <= HOLDERS {
                    work.holders.insert((stored.clone(), row));
                }
            }
        }
        work.search = last.map_or(next, |last| Some((at, last)));
        Ok(())
    }

    /// The rows with a current version above position `since`, in the tables
    /// that may hold chunked values.
    async fn written_since(&self, since: i64) -> Result<Vec<(String, RowUuid)>, Error> {
        let mut rows = Vec::new();
        for stored in self.physical().tables.keys() {
            if self.chunked_columns(stored).is_empty() {
                continue;
            }
            let mut statement = self
                .conn
                .prepare(
                    &format!("SELECT id FROM {} WHERE _clock > ?1", quote(stored)),
                    true,
                )
                .map_err(storage)?;
            let found: Vec<Vec<u8>> = statement
                .query_map([since], |r| r.get(0))
                .await
                .map_err(storage)?
                .collect::<_>()
                .await
                .map_err(storage)?;
            rows.extend(
                found
                    .iter()
                    .filter_map(|id| <[u8; 16]>::try_from(id.as_slice()).ok())
                    .map(|id| (stored.clone(), RowUuid::from_bytes(id))),
            );
        }
        Ok(rows)
    }

    /// Drop the edits no cell names any more from those of `epochs` that
    /// rows other than the ones just removed still use: a row given the
    /// same value shares its epoch.
    /// What those rows hold does not change. Returns the epochs trimmed,
    /// which the caller reports ([`crate::large::Chunks::trimmed`])
    /// once the transaction committed. Fails, `unaccounted` set, unless the
    /// search found every cell that names one.
    pub(crate) async fn trim_epochs(
        &self,
        epochs: BTreeSet<i64>,
        work: &mut RowRemoval,
        unaccounted: &mut bool,
    ) -> Result<Vec<crate::large::Trimmed>, Error> {
        let mut left: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
        for id in epochs {
            if let Some(state) = self.epoch_state(id).await? {
                left.insert(id, state);
            }
        }
        if left.is_empty() {
            return Ok(Vec::new());
        }
        let mut named: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
        let mut read: BTreeSet<(String, RowUuid)> = work
            .ids
            .iter()
            .map(|row| (work.stored.clone(), *row))
            .collect();
        if work.counts_only() {
            // A row that names one and was written since may have been
            // counted as it was. A cell that went leaves the count too high.
            // A replica takes in versions below its position: there no write
            // at all may have come in between.
            if !self.authority.get()
                && (work.changes.is_none() || work.disturbed(self.conn.total_changes().await.ok()))
            {
                *unaccounted = true;
            }
            let written = if self.authority.get() {
                self.written_since(work.since).await?
            } else {
                Vec::new()
            };
            for row in written {
                if !read.contains(&row)
                    && self
                        .epochs_of(&row.0, row.1)
                        .await?
                        .keys()
                        .any(|epoch| left.contains_key(epoch))
                {
                    *unaccounted = true;
                }
            }
            named.clone_from(&work.counted);
        } else {
            read.extend(work.holders.iter().cloned());
        }
        for (stored, row) in &read {
            for (epoch, (cells, most)) in self.epochs_of(stored, *row).await? {
                let entry = named.entry(epoch).or_default();
                *entry = (entry.0 + cells, entry.1.max(most));
            }
        }
        let mut trimmed = Vec::new();
        for (id, (refs, count)) in left {
            match named.get(&id) {
                Some(&(cells, most)) if cells == refs => {
                    if most < count {
                        trimmed.push(
                            crate::large::trim_epoch(&self.conn, &self.chunks, id, most as usize)
                                .await?,
                        );
                    }
                }
                _ => {
                    work.shared.insert(id);
                    *unaccounted = true;
                }
            }
        }
        if *unaccounted {
            return Err(Error::new(
                ErrorCode::Backpressure,
                "a row sharing a long value with a removed one is not accounted for",
            ));
        }
        Ok(trimmed)
    }

    /// Why an edit names version `seq` of row `row`, which its writer may
    /// not read or this store does not hold: `None` unless a truncation
    /// removed the version and the writer may read the row.
    pub(crate) async fn base_removed(
        &self,
        table: &Table,
        (row, key, seq): (RowUuid, &[u8], u64),
        readable: bool,
    ) -> Result<Option<Error>, Error> {
        if !readable
            || !self.authority.get()
            || self.holds_version(&table.stored, row, key, seq).await?
        {
            return Ok(None);
        }
        let dropped = self
            .current_state(&table.stored, row, key)
            .await?
            .is_some_and(|(at, state)| {
                state & STATE_HISTORY_DROPPED != 0 && sync::Pos::at(seq).t() < at
            });
        Ok(dropped.then(|| base_truncated(&table.name.to_string(), row, seq)))
    }

    /// Whether a truncation rewrote a chunked value of row `row` on `key`.
    pub(crate) async fn has_earlier_forms(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<bool, Error> {
        if !crate::large::has_forms(&self.conn).await? {
            return Ok(false);
        }
        self.conn
            .cached_row(
                "SELECT EXISTS (SELECT 1 FROM _jazz_lv_form \
                 WHERE tbl = ?1 AND id = ?2 AND key = ?3)",
                crate::storage::params![table.to_owned(), row.0.as_bytes().to_vec(), key],
                |r| r.get(0),
            )
            .await
            .map_err(storage)
    }

    /// Row `row` on `key` keeps no content: nor the forms of its values.
    pub(crate) async fn forget_forms(
        &self,
        stored: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<(), Error> {
        if crate::large::has_forms(&self.conn).await? {
            self.exec(
                "DELETE FROM _jazz_lv_form WHERE tbl = ?1 AND id = ?2 AND key = ?3",
                crate::storage::params![stored.to_owned(), row.0.as_bytes().to_vec(), key],
            )
            .await
            .map_err(storage)?;
        }
        Ok(())
    }

    /// The forms replicas may hold `value`'s tree in, from before a
    /// truncation worked their edits into it.
    pub(crate) async fn earlier_forms(
        &self,
        (table, row, key): (&str, RowUuid, &[u8]),
        column: &str,
        value: &LargeValueRef,
    ) -> Result<Vec<EarlierForm>, Error> {
        if !crate::large::has_forms(&self.conn).await? {
            return Ok(Vec::new());
        }
        let mut statement = self
            .conn
            .prepare(
                "SELECT count, last, last16 FROM _jazz_lv_form \
                 WHERE tbl = ?1 AND id = ?2 AND key = ?3 AND col = ?4 AND root = ?5 \
                 ORDER BY count",
                true,
            )
            .map_err(storage)?;
        let forms: Vec<(i64, i64, i64)> = statement
            .query_map(
                crate::storage::params![
                    table.to_owned(),
                    row.0.as_bytes().to_vec(),
                    key,
                    column.to_owned(),
                    value.root.object_hash.0.to_vec()
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .await
            .map_err(storage)?
            .collect::<_>()
            .await
            .map_err(storage)?;
        Ok(forms
            .into_iter()
            .map(|(count, last, last16)| EarlierForm {
                count: count as usize,
                end: (last as u64, last16 as u64),
            })
            .collect())
    }

    /// The oldest version of row `row` on `key` that a truncation keeps. It
    /// is `current`, or, if a truncation wrote that, the base it kept: the
    /// first version down from `current` with content of its own. Versions
    /// with the other deletion bit had other content, and end the way down.
    async fn truncation_base(
        &self,
        stored: &str,
        row: RowUuid,
        key: &[u8],
        (current, state): (i64, i64),
    ) -> Result<i64, Error> {
        const TRUNCATED: i64 = STATE_HISTORY_DROPPED | STATE_NO_CONTENT;
        if state & TRUNCATED != TRUNCATED {
            return Ok(current);
        }
        let history = quote(&format!("{stored}__h"));
        let id = row.0.as_bytes().to_vec();
        let older: Option<(i64, i64)> = self
            .conn
            .cached_row(
                &format!(
                    "SELECT _clock, _state FROM {history} WHERE id = ?1 AND _branch = ?2 \
                     AND _writer = X'' AND _clock BETWEEN 0 AND ?3 - 1 \
                     AND (_state & {TRUNCATED} <> {TRUNCATED} \
                       OR _state & {STATE_DELETED} <> ?4) \
                     ORDER BY _clock DESC LIMIT 1"
                ),
                crate::storage::params![id.clone(), key, current, state & STATE_DELETED],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .await
            .optional()
            .map_err(storage)?;
        let above = match older {
            Some((base, older)) if older & STATE_DELETED == state & STATE_DELETED => {
                return Ok(base);
            }
            Some((other, _)) => other,
            None => -1,
        };
        self.conn
            .cached_row(
                &format!(
                    "SELECT coalesce(min(_clock), ?4) FROM {history} \
                     WHERE id = ?1 AND _branch = ?2 AND _writer = X'' \
                     AND _clock > ?3 AND _clock < ?4"
                ),
                crate::storage::params![id, key, above, current],
                |r| r.get(0),
            )
            .await
            .map_err(storage)
    }

    /// Give row `row` on `key` a truncation's version at `seq` and delete
    /// the versions below the one it supersedes, or below that one's base if
    /// it is a truncation's too ([`Self::truncation_base`]). `None` when the row is
    /// erased (nothing to truncate); else the versions deleted.
    async fn truncate_version(
        &self,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        seq: u64,
    ) -> Result<Option<u64>, Error> {
        let Some((kept, state)) = self.current_state(&table.stored, row, key).await? else {
            return Ok(None);
        };
        if state & STATE_PURGED != 0 {
            return Ok(None);
        }
        let history = quote(&format!("{}__h", table.stored));
        let id = row.0.as_bytes().to_vec();
        let base = self
            .truncation_base(&table.stored, row, key, (kept, state))
            .await?;
        let chunked = self.chunked_columns(&table.stored);
        if state & (STATE_HISTORY_DROPPED | STATE_NO_CONTENT)
            == STATE_HISTORY_DROPPED | STATE_NO_CONTENT
        {
            // A truncation leaves nothing below its base and no as-sent
            // copies. A later deletion can also have no content: it has
            // another base. The versions kept have the row's cells, unless
            // these were rewritten since: then replicas need a version that
            // tells them so.
            let rewritten: String = chunked
                .iter()
                .map(|column| {
                    let name = quote(column);
                    format!(" OR (typeof(h.{name}) = 'integer' AND h.{name} IS NOT c.{name})")
                })
                .collect();
            let more = self
                .conn
                .cached_row(
                    &format!(
                        "SELECT EXISTS(SELECT 1 FROM {history} \
                       WHERE id = ?1 AND _branch = ?2 AND _writer = X'' \
                       AND _clock BETWEEN 0 AND ?4 - 1) \
                     OR EXISTS(SELECT 1 FROM {history} WHERE id = ?1 AND _branch = ?2 \
                       AND _clock < 0 AND (_state & {STATE_AS_SENT}) <> 0) \
                     OR EXISTS(SELECT 1 FROM {history} h JOIN {current} c \
                       ON c.id = h.id AND c._branch = h._branch \
                       WHERE h.id = ?1 AND h._branch = ?2 AND h._writer = X'' \
                       AND h._clock BETWEEN 0 AND ?3 - 1 AND (0{rewritten}))",
                        current = quote(&table.stored)
                    ),
                    crate::storage::params![id.clone(), key, kept, base],
                    |row| row.get::<_, i64>(0),
                )
                .await
                .map_err(storage)?;
            if more == 0 && self.edited_cells(table, row, key, None).await?.is_empty() {
                return Ok(Some(0));
            }
        }
        self.consolidate_cells(table, row, key, None).await?;
        // The version superseded stays in history, as the base of writes
        // made over it: it holds what the row holds now, as does what stays
        // below it.
        self.snapshot(false, table, row, key, seq).await?;
        if base < kept && !chunked.is_empty() {
            let columns: Vec<String> = chunked.iter().map(|column| quote(column)).collect();
            let columns = columns.join(", ");
            self.exec(
                &format!(
                    "UPDATE {history} SET ({columns}) = \
                       (SELECT {columns} FROM {} WHERE id = ?1 AND _branch = ?2) \
                     WHERE id = ?1 AND _branch = ?2 AND _writer = X'' \
                     AND _clock BETWEEN ?3 AND ?4 - 1",
                    quote(&table.stored)
                ),
                crate::storage::params![id.clone(), key, base, kept],
            )
            .await
            .map_err(storage)?;
        }
        self.exec(
            &format!(
                "UPDATE {} SET _clock = ?1, _writer = ?2, _base = NULL, _touched = NULL, \
                 _state = (_state & {STATE_DELETED}) | {STATE_NO_CONTENT} | {STATE_HISTORY_DROPPED} \
                 WHERE id = ?3 AND _branch = ?4",
                quote(&table.stored)
            ),
            crate::storage::params![
                self.own_pos(seq).t(),
                self.own_writer_at(seq),
                row.0.as_bytes().to_vec(),
                key
            ],
        )
        .await
        .map_err(storage)?;
        self.forget_current(&table.stored, row, key);
        // Accepted versions below the one kept, and the as-sent copies text
        // merges keep of their writers' values (at minus their `_clock`,
        // SPEC 4 §4.3), which hold old values too. A pending version (past
        // every accepted `_clock`) is no superseded history; an authority
        // holds none.
        let deleted = self
            .exec(
                &format!(
                    "DELETE FROM {history} WHERE id = ?1 AND _branch = ?2 AND _writer = X'' \
                     AND _clock BETWEEN 0 AND ?3 - 1"
                ),
                crate::storage::params![id.clone(), key, base],
            )
            .await
            .map_err(storage)?;
        self.exec(
            &format!(
                "DELETE FROM {history} WHERE id = ?1 AND _branch = ?2 AND _clock < 0 \
                 AND (_state & {STATE_AS_SENT}) <> 0"
            ),
            crate::storage::params![id, key],
        )
        .await
        .map_err(storage)?;
        self.changed
            .borrow_mut()
            .push((table.stored.clone(), row, key.to_vec()));
        Ok(Some(deleted as u64))
    }

    /// Replace row `row` on `key` by an erasure's tombstone at `seq` and
    /// delete all its history, with its merge rows. `None` when it is
    /// erased already; else the versions deleted.
    async fn erase_version(
        &self,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        seq: u64,
    ) -> Result<Option<u64>, Error> {
        let Some((_, state)) = self.current_state(&table.stored, row, key).await? else {
            return Ok(None);
        };
        if state & STATE_PURGED != 0 {
            return Ok(None);
        }
        let merges = self
            .merge_row_ids_of_target(&table.stored, row, key)
            .await?;
        let mut deleted = self.tombstone(table, row, key, seq).await?;
        if !merges.is_empty() {
            let merge_table = self.merge_table()?;
            for merge in merges {
                for merge_key in self.branch_keys(&merge_table.stored, merge).await? {
                    deleted += self.tombstone(&merge_table, merge, &merge_key, seq).await?;
                }
            }
        }
        Ok(Some(deleted))
    }

    /// Overwrite row `row`'s current version on `key` with a tombstone at
    /// `seq` (every stored cell NULL) and delete its history. Returns the
    /// versions deleted. Live reads keyed on its old cells learn it left
    /// through `gone`, as for an eviction.
    async fn tombstone(
        &self,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        seq: u64,
    ) -> Result<u64, Error> {
        if let Some(image) = self.current_image(&table.stored, row, key).await? {
            self.gone.borrow_mut().push(image);
        }
        let nulls: String = self
            .physical()
            .tables
            .get(&table.stored)
            .unwrap_or(table)
            .stored()
            .map(|column| format!(", {} = NULL", quote(&column.stored)))
            .collect();
        let id = row.0.as_bytes().to_vec();
        self.exec(
            &format!(
                "UPDATE {} SET _clock = ?1, _writer = ?2, _base = NULL, _touched = NULL, \
                 _state = {}{nulls} WHERE id = ?3 AND _branch = ?4",
                quote(&table.stored),
                STATE_DELETED | STATE_NO_CONTENT | STATE_PURGED,
            ),
            crate::storage::params![
                self.own_pos(seq).t(),
                self.own_writer_at(seq),
                id.clone(),
                key
            ],
        )
        .await
        .map_err(storage)?;
        self.forget_current(&table.stored, row, key);
        self.forget_forms(&table.stored, row, key).await?;
        let deleted = self
            .exec(
                &format!(
                    "DELETE FROM {} WHERE id = ?1 AND _branch = ?2",
                    quote(&format!("{}__h", table.stored))
                ),
                crate::storage::params![id, key],
            )
            .await
            .map_err(storage)?;
        self.changed
            .borrow_mut()
            .push((table.stored.clone(), row, key.to_vec()));
        Ok(deleted as u64)
    }

    /// Stored table `table`'s name in the current schema, for messages.
    fn table_name(&self, table: &str) -> String {
        self.stored_view()
            .by_stored(table)
            .map_or(table.to_owned(), |declared| declared.name.clone())
    }

    /// Whether row `row` of stored table `table` still holds its version
    /// at `seq` on branch `key`, current or in history.
    async fn holds_version(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        seq: u64,
    ) -> Result<bool, Error> {
        let at = Pos::at(seq).t();
        let id = row.0.as_bytes().to_vec();
        for stored in [table.to_owned(), format!("{table}__h")] {
            let found: Option<i64> = self
                .conn
                .cached_row(
                    &format!(
                        "SELECT 1 FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock = ?3 LIMIT 1",
                        quote(&stored)
                    ),
                    crate::storage::params![id.clone(), key, at],
                    |r| r.get(0),
                )
                .await
                .optional()
                .map_err(storage)?;
            if found.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Refuse an upload with a write that needs its base and was built on
    /// a version a history truncation removed (SPEC 4 §4.10): a write
    /// that authors a text-merging column (its merge would find no base
    /// and overwrite every edit since, `INV-HIST-24`), or one whose chunked
    /// values travel as edits or trees over a version (SPEC 19.4, 19.8).
    /// Other writes apply per cell, as on a latest-only table. Only a row
    /// whose current version carries [`STATE_HISTORY_DROPPED`] is checked:
    /// no other row of a table that keeps full history misses a version.
    pub(crate) async fn refuse_truncated_bases(
        &self,
        probes: &[BaseProbe],
        built: &HashMap<(String, RowUuid, Vec<u8>), Built>,
    ) -> Result<(), Error> {
        let view = self.stored_view();
        for probe in probes {
            let (table, row) = (probe.table.as_str(), probe.row);
            let merges = view.table(table).ok().is_some_and(|declared| {
                probe.columns.iter().any(|name| {
                    declared
                        .column(name)
                        .is_some_and(|c| c.merge.text_format().is_some())
                })
            });
            if !merges && !probe.chunked {
                continue;
            }
            // Only a row whose history was truncated can miss a base: its
            // current version carries the sticky bit, checked first so
            // that every other row reads nothing more.
            let mut keys: Vec<&Vec<u8>> = probe.keys.iter().collect();
            keys.extend(probe.proof.as_ref().map(|(key, _)| key));
            keys.sort();
            keys.dedup();
            let mut dropped = Vec::new();
            for key in keys {
                if self
                    .current_state(table, row, key)
                    .await?
                    .is_some_and(|(_, state)| state & STATE_HISTORY_DROPPED != 0)
                {
                    dropped.push(key.clone());
                }
            }
            if dropped.is_empty() {
                continue;
            }
            // A merge falls back on the lowest version the writer's chain
            // names, which may be gone though the write's own base (an
            // earlier write of its writer, accepted since) is not.
            let mut based: Vec<(Vec<u8>, u64)> = Vec::new();
            for key in probe.keys.iter().filter(|key| dropped.contains(key)) {
                if let Some(on) = built.get(&(table.to_owned(), row, key.clone())) {
                    let lowest = self.chain_floor((table, row, key), *on).await?;
                    based.push((key.clone(), lowest));
                }
            }
            based.extend(probe.proof.clone().filter(|(key, _)| dropped.contains(key)));
            for (key, seq) in based {
                if !self.holds_version(table, row, &key, seq).await? {
                    return Err(base_truncated(&self.table_name(table), row, seq));
                }
            }
        }
        Ok(())
    }
}

/// What [`Store::refuse_truncated_bases`] reads of an uploaded op, taken
/// before the op is applied without its bases.
pub(crate) struct BaseProbe {
    table: String,
    row: RowUuid,
    /// The stored columns it gives values or edits.
    columns: Vec<String>,
    /// Whether chunked values travel as edits or trees over a version.
    chunked: bool,
    /// The branch keys it names bases on.
    keys: Vec<Vec<u8>>,
    /// The version its access proof names.
    proof: Option<(Vec<u8>, u64)>,
}

impl BaseProbe {
    /// The probes of an upload's ops that name a base or a version.
    pub(crate) fn of(ops: &[WireOp]) -> Vec<BaseProbe> {
        ops.iter()
            .filter(|op| !op.bases.is_empty() || op.access_proof.is_some())
            .map(|op| BaseProbe {
                table: op.table().to_owned(),
                row: RowUuid::from_bytes(op.write.row()),
                columns: written_columns(&op.write)
                    .chain(op.deltas.iter().map(|delta| &delta.column))
                    .cloned()
                    .collect(),
                chunked: !op.deltas.is_empty() || op.access_proof.is_some(),
                keys: op
                    .bases
                    .iter()
                    .map(|WireBase { key, .. }| key.clone())
                    .collect(),
                proof: op
                    .access_proof
                    .as_ref()
                    .map(|proof| (proof.key.clone(), proof.seq)),
            })
            .collect()
    }
}

/// The columns a write gives values, by stored name.
fn written_columns(write: &crate::db::sync::WireWrite) -> impl Iterator<Item = &String> {
    use crate::db::sync::WireWrite;
    let (cells, created) = match write {
        WireWrite::Insert { cells, .. }
        | WireWrite::Update { cells, .. }
        | WireWrite::Restore {
            cells: Some(cells), ..
        } => (Some(cells), None),
        WireWrite::Upsert { cells, created, .. } => (Some(cells), Some(created)),
        _ => (None, None),
    };
    cells
        .into_iter()
        .flat_map(|cells| cells.keys())
        .chain(created.into_iter().flat_map(|created| created.keys()))
}
