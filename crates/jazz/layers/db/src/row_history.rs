//! Truncating a row's history (SPEC 4 §4.10): an admin operation that keeps
//! each listed row's current version on every branch and drops every
//! version it superseded, with the chunks only those versions referenced.
//!
//! What it removed is recorded per row in `_jazz_row_history` (encoding
//! `row-history-v1`, [`ROW_HISTORY_DDL`]): the position below which the
//! row's history is missing. The record is what keeps the parts of Core
//! that read history honest once it is gone:
//!
//! - a text-merging or chunked write whose base is below the floor and
//!   gone is refused with [`Reason::BaseTruncated`] instead of overwriting
//!   every edit since its base ([`Store::refuse_truncated_bases`]);
//! - reads at a past cut below the floor omit the row, which is what
//!   reading history that no longer exists gives anyway (SPEC 11).
//!
//! The table is created by the first truncation, so a store that never
//! truncated has none, and every check above costs one cached
//! `sqlite_master` answer there.

use super::*;
use crate::db::sync::{Built, Known, WireBase, WireOp};

/// The durable record of truncated row histories, encoding
/// `row-history-v1`. One row per truncated row of a stored table: `floor`
/// is the position (an accepted seq) below which the row keeps no
/// superseded version; `erased` is reserved for row erasure, which records
/// rows with no version left in the same table, and is `NULL` for a
/// truncation; `op` is the operation id the truncation answered with.
/// A later truncation of the same row raises `floor` and replaces `op`.
/// Pinned by `row_history_encoding_is_pinned`.
pub(crate) const ROW_HISTORY_DDL: &str = "\
    CREATE TABLE IF NOT EXISTS _jazz_row_history (tbl TEXT NOT NULL, id BLOB NOT NULL, floor INTEGER NOT NULL, erased INTEGER, op BLOB NOT NULL, PRIMARY KEY (tbl, id)) WITHOUT ROWID;";

/// The most rows one [`Db::truncate_history`] call truncates: they go in
/// one transaction.
pub const MAX_TRUNCATED_ROWS: usize = 1000;

/// What [`Db::truncate_history`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryTruncation {
    /// The operation's id, recorded with each row it truncated.
    pub op: [u8; 16],
    /// The position below which the rows' history is now missing.
    pub floor: u64,
    /// The rows truncated: those of `ids` the table holds on some branch.
    pub rows: Vec<RowUuid>,
    /// Superseded versions deleted, over every row and branch.
    pub versions_deleted: u64,
}

/// A write built on a version a history truncation removed.
pub(crate) fn base_truncated(table: &str, row: RowUuid, seq: u64) -> Error {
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

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Truncate the history of rows `ids` of table `table` (this handle's
    /// name for it), on every branch: each row keeps its current version,
    /// live or deleted, and every version it superseded is deleted, with
    /// the large-value chunks only those versions referenced (reclaimed by
    /// their refcounts, SPEC 19). Ids the table does not hold are skipped.
    ///
    /// Only the global authority truncates. The record it leaves
    /// (`_jazz_row_history`) holds ids and positions only.
    ///
    /// # Errors
    ///
    /// - `Protocol` on a store that is not the authority;
    /// - `Schema` for an unknown table, or one with encrypted text-merge
    ///   columns, whose current cells may derive from merge inputs kept in
    ///   history, or one with `branchBy`, whose branch views read frozen
    ///   bases from history (not supported yet), or a system table;
    /// - `Query` for more than [`MAX_TRUNCATED_ROWS`] ids;
    /// - `Backpressure` while a cross-shard commit holds one of the rows,
    ///   or one of them changed since sessions were last sent changes:
    ///   retry later.
    pub async fn truncate_history(
        &self,
        table: &str,
        ids: &[RowUuid],
    ) -> Result<HistoryTruncation, Error> {
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        if !inner.authority.get() {
            return Err(Error::new(
                ErrorCode::Protocol,
                "only the authority truncates history",
            ));
        }
        if ids.len() > MAX_TRUNCATED_ROWS {
            return Err(Error::new(
                ErrorCode::Query,
                format!(
                    "truncating the history of {} rows in one call: at most {MAX_TRUNCATED_ROWS}",
                    ids.len()
                ),
            ));
        }
        let schema = self.execution_schema(&inner.owner());
        if table.starts_with("__") || table.starts_with("_jazz") {
            return Err(unsupported(format!(
                "truncating the history of system table `{table}`"
            )));
        }
        let declared = schema
            .table(table)
            .map_err(|_| Error::new(ErrorCode::Schema, format!("unknown table `{table}`")))?;
        // A branch view over a frozen base reads the base's row as it was
        // at the cut, from history (SPEC 11 §11.3): truncating it would
        // make the view lose the row, as on a latest-only table (§4.9).
        if !declared.branch_by.is_empty() {
            return Err(unsupported(format!(
                "truncating the history of table `{table}`, whose `branchBy` views read \
                 frozen bases from history"
            )));
        }
        if let Some(column) = declared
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
                "a row to truncate changed since sessions were last sent changes: retry after \
                 the next tick",
            ));
        }
        let op = *uuid::Uuid::new_v4().as_bytes();
        // Every version accepted so far is below the floor; a version
        // accepted later lands at or above it.
        let floor = inner.next_seq();
        let history = quote(&format!("{stored}__h"));
        let current = quote(&stored);
        let conn = inner.conn.clone();
        conn.scope("jazz_truncate_history", async |conn| {
            conn.execute_batch(ROW_HISTORY_DDL).await.map_err(storage)?;
            let mut truncated = Vec::new();
            let mut versions_deleted = 0u64;
            for id in ids {
                let bytes = id.0.as_bytes().to_vec();
                let held: Option<i64> = conn
                    .query_row(
                        &format!("SELECT 1 FROM {current} WHERE id = ?1 LIMIT 1"),
                        [bytes.clone()],
                        |r| r.get(0),
                    )
                    .await
                    .optional()
                    .map_err(storage)?;
                if held.is_none() {
                    continue;
                }
                // Accepted versions, and the as-sent copies text merges keep
                // of their writers' values (at minus their `_clock`, SPEC 4
                // §4.3), which hold old values too. A pending version (past
                // every accepted `_clock`) is not superseded history; an
                // authority holds none.
                let deleted = conn
                    .execute(
                        &format!(
                            "DELETE FROM {history} WHERE id = ?1 AND _writer = X'' \
                             AND _clock BETWEEN 0 AND ?2"
                        ),
                        crate::storage::params![bytes.clone(), Pos::UNSETTLED.t() - 1],
                    )
                    .await
                    .map_err(storage)?;
                conn.execute(
                    &format!(
                        "DELETE FROM {history} WHERE id = ?1 AND _clock < 0 \
                         AND (_state & {STATE_AS_SENT}) <> 0"
                    ),
                    [bytes.clone()],
                )
                .await
                .map_err(storage)?;
                versions_deleted += deleted as u64;
                conn.execute(
                    "INSERT INTO _jazz_row_history (tbl, id, floor, erased, op) \
                     VALUES (?1, ?2, ?3, NULL, ?4) \
                     ON CONFLICT (tbl, id) DO UPDATE SET \
                     floor = max(floor, excluded.floor), op = excluded.op",
                    crate::storage::params![stored.clone(), bytes, floor as i64, op.to_vec()],
                )
                .await
                .map_err(storage)?;
                truncated.push(*id);
            }
            Ok(HistoryTruncation {
                op,
                floor,
                rows: truncated,
                versions_deleted,
            })
        })
        .await
        .inspect(|_| row_history_created(&inner.conn, &inner.row_history))
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Whether `_jazz_row_history` exists: asked of `sqlite_master` only
    /// when the cached answer is stale (see `sync::has_pruned_txs`).
    async fn has_row_history(&self) -> Result<bool, Error> {
        let rollbacks = crate::values::rollbacks(&self.conn);
        if let Some(known) = self.row_history.get()
            && known.rollbacks == rollbacks
        {
            return Ok(known.holds);
        }
        let holds = self
            .conn
            .cached_row(
                "SELECT count(*) > 0 FROM sqlite_master \
                 WHERE type = 'table' AND name = '_jazz_row_history'",
                [],
                |r| r.get(0),
            )
            .await
            .map_err(storage)?;
        self.row_history.set(Some(Known { holds, rollbacks }));
        Ok(holds)
    }

    /// The position below which row `row` of stored table `table` keeps no
    /// superseded version, if its history was truncated.
    pub(crate) async fn history_floor(
        &self,
        table: &str,
        row: RowUuid,
    ) -> Result<Option<u64>, Error> {
        if !self.has_row_history().await? {
            return Ok(None);
        }
        let floor: Option<i64> = self
            .conn
            .cached_row(
                "SELECT floor FROM _jazz_row_history WHERE tbl = ?1 AND id = ?2",
                crate::storage::params![table, row.0.as_bytes().to_vec()],
                |r| r.get(0),
            )
            .await
            .optional()
            .map_err(storage)?;
        Ok(floor.map(|floor| floor as u64))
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
    /// Other writes apply per cell, as on a latest-only table.
    pub(crate) async fn refuse_truncated_bases(
        &self,
        probes: &[BaseProbe],
        built: &HashMap<(String, RowUuid, Vec<u8>), Built>,
    ) -> Result<(), Error> {
        if probes.is_empty() || !self.has_row_history().await? {
            return Ok(());
        }
        let view = self.stored_view();
        for probe in probes {
            let (table, row) = (probe.table.as_str(), probe.row);
            let Some(floor) = self.history_floor(table, row).await? else {
                continue;
            };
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
            // A merge falls back on the lowest version the writer's chain
            // names, which may be below the floor though the write's own
            // base (an earlier write of its writer, accepted since) is not.
            let mut based: Vec<(Vec<u8>, u64)> = Vec::new();
            for key in &probe.keys {
                if let Some(on) = built.get(&(table.to_owned(), row, key.clone())) {
                    // A link of the chain accepted before the truncation
                    // superseded the chain's first version, which is then
                    // gone too: checking that version covers both.
                    let lowest = self.chain_floor((table, row, key), *on).await?;
                    based.push((key.clone(), lowest));
                }
            }
            based.extend(probe.proof.clone());
            for (key, seq) in based {
                if seq < floor && !self.holds_version(table, row, &key, seq).await? {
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

/// Record that `_jazz_row_history` was just created on `conn`.
fn row_history_created<Driver: SqlConnection + Send>(
    conn: &crate::storage::Storage<Driver>,
    known: &std::cell::Cell<Option<Known>>,
) {
    known.set(Some(Known {
        holds: true,
        rollbacks: crate::values::rollbacks(conn),
    }));
}
