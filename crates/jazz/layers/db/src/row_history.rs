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
use crate::db::sync::{Built, WireBase, WireOp};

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
enum Removal {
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

/// What one call removed.
struct Removed {
    at: u64,
    rows: Vec<RowUuid>,
    versions_deleted: u64,
}

/// Why a removal is refused for a table as one schema version declares it.
enum Refusal {
    /// It has `branchBy`: a branch view over a frozen base reads the base's
    /// row as it was at the cut, from history (SPEC 11 §11.3).
    Branches,
    /// It has this encrypted text column, whose current cells may derive
    /// from marks whose inputs are versions in history (E2EE core hooks,
    /// H12): truncating them could leave a cell unopenable. An erasure
    /// removes the marks too.
    SealedText(String),
}

impl Refusal {
    fn of(removal: Removal, declared: &Table) -> Option<Self> {
        if !declared.branch_by.is_empty() {
            return Some(Self::Branches);
        }
        if removal == Removal::Erase {
            return None;
        }
        declared
            .columns
            .iter()
            .find(|column| super::text_marks::sealed_text(column))
            .map(|column| Self::SealedText(column.name.clone()))
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// The handle an app at the schema version with structural hash `hash`
    /// names `table` through: one that uses that version's names, so a table
    /// a migration created or renamed is found by the name the app gives it.
    /// Where that version has no such table, the name may be one a table had
    /// in another version: it is taken if every admitted version that has it
    /// means the same stored table by it, whichever one this store was
    /// opened under.
    ///
    /// # Errors
    ///
    /// `Schema` for a version this store has not admitted, or a name that
    /// version does not have and others gave to different stored tables.
    pub async fn handle_naming(
        &self,
        hash: &jazz_model::model::public_schema::SchemaHash,
        table: &str,
    ) -> Result<Db<Driver>, Error> {
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        // Several hashes can be one version (defaults and indexes are not
        // part of it), so the version comes from the definition.
        let version = match crate::catalogue::schema(&inner.conn, hash).await? {
            Some(schema) => Some(
                JazzSchema::new(&schema)
                    .map_err(|error| schema_error(format!("schema {hash}: {error}")))?
                    .version_id(),
            ),
            None => None,
        };
        let admitted = inner.admitted();
        let Some((_, schema)) = admitted.iter().find(|(id, _)| Some(*id) == version) else {
            return Err(schema_error(format!(
                "this store has not admitted schema version {hash}: deploy it first"
            )));
        };
        let view = if schema.tables().iter().any(|t| t.name == table) {
            Some(Rc::new(inner.named(schema)))
        } else {
            match inner.version_naming(schema, table)? {
                Some(version) => admitted
                    .iter()
                    .find(|(id, _)| *id == version)
                    .map(|(_, schema)| Rc::new(inner.named(schema))),
                // Then it is an unknown table, as this handle reports it.
                None => None,
            }
            .or_else(|| self.view.clone())
        };
        Ok(Db {
            inner: self.inner.clone(),
            view,
            defer_fetches: self.defer_fetches,
            origin: None,
        })
    }

    /// Truncate the history of rows `ids` of table `table` (this handle's
    /// name for it), on every branch: each row gets a new version at this
    /// call's position, with the content it has now and no content of its
    /// own (`STATE_NO_CONTENT`), marked [`STATE_HISTORY_DROPPED`]. The
    /// version it supersedes stays, as the base of writes made over it;
    /// every older version is deleted, with the large-value chunks only
    /// those versions referenced (reclaimed by their refcounts, SPEC 19).
    /// Repeating the truncation before another write leaves it in place.
    /// Ids the table does not hold are skipped. All rows go in one
    /// transaction.
    ///
    /// Only the global authority truncates.
    ///
    /// # Errors
    ///
    /// - `Protocol` on a store that is not the authority;
    /// - `Schema` for an unknown table, a system table, or one that is not
    ///   supported yet: one that any admitted version sharing the stored
    ///   table gives encrypted text-merge columns, whose current cells may
    ///   derive from merge inputs kept in history, or `branchBy`, whose
    ///   branch views read frozen bases from history;
    /// - `Backpressure` while a cross-shard commit holds one of the rows,
    ///   or one of them changed since sessions were last sent changes:
    ///   retry later.
    pub async fn truncate_history(
        &self,
        table: &str,
        ids: &[RowUuid],
    ) -> Result<HistoryTruncation, Error> {
        let removed = self
            .run_history_removal(Removal::Truncate, table, ids)
            .await?;
        Ok(HistoryTruncation {
            at: removed.at,
            rows: removed.rows,
            versions_deleted: removed.versions_deleted,
        })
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
    /// - `Schema` for an unknown table, a system table, or one that any
    ///   admitted version sharing the stored table gives `branchBy` (not
    ///   supported yet: its branch views read frozen bases from history);
    /// - `Backpressure` while a cross-shard commit holds one of the rows,
    ///   or one of them changed since sessions were last sent changes:
    ///   retry later.
    pub async fn erase_rows(&self, table: &str, ids: &[RowUuid]) -> Result<RowErasure, Error> {
        let removed = self.run_history_removal(Removal::Erase, table, ids).await?;
        Ok(RowErasure {
            at: removed.at,
            rows: removed.rows,
            versions_deleted: removed.versions_deleted,
        })
    }

    /// Validate and apply a batch of row history changes in one authority transaction.
    async fn run_history_removal(
        &self,
        removal: Removal,
        table: &str,
        ids: &[RowUuid],
    ) -> Result<Removed, Error> {
        let _operation = self.write_operation().await;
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
        // Every version that stores its rows in this table counts, not only
        // the one the caller names it by: they share its history.
        let (refusal, whose) = match Refusal::of(removal, &declared) {
            Some(refusal) => (Some(refusal), "whose"),
            None => (
                inner.shared_table_refusal(removal, &declared.stored),
                "which another schema version shares and whose",
            ),
        };
        match refusal {
            Some(Refusal::Branches) => {
                return Err(unsupported(format!(
                    "{} table `{table}`, {whose} `branchBy` views read frozen bases from history",
                    removal.verb()
                )));
            }
            Some(Refusal::SealedText(column)) => {
                return Err(unsupported(format!(
                    "{} table `{table}`, {whose} encrypted text column `{column}` merges over \
                     versions kept in history",
                    removal.verb()
                )));
            }
            None => {}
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
        let removed = conn
            .db_scope("w", async || {
                let mut removed = Removed {
                    at: seq,
                    rows: Vec::new(),
                    versions_deleted: 0,
                };
                for id in ids {
                    let keys = inner.branch_keys(&stored, *id).await?;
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
                Ok::<_, Error>(removed)
            })
            .await;
        match removed {
            Ok(mut removed) => {
                if inner.changed.borrow().len() > mark {
                    inner.seq.set(inner.seq.get().max(seq));
                } else if removal == Removal::Truncate {
                    removed.at = inner.seq.get();
                }
                drop(_operation);
                self.notify().await;
                Ok(removed)
            }
            Err(error) => {
                inner.changed.borrow_mut().truncate(mark);
                Err(error)
            }
        }
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// The newest admitted version with a table `name`, a name the caller's
    /// version `caller` does not have; `None` if no version has it. Refused
    /// if versions gave the name to different stored tables: the caller
    /// could mean any of them.
    fn version_naming(
        &self,
        caller: &JazzSchema,
        name: &str,
    ) -> Result<Option<crate::ids::SchemaVersionId>, Error> {
        let names = self.names();
        // Per stored table, the newest version that calls it `name`.
        let mut meant: Vec<(crate::ids::SchemaVersionId, &str)> = Vec::new();
        for (version, names) in names.in_order().into_iter().rev() {
            if let Some((stored, _)) = names.tables.get(name)
                && !meant.iter().any(|(_, known)| known == stored)
            {
                meant.push((version, stored.as_str()));
            }
        }
        if meant.len() < 2 {
            return Ok(meant.first().map(|(version, _)| *version));
        }
        let current = names.get(&caller.version_id());
        let admitted = self.admitted();
        let mut dropped = false;
        // Oldest first, as the app's migrations tell it.
        let tables: Vec<String> = meant
            .iter()
            .rev()
            .map(|(version, stored)| {
                let now = current.and_then(|names| {
                    names
                        .tables
                        .iter()
                        .find(|(_, (table, _))| table == stored)
                        .map(|(now, _)| format!("`{now}`"))
                });
                now.unwrap_or_else(|| {
                    dropped = true;
                    let hash = admitted
                        .iter()
                        .find(|(id, _)| id == version)
                        .map(|(_, schema)| {
                            crate::catalogue::structural_hash(schema.public_schema()).to_string()
                        })
                        .unwrap_or_default();
                    format!(
                        "the `{name}` of schema version {}, which this version doesn't have",
                        hash.get(..12).unwrap_or(&hash)
                    )
                })
            })
            .collect();
        let advice = if dropped {
            "Pass a table's current name, or make the call from a backend on a schema version \
             that has the table"
        } else {
            "Pass the table's current name"
        };
        Err(schema_error(format!(
            "`{name}` is not a table of this app's schema version, and other versions gave the \
             name to {} different tables: {}. {advice}",
            tables.len(),
            tables.join("; ")
        )))
    }

    /// Why some admitted version, or the owner's schema, refuses `removal`
    /// of rows of stored table `stored`.
    fn shared_table_refusal(&self, removal: Removal, stored: &str) -> Option<Refusal> {
        let refusal = |schema: &Schema| {
            schema
                .tables
                .values()
                .filter(|table| table.stored == stored)
                .find_map(|table| Refusal::of(removal, table))
        };
        refusal(&self.owner()).or_else(|| {
            let names = self.names();
            self.admitted()
                .iter()
                .filter(|(version, _)| {
                    names
                        .get(version)
                        .is_some_and(|names| names.tables.values().any(|(name, _)| name == stored))
                })
                .find_map(|(_, schema)| refusal(&self.named(schema)))
        })
    }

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

    /// Give row `row` on `key` a truncation's version at `seq` and delete
    /// the versions below the one it supersedes. `None` when the row is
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
        if state & (STATE_HISTORY_DROPPED | STATE_NO_CONTENT)
            == STATE_HISTORY_DROPPED | STATE_NO_CONTENT
        {
            // A truncation leaves one accepted base and no as-sent copies.
            // A later deletion can also have no content, but changes the
            // deletion bit or leaves another accepted version behind.
            let more = self
                .conn
                .cached_row(
                    &format!(
                        "SELECT EXISTS(SELECT 1 FROM {history} \
                       WHERE id = ?1 AND _branch = ?2 AND _writer = X'' \
                       AND _clock BETWEEN 0 AND ?3 - 1 LIMIT 1 OFFSET 1) \
                     OR EXISTS(SELECT 1 FROM {history} \
                       WHERE id = ?1 AND _branch = ?2 AND _writer = X'' \
                       AND _clock BETWEEN 0 AND ?3 - 1 AND (_state & {STATE_DELETED}) <> ?4) \
                     OR EXISTS(SELECT 1 FROM {history} WHERE id = ?1 AND _branch = ?2 \
                       AND _clock < 0 AND (_state & {STATE_AS_SENT}) <> 0)"
                    ),
                    crate::storage::params![id.clone(), key, kept, state & STATE_DELETED],
                    |row| row.get::<_, i64>(0),
                )
                .await
                .map_err(storage)?;
            if more == 0 {
                return Ok(Some(0));
            }
        }
        // The version superseded stays in history, as the base of writes
        // made over it: it holds what the row holds now.
        self.snapshot(false, table, row, key, seq).await?;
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
                crate::storage::params![id.clone(), key, kept],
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
