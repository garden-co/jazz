//! Purging deleted rows on the authority (SPEC 4 §4.9, "Purged deletions").
//!
//! A delete keeps the row's image in history and leaves a tombstone, and
//! neither is ever collected, so deleting a row stores more, not less. For
//! the tables in [`PURGED_TABLES`] an authority removes a deleted row
//! whole, its tombstone and every history image, once the delete is older
//! than the store's horizon ([`crate::db::DbConfig::purge_horizon_ms`]).
//! The pass runs in `Db::tick` after its sync tick, which fanned out every
//! delete accepted so far: a session watching the row is sent its deleted
//! image first. That order is the guarantee.
//!
//! Commit positions are the authority's own hybrid-clock time
//! ([`super::shard::hlc`]), so a deleted row's `_clock`, which nothing
//! moves once the row is deleted (a system row is never updated or
//! restored), is when the authority accepted its delete. A row's
//! `$updatedAt` is not used: a session may backdate it.
//!
//! What a store purged is kept per table in `_jazz_purged_v1`
//! ([`PURGED_DDL`]), created the first time a pass walks a row:
//!
//! - `walked`: the position the pass has walked through: every deleted row
//!   at or below it is gone. Each version is walked once: a live row walked
//!   past and later deleted moves to the delete's newer position.
//! - `purged`: the newest delete position of a row the store removed (0
//!   until one is). Reads that need the past go by it: a resumed read whose
//!   `since` is below it opens fresh, and a read at a cut below it is
//!   refused, since the cut would show a row as absent that was live then.
//!
//! A store without the table purged nothing. Replicas never purge.

use super::*;
use crate::values::{STATE_DELETED, quote, storage};

/// The tables whose deleted rows an authority purges: delivery rows of
/// superseded space keys, which compaction deletes (E2EE protocol R1).
pub(crate) const PURGED_TABLES: &[&str] = &[jazz_model::schema::SPACE_DELIVERIES_TABLE];

/// How long an authority keeps a deleted row of a [`PURGED_TABLES`] table
/// by default: 30 days. A replica back within it resumes its reads as
/// usual; one away longer rereads those tables' results in full.
pub const DEFAULT_PURGE_HORIZON_MS: u64 = 30 * 24 * 60 * 60 * 1000;

/// Rows one pass walks, deleted or live, before it stops at the end of a
/// position (a commit's rows share one, and are walked together).
pub(crate) const PURGE_ROWS_PER_TICK: usize = 256;

/// The first and longest waits (ms) before a pass that failed runs again
/// ([`Store::purge_step`]).
const PURGE_RETRY_MS: (u64, u64) = (1_000, 60_000);

/// The purge state's encoding, version 1: per stored table, where the pass
/// walked through and the newest delete position it purged.
pub(crate) const PURGED_DDL: &str = "CREATE TABLE IF NOT EXISTS _jazz_purged_v1 \
     (tbl TEXT PRIMARY KEY, walked INTEGER NOT NULL, purged INTEGER NOT NULL) WITHOUT ROWID";

/// What a store has purged of one table, as `_clock` values.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Purged {
    pub walked: i64,
    pub purged: i64,
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static PURGE_ROWS_WALKED: Cell<usize> = const { Cell::new(0) };
}

/// How many rows purge passes on this thread have walked, live or deleted.
#[cfg(any(test, feature = "testing"))]
pub fn purge_rows_walked_for_test() -> usize {
    PURGE_ROWS_WALKED.with(Cell::get)
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Read what this store has purged, at open and after a reset.
    pub(crate) async fn load_purged(&self) -> Result<(), Error> {
        let exists: bool = self
            .conn
            .cached_row(
                "SELECT count(*) > 0 FROM sqlite_master \
                 WHERE type = 'table' AND name = '_jazz_purged_v1'",
                [],
                |r| r.get(0),
            )
            .await
            .map_err(storage)?;
        let mut purged = BTreeMap::new();
        if exists {
            let mut statement = self
                .conn
                .prepare("SELECT tbl, walked, purged FROM _jazz_purged_v1", true)
                .map_err(storage)?;
            let mut rows = statement
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        Purged {
                            walked: r.get(1)?,
                            purged: r.get(2)?,
                        },
                    ))
                })
                .await
                .map_err(storage)?;
            while let Some(row) = rows.next().await {
                let (table, state) = row.map_err(storage)?;
                purged.insert(table, state);
            }
        }
        self.purged.replace(purged);
        Ok(())
    }

    /// Whether stored table `stored` is one whose deleted rows an
    /// authority purges.
    pub(crate) fn is_purged_table(&self, stored: &str) -> bool {
        let owner = self.owner();
        PURGED_TABLES
            .iter()
            .any(|name| owner.tables.get(*name).is_some_and(|t| t.stored == stored))
    }

    /// The newest delete position this store purged a row of stored table
    /// `stored` at, if it purged any.
    pub(crate) fn purged_through(&self, stored: &str) -> Option<Pos> {
        self.purged
            .borrow()
            .get(stored)
            .filter(|state| state.purged > 0)
            .map(|state| Pos::from_t(state.purged))
    }

    /// Whether a read of `tables` at `cut` would miss rows this store
    /// purged: rows deleted after the cut, so live at it. The first such
    /// table, by its name in the owner's schema.
    pub(crate) fn purged_past(&self, tables: &BTreeSet<String>, cut: Pos) -> Option<String> {
        tables.iter().find_map(|stored| {
            self.purged_through(stored)
                .filter(|&purged| purged > cut)
                .map(|_| {
                    self.owner()
                        .by_stored(stored)
                        .map_or_else(|| stored.clone(), |table| table.name.clone())
                })
        })
    }

    /// The tick's purge pass, unless one failed and its wait is not over.
    /// A failure is logged and the next pass waits, 1s doubling with each
    /// failure in a row up to a minute, by the store's clock. It never
    /// fails the tick: purging only reclaims space, a failed pass recorded
    /// nothing, and the tick's later work must not wait on it.
    pub(crate) async fn purge_step(&self) {
        let now = self.hlc_clock_ms();
        let (first, longest) = PURGE_RETRY_MS;
        // A clock set back past the longest wait: due now, not stuck.
        if self
            .purge_retry_at
            .get()
            .is_some_and(|at| now < at && at - now <= longest)
        {
            return;
        }
        match self.purge_deleted(PURGE_ROWS_PER_TICK).await {
            Ok(_) => {
                self.purge_failures.set(0);
                self.purge_retry_at.set(None);
            }
            Err(error) => {
                let failures = self.purge_failures.get();
                let wait = first.saturating_mul(1 << failures.min(16)).min(longest);
                self.purge_failures.set(failures.saturating_add(1));
                self.purge_retry_at.set(Some(now.saturating_add(wait)));
                tracing::warn!(
                    error = %error,
                    retry_in_ms = wait,
                    "purging deleted rows failed; the next pass waits"
                );
            }
        }
    }

    /// Purge deleted rows of [`PURGED_TABLES`] whose delete is past the
    /// horizon, walking at most about `budget` rows. `Db::tick` runs it
    /// after its sync tick fanned the deletes out.
    /// Only a store marked as the authority (`Db::set_authority`) purges,
    /// never one that merely has no upstream now: a local store may connect
    /// one later and must still hold its tombstones then. And only outside
    /// an open transaction, so what it removed is never rolled back under
    /// the readers that rely on [`Store::purged_through`]. Returns how many
    /// rows it removed.
    pub(crate) async fn purge_deleted(&self, budget: usize) -> Result<usize, Error> {
        if !self.authority.get() || !self.conn.is_autocommit() {
            return Ok(0);
        }
        #[cfg(any(test, feature = "testing"))]
        if self.failing_purges.get() > 0 {
            self.failing_purges.set(self.failing_purges.get() - 1);
            return Err(Error::new(
                ErrorCode::Storage,
                "a purge failure injected by a test",
            ));
        }
        // The last position of the millisecond the horizon reaches back to.
        // With no horizon, what the store serves as settled bounds the pass:
        // a node may number past its clock (more than a millisecond's
        // positions), and a cross-shard hold keeps what is above it.
        let horizon = match self.purge_horizon_ms {
            0 => u64::MAX,
            ms => {
                let at = self.hlc_clock_ms().saturating_sub(ms);
                shard::hlc(at.saturating_add(1)).saturating_sub(1)
            }
        };
        let bound = Pos::at(horizon.min(self.served_through())).t();
        let mut removed = 0;
        for name in PURGED_TABLES {
            let Some(stored) = self
                .owner()
                .tables
                .get(*name)
                .map(|table| table.stored.clone())
            else {
                continue;
            };
            let state = self
                .purged
                .borrow()
                .get(&stored)
                .copied()
                .unwrap_or_default();
            if bound <= state.walked {
                continue;
            }
            let conn = self.conn.clone();
            let (next, gone) = conn
                .scope("purge", async |conn| {
                    self.purge_table(conn, &stored, state, bound, budget).await
                })
                .await?;
            // A pass that walked nothing recorded nothing: the next one
            // finds the same empty range.
            if let Some(next) = next {
                self.purged.borrow_mut().insert(stored, next);
            }
            removed += gone;
        }
        Ok(removed)
    }

    /// One table's pass, inside its scope: the purge state it recorded, if
    /// any, and how many rows it removed.
    async fn purge_table(
        &self,
        conn: &Storage<Driver>,
        stored: &str,
        state: Purged,
        bound: i64,
        budget: usize,
    ) -> Result<(Option<Purged>, usize), Error> {
        let table = quote(stored);
        let mut walk = conn
            .prepare(
                &format!(
                    "SELECT _clock, rid, id, _branch, _state FROM {table} \
                 WHERE _clock > ?1 AND _clock <= ?2 ORDER BY _clock, rid LIMIT ?3"
                ),
                true,
            )
            .map_err(storage)?;
        let mut rows: Vec<(i64, i64, Vec<u8>, Vec<u8>, i64)> = walk
            .query_map(
                crate::storage::params![state.walked, bound, budget as i64],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .await
            .map_err(storage)?
            .collect()
            .await
            .map_err(storage)?;
        drop(walk);
        // A full page may stop inside a position: finish it, so the walk
        // resumes at a position boundary.
        let walked = if rows.len() < budget {
            bound
        } else {
            let &(clock, rid, ..) = rows.last().expect("a full page");
            let mut rest = conn
                .prepare(
                    &format!(
                        "SELECT _clock, rid, id, _branch, _state FROM {table} \
                     WHERE _clock = ?1 AND rid > ?2 ORDER BY rid"
                    ),
                    true,
                )
                .map_err(storage)?;
            let more: Vec<(i64, i64, Vec<u8>, Vec<u8>, i64)> = rest
                .query_map(crate::storage::params![clock, rid], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })
                .await
                .map_err(storage)?
                .collect()
                .await
                .map_err(storage)?;
            rows.extend(more);
            clock
        };
        #[cfg(any(test, feature = "testing"))]
        PURGE_ROWS_WALKED.with(|walked| walked.set(walked.get() + rows.len()));
        // A store that never walked a row keeps no state for the table.
        let record = !rows.is_empty() || self.purged.borrow().contains_key(stored);
        let mut purged = state.purged;
        let mut gone = 0;
        let history = quote(&format!("{stored}__h"));
        for (clock, rid, id, branch, row_state) in rows {
            if row_state & STATE_DELETED == 0 {
                continue;
            }
            conn.prepare(
                &format!("DELETE FROM {history} WHERE id = ?1 AND _branch = ?2"),
                true,
            )
            .map_err(storage)?
            .execute(crate::storage::params![id, branch])
            .await
            .map_err(storage)?;
            conn.prepare(&format!("DELETE FROM {table} WHERE rid = ?1"), true)
                .map_err(storage)?
                .execute([rid])
                .await
                .map_err(storage)?;
            purged = purged.max(clock);
            gone += 1;
        }
        if !record {
            return Ok((None, gone));
        }
        conn.execute_batch(PURGED_DDL).await.map_err(storage)?;
        conn.prepare(
            "INSERT INTO _jazz_purged_v1 (tbl, walked, purged) VALUES (?1, ?2, ?3) \
             ON CONFLICT (tbl) DO UPDATE SET walked = excluded.walked, purged = excluded.purged",
            true,
        )
        .map_err(storage)?
        .execute(crate::storage::params![stored, walked, purged])
        .await
        .map_err(storage)?;
        Ok((Some(Purged { walked, purged }), gone))
    }
}
