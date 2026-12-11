//! Keeping large values offline: a replica fetches the whole values of a
//! kept query's large columns ahead of reads, and keeps the query
//! subscribed, so rows that join it and later versions arrive and are
//! fetched too. A single row is the query `table where id = row`.
//!
//! Nothing new goes on the wire. A kept cell's absent nodes become demand
//! with a span of the whole value, so they go up as ordinary pulls, citing
//! the row version they arrived in and answered only if it is readable
//! (SPEC 19.8). The rows are kept current by an ordinary live upstream
//! read. Kept queries are persisted in `_jazz_lv_keep`, so they outlive
//! the process; their upstream reads are attached again by the first tick
//! after an open.

use super::*;
use crate::large::Logical;
use crate::storage::SqlConnection;
use jazz_types::large_values::chunks::ChunkRequest;

/// How much of a large-value cell this store holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OfflineStatus {
    /// Logical bytes of the value whose chunks are held here.
    pub local_bytes: u64,
    /// The value's logical length.
    pub total_bytes: u64,
}

impl OfflineStatus {
    /// Whether the whole value is held: a full read needs no pulls.
    pub fn complete(&self) -> bool {
        self.local_bytes >= self.total_bytes
    }
}

/// Names one kept query ([`Db::keep_offline_query`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeepId(pub i64);

/// One kept query, as [`Db::kept_offline`] lists it.
#[derive(Clone, Debug, PartialEq)]
pub struct Kept {
    pub id: KeepId,
    pub query: Query,
    pub binding: BTreeMap<String, Value>,
    pub columns: Vec<String>,
}

/// `_jazz_lv_keep` holds each kept query (`spec`: its query, binding and
/// sorted columns, postcard-encoded, so keeping the same thing twice finds
/// the first). Created by the first keep: a store that never keeps
/// anything offline keeps its file as it was.
const KEEP_DDL: &str = "CREATE TABLE IF NOT EXISTS _jazz_lv_keep \
 (id INTEGER PRIMARY KEY, spec BLOB NOT NULL UNIQUE)";

type Spec = (Query, BTreeMap<String, Value>, Vec<String>);

/// What a store keeps in memory about what it keeps offline.
#[derive(Default)]
pub(super) struct KeepState {
    /// The kept queries, loaded from `_jazz_lv_keep` on first use.
    kept: Option<BTreeMap<KeepId, Spec>>,
    /// Kept queries whose upstream read is attached, as attached.
    attached: BTreeMap<KeepId, PreparedQuery>,
    /// Roots found wholly held: a tree never loses a node while a cell
    /// names it, so these are not walked again.
    complete: HashSet<[u8; 32]>,
    /// `total_changes` after a pass that found every kept value complete:
    /// until the store changes, the next pass would find the same.
    settled_at: Option<u64>,
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// The kept queries, read from `_jazz_lv_keep` the first time they are
    /// needed.
    async fn kept_specs(&self) -> Result<BTreeMap<KeepId, Spec>, Error> {
        if let Some(kept) = &self.keep.borrow().kept {
            return Ok(kept.clone());
        }
        let exists: bool = self
            .conn
            .query_row(
                "SELECT count(*) > 0 FROM sqlite_master \
                 WHERE type = 'table' AND name = '_jazz_lv_keep'",
                [],
                |r| r.get(0),
            )
            .await
            .map_err(crate::values::storage)?;
        let mut kept = BTreeMap::new();
        if exists {
            let stored: Vec<(i64, Vec<u8>)> = (async {
                let mut statement = self
                    .conn
                    .prepare("SELECT id, spec FROM _jazz_lv_keep", true)?;
                {
                    statement
                        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                        .await?
                        .collect::<_>()
                        .await
                }
            })
            .await
            .map_err(crate::values::storage)?;
            for (id, spec) in stored {
                match postcard::from_bytes::<Spec>(&spec) {
                    Ok(spec) => {
                        kept.insert(KeepId(id), spec);
                    }
                    Err(error) => tracing::warn!(
                        target: "jazz::sync",
                        id,
                        "a kept-offline query does not decode, so it is skipped: {error}"
                    ),
                }
            }
        }
        self.keep.borrow_mut().kept = Some(kept.clone());
        Ok(kept)
    }

    /// The stored cell `column` of `row`, as this store's own reads see
    /// it, or `None` when the row is not held (or not readable here).
    async fn held_cell(
        &self,
        schema: Rc<Schema>,
        table: &str,
        row: RowUuid,
        column: &str,
    ) -> Result<Option<Sql>, Error> {
        let prepared = large_ops::PreparedCell::new(schema, table, row, column)?;
        match self.physical_cell(&prepared, self.reader()).await {
            Ok((_, cell)) => Ok(Some(cell)),
            Err(error) if error.code == ErrorCode::NotObserved => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// How much of `cell`'s value is held here, with the absent nodes to
    /// pull and the root they hang from. A root already found complete is
    /// not walked again.
    async fn cell_status(
        &self,
        cell: &Sql,
    ) -> Result<(OfflineStatus, Option<([u8; 32], Vec<ChunkRequest>)>), Error> {
        let value = match self.chunks.logical(cell.as_ref()).await? {
            Logical::Inline(bytes) => {
                let len = bytes.len() as u64;
                return Ok((
                    OfflineStatus {
                        local_bytes: len,
                        total_bytes: len,
                    },
                    None,
                ));
            }
            Logical::Chunked(value) => value,
        };
        let total = value.byte_length;
        let root = *value.root.object_hash.as_bytes();
        let full = OfflineStatus {
            local_bytes: total,
            total_bytes: total,
        };
        if self.keep.borrow().complete.contains(&root) {
            return Ok((full, None));
        }
        let (absent, missing) = crate::large::absent_nodes(&self.conn, &value).await?;
        if absent.is_empty() {
            self.keep.borrow_mut().complete.insert(root);
            return Ok((full, None));
        }
        let local = missing.map_or(0, |missing| total.saturating_sub(missing));
        Ok((
            OfflineStatus {
                local_bytes: local.min(total),
                total_bytes: total,
            },
            Some((root, absent)),
        ))
    }

    /// The ids of the rows `prepared` holds here, read locally.
    async fn kept_rows(&self, prepared: &PreparedQuery) -> Result<Vec<RowUuid>, Error> {
        let ids = PreparedQuery {
            query: prepared.query.clone().select(["id"]),
            ..prepared.clone()
        };
        let read = ReadSpec::of(
            &ReadOpts {
                tier: ReadTier::LocalOnly,
                ..ReadOpts::default()
            },
            self,
        )
        .await?;
        Ok(self
            .run_for_reader(&ids, None, &read, false)
            .await?
            .iter()
            .map(CurrentRow::row_uuid)
            .collect())
    }

    async fn total_changes(&self) -> Result<u64, Error> {
        self.conn
            .total_changes()
            .await
            .map_err(crate::values::storage)
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Keep `columns` of every row `prepared` matches offline: fetch their
    /// whole values now, and those of rows that join the query and of
    /// later versions as they arrive, while a link is up. Persisted.
    /// Columns must be bytes or string columns of an unbranched table, and
    /// the query a shape a synced read supports. Keeping the same query
    /// and columns again returns the same id.
    pub async fn keep_offline_query(
        &self,
        prepared: &PreparedQuery,
        columns: &[&str],
    ) -> Result<KeepId, Error> {
        let schema = self.operation_schema();
        let table = &prepared.query.table;
        let any = RowUuid::from_bytes([0; 16]);
        for column in columns {
            large_ops::PreparedCell::new(schema.clone(), table, any, column)?;
        }
        if columns.is_empty() {
            return Err(Error::new(
                ErrorCode::Query,
                "keeping values offline needs at least one column",
            ));
        }
        self.remote_shape(&prepared.query)?;
        let mut sorted: Vec<String> = columns.iter().map(|c| (*c).to_owned()).collect();
        sorted.sort();
        sorted.dedup();
        let spec: Spec = (prepared.query.clone(), prepared.binding.clone(), sorted);
        let encoded = postcard::to_allocvec(&spec).map_err(|error| {
            Error::new(
                ErrorCode::Query,
                format!("a query kept offline must encode: {error}"),
            )
        })?;
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        let mut kept = inner.kept_specs().await?;
        if let Some((id, _)) = kept.iter().find(|(_, held)| **held == spec) {
            return Ok(*id);
        }
        inner
            .conn
            .execute(KEEP_DDL, [])
            .await
            .map_err(crate::values::storage)?;
        inner
            .conn
            .execute(
                "INSERT INTO _jazz_lv_keep (spec) VALUES (?1)",
                [encoded.as_slice()],
            )
            .await
            .map_err(crate::values::storage)?;
        let id: i64 = inner
            .conn
            .query_row("SELECT last_insert_rowid()", [], |r| r.get(0))
            .await
            .map_err(crate::values::storage)?;
        kept.insert(KeepId(id), spec);
        {
            let mut keep = inner.keep.borrow_mut();
            keep.kept = Some(kept);
            keep.settled_at = None;
        }
        // The next tick attaches the query's read and asks for what is
        // absent.
        inner.wakes.wake_now();
        Ok(KeepId(id))
    }

    /// Keep `columns` of one row offline: [`Self::keep_offline_query`] of
    /// `table where id = row`.
    pub async fn keep_offline(
        &self,
        table: &str,
        row: RowUuid,
        columns: &[&str],
    ) -> Result<KeepId, Error> {
        let query = Query::from(table).filter(crate::query::eq(
            crate::query::col("id"),
            crate::query::lit(Value::Uuid(row.0)),
        ));
        let prepared = self.prepare_query(&query)?;
        self.keep_offline_query(&prepared, columns).await
    }

    /// Stop keeping a query offline. What is held stays until the row
    /// version that names it goes, as for any read; later reads pull only
    /// what they need again. Its upstream read is released. Releasing an
    /// id that is not kept does nothing.
    pub async fn release_offline(&self, id: KeepId) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        let mut kept = inner.kept_specs().await?;
        if kept.remove(&id).is_none() {
            return Ok(());
        }
        inner
            .conn
            .execute("DELETE FROM _jazz_lv_keep WHERE id = ?1", [id.0])
            .await
            .map_err(crate::values::storage)?;
        let detach = {
            let mut keep = inner.keep.borrow_mut();
            keep.kept = Some(kept);
            keep.attached.remove(&id)
        };
        if let Some(prepared) = detach {
            self.detach_remote(
                &prepared.query,
                &prepared.binding,
                false,
                &ReadViewSourceSpec::default(),
                sync::RemoteReach::REMOTE,
            );
        }
        Ok(())
    }

    /// The queries kept offline here.
    pub async fn kept_offline(&self) -> Result<Vec<Kept>, Error> {
        let kept = self.inner.without_overlay().kept_specs().await?;
        Ok(kept
            .into_iter()
            .map(|(id, (query, binding, columns))| Kept {
                id,
                query,
                binding,
                columns,
            })
            .collect())
    }

    /// How much of `column`'s value in `row` this store holds, kept
    /// offline or not; `None` when the row is not held here. A null cell
    /// holds 0 of 0 bytes.
    pub async fn offline_status(
        &self,
        table: &str,
        row: RowUuid,
        column: &str,
    ) -> Result<Option<OfflineStatus>, Error> {
        let schema = self.operation_schema();
        let inner = self.inner.without_overlay();
        let Some(cell) = inner.held_cell(schema, table, row, column).await? else {
            return Ok(None);
        };
        if matches!(cell, Sql::Null) {
            return Ok(Some(OfflineStatus::default()));
        }
        Ok(Some(inner.cell_status(&cell).await?.0))
    }

    /// How much of a kept query's values this store holds: the sum, over
    /// the rows of the query held here, of every kept column. `None` when
    /// `id` is not kept.
    pub async fn kept_status(&self, id: KeepId) -> Result<Option<OfflineStatus>, Error> {
        let inner = self.inner.without_overlay();
        let Some((query, binding, columns)) = inner.kept_specs().await?.remove(&id) else {
            return Ok(None);
        };
        let prepared = self.prepare_query_bound(&query, binding)?;
        let schema = self.operation_schema();
        let mut sum = OfflineStatus::default();
        for row in inner.kept_rows(&prepared).await? {
            for column in &columns {
                let Some(cell) = inner
                    .held_cell(schema.clone(), &query.table, row, column)
                    .await?
                else {
                    continue;
                };
                if matches!(cell, Sql::Null) {
                    continue;
                }
                let (status, _) = inner.cell_status(&cell).await?;
                sum.local_bytes += status.local_bytes;
                sum.total_bytes += status.total_bytes;
            }
        }
        Ok(Some(sum))
    }

    /// The client tick's keep-offline pass, ahead of its send: attach the
    /// upstream read of each kept query not yet attached (after an open),
    /// and ask for every node of a kept value this store lacks, with the
    /// whole value as the span its pull asks for. Once every kept value is
    /// complete, passes are skipped until the store changes.
    pub(super) async fn keep_offline_pass(&self) -> Result<(), Error> {
        let inner = self.inner.without_overlay();
        if !inner.upstream_connected() {
            return Ok(());
        }
        let kept = inner.kept_specs().await?;
        if kept.is_empty() {
            return Ok(());
        }
        let changes = inner.total_changes().await?;
        let all_attached = {
            let keep = inner.keep.borrow();
            kept.keys().all(|id| keep.attached.contains_key(id))
        };
        if all_attached && inner.keep.borrow().settled_at == Some(changes) {
            return Ok(());
        }
        let schema = self.operation_schema();
        let mut complete = true;
        for (id, (query, binding, columns)) in &kept {
            // A query the schema no longer admits waits for one that does.
            let Ok(prepared) = self.prepare_query_bound(query, binding.clone()) else {
                continue;
            };
            if !inner.keep.borrow().attached.contains_key(id) {
                if self
                    .attach_remote(
                        &prepared,
                        false,
                        &ReadViewSourceSpec::default(),
                        sync::RemoteReach::REMOTE,
                    )
                    .await
                    .is_some()
                {
                    inner
                        .keep
                        .borrow_mut()
                        .attached
                        .insert(*id, prepared.clone());
                }
                // Its rows are not here yet.
                complete = false;
            }
            for row in inner.kept_rows(&prepared).await? {
                for column in columns {
                    let cell = match inner
                        .held_cell(schema.clone(), &query.table, row, column)
                        .await
                    {
                        Ok(Some(cell)) if !matches!(cell, Sql::Null) => cell,
                        Ok(_) => continue,
                        // A column the schema dropped, or no longer large.
                        Err(error) if error.code == ErrorCode::Schema => continue,
                        Err(error) => return Err(error),
                    };
                    // The span is in base-tree bytes, which an edit tail
                    // may make longer or shorter than the value: all of it.
                    if let (_, Some((root, absent))) = inner.cell_status(&cell).await? {
                        inner.chunks.add_demand(absent, Some((root, 0..u64::MAX)));
                        complete = false;
                    }
                }
            }
        }
        inner.keep.borrow_mut().settled_at = complete.then_some(changes);
        Ok(())
    }
}

#[cfg(any(test, feature = "testing"))]
impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Whether a kept query's upstream read is attached (tests).
    pub fn kept_attached_for_test(&self, id: KeepId) -> bool {
        self.inner
            .without_overlay()
            .keep
            .borrow()
            .attached
            .contains_key(&id)
    }
}
