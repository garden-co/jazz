//! Who may insert into `__e2ee_merge_resolutions`, and what (E2EE protocol
//! §1.3, R20, §5.7; `INV-E2EE-MERGE-4`, `-5`).
//!
//! Core writes mark and copy rows itself ([`super::text_marks`]); nobody
//! else may. A session inserts a **resolution** row for one mark, and the
//! authority checks it in R20's order, refusing with the first that fails:
//!
//! ```text
//!   1. may the session update the target row, authoring the column?  authorization-denied
//!   2. is the resolution its commit's only write?                     malformed
//!   3. is there a mark at (tableId, branch, rowId, columnId, at)?     no-such-pending
//!   4. does it have no resolution yet?                                already-resolved
//!   5. does `inputs` equal the mark's?                                stale-inputs
//!   6. is the row framed right (`value` exactly for `merged`)?        malformed
//! ```
//!
//! The update-policy check comes first, so a session that may not update
//! the target row learns nothing about its marks: a target that does not
//! exist, is deleted, is not an encrypted text cell or is unreadable to the
//! session is refused exactly like one it may read but not update. There is
//! no ordering check: each mark resolves on its own.
//!
//! A resolution adds no version: versions, images and history are untouched
//! (`INV-E2EE-MERGE-5`). No writer updates or deletes a row of the table
//! (the system-table guard, H7).

use super::*;
use jazz_model::schema::MERGE_RESOLUTIONS_TABLE;
use uuid::Uuid;

/// How an insert into a table is admitted, as far as R20 goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MergeInsert {
    /// Not the merge table: the table's own policies decide.
    Other,
    /// Core's own mark or copy row ([`Store::insert_core_row`]).
    Core,
    /// A replica staging a session's row: the authority decides on upload.
    Staged,
    /// A session's resolution the authority accepted under R20: no
    /// application policy applies to it.
    Resolution,
}

/// The cell of a resolution or mark row a resolution names: (tableId,
/// branch, rowId, columnId, at).
type MarkKey = (Uuid, Vec<u8>, Uuid, Uuid, u64);

/// The cell record mechanism (E2EE_CRYPTO_FORMAT, "Cell record, version 1").
const CELL_RECORD: &[u8] = b"jazz.e2ee.cell-record";
/// The smallest cell record payload: the epoch and the shortest cipher
/// output.
const CELL_RECORD_MIN_PAYLOAD: usize = 47;

/// The common envelope's header (E2EE_CRYPTO_FORMAT, "Common envelope,
/// version 1"): the mechanism ID and version, and the payload after it.
fn envelope(bytes: &[u8]) -> Option<(&[u8], u32, &[u8])> {
    let rest = bytes.strip_prefix(b"JE2E\x01")?;
    let (&len, rest) = rest.split_first()?;
    let len = len as usize;
    if !(1..=64).contains(&len) || rest.len() < len + 4 {
        return None;
    }
    let (id, rest) = rest.split_at(len);
    if !id
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'))
    {
        return None;
    }
    let version = u32::from_be_bytes(rest[..4].try_into().ok()?);
    (version != 0).then_some((id, version, &rest[4..]))
}

/// Whether `bytes` is framed as a cell record (E2EE §4.1): its envelope,
/// its payload's length and the cipher output's envelope. Framing only:
/// Core holds no key and opens nothing.
pub(crate) fn framed_cell_record(bytes: &[u8]) -> bool {
    let Some((id, version, payload)) = envelope(bytes) else {
        return false;
    };
    id == CELL_RECORD
        && version == 1
        && payload.len() >= CELL_RECORD_MIN_PAYLOAD
        && envelope(&payload[36..]).is_some()
}

/// A refusal of a resolution for `reason` (E2EE §7).
fn refused(reason: Reason, detail: impl std::fmt::Display) -> Error {
    rejected_for(reason, format!("{}: {detail}", reason.as_str()))
}

/// The refusal of check 1, and of everything that cannot name a target the
/// session may update: one message, whatever the cause.
fn may_not_resolve() -> Error {
    denied(format_args!(
        "a resolution needs an update of its target row that the session may make: the row \
         does not exist, or the session may not update it"
    ))
}

/// The refusal of a commit holding a resolution and any other write.
fn not_alone() -> Error {
    refused(
        Reason::Malformed,
        "a resolution is the only write of its commit",
    )
}

/// The refusal of a mark or copy row from anyone but Core.
fn core_alone(role: &str) -> Error {
    denied(format_args!(
        "a {role} row of `{MERGE_RESOLUTIONS_TABLE}` is written by Core alone"
    ))
}

/// The value a cell holds: `None` for NULL or a cell not given.
fn given(value: Option<&Value>) -> Option<&Value> {
    match value? {
        Value::Nullable(None) => None,
        Value::Nullable(Some(inner)) => given(Some(inner)),
        value => Some(value),
    }
}

/// Cell `name` (by its logical name) of a merge table row, whose cells a
/// write names by logical or (an upload) by stored names.
fn merge_cell<'a>(
    merges: &Table,
    cells: &'a BTreeMap<String, Value>,
    name: &str,
) -> Option<&'a Value> {
    given(
        cells
            .get(name)
            .or_else(|| cells.get(merges.stored_name(name))),
    )
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// A resolution in the unit being applied: it must be the unit's only
    /// write so far, and [`Self::resolution_alone`] sees that it stays so.
    fn note_resolution(&self) -> Result<(), Error> {
        if self.deferred.borrow().is_some() {
            let (writes, resolution) = self.unit_shape.get();
            if writes > 1 || resolution {
                return Err(not_alone());
            }
            self.unit_shape.set((writes, true));
        }
        Ok(())
    }

    /// At the end of a unit: a resolution it holds is its only write.
    pub(super) fn resolution_alone(&self) -> Result<(), Error> {
        let (writes, resolution) = self.unit_shape.replace((0, false));
        if resolution && writes > 1 {
            return Err(not_alone());
        }
        Ok(())
    }

    /// Whether an insert into `table` is R20's to admit, and how
    /// ([`MergeInsert`]). Run before the row is inserted, so the checks see
    /// the table as the insert finds it. `stamp` is how the insert stamps
    /// its row: a no-op update by the same session would stamp the target
    /// row alike.
    pub(super) async fn admit_merge_insert(
        &self,
        write: &WriteTable,
        cells: &BTreeMap<String, Value>,
        stamp: &Stamp,
        who: Who,
        seq: u64,
    ) -> Result<MergeInsert, Error> {
        let table = &write.table;
        if !cfg!(feature = "e2ee-text-merge")
            || Self::logical_table_name(&self.names(), table) != MERGE_RESOLUTIONS_TABLE
        {
            return Ok(MergeInsert::Other);
        }
        if self.core_merge_write.get() {
            return Ok(MergeInsert::Core);
        }
        let merges = self.merge_table()?;
        let cell = |name: &str| merge_cell(&merges, cells, name);
        let role = match cell("role") {
            Some(Value::String(role)) => role.as_str(),
            _ => "",
        };
        // Mark and copy rows are Core's alone: a replica refuses one at
        // once, rather than show it to its own reads until the upload is
        // refused.
        if matches!(role, "mark" | "copy") && self.client().is_some() {
            return Err(core_alone(role));
        }
        // Only the authority decides a resolution (E2EE §5.7, "Relays and
        // shards"): a replica stages it like any write. That it is its
        // commit's only write is the commit's shape, though, which the
        // replica knows as well: it refuses a bundle at once.
        if self.client().is_some() {
            self.note_resolution()?;
            return Ok(MergeInsert::Staged);
        }
        // Mark and copy rows are Core's alone, and resolutions a session's:
        // the backend holds no keys (§1.4), and the authority's own API is
        // no resolver. Refused before anything is looked up.
        let Who::Session(author) = who else {
            return Err(denied(format_args!(
                "only Core writes `{MERGE_RESOLUTIONS_TABLE}` rows other than a session's \
                 resolution"
            )));
        };
        if matches!(role, "mark" | "copy") {
            return Err(core_alone(role));
        }
        let key = match (
            cell("tableId"),
            cell("branch"),
            cell("rowId"),
            cell("columnId"),
            cell("at"),
        ) {
            (
                Some(Value::Uuid(table_id)),
                Some(Value::Bytes(branch)),
                Some(Value::Uuid(row)),
                Some(Value::Uuid(column)),
                Some(Value::I64(at)),
            ) if *at >= 0 => (*table_id, branch.clone(), *row, *column, *at as u64),
            _ => return Err(may_not_resolve()),
        };
        // 1. The update policy, before anything else.
        if !self
            .may_resolve(&write.policies, &key, author, stamp, seq)
            .await?
        {
            return Err(may_not_resolve());
        }
        // 2. A resolution is its commit's only write: no batch, no other
        // write. So a refusal of it is about exactly this mark, and a write
        // bundled with it cannot sway its checks.
        self.note_resolution()?;
        // 3.–5. The mark, its resolution and its inputs.
        let Some(inputs) = self.mark_inputs(&key).await? else {
            return Err(refused(
                Reason::NoSuchPending,
                "no mark at this cell and seq",
            ));
        };
        if self.resolution_count(&key).await? > 0 {
            return Err(refused(
                Reason::AlreadyResolved,
                "the mark has a resolution; the first one stands",
            ));
        }
        if !matches!(cell("inputs"), Some(Value::Bytes(given)) if *given == inputs) {
            return Err(refused(
                Reason::StaleInputs,
                "the inputs digest is not the mark's",
            ));
        }
        // 6. Framing.
        if role != "resolution" {
            return Err(refused(Reason::Malformed, "`role` is not `resolution`"));
        }
        if let Some(name) = ["base", "held", "sent", "chain"]
            .into_iter()
            .find(|name| cell(name).is_some())
        {
            return Err(refused(
                Reason::Malformed,
                format_args!("a resolution has no `{name}`"),
            ));
        }
        let value = match cell("value") {
            Some(value) => Some(self.logical_bytes("value", value).await?),
            None => None,
        };
        match (cell("kind"), value) {
            (Some(Value::String(kind)), Some(value)) if kind == "merged" => {
                if !framed_cell_record(&value) {
                    return Err(refused(
                        Reason::Malformed,
                        "`value` is not a framed cell record",
                    ));
                }
            }
            (Some(Value::String(kind)), None) if kind == "unreadable" => {}
            _ => {
                return Err(refused(
                    Reason::Malformed,
                    "`kind` is `merged` with a `value`, or `unreadable` without one",
                ));
            }
        }
        Ok(MergeInsert::Resolution)
    }

    /// R20's check 1: whether `author` may make a no-op update of the
    /// target row on its branch that authors the target column, on the
    /// committed image: the read policy and `USING` over the image, and
    /// `WITH CHECK` (or `USING` without one) over it as the update would
    /// leave it, stamped `$updatedBy`/`$updatedAt` by `stamp`. A target that
    /// is no encrypted text cell, or a row that is absent or deleted, does
    /// not pass.
    async fn may_resolve(
        &self,
        policies: &Rc<Schema>,
        (table_id, branch, row, column_id, _): &MarkKey,
        author: AuthorSubject,
        stamp: &Stamp,
        seq: u64,
    ) -> Result<bool, Error> {
        let Some((stored, _)) = self.merge_target_cell(*table_id, *column_id).await? else {
            return Ok(false);
        };
        let Some(table) = policies.tables.values().find(|t| t.stored == stored) else {
            return Ok(false);
        };
        let row = RowUuid(*row);
        let session = self.session(author);
        let update = &table.policies.update;
        let (read, using) = (
            self.holds_on_committed(policies, table, row, branch, seq, None, |ctx| {
                ctx.operation_policy(table, Operation::Select, "a", &session)
            })
            .await?,
            self.holds_on_committed(policies, table, row, branch, seq, None, |ctx| {
                ctx.policy_clause(update.using.as_ref(), table, "a", &session)
            })
            .await?,
        );
        if !(read && using) {
            return Ok(false);
        }
        let check = update.with_check.as_ref().or(update.using.as_ref());
        self.holds_on_committed(policies, table, row, branch, seq, Some(stamp), |ctx| {
            ctx.policy_clause(check, table, "a", &session)
        })
        .await
    }

    /// Whether `policy` holds for `row`'s live version on branch `key` as
    /// committed before the unit at `seq` (its other rows read as of then
    /// too), with the row's update stamp replaced by `stamp`'s when given.
    ///
    /// It reads the rows stored on `key` itself, with no branch view, so a
    /// row the branch only inherits from its base is not found and does not
    /// pass. A mark's target always has a row of its own there: the merged
    /// write that made the mark wrote it on its branch (a resolution of an
    /// inherited cell is the base branch mark's, E2EE §5.7, "Branches").
    #[allow(clippy::too_many_arguments)]
    async fn holds_on_committed(
        &self,
        schema: &Schema,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        seq: u64,
        stamp: Option<&Stamp>,
        policy: impl FnOnce(&mut Ctx<'_>) -> Result<String, Error>,
    ) -> Result<bool, Error> {
        // The image as committed before the unit, never the unit's own
        // writes. No test can tell the two apart: a resolution is its
        // commit's only write (check 2), so a unit that wrote anything else
        // is refused whatever this sees. The cut keeps check 1 from ever
        // depending on that order.
        let cut = Cut {
            unsettled: false,
            seq: self.own_pos(seq.saturating_sub(1)),
            own: self.own_rank(seq),
            extra: Vec::new(),
            overlay: Some(CutOverlay::Grounded(Arc::default())),
            inserted: Arc::default(),
            derived: false,
        };
        let binding = BTreeMap::new();
        let claims = Session::default();
        let mut ctx = Ctx::new(schema, None, &claims, &binding)
            .with_cut(Some(cut), false)
            .with_namespace(self.identity_namespace(schema.policy_schema()).await?);
        let condition = policy(&mut ctx)?;
        let mut source = ctx.source(table)?;
        if let Some(stamp) = stamp {
            // The image as the update leaves it: the same cells, stamped.
            let updated = stamp.updated();
            let mut columns = "rid, id, _branch, _clock, _writer, _state".to_owned();
            for column in table.stored() {
                let stored = quote(&column.stored);
                match updated.iter().find(|(name, _)| *name == column.stored) {
                    Some((_, value)) => {
                        ctx.params.push(value.clone());
                        let term = format!("?{}", ctx.params.len());
                        columns.push_str(&format!(", {term} AS {stored}"));
                    }
                    None => columns.push_str(&format!(", {stored}")),
                }
            }
            source = format!("(SELECT {columns} FROM {source})");
        }
        let mut params = ctx.params;
        params.push(Sql::Blob(row.0.as_bytes().to_vec()));
        params.push(Sql::Blob(key.to_vec()));
        let sql = format!(
            "SELECT COALESCE({condition}, 0) FROM {source} AS a \
             WHERE a.id = ?{} AND a._branch = ?{} AND (a._state & {STATE_DELETED}) = 0",
            params.len() - 1,
            params.len()
        );
        let value: Option<i64> = self
            .conn
            .cached_row(&sql, params_from_iter(params.iter()), |r| r.get(0))
            .await
            .optional()
            .map_err(storage)?;
        Ok(value.is_some_and(|value| value != 0))
    }

    /// The rows of the merge table at a mark's cell and seq with `role`, as
    /// (statement, parameters) selecting `what`.
    async fn at_mark(
        &self,
        what: &str,
        role: &str,
        (table_id, branch, row, column_id, at): &MarkKey,
    ) -> Result<(String, Vec<Option<Sql>>), Error> {
        let merges = self.merge_table()?;
        let col = |name: &str| quote(merges.stored_name(name));
        let sql = format!(
            "SELECT {what} FROM {table} WHERE {t} = ?1 AND {r} = ?2 AND {c} = ?3 AND {b} = ?4 \
             AND _branch = ?5 AND {role_col} = ?6 AND {at_col} = ?7",
            what = what.replace("{inputs}", &col("inputs")),
            table = quote(&merges.stored),
            t = col("tableId"),
            r = col("rowId"),
            c = col("columnId"),
            b = col("branch"),
            role_col = col("role"),
            at_col = col("at"),
        );
        let bind = |value: Value| crate::values::to_sql(&value);
        Ok((
            sql,
            vec![
                bind(Value::Uuid(*table_id))?,
                bind(Value::Uuid(*row))?,
                bind(Value::Uuid(*column_id))?,
                bind(Value::Bytes(branch.clone()))?,
                Some(Sql::Blob(Vec::new())),
                bind(Value::String(role.to_owned()))?,
                Some(Sql::Integer(*at as i64)),
            ],
        ))
    }

    /// The inputs digest of the mark at `key`, if there is one.
    async fn mark_inputs(&self, key: &MarkKey) -> Result<Option<Vec<u8>>, Error> {
        let (sql, params) = self.at_mark("{inputs}", "mark", key).await?;
        self.conn
            .cached_row(&sql, params_from_iter(params.iter()), |r| r.get(0))
            .await
            .optional()
            .map_err(storage)
    }

    /// How many resolutions the mark at `key` has: 0 or 1.
    async fn resolution_count(&self, key: &MarkKey) -> Result<i64, Error> {
        let (sql, params) = self.at_mark("count(*)", "resolution", key).await?;
        self.conn
            .cached_row(&sql, params_from_iter(params.iter()), |r| r.get(0))
            .await
            .map_err(storage)
    }

    /// After a resolution's insert: it is its mark's only one (E2EE §1.3,
    /// the table's key). R20's `already-resolved` makes it so.
    #[cfg(debug_assertions)]
    pub(super) async fn assert_one_resolution(
        &self,
        cells: &BTreeMap<String, Value>,
    ) -> Result<(), Error> {
        let merges = self.merge_table()?;
        let cell = |name: &str| merge_cell(&merges, cells, name);
        if let (
            Some(Value::Uuid(t)),
            Some(Value::Bytes(b)),
            Some(Value::Uuid(r)),
            Some(Value::Uuid(c)),
            Some(Value::I64(at)),
        ) = (
            cell("tableId"),
            cell("branch"),
            cell("rowId"),
            cell("columnId"),
            cell("at"),
        ) {
            let count = self
                .resolution_count(&(*t, b.clone(), *r, *c, *at as u64))
                .await?;
            debug_assert_eq!(count, 1, "a second resolution of one mark (E2EE §1.3, R20)");
        }
        Ok(())
    }
}

/// Where a write is placed: its own row, but a row of
/// `__e2ee_merge_resolutions` lives with its **target** row (E2EE §5.7,
/// "Relays and shards"; SPEC 15 `INV-SHARD-7`): marks, copies and
/// resolutions are placed, held and moved by the target row's key.
impl<Driver: SqlConnection + Send> Store<Driver> {
    /// The rows `ops` write, placed ([`Self::placement_row`]), each once.
    pub(crate) async fn placement_rows(
        &self,
        ops: &[super::WireOp],
    ) -> Result<Vec<shard::HeldRow>, Error> {
        let mut rows = Vec::with_capacity(ops.len());
        for op in ops {
            rows.push(self.placement_row(op).await?);
        }
        rows.sort();
        rows.dedup();
        Ok(rows)
    }

    /// The row `op` is placed with: for a merge table row, the target row
    /// `(tableId, rowId)` names, by its stored table; for any other row (or
    /// a merge row naming no table this store knows), its own.
    pub(crate) async fn placement_row(&self, op: &super::WireOp) -> Result<shard::HeldRow, Error> {
        let own = shard::HeldRow {
            table: op.table().to_owned(),
            row: op.write.row(),
        };
        if !cfg!(feature = "e2ee-text-merge") {
            return Ok(own);
        }
        let Ok(merges) = self.merge_table() else {
            return Ok(own);
        };
        let cells = match &op.write {
            super::WireWrite::Insert { table, cells, .. }
                if *table == merges.stored || table == MERGE_RESOLUTIONS_TABLE =>
            {
                cells
            }
            _ => return Ok(own),
        };
        let cell = |name: &str| merge_cell(&merges, cells, name);
        let (Some(Value::Uuid(table_id)), Some(Value::Uuid(row))) =
            (cell("tableId"), cell("rowId"))
        else {
            return Ok(own);
        };
        Ok(self
            .merge_target(*table_id)
            .await?
            .map_or(own, |table| shard::HeldRow {
                table: table.stored,
                row: *row.as_bytes(),
            }))
    }
}

#[cfg(any(test, feature = "testing"))]
impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Insert `cells` into `__e2ee_merge_resolutions` as Core inserts its
    /// own mark and copy rows, which no other writer may (R20): for tests
    /// that need a merge row without making a merged write.
    pub async fn insert_core_merge_row_for_test(
        &self,
        cells: BTreeMap<String, Value>,
    ) -> Result<RowUuid, Error> {
        let core = self.inner.without_overlay().core_merge_write.replace(true);
        let inserted = self
            .insert(MERGE_RESOLUTIONS_TABLE, cells, InsertOptions::default())
            .await;
        self.inner.without_overlay().core_merge_write.set(core);
        inserted.map(|handle| handle.row)
    }
}

#[cfg(feature = "testing")]
impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Every stored row of `table` and of its history, each as its cells
    /// SQL-quoted in column order, sorted: what "byte-identical" compares.
    pub async fn stored_rows_for_test(&self, table: &str) -> Result<Vec<String>, Error> {
        let schema = self.operation_schema();
        let stored = schema.table(table)?.stored.clone();
        let inner = self.inner.without_overlay();
        let mut out = Vec::new();
        for name in [stored.clone(), format!("{stored}__h")] {
            let columns: Vec<String> = inner
                .conn
                .prepare("SELECT name FROM pragma_table_info(?1) ORDER BY cid", true)
                .map_err(storage)?
                .query_map(crate::storage::params![name.clone()], |r| {
                    r.get::<_, String>(0)
                })
                .await
                .map_err(storage)?
                .collect::<Vec<_>>()
                .await
                .map_err(storage)?;
            if columns.is_empty() {
                continue;
            }
            let cells = columns
                .iter()
                .map(|c| format!("quote({})", quote(c)))
                .collect::<Vec<_>>()
                .join(" || ',' || ");
            let rows: Vec<String> = inner
                .conn
                .prepare(
                    &format!("SELECT {cells} FROM {} ORDER BY 1", quote(&name)),
                    true,
                )
                .map_err(storage)?
                .query_map(crate::storage::params![], |r| r.get::<_, String>(0))
                .await
                .map_err(storage)?
                .collect::<Vec<_>>()
                .await
                .map_err(storage)?;
            out.extend(rows.into_iter().map(|row| format!("{name}: {row}")));
        }
        Ok(out)
    }
}

/// Framing against the pinned bytes of E2EE_CRYPTO_FORMAT: a unit test, as
/// the example is no value a client could seal (the integration tests frame
/// their own values).
#[cfg(test)]
mod tests {
    use super::framed_cell_record;

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    /// The framing example of E2EE_CRYPTO_FORMAT, "Cell record, version 1".
    const EXAMPLE: &str = "4a45324501156a617a7a2e653265652e63656c6c2d7265636f72640000000130303030303030302d303030302d343030302d383030302d3030303030303030303030304a45324501047465737400000001aa";

    #[test]
    fn the_pinned_cell_record_example_is_framed() {
        assert!(framed_cell_record(&hex(EXAMPLE)));
    }

    #[test]
    fn misframed_records_are_refused() {
        let good = hex(EXAMPLE);
        let mut other_version = good.clone();
        other_version[30] = 2;
        let mut other_magic = good.clone();
        other_magic[0] = b'X';
        let mut bad_inner = good.clone();
        let inner = good.len() - 15;
        bad_inner[inner] = b'X';
        for bad in [
            &[][..],
            &good[..good.len() - 16],
            &other_version,
            &other_magic,
            &bad_inner,
            b"JE2E\x01\x04test\x00\x00\x00\x01",
        ] {
            assert!(!framed_cell_record(bad), "{bad:?}");
        }
    }
}
