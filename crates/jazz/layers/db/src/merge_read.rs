//! What a keyed replica's read needs to show an encrypted text cell's
//! effective value (E2EE protocol §5.7 "Readers holding keys", core hooks
//! H12): Core gathers it from the store, the hooks open and merge it.
//!
//! The hooks never await and never read the store, so before they open a
//! read's rows Core looks up, for each encrypted text cell, the cell's
//! origin (derived on the authority; on a replica, the annotation its
//! upstream sent) and, when that origin is a mark, the mark's resolution
//! and its inputs as stored, recursing through every `Effective` input
//! that is pending itself ([`Store::merge_cells`]). Rows without marks
//! cost the origin lookup alone.
//!
//! ```text
//!   row at (key, seq) ──► origin ──┬─ no mark: read as stored
//!                                  ├─ mark: resolution? + inputs ──► MergeCell::Derive
//!                                  └─ not held: fetch ──► MergeCell::Pending
//! ```
//!
//! What is not held yet is fetched: the mark's inputs with
//! `FetchMergeInputs`, an image without its annotation by asking for the
//! row again. Until they arrive the row is `merge-pending`; their arrival
//! re-runs the live reads of the table ([`Store::refresh_merge_reads`]).

use super::*;
use crate::db::text_marks::{CellOrigin, sealed_text};
use crate::e2ee::{
    MergeCell, MergeCells, MergeDerivation, MergeInput, MergeInputs, MergeMark, MergeMarkRow,
    MergeResolution,
};

/// How many marks one cell's derivation gathers at most before the store
/// reports the cell `merge-pending`: a guard against a corrupt store. The
/// hooks' cache of derived values keeps real derivations short: a mark
/// derived once is not gathered again.
const MAX_MERGE_MARKS: usize = 65_536;

/// How long a fetch is not repeated while its answer may still be on its
/// way: the operation timeout (E2EE §4.4).
const REFETCH_AFTER: std::time::Duration = std::time::Duration::from_secs(10);

/// A fetch Core sends for a read: one mark's inputs, or (with `at` of
/// `u64::MAX` and no column) a row whole, for its annotations.
pub(crate) type FetchKey = (String, [u8; 16], Vec<u8>, String, u64);

/// What a gather found: held, or not held yet (fetched).
enum Found<T> {
    Held(T),
    Missing,
}

/// The cell a derivation is for: table (its name and stored name), row,
/// branch key and column; and the cut of the read it is for, if the read
/// has one (a serializable transaction's snapshot, or a replica's read
/// held at its upstream position).
#[derive(Clone, Copy)]
struct Cell<'a> {
    table: &'a str,
    stored: &'a str,
    row: RowUuid,
    key: &'a [u8],
    column: &'a crate::values::Column,
    cut: Option<&'a crate::compile::Cut>,
}

/// An input as found: a stored cell, or the mark it is pending at.
#[derive(Clone)]
enum Ref {
    Stored(Option<Vec<u8>>),
    Mark((Vec<u8>, u64)),
}

/// A mark as gathered.
struct Loaded {
    resolution: Option<MergeResolution>,
    /// A resolution stored after the read's cut ([`MergeMark::after_cut`]).
    after_cut: Option<MergeResolution>,
    /// The hooks could not open its resolution: it is gathered as a
    /// pending mark is, inputs and the marks below them.
    unopened: bool,
    inputs: Option<([Ref; 3], Vec<Vec<u8>>)>,
    row: Option<MergeMarkRow>,
}

/// The image a row read stands for, as far as its encrypted text cell goes.
enum ImageOf {
    /// The row's own stored cell is the effective value (a version that
    /// wrote it, or one with nothing under it).
    Stored,
    /// The cell is as in the accepted image at (branch key, seq).
    At(Vec<u8>, u64),
    /// An unsettled version whose cell came from an image this store
    /// cannot identify.
    Unknown,
}

/// What a row's pending ops say about a local unsettled version's cell
/// ([`Store::pending_authored`]).
enum Pending {
    /// None writes the row on this branch: not this store's own commit.
    None,
    /// Some do: whether any wrote the column, and the accepted version the
    /// oldest was built on.
    Ops(bool, Option<(Vec<u8>, u64)>),
    /// One names a branch this store cannot resolve.
    Unresolved,
}

/// Whether a pending op whose target is `target` (JSON, as stored) writes
/// branch `key`; `None` when its branch cannot be told (an unparseable
/// target, or a selector `resolve` refuses): the caller fails closed.
fn op_on_key(
    target: Option<&str>,
    key: &[u8],
    resolve: impl Fn(&crate::protocol::BranchSelector) -> Result<Vec<u8>, Error>,
) -> Option<bool> {
    let Some(target) = target else {
        return Some(true);
    };
    let target = serde_json::from_str::<super::WireTarget>(target).ok()?;
    let head = match &target {
        super::WireTarget::Root => return Some(true),
        super::WireTarget::Exact(head)
        | super::WireTarget::View { head, .. }
        | super::WireTarget::FrozenView { head, .. } => head,
    };
    resolve(head).ok().map(|head| head == key)
}

/// A selector as pending ops store it (by stored column names), by the
/// names `table` reads.
fn schema_selector(
    table: &Table,
    stored: &crate::protocol::BranchSelector,
) -> crate::protocol::BranchSelector {
    crate::protocol::BranchSelector {
        values: stored
            .values
            .iter()
            .map(|(name, value)| {
                let name = table
                    .by_stored(name)
                    .map_or(name.as_str(), |column| column.name.as_str());
                (name.to_owned(), value.clone())
            })
            .collect(),
    }
}

/// The fetches one read needs.
#[derive(Default)]
struct Fetches {
    marks: BTreeSet<FetchKey>,
    rows: BTreeSet<(String, [u8; 16], Vec<u8>)>,
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Whether `prepared` reads a table with encrypted text columns.
    pub(crate) fn reads_sealed_text(&self, prepared: &PreparedQuery) -> bool {
        let owner = self.owner();
        prepared
            .source_schema(&owner)
            .table(&prepared.query.table)
            .is_ok_and(|table| table.columns.iter().any(sealed_text))
    }

    /// The effective-value inputs of the encrypted text cells of `rows`,
    /// which `prepared` read at `cut` (none: the store's current state),
    /// for the hooks that open them (H12); with `fetch`, what is missing
    /// is asked for upstream. A resolution the cut does not see goes to the
    /// hooks as [`MergeMark::after_cut`]: they derive the mark as the cut
    /// shows it (E2EE §5.7 "Serializable transactions", SPEC 3
    /// `INV-TX-14`), and take that resolution only where they cannot,
    /// rather than leave the cell `merge-pending`. Empty for a table with no
    /// encrypted text column and for an aggregate.
    pub(crate) async fn merge_cells(
        &self,
        prepared: &PreparedQuery,
        rows: &[CurrentRow],
        view: Option<&crate::compile::View>,
        cut: Option<&crate::compile::Cut>,
        fetch: bool,
    ) -> Result<MergeCells, Error> {
        let mut out = MergeCells::new();
        if rows.is_empty() || prepared.query.aggregate.is_some() || self.merge_table().is_err() {
            return Ok(out);
        }
        let owner = self.owner();
        let schema = prepared.source_schema(&owner);
        let Ok(table) = schema.table(&prepared.query.table) else {
            return Ok(out);
        };
        let columns: Vec<&crate::values::Column> =
            table.columns.iter().filter(|c| sealed_text(c)).collect();
        if columns.is_empty() {
            return Ok(out);
        }
        let mut fetches = Fetches::default();
        for row in rows {
            for column in &columns {
                let Some(cell) = row.cell(&column.name) else {
                    continue;
                };
                let (key, image) = match self.read_image(table, column, row, &cell, view).await? {
                    ImageOf::Stored => continue,
                    ImageOf::At(key, image) => (key, image),
                    // An unsettled version over an image this store cannot
                    // identify: never a guess, never its bytes as sent.
                    ImageOf::Unknown => {
                        out.insert(
                            (row.id, row.seq.t(), column.name.clone()),
                            MergeCell::Pending,
                        );
                        continue;
                    }
                };
                let slot = (row.id, row.seq.t(), column.name.clone());
                let cell = Cell {
                    table: &table.name,
                    stored: &table.stored,
                    row: row.id,
                    key: &key,
                    column,
                    cut,
                };
                match self.cell_derivation(cell, image, &mut fetches).await? {
                    Found::Held(None) => {}
                    Found::Held(Some(derivation)) => {
                        out.insert(slot, MergeCell::Derive(derivation));
                    }
                    Found::Missing => {
                        out.insert(slot, MergeCell::Pending);
                    }
                }
            }
        }
        // A `LocalOnly` read asks for nothing (E2EE §4.6).
        if fetch {
            self.send_merge_fetches(fetches).await?;
        }
        Ok(out)
    }

    /// The image whose cell `cell` of `column` row `row` read: its branch
    /// key and the accepted seq its origin is found at. `None` when the
    /// cell is effective as stored: a local unsettled version that wrote
    /// the column (its writer built it on effective values), or a version
    /// this store no longer holds.
    async fn read_image(
        &self,
        table: &Table,
        column: &crate::values::Column,
        row: &CurrentRow,
        cell: &Value,
        view: Option<&crate::compile::View>,
    ) -> Result<ImageOf, Error> {
        let sql = format!(
            "SELECT _branch, {col} FROM {current} WHERE id = ?1 AND _clock = ?2 \
             UNION ALL SELECT _branch, {col} FROM {history} WHERE id = ?1 AND _clock = ?2 \
             AND (_state & {STATE_AS_SENT}) = 0",
            col = quote(&column.stored),
            current = quote(&table.stored),
            history = quote(&format!("{}__h", table.stored)),
        );
        let mut statement = self.conn.prepare(&sql, true).map_err(storage)?;
        let found: Vec<(Vec<u8>, Sql)> = statement
            .query_map(
                crate::storage::params![row.id.0.as_bytes().to_vec(), row.seq.t()],
                |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, Sql>(1)?)),
            )
            .await
            .map_err(storage)?
            .collect::<Vec<_>>()
            .await
            .map_err(storage)?;
        drop(statement);
        let mut keys: Vec<(Vec<u8>, Sql)> = Vec::new();
        for (key, stored) in found {
            if !keys.iter().any(|(k, _)| *k == key) {
                keys.push((key, stored));
            }
        }
        let key = match keys.len() {
            0 => return Ok(ImageOf::Stored),
            1 => keys.pop().expect("one").0,
            // One commit wrote the row on several branches at this
            // clock: the image read is the one holding these bytes, the
            // first by branch key if several hold the same ones.
            _ => {
                keys.sort_by(|a, b| a.0.cmp(&b.0));
                let mut matching = None;
                for (key, stored) in keys {
                    // A chunked cell whose chunks are not here yet cannot be
                    // compared (they were asked for; their arrival re-runs).
                    let value = match column_from_sql(column, stored.as_ref(), &self.chunks).await {
                        Ok(value) => value,
                        Err(error) if crate::large::is_missing(&error) => continue,
                        Err(error) => return Err(error),
                    };
                    if value.as_ref() == Some(cell) {
                        matching = Some(key);
                        break;
                    }
                }
                match matching {
                    Some(key) => key,
                    None => return Ok(ImageOf::Stored),
                }
            }
        };
        if row.seq.accepted() {
            return Ok(ImageOf::At(key, row.seq.seq));
        }
        // A local unsettled version: one that authored the column shows
        // what its writer wrote (built on effective values); any other
        // shows the cell of the newest settled image it stands over (SPEC 4
        // `INV-REF-4`). What it authored is its own pending commits' ops.
        let mut built_on = None;
        let authored = match self
            .pending_authored(table, (row.id, &key), &column.stored)
            .await?
        {
            Pending::Ops(authored, base) => {
                built_on = base;
                authored
            }
            // An op whose branch this store cannot tell: whether it wrote
            // the cell is unknown, so the cell is not established
            // (`INV-E2EE-MERGE-3`: never the value as sent).
            Pending::Unresolved => return Ok(ImageOf::Unknown),
            // Not this store's own commit (a relay's version it was
            // shipped): what the version records.
            Pending::None => {
                let touched: Option<Vec<u8>> = self
                    .conn
                    .cached_row(
                        &format!(
                            "SELECT _touched FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock = ?3",
                            quote(&table.stored)
                        ),
                        crate::storage::params![
                            row.id.0.as_bytes().to_vec(),
                            key.clone(),
                            row.seq.t()
                        ],
                        |r| r.get::<_, Option<Vec<u8>>>(0),
                    )
                    .await
                    .optional()
                    .map_err(storage)?
                    .flatten();
                let code = self.column_code(&table.stored, &column.stored).await?;
                conflicts::authors(touched.as_deref(), code)
            }
        };
        if authored {
            return Ok(ImageOf::Stored);
        }
        // It stands over a settled image whose cell it carries unwritten:
        // the version its writer built it on, the branch's newest, or (a
        // first copy through a branch view) the base branch's version, live
        // or at the frozen base's cut. The one holding these very bytes is
        // it; with none, the first that exists.
        let mut candidates: Vec<(Vec<u8>, u64)> = Vec::new();
        if let Some(settled) = self
            .version_at_or_before(&table.stored, row.id, &key, MAX_SEQ)
            .await?
        {
            candidates.push((key.clone(), settled));
        }
        candidates.extend(built_on);
        if let Some(view) = view
            && let Some(base) = &view.base
        {
            let base_key = table.selector_key(base)?;
            let settled = match &view.base_cut {
                None => {
                    self.version_at_or_before(&table.stored, row.id, &base_key, MAX_SEQ)
                        .await?
                }
                Some(cut) => self
                    .existing_at(&table.stored, row.id, &base_key, Some(cut))
                    .await?
                    .filter(|(at, _)| at.accepted())
                    .map(|(at, _)| at.seq),
            };
            candidates.extend(settled.map(|settled| (base_key, settled)));
        }
        for (candidate_key, seq) in &candidates {
            let Some(sql) = self
                .read_ref(
                    (&table.stored, row.id),
                    &CellRef::Sent(candidate_key.clone(), *seq),
                    &column.stored,
                )
                .await?
            else {
                continue;
            };
            let value = match column_from_sql(column, sql.as_ref(), &self.chunks).await {
                Ok(value) => value,
                Err(error) if crate::large::is_missing(&error) => continue,
                Err(error) => return Err(error),
            };
            #[cfg(feature = "testing")]
            if self.unnameable_merge_images.get() {
                continue;
            }
            if value.as_ref() == Some(cell) {
                return Ok(ImageOf::At(candidate_key.clone(), *seq));
            }
        }
        // None holds these bytes: the image it stands over is not one this
        // store can name, so the cell is not established.
        Ok(if candidates.is_empty() {
            ImageOf::Stored
        } else {
            ImageOf::Unknown
        })
    }

    /// The origin of the cell of the image at `image`, as far as that
    /// version alone tells it, for an image that came without an
    /// annotation: a mark at the version is its origin. `None` for any
    /// other: only the upstream can tell, and the row is asked for again.
    async fn own_origin(
        &self,
        (stored, row, key): (&str, RowUuid, &[u8]),
        column: &crate::values::Column,
        image: u64,
    ) -> Result<Option<CellOrigin>, Error> {
        if !self
            .merge_rows_at((stored, row, key), &column.stored, image, &["mark"])
            .await?
            .is_empty()
        {
            let resolved = !self
                .merge_rows_at((stored, row, key), &column.stored, image, &["resolution"])
                .await?
                .is_empty();
            return Ok(Some(if resolved {
                CellOrigin::Resolved(key.to_vec(), image)
            } else {
                CellOrigin::Pending(key.to_vec(), image)
            }));
        }
        // Anything else needs the annotation: a replica keeps no record of
        // which columns a version wrote (`_touched` is the authority's).
        Ok(None)
    }

    /// Whether this store's own unsettled commits write `column` of
    /// `stored`'s row (an insert, or a restore with content, writes every
    /// column); `None` when none of them writes the row.
    async fn pending_authored(
        &self,
        table: &Table,
        (row, key): (RowUuid, &[u8]),
        column: &str,
    ) -> Result<Pending, Error> {
        let stored = table.stored.as_str();
        let sql = "SELECT o.op, o.has_cells, \
             EXISTS (SELECT 1 FROM _jazz_pending_cells AS c WHERE c.tx = o.tx AND c.n = o.n AND c.col = ?3) \
             OR EXISTS (SELECT 1 FROM _jazz_pending_deltas AS d WHERE d.tx = o.tx AND d.n = o.n AND d.col = ?3), \
             o.bases, o.target FROM _jazz_pending_ops AS o WHERE o.tbl = ?1 AND o.id = ?2 ORDER BY o.tx, o.n";
        let Ok(mut statement) = self.conn.prepare(sql, true) else {
            // A store without pending tables (an authority) has none.
            return Ok(Pending::None);
        };
        let ops: Vec<(String, i64, i64, String, Option<String>)> = statement
            .query_map(
                crate::storage::params![
                    stored.to_owned(),
                    row.0.as_bytes().to_vec(),
                    column.to_owned()
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .await
            .map_err(storage)?
            .collect::<Vec<_>>()
            .await
            .map_err(storage)?;
        // Only the ops that write the row on this branch key: a pending
        // write of the row on another branch says nothing about this one.
        // One whose branch cannot be told fails closed.
        let mut on_this_key = Vec::with_capacity(ops.len());
        for op in ops {
            match op_on_key(op.4.as_deref(), key, |head| {
                table.selector_key(&schema_selector(table, head))
            }) {
                Some(true) => on_this_key.push(op),
                Some(false) => {}
                None => {
                    tracing::warn!(
                        table = %table.name,
                        target = ?op.4,
                        "a pending op names a branch this store cannot resolve: its row's \
                         encrypted text reads merge-pending"
                    );
                    return Ok(Pending::Unresolved);
                }
            }
        }
        let ops = on_this_key;
        if ops.is_empty() {
            return Ok(Pending::None);
        }
        let authored = ops.iter().any(|(op, has_cells, writes, ..)| {
            *writes != 0 || op == "insert" || (op == "restore" && *has_cells != 0)
        });
        // The accepted version its oldest op that names one was built on:
        // the image the unsettled version stands over.
        let base = ops.iter().find_map(|(_, _, _, bases, _)| {
            let bases: Vec<super::WireBase> = serde_json::from_str(bases).ok()?;
            bases.into_iter().find_map(|base| match base.on {
                super::BuiltOn::Seq(seq) => Some((base.key, seq)),
                _ => None,
            })
        });
        Ok(Pending::Ops(authored, base))
    }

    /// Where the cell of the image at `image` on branch `key` gets its
    /// value: `None` when this store cannot tell (no annotation for an
    /// image whose cell has marks here, or a relay's `Unknown`).
    async fn read_origin(
        &self,
        (stored, row, key): (&str, RowUuid, &[u8]),
        column: &crate::values::Column,
        image: u64,
    ) -> Result<Option<CellOrigin>, Error> {
        let origin = match self
            .shipped_origin((stored, row, key), &column.stored, image)
            .await?
        {
            Some(origin) => Some(origin),
            None => self.own_origin((stored, row, key), column, image).await?,
        };
        Ok(origin.filter(|origin| *origin != CellOrigin::Unknown))
    }

    /// The derivation of a cell of the image at `image` on branch `key`;
    /// `None` when its origin has no mark (the stored value is the
    /// effective one).
    async fn cell_derivation(
        &self,
        cell: Cell<'_>,
        image: u64,
        fetches: &mut Fetches,
    ) -> Result<Found<Option<MergeDerivation>>, Error> {
        let (stored, row, key) = (cell.stored, cell.row, cell.key);
        match self
            .read_origin((stored, row, key), cell.column, image)
            .await?
        {
            Some(CellOrigin::Unmarked | CellOrigin::Stored(..)) => Ok(Found::Held(None)),
            Some(CellOrigin::Pending(at_key, at) | CellOrigin::Resolved(at_key, at)) => {
                Ok(match self.derivation(cell, (at_key, at), fetches).await? {
                    Found::Held(derivation) => Found::Held(Some(derivation)),
                    Found::Missing => Found::Missing,
                })
            }
            _ => {
                fetches
                    .rows
                    .insert((stored.to_owned(), *row.0.as_bytes(), key.to_vec()));
                Ok(Found::Missing)
            }
        }
    }

    /// Every mark the effective value of the mark `top` depends on, found
    /// without recursion, then ordered so each comes after the marks its
    /// inputs name. A mark the hooks hold the value of is not looked into.
    async fn derivation(
        &self,
        cell: Cell<'_>,
        top: (Vec<u8>, u64),
        fetches: &mut Fetches,
    ) -> Result<Found<MergeDerivation>, Error> {
        let mut loaded: HashMap<(Vec<u8>, u64), Loaded> = HashMap::new();
        // Marks not held, with what loading them would have fetched.
        let mut missing: HashMap<(Vec<u8>, u64), Fetches> = HashMap::new();
        let mut queue = vec![top.clone()];
        while let Some(mark) = queue.pop() {
            if loaded.contains_key(&mark) || missing.contains_key(&mark) {
                continue;
            }
            if loaded.len() >= MAX_MERGE_MARKS {
                return Ok(Found::Missing);
            }
            let mut own = Fetches::default();
            let found = self.load_mark(cell, &mark, &mut own).await?;
            let Found::Held(found) = found else {
                missing.insert(mark, own);
                continue;
            };
            fetches.marks.extend(own.marks);
            fetches.rows.extend(own.rows);
            if let Some((refs, _)) = &found.inputs {
                for input in refs {
                    if let Ref::Mark(below) = input
                        && !loaded.contains_key(below)
                    {
                        queue.push(below.clone());
                    }
                }
            }
            loaded.insert(mark, found);
        }
        // The marks the value needs: the top, and below each pending one
        // the marks its inputs name. A resolved mark's value is its
        // resolution's, so a mark below only resolved ones may be missing:
        // those resolved marks are then taken without their inputs, exactly
        // as a resolved mark whose own inputs are not held is (`load_mark`).
        // They go unchecked (`merge-mismatch` needs the inputs), and a
        // `merged` value that does not decrypt reads `invalid-ciphertext`
        // rather than being derived from them. A mark resolved after the
        // read's cut counts as resolved here too: when a mark below it is
        // missing this device cannot derive it, and the hooks take that
        // resolution (`MergeMark::after_cut`); when none is, it is derived
        // as the cut shows it.
        let mut needed = vec![top.clone()];
        let mut seen: HashSet<(Vec<u8>, u64)> = HashSet::new();
        while let Some(mark) = needed.pop() {
            if !seen.insert(mark.clone()) {
                continue;
            }
            if let Some(own) = missing.remove(&mark) {
                fetches.marks.extend(own.marks);
                fetches.rows.extend(own.rows);
                return Ok(Found::Missing);
            }
            let found = &loaded[&mark];
            if ((found.resolution.is_none() && found.after_cut.is_none()) || found.unopened)
                && let Some((refs, _)) = &found.inputs
            {
                for input in refs {
                    if let Ref::Mark(below) = input {
                        needed.push(below.clone());
                    }
                }
            }
        }
        if !missing.is_empty() {
            for found in loaded.values_mut() {
                let names_missing = found.inputs.as_ref().is_some_and(|(refs, _)| {
                    refs.iter().any(
                        |input| matches!(input, Ref::Mark(below) if missing.contains_key(below)),
                    )
                });
                if names_missing {
                    found.inputs = None;
                }
            }
            // Dropping inputs can leave loaded marks nothing names: keep
            // only those the top still reaches.
            let mut reached = HashSet::new();
            let mut stack = vec![top.clone()];
            while let Some(mark) = stack.pop() {
                if !reached.insert(mark.clone()) {
                    continue;
                }
                if let Some((refs, _)) = &loaded[&mark].inputs {
                    for input in refs {
                        if let Ref::Mark(below) = input {
                            stack.push(below.clone());
                        }
                    }
                }
            }
            loaded.retain(|mark, _| reached.contains(mark));
        }
        // Each mark after the marks it names: a depth-first post-order
        // from the top, with an explicit stack. An honest server's marks
        // name only earlier ones; one met again while it waits for the marks
        // it names is a cycle, which no order satisfies.
        let mut order: Vec<(Vec<u8>, u64)> = Vec::with_capacity(loaded.len());
        let mut index: HashMap<(Vec<u8>, u64), usize> = HashMap::new();
        let mut waiting: HashSet<(Vec<u8>, u64)> = HashSet::new();
        let mut stack: Vec<((Vec<u8>, u64), bool)> = vec![(top, false)];
        while let Some((mark, expanded)) = stack.pop() {
            if index.contains_key(&mark) {
                continue;
            }
            if expanded {
                index.insert(mark.clone(), order.len());
                order.push(mark);
                continue;
            }
            if !waiting.insert(mark.clone()) {
                return Ok(Found::Missing);
            }
            stack.push((mark.clone(), true));
            if let Some((refs, _)) = &loaded[&mark].inputs {
                for input in refs {
                    if let Ref::Mark(below) = input
                        && !index.contains_key(below)
                    {
                        stack.push((below.clone(), false));
                    }
                }
            }
        }
        let marks = order
            .iter()
            .map(|mark| {
                let found = &loaded[mark];
                let input = |input: &Ref| match input {
                    Ref::Stored(bytes) => MergeInput::Stored(bytes.clone()),
                    Ref::Mark(below) => MergeInput::Mark(index[below]),
                };
                MergeMark {
                    key: mark.0.clone(),
                    at: mark.1,
                    resolution: found.resolution.clone(),
                    after_cut: found.after_cut.clone(),
                    inputs: found.inputs.as_ref().map(|(refs, chain)| MergeInputs {
                        base: input(&refs[0]),
                        held: input(&refs[1]),
                        sent: input(&refs[2]),
                        chain: chain.clone(),
                    }),
                    row: found.row.clone(),
                }
            })
            .collect();
        Ok(Found::Held(MergeDerivation { marks }))
    }

    /// One mark: its resolution, and its inputs as stored or as the marks
    /// they are pending at.
    async fn load_mark(
        &self,
        cell: Cell<'_>,
        (key, at): &(Vec<u8>, u64),
        fetches: &mut Fetches,
    ) -> Result<Found<Loaded>, Error> {
        let (stored, row, column) = (cell.stored, cell.row, cell.column);
        let merges = self.merge_table()?;
        let images = self
            .merge_rows_at(
                (stored, row, key),
                &column.stored,
                *at,
                &["mark", "resolution"],
            )
            .await?;
        let mut mark = None;
        let mut resolution = None;
        // A resolution accepted after the read's cut: the mark is resolved,
        // but not at the cut. The hooks derive it as the cut shows it, and
        // take this resolution only where they cannot.
        let mut after_cut = None;
        let fetch = (
            stored.to_owned(),
            *row.0.as_bytes(),
            key.clone(),
            column.stored.clone(),
            *at,
        );
        for image in &images {
            match self.merge_text(&merges, image, "role").await?.as_deref() {
                Some("mark") => mark = Some(image),
                Some("resolution") => {
                    let seen = cell.cut.is_none_or(|cut| cut.sees((image.at, None)));
                    *(if seen {
                        &mut resolution
                    } else {
                        &mut after_cut
                    }) = Some(
                        match self.merge_text(&merges, image, "kind").await?.as_deref() {
                            Some("merged") => match self.merge_bytes(&merges, image, "value").await
                            {
                                Ok(value) => MergeResolution::Merged(value.unwrap_or_default()),
                                // A chunked value whose chunks are not here
                                // yet is not held: never read as empty bytes
                                // (they do not decrypt, so the mark would
                                // count as unreadable). Asked for with the
                                // mark; the answer re-runs the read.
                                Err(error) if crate::large::is_missing(&error) => {
                                    fetches.marks.insert(fetch);
                                    return Ok(Found::Missing);
                                }
                                Err(error) => return Err(error),
                            },
                            _ => MergeResolution::Unreadable,
                        },
                    );
                }
                _ => {}
            }
        }
        // At most one resolution per mark (the first is final, R20).
        debug_assert!(
            resolution.is_none() || after_cut.is_none(),
            "a mark with two resolutions"
        );
        // What a resolution of it repeats: only a pending mark needs it
        // (one resolved after the cut is not offered for resolving again).
        let mark_row = match mark {
            Some(image) if resolution.is_none() && after_cut.is_none() => {
                self.mark_row(&merges, image).await?
            }
            _ => None,
        };
        // The hooks hold its value already: nothing below it is needed.
        if self
            .e2ee_hooks()
            .is_some_and(|hooks| hooks.merge_derived(cell.table, row, &column.name, key, *at))
        {
            return Ok(Found::Held(Loaded {
                resolution,
                after_cut,
                unopened: false,
                inputs: None,
                row: mark_row,
            }));
        }
        // A `merged` resolution the hooks could not open is never taken as
        // the value (E2EE §5.7): the mark is derived from its inputs, which
        // are gathered and fetched as a pending mark's are.
        let unopened = matches!(
            resolution.as_ref().or(after_cut.as_ref()),
            Some(MergeResolution::Merged(_))
        ) && self.e2ee_hooks().is_some_and(|hooks| {
            hooks.merge_resolution_unopened(cell.table, row, &column.name, key, *at)
        });
        let Some(mark) = mark else {
            // A resolution stands without its mark, one after the cut
            // included (nothing could derive it here), unless it does not
            // open; a mark this store does not hold yet is fetched with its
            // inputs.
            if (resolution.is_some() || after_cut.is_some()) && !unopened {
                return Ok(Found::Held(Loaded {
                    resolution,
                    after_cut,
                    unopened,
                    inputs: None,
                    row: None,
                }));
            }
            fetches.marks.insert(fetch);
            return Ok(Found::Missing);
        };
        // A resolved mark's inputs serve only to check it: they are not
        // fetched for it, unless its resolution does not open.
        let mut own = Fetches::default();
        let inputs = self.mark_refs(cell, &merges, mark, &mut own).await?;
        Ok(match (inputs, resolution) {
            (Found::Held(inputs), resolution) => {
                fetches.marks.extend(own.marks);
                fetches.rows.extend(own.rows);
                Found::Held(Loaded {
                    resolution,
                    after_cut,
                    unopened,
                    inputs: Some(inputs),
                    row: mark_row,
                })
            }
            (Found::Missing, Some(resolution)) if !unopened => Found::Held(Loaded {
                resolution: Some(resolution),
                after_cut,
                unopened,
                inputs: None,
                row: mark_row,
            }),
            // Inputs not held: this device cannot derive it at the cut, so
            // the resolution stored since gives its value, without fetching
            // the inputs first. "Cannot derive" means from what the device
            // holds now, not what it could fetch: a mark at or before the
            // cut has one effective value whenever its resolution arrives
            // (E2EE §5.7 "Branches"), so fetching would only re-derive it,
            // and could differ only for a wrong resolution
            // (`merge-mismatch`).
            (Found::Missing, None) if after_cut.is_some() && !unopened => Found::Held(Loaded {
                resolution: None,
                after_cut,
                unopened,
                inputs: None,
                row: None,
            }),
            (Found::Missing, _) => {
                fetches.marks.extend(own.marks);
                fetches.rows.extend(own.rows);
                fetches.marks.insert(fetch);
                Found::Missing
            }
        })
    }

    /// What a resolution of the mark row `mark` names from it: the target's
    /// identities and the inputs digest. `None` for a row without them
    /// (never one Core wrote).
    async fn mark_row(&self, merges: &Table, mark: &Image) -> Result<Option<MergeMarkRow>, Error> {
        let uuid = |value: Option<Value>| match value {
            Some(Value::Uuid(id)) => Some(id),
            _ => None,
        };
        let table_id = uuid(self.merge_value(merges, mark, "tableId").await?);
        let column_id = uuid(self.merge_value(merges, mark, "columnId").await?);
        let inputs = self.merge_bytes(merges, mark, "inputs").await?;
        Ok(match (table_id, column_id, inputs) {
            (Some(table_id), Some(column_id), Some(inputs)) => Some(MergeMarkRow {
                table_id,
                column_id,
                inputs,
            }),
            _ => None,
        })
    }

    /// A mark row's three refs, each as stored or as the mark it is
    /// pending at, and its chain.
    async fn mark_refs(
        &self,
        cell: Cell<'_>,
        merges: &Table,
        mark: &Image,
        fetches: &mut Fetches,
    ) -> Result<Found<([Ref; 3], Vec<Vec<u8>>)>, Error> {
        let mut refs = Vec::with_capacity(3);
        for name in ["base", "held", "sent"] {
            let Some(cell) = self
                .merge_bytes(merges, mark, name)
                .await?
                .as_deref()
                .and_then(CellRef::decode)
            else {
                return Err(Error::new(
                    ErrorCode::Schema,
                    format!("a mark row of `__e2ee_merge_resolutions` has no `{name}` ref"),
                ));
            };
            refs.push(cell);
        }
        let chain = match self.merge_bytes(merges, mark, "chain").await? {
            Some(bytes) => crate::db::text_marks::decode_chain(&bytes).ok_or_else(|| {
                Error::new(
                    ErrorCode::Schema,
                    "a mark row of `__e2ee_merge_resolutions` has a malformed chain",
                )
            })?,
            None => Vec::new(),
        };
        let mut inputs = Vec::with_capacity(3);
        let mut missing = false;
        for named in refs {
            match self.merge_ref(cell, &named, fetches).await? {
                Found::Held(input) => inputs.push(input),
                // Look at every input, so one fetch asks for all of them.
                Found::Missing => missing = true,
            }
        }
        if missing {
            return Ok(Found::Missing);
        }
        let refs = <[Ref; 3]>::try_from(inputs).ok().expect("three refs");
        Ok(Found::Held((refs, chain)))
    }

    /// The input one ref names: the stored cell, or the mark it is pending
    /// at.
    async fn merge_ref(
        &self,
        cell: Cell<'_>,
        named: &CellRef,
        fetches: &mut Fetches,
    ) -> Result<Found<Ref>, Error> {
        let (stored, row, column) = (cell.stored, cell.row, cell.column);
        let (key, version) = match named {
            CellRef::Sent(key, seq) => (key.clone(), *seq),
            CellRef::Effective(key, seq) => {
                let Some(version) = self.version_at_or_before(stored, row, key, *seq).await? else {
                    return Ok(Found::Missing);
                };
                // Core names an `Effective` ref by the version itself. A
                // replica that lacks it may hold an older one: that is not
                // the input, it is a missing one.
                if version != *seq && !self.authority.get() {
                    return Ok(Found::Missing);
                }
                match self
                    .read_origin((stored, row, key), column, version)
                    .await?
                {
                    Some(CellOrigin::Pending(at_key, at) | CellOrigin::Resolved(at_key, at)) => {
                        return Ok(Found::Held(Ref::Mark((at_key, at))));
                    }
                    Some(_) => (key.clone(), version),
                    None => {
                        fetches
                            .rows
                            .insert((stored.to_owned(), *row.0.as_bytes(), key.clone()));
                        return Ok(Found::Missing);
                    }
                }
            }
        };
        let Some(sql) = self
            .read_ref((stored, row), &CellRef::Sent(key, version), &column.stored)
            .await?
        else {
            return Ok(Found::Missing);
        };
        match column_from_sql(column, sql.as_ref(), &self.chunks).await {
            Ok(value) => Ok(Found::Held(Ref::Stored(match value {
                Some(Value::Bytes(bytes)) => Some(bytes),
                Some(Value::Nullable(Some(inner))) => match *inner {
                    Value::Bytes(bytes) => Some(bytes),
                    _ => None,
                },
                _ => None,
            }))),
            // A chunked input whose chunks are not here yet.
            Err(error) if crate::large::is_missing(&error) => Ok(Found::Missing),
            Err(error) => Err(error),
        }
    }

    /// A merge row's cell `name` as text.
    async fn merge_text(
        &self,
        merges: &Table,
        image: &Image,
        name: &str,
    ) -> Result<Option<String>, Error> {
        Ok(match self.merge_value(merges, image, name).await? {
            Some(Value::String(text)) => Some(text),
            Some(Value::Nullable(Some(inner))) => match *inner {
                Value::String(text) => Some(text),
                _ => None,
            },
            _ => None,
        })
    }

    /// A merge row's cell `name` as bytes.
    async fn merge_bytes(
        &self,
        merges: &Table,
        image: &Image,
        name: &str,
    ) -> Result<Option<Vec<u8>>, Error> {
        Ok(match self.merge_value(merges, image, name).await? {
            Some(Value::Bytes(bytes)) => Some(bytes),
            Some(Value::Nullable(Some(inner))) => match *inner {
                Value::Bytes(bytes) => Some(bytes),
                _ => None,
            },
            _ => None,
        })
    }

    async fn merge_value(
        &self,
        merges: &Table,
        image: &Image,
        name: &str,
    ) -> Result<Option<Value>, Error> {
        let Some(column) = merges.column(name) else {
            return Ok(None);
        };
        let Some((_, cell)) = image
            .cells
            .iter()
            .find(|(stored, _)| *stored == column.stored)
        else {
            return Ok(None);
        };
        // A chunked cell (a `merged` value or a chain past the inline
        // limit) comes in an image as its descriptor, which is no stored
        // cell: read its bytes through it, or the value would read as null.
        if let super::sync::Cell::Large(descriptor) = cell {
            let value =
                jazz_types::large_values::decode_large_value_ref(descriptor).map_err(|e| {
                    Error::new(
                        ErrorCode::Storage,
                        format!("a chunked cell of `__e2ee_merge_resolutions`: {e}"),
                    )
                })?;
            let bytes = Value::Bytes(self.chunks.value_bytes(&value).await?);
            return Ok(Some(match column.ty {
                ValueType::Nullable(_) => Value::Nullable(Some(Box::new(bytes))),
                _ => bytes,
            }));
        }
        let sql = Sql::try_from(cell)?;
        column_from_sql(column, sql.as_ref(), &self.chunks).await
    }

    /// Fetch the inputs of marks whose stored resolution the hooks could
    /// not open (`E2eeHooks::take_unopened_merges`), named by `prepared`'s
    /// table and column names. A resolved mark's gather fetches nothing,
    /// so the read that finds a resolution does not open asks here; the
    /// answer re-runs the reads of the table, whose gather then takes the
    /// mark's inputs ([`E2eeHooks::merge_resolution_unopened`]).
    pub(crate) async fn fetch_unopened_merge_inputs(
        &self,
        prepared: &PreparedQuery,
        marks: Vec<(String, RowUuid, String, Vec<u8>, u64)>,
    ) -> Result<(), Error> {
        let owner = self.owner();
        let schema = prepared.source_schema(&owner);
        let mut fetches = Fetches::default();
        for (table, row, column, key, at) in marks {
            let Ok(table) = schema.table(&table) else {
                continue;
            };
            let Some(column) = table.column(&column) else {
                continue;
            };
            fetches.marks.insert((
                table.stored.clone(),
                *row.0.as_bytes(),
                key,
                column.stored.clone(),
                at,
            ));
        }
        self.send_merge_fetches(fetches).await
    }

    /// Send a read's fetches upstream, each at most once per
    /// [`REFETCH_AFTER`]: its answer re-runs the reads that wait on it.
    async fn send_merge_fetches(&self, fetches: Fetches) -> Result<(), Error> {
        if fetches.marks.is_empty() && fetches.rows.is_empty() {
            return Ok(());
        }
        let now = web_time::Instant::now();
        let due = |key: &FetchKey| {
            let mut sent = self.merge_fetches.borrow_mut();
            sent.retain(|_, at| now.duration_since(*at) < REFETCH_AFTER);
            if sent.contains_key(key) {
                return false;
            }
            sent.insert(key.clone(), now);
            true
        };
        for (table, row, branch, column, at) in fetches.marks {
            let key = (table.clone(), row, branch.clone(), column.clone(), at);
            if due(&key) {
                self.fetch_merge_upstream(&MergeFetch {
                    table,
                    branch,
                    row,
                    column,
                    at,
                });
            }
        }
        for (table, row, branch) in fetches.rows {
            let key = (table.clone(), row, branch.clone(), String::new(), u64::MAX);
            if due(&key) {
                self.ask_annotated((table, row, branch)).await?;
            }
        }
        Ok(())
    }

    /// The stored table a merge row's `tableId` names, if it is one with
    /// encrypted text columns here.
    pub(crate) async fn merge_image_target(&self, image: &Image) -> Result<Option<String>, Error> {
        let merges = self.merge_table()?;
        let Some(Value::Uuid(table_id)) = self.merge_value(&merges, image, "tableId").await? else {
            return Ok(None);
        };
        Ok(self.merge_target(table_id).await?.map(|table| table.stored))
    }

    /// Forget which fetches were sent: answers arrived, so what is still
    /// missing (an answer that was not whole, as a relay's can be) is asked
    /// for again by the next read that needs it.
    pub(crate) fn forget_merge_fetches(&self) {
        self.merge_fetches.borrow_mut().clear();
        self.merge_answers.set(self.merge_answers.get() + 1);
    }

    /// Re-run the live reads of the tables whose merge inputs, merge rows
    /// or annotations just arrived: rows left out `merge-pending` may be
    /// derivable now, and a resolution may change an effective value.
    pub(crate) async fn refresh_merge_reads(&self, tables: BTreeSet<String>) {
        #[cfg(feature = "e2ee-client")]
        if !tables.is_empty() && self.e2ee_hooks().is_some() {
            self.refresh_reading(&tables).await;
        }
        #[cfg(not(feature = "e2ee-client"))]
        let _ = tables;
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Whether reads asked the upstream for merge inputs or annotated rows
    /// that no answer has arrived for yet (E2EE §4.6: a read that waits
    /// waits for them, within its own bound).
    pub fn awaits_merge_answers(&self) -> bool {
        !self
            .inner
            .without_overlay()
            .merge_fetches
            .borrow()
            .is_empty()
    }

    /// How many times merge answers arrived from the upstream: a read that
    /// waits for them runs again once this moves.
    pub fn merge_answers_received(&self) -> u64 {
        self.inner.without_overlay().merge_answers.get()
    }
}

#[cfg(feature = "testing")]
impl<Driver: SqlConnection + Send> Db<Driver> {
    /// How many merge-input and row fetches this store sent that no answer
    /// has arrived for yet.
    pub fn merge_fetches_in_flight_for_test(&self) -> usize {
        self.inner.without_overlay().merge_fetches.borrow().len()
    }

    /// Whether no settled image may match a local unsettled version's
    /// encrypted text cell, as when the image it stands over is not one
    /// this store can name.
    pub fn unnameable_merge_images_for_test(&self, unnameable: bool) {
        self.inner
            .without_overlay()
            .unnameable_merge_images
            .set(unnameable);
    }

    /// Forget the fetches this store sent, as an arrival does.
    pub fn forget_merge_fetches_for_test(&self) {
        self.inner.without_overlay().forget_merge_fetches();
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Give this replica back the merge annotations its runtime kept in
    /// private local state ([`crate::e2ee::E2eeHooks::merge_annotations_received`]),
    /// as after a restart: it then knows which of its cells are pending
    /// without asking its upstream, offline too (E2EE §5.7). An annotation
    /// already held is kept.
    pub fn restore_merge_annotations(&self, merges: &[MergeAnnotation]) {
        let inner = self.inner.without_overlay();
        if inner.authority.get() {
            return;
        }
        let mut origins = inner.origins.borrow_mut();
        for merge in merges {
            origins.insert_absent(
                (
                    (
                        merge.table.clone(),
                        RowUuid::from_bytes(merge.id),
                        merge.key.clone(),
                        merge.column.clone(),
                    ),
                    merge.at,
                ),
                merge.origin.clone(),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::op_on_key;
    use crate::options::{Error, ErrorCode};
    use crate::protocol::BranchSelector;

    fn target(json: &str) -> Option<&str> {
        Some(json)
    }

    /// Contract (`INV-E2EE-MERGE-3`): a pending op counts on the branch its
    /// target resolves to; one whose branch cannot be told is `None`, which
    /// the read turns into `merge-pending`, never into the stored bytes, in
    /// every build (a warning, no assertion).
    ///
    /// No schema change reaches it, so this pins the decision directly. A
    /// stored selector stops resolving only when it lacks a branch column
    /// that has no default, or holds a value of another type. Schema
    /// changes refuse both: `names::check_branches` refuses adding a branch
    /// column without a default, changing a default, or making an existing
    /// column a branch column, and a column's type cannot change. A renamed
    /// column is mapped by its stored name. What is left is a damaged or
    /// foreign store.
    #[test]
    fn a_pending_op_whose_branch_cannot_be_told_fails_closed() {
        let draft = b"draft".to_vec();
        let resolves = |_: &BranchSelector| Ok::<_, Error>(b"draft".to_vec());
        let refuses = |_: &BranchSelector| Err(Error::new(ErrorCode::Query, "no such branch"));
        let exact = r#"{"Exact":{"values":{}}}"#;
        // On this branch, and on another.
        assert_eq!(op_on_key(target(exact), &draft, resolves), Some(true));
        assert_eq!(op_on_key(target(exact), b"main", resolves), Some(false));
        // The root, and an op without a target, write the row wherever it is.
        assert_eq!(op_on_key(target(r#""Root""#), &draft, refuses), Some(true));
        assert_eq!(op_on_key(None, &draft, refuses), Some(true));
        // Cannot be told: a selector the table refuses, a target that does
        // not parse.
        assert_eq!(op_on_key(target(exact), &draft, refuses), None);
        assert_eq!(op_on_key(target(r#"{"Branch":1}"#), &draft, resolves), None);
    }
}
