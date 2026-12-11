//! Text merge decisions from metadata, and the marks an encrypted text
//! column gets in their place (SPEC 4 §4.3, E2EE protocol §5.7).
//!
//! The authority decides every text write of an upload the same way,
//! plaintext or encrypted: from `_base` and `_touched` alone, it picks the
//! write's merge inputs as [`CellRef`]s ([`Store::decide_text`]). A
//! plaintext column then reads the values those refs name and merges them;
//! an encrypted one (a stored `bytes` column with a text strategy) cannot,
//! so its write stands as sent and the decision becomes a **mark** row of
//! `__e2ee_merge_resolutions`, inserted as a system write in the upload's
//! own scope ([`Store::insert_marks`]). History gains nothing.
//!
//! ```text
//!   write at S ──► decide (refs only) ──┬─ plaintext: read base, held ──► merge
//!                                        └─ encrypted: mark row {base, held, sent,
//!                                                       chain, inputs} at S
//! ```
//!
//! Whether a cell is pending is answered by its newest mark and the
//! versions after it ([`Store::cell_origin`]), cached per image.

use super::sync::CellRef;
use super::*;
use jazz_model::schema::MERGE_RESOLUTIONS_TABLE;
use uuid::Uuid;

/// One cell an upload writes: (stored table, row, branch key, stored
/// column).
pub(crate) type CellKey = (String, RowUuid, Vec<u8>, String);

/// The merge decision for a cell's first text write in the upload being
/// applied, when it says "merge" (E2EE §5.7, "Merge inputs").
#[derive(Clone, Debug)]
pub(crate) struct Decided {
    /// The version the upload lands at.
    at: u64,
    base: CellRef,
    held: CellRef,
    sent: CellRef,
    /// Whether the column is encrypted: the decision becomes a mark.
    sealed: bool,
    /// What the upload's earlier writes of the cell sent, oldest first:
    /// plaintext Core folds the merge over each (SPEC 4 §4.3, a later
    /// write of the same upload), so a mark keeps them.
    chain: Vec<Value>,
    /// What the newest write of the cell sent.
    last: Value,
}

/// The decisions of the upload being applied, by cell; `None` for a cell
/// whose first text write took the fast path (or had nothing to merge
/// with). Empty outside an upload.
pub(crate) type Decisions = BTreeMap<CellKey, Option<Decided>>;

/// A merge decision as a test reads it: the cell, the refs Core picked
/// (and read, on a plaintext column) and what the upload sent for the cell
/// before its last write.
#[cfg(feature = "testing")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecisionRecord {
    /// The stored table.
    pub table: String,
    pub row: RowUuid,
    /// The written branch key.
    pub branch: Vec<u8>,
    /// The stored column.
    pub column: String,
    pub at: u64,
    pub base: CellRef,
    pub held: CellRef,
    pub sent: CellRef,
    /// The logical bytes each earlier write of the cell in the upload sent.
    pub chain: Vec<Vec<u8>>,
}

/// Where a cell of an image gets its value (E2EE §5.7, "Origin"), as far as
/// marks go: the cell's newest mark at or before the image, unless a later
/// version wrote the column.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CellOrigin {
    /// No mark or copy at or before the image: the stored value is the
    /// effective one. Almost every cell.
    Unmarked,
    /// A version after the newest mark or copy, up to the image, wrote the
    /// column: the stored value of the version at (branch key, seq), the
    /// image on that branch, is the effective one.
    Stored(Vec<u8>, u64),
    /// The mark at (branch key, seq), which has no resolution yet.
    Pending(Vec<u8>, u64),
    /// The mark at (branch key, seq), resolved.
    Resolved(Vec<u8>, u64),
    /// On the wire only: a relay cannot tell where the cell gets its value
    /// (it holds no annotation for it: dropped from its cache, or from
    /// before a restart) and asked its upstream for the row again (SPEC 8
    /// §8.13). A reader treats it as a missing merge input: the row is
    /// `merge-pending` until it arrives annotated (E2EE §5.7).
    Unknown,
}

impl CellOrigin {
    /// Whether the origin is a mark, pending or resolved: a copy of the
    /// cell into a branch then needs a copy row to find it.
    fn marked(&self) -> bool {
        matches!(self, CellOrigin::Pending(..) | CellOrigin::Resolved(..))
    }
}

/// How many cell origins a store keeps in memory ([`OriginCache`]).
pub(crate) const ORIGIN_CACHE_ENTRIES: usize = 262_144;

/// Cell origins by (cell, image seq), at most [`ORIGIN_CACHE_ENTRIES`] of
/// them: the oldest entry goes first. An origin for an image never
/// changes (a pending one only gains a resolution, which is looked up
/// apart), so a dropped entry costs only finding it again: on the
/// authority, the mark lookup and the walk after it; on a relay, asking
/// its upstream for the row again.
#[derive(Default)]
pub(crate) struct OriginCache {
    map: HashMap<(CellKey, u64), CellOrigin>,
    order: std::collections::VecDeque<(CellKey, u64)>,
}

impl OriginCache {
    pub(crate) fn get(&self, key: &(CellKey, u64)) -> Option<&CellOrigin> {
        self.map.get(key)
    }

    pub(crate) fn insert(&mut self, key: (CellKey, u64), origin: CellOrigin) {
        if self.map.insert(key.clone(), origin).is_none() {
            self.order.push_back(key);
            while self.order.len() > ORIGIN_CACHE_ENTRIES {
                if let Some(old) = self.order.pop_front() {
                    self.map.remove(&old);
                }
            }
        }
    }

    /// Store `origin` unless the cache already holds one for `key`.
    pub(crate) fn insert_absent(&mut self, key: (CellKey, u64), origin: CellOrigin) {
        if !self.map.contains_key(&key) {
            self.insert(key, origin);
        }
    }

    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }
}

/// A row a branch-view write of the upload being applied copied into its
/// head from the base branch, without authoring these encrypted text
/// columns: (stored table, row, base key, head key, the base version
/// copied, stored columns).
pub(crate) type PendingCopy = (String, RowUuid, Vec<u8>, Vec<u8>, u64, Vec<String>);

/// An encrypted text column: its stored `bytes` with a text strategy
/// (SPEC 4 `INV-HIST-24`). Core never reads its values.
/// Without the `e2ee-text-merge` gate there is none: such a column then
/// takes no merge at all, as on `main`.
pub(crate) fn sealed_text(column: &crate::values::Column) -> bool {
    cfg!(feature = "e2ee-text-merge")
        && matches!(column.ty, ValueType::Bytes)
        && column.merge.text_format().is_some()
}

/// The prefix of the inputs digest: `JE2M`, version 1.
const DIGEST_PREFIX: [u8; 5] = [0x4a, 0x45, 0x32, 0x4d, 0x01];

/// A copy row's inputs digest: the first 16 bytes of SHA-256 over the
/// prefix, the kind byte `03` and the base ref (E2EE_CRYPTO_FORMAT,
/// "Merge-input refs").
pub fn copy_digest(base: &CellRef) -> [u8; 16] {
    use sha2::Digest as _;
    let mut hash = sha2::Sha256::new();
    hash.update(DIGEST_PREFIX);
    hash.update([3]);
    hash.update(base.encode());
    let digest = hash.finalize();
    let mut out = [0; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

/// The `chain` column's encoding (E2EE_CRYPTO_FORMAT, "Merge-input refs"):
/// a four-byte count, then each value with its four-byte length, unsigned
/// big-endian.
pub fn encode_chain(values: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(values.len() as u32).to_be_bytes());
    for value in values {
        out.extend_from_slice(&(value.len() as u32).to_be_bytes());
        out.extend_from_slice(value);
    }
    out
}

/// The `chain` column's values; `None` when malformed.
pub fn decode_chain(bytes: &[u8]) -> Option<Vec<Vec<u8>>> {
    let count = u32::from_be_bytes(bytes.get(..4)?.try_into().ok()?) as usize;
    // A mark with no chain stores null, never an empty one.
    if count == 0 {
        return None;
    }
    let mut rest = &bytes[4..];
    let mut values = Vec::new();
    for _ in 0..count {
        let len = u32::from_be_bytes(rest.get(..4)?.try_into().ok()?) as usize;
        values.push(rest.get(4..4 + len)?.to_vec());
        rest = &rest[4 + len..];
    }
    rest.is_empty().then_some(values)
}

/// A mark's inputs digest: the first 16 bytes of SHA-256 over the prefix
/// and the three refs in their encoding, then, for a mark with a chain,
/// the chain's encoding (E2EE_CRYPTO_FORMAT, "Merge-input refs").
pub fn inputs_digest(
    base: &CellRef,
    held: &CellRef,
    sent: &CellRef,
    chain: &[Vec<u8>],
) -> [u8; 16] {
    use sha2::Digest as _;
    let mut hash = sha2::Sha256::new();
    hash.update(DIGEST_PREFIX);
    for cell in [base, held, sent] {
        hash.update(cell.encode());
    }
    if !chain.is_empty() {
        hash.update(encode_chain(chain));
    }
    let digest = hash.finalize();
    let mut out = [0; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// The encrypted text column (`table.column`, by stored names) the
    /// first of `ops` to author one writes, if any: such a commit needs a
    /// link that negotiated `FEATURE_ENCRYPTED_TEXT_MERGE` (SPEC 8 §8.1.1).
    pub(crate) fn authored_sealed_text(&self, ops: &[super::sync::WireOp]) -> Option<String> {
        use super::sync::WireWrite;
        if !cfg!(feature = "e2ee-text-merge") {
            return None;
        }
        let view = self.stored_view();
        ops.iter().find_map(|op| {
            let table = view.table(op.table()).ok()?;
            let written: Vec<&String> = match &op.write {
                WireWrite::Insert { cells, .. }
                | WireWrite::Update { cells, .. }
                | WireWrite::Restore {
                    cells: Some(cells), ..
                } => cells.keys().collect(),
                WireWrite::Upsert { cells, created, .. } => {
                    cells.keys().chain(created.keys()).collect()
                }
                _ => Vec::new(),
            };
            written
                .into_iter()
                .chain(op.deltas.iter().map(|delta| &delta.column))
                .find(|name| table.column(name).is_some_and(sealed_text))
                .map(|name| format!("{}.{name}", table.name))
        })
    }

    /// The base a text write landing at `seq` over branch `held`'s image
    /// merges over, as a ref (SPEC 4 §4.3): `None` takes the fast path.
    /// Metadata only; the same for a plaintext and an encrypted column.
    async fn text_decision(
        &self,
        table: &Table,
        row: RowUuid,
        held: &[u8],
        (key, seq): (&[u8], u64),
        source: &MergeSource,
        column: &crate::values::Column,
    ) -> Result<Option<CellRef>, Error> {
        match source {
            MergeSource::Chain(built) => {
                self.merge_base((&table.stored, row, key), *built, seq, &column.stored)
                    .await
            }
            // The copy lands as the head's first version over a frozen
            // base: the authority copies the base as of the cut, which is
            // the version the writer edited, so there is nothing to merge
            // with. Merging over the held base row would pull in its edits
            // after the cut.
            MergeSource::Inherited {
                from, frozen: true, ..
            } if held == from.as_slice() => Ok(None),
            // The head's first version, built on the base's: its value is
            // the merge base, whatever the head holds now.
            MergeSource::Inherited { from, built, .. } => {
                self.inherited_merge_base((&table.stored, row, from), *built, &column.stored)
                    .await
            }
        }
    }

    /// Decide a text write of the upload being applied, before its value
    /// is read (SPEC 4 §4.3, E2EE §5.7). The cell's first write decides;
    /// a later write of the same cell in the upload adds what the one
    /// before it sent to the decision's chain.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn decide_text(
        &self,
        table: &Table,
        row: RowUuid,
        held: Option<&[u8]>,
        (key, seq): (&[u8], u64),
        source: &MergeSource,
        column: &crate::values::Column,
        value: &Value,
    ) -> Result<(), Error> {
        debug_assert!(
            !self.serializable_unit.get(),
            "a serializable write reached the text-merge decision (INV-TX-20)"
        );
        let cell = (
            table.stored.clone(),
            row,
            key.to_vec(),
            column.stored.clone(),
        );
        if let Some(earlier) = self.decisions.borrow_mut().get_mut(&cell) {
            if let Some(decided) = earlier {
                let before = std::mem::replace(&mut decided.last, value.clone());
                decided.chain.push(before);
            }
            return Ok(());
        }
        let decided = match held {
            None => None,
            Some(held) => match self
                .text_decision(table, row, held, (key, seq), source, column)
                .await?
            {
                None => None,
                Some(base) => self
                    .held_ref((&table.stored, row, held), seq)
                    .await?
                    // The write was built on the very value held (a first
                    // copy through a live view whose base has not moved):
                    // a merge over it gives the write as sent, so it is the
                    // fast path (SPEC 4 §4.3).
                    .filter(|held| *held != base)
                    .map(|held| Decided {
                        at: seq,
                        base,
                        held,
                        sent: CellRef::Sent(key.to_vec(), seq),
                        sealed: sealed_text(column),
                        chain: Vec::new(),
                        last: value.clone(),
                    }),
            },
        };
        self.decisions.borrow_mut().insert(cell, decided);
        Ok(())
    }

    /// The cell a write landing at `seq` over branch `held`'s image holds,
    /// as a ref: the version before it there, or, when an earlier write of
    /// the same upload created the head row by copying it from its base,
    /// the base version that copy carries (the head's own version at `seq`
    /// holds that cell as copied).
    async fn held_ref(
        &self,
        (stored, row, held): (&str, RowUuid, &[u8]),
        seq: u64,
    ) -> Result<Option<CellRef>, Error> {
        let copied = self
            .copies
            .borrow()
            .iter()
            .find(|(t, r, _, to, ..)| t == stored && *r == row && to.as_slice() == held)
            .map(|(_, _, from, _, copied, _)| CellRef::Effective(from.clone(), *copied));
        if copied.is_some() {
            return Ok(copied);
        }
        Ok(self
            .held_seq((stored, row, held), seq)
            .await?
            .map(|version| CellRef::Effective(held.to_vec(), version)))
    }

    /// The base ref of the decision for a cell's first text write in the
    /// upload being applied; `None` on the fast path.
    pub(super) fn decided_base(&self, cell: &CellKey) -> Option<CellRef> {
        self.decisions
            .borrow()
            .get(cell)
            .and_then(Option::as_ref)
            .map(|decided| decided.base.clone())
    }

    /// Insert, as system writes at `seq` in the upload's scope, the mark of
    /// each encrypted text cell whose decision said "merge" (E2EE §5.7,
    /// `INV-E2EE-MERGE-2`), and forget the upload's decisions.
    pub(crate) async fn insert_marks(
        &self,
        seq: u64,
        retention: Option<&BTreeSet<String>>,
    ) -> Result<(), Error> {
        let decisions = std::mem::take(&mut *self.decisions.borrow_mut());
        for ((stored, row, key, column), decided) in decisions {
            let Some(decided) = decided else { continue };
            debug_assert_eq!(decided.at, seq, "an upload lands at one seq");
            // A plaintext column's decision has no mark: its chain values are
            // only for the test log, so a build without it never assembles
            // them (each is a whole value, chunked ones read from storage).
            if !decided.sealed && !cfg!(feature = "testing") {
                continue;
            }
            let chain = {
                let mut chain = Vec::with_capacity(decided.chain.len());
                for value in &decided.chain {
                    chain.push(self.logical_bytes(&column, value).await?);
                }
                chain
            };
            #[cfg(feature = "testing")]
            self.decision_log_pending.borrow_mut().push(DecisionRecord {
                table: stored.clone(),
                row,
                branch: key.clone(),
                column: column.clone(),
                at: decided.at,
                base: decided.base.clone(),
                held: decided.held.clone(),
                sent: decided.sent.clone(),
                chain: chain.clone(),
            });
            if !decided.sealed {
                continue;
            }
            debug_assert!(
                !self.serializable_unit.get(),
                "a serializable unit recorded a mark (INV-TX-20)"
            );
            self.insert_mark((&stored, row, &key, &column), &decided, &chain, retention)
                .await?;
        }
        // Then the copies, whose base origins may be this upload's marks.
        let copies = std::mem::take(&mut *self.copies.borrow_mut());
        for copy in copies {
            self.insert_copies(copy, seq, retention).await?;
        }
        Ok(())
    }

    /// The copy rows of one copy at `seq`: one per cell it carries whose
    /// origin on the base branch is a mark.
    async fn insert_copies(
        &self,
        (stored, row, from, to, copied, columns): PendingCopy,
        seq: u64,
        retention: Option<&BTreeSet<String>>,
    ) -> Result<(), Error> {
        for column in columns {
            // A later write of the same upload authored the cell on the head
            // row: the head's version holds its own value, not the copy.
            if self.authored_in_upload.borrow().contains(&(
                stored.clone(),
                row,
                to.clone(),
                column.clone(),
            )) {
                continue;
            }
            let origin = self
                .cell_origin((&stored, row, &from), &column, copied)
                .await?;
            if origin.marked() {
                self.insert_copy(
                    (&stored, row, &to, &column),
                    (&from, copied),
                    seq,
                    retention,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Forget the decisions of the upload being applied: before it, and
    /// once its marks are inserted or it did not land.
    pub(crate) fn forget_decisions(&self) {
        self.decisions.borrow_mut().clear();
        self.copies.borrow_mut().clear();
        self.authored_in_upload.borrow_mut().clear();
    }

    /// Note that the upload being applied writes encrypted text column
    /// `column` of a row on branch `key`.
    pub(super) fn note_authored(&self, table: &Table, row: RowUuid, key: &[u8], column: &str) {
        if self.deciding.get() {
            self.authored_in_upload.borrow_mut().insert((
                table.stored.clone(),
                row,
                key.to_vec(),
                column.to_owned(),
            ));
        }
    }

    /// Start a test log of the upload about to apply's decisions: kept by
    /// [`Self::log_landed_decisions`] only once the upload lands.
    pub(crate) fn start_decision_log(&self) {
        #[cfg(feature = "testing")]
        self.decision_log_pending.borrow_mut().clear();
    }

    /// The upload landed: its decisions join the test log.
    pub(crate) fn log_landed_decisions(&self) {
        #[cfg(feature = "testing")]
        {
            let landed = std::mem::take(&mut *self.decision_log_pending.borrow_mut());
            self.decision_log.borrow_mut().extend(landed);
        }
    }

    /// The whole bytes a value holds, as stored: inline or chunked.
    pub(super) async fn logical_bytes(
        &self,
        column: &str,
        value: &Value,
    ) -> Result<Vec<u8>, Error> {
        match value {
            Value::Bytes(bytes) => Ok(bytes.clone()),
            Value::String(text) => Ok(text.clone().into_bytes()),
            Value::Nullable(Some(value)) => Box::pin(self.logical_bytes(column, value)).await,
            Value::Nullable(None) => Ok(Vec::new()),
            Value::Large(large) => self.chunks.value_bytes(large).await,
            _ => Err(rejected(format!("`{column}` is not a text cell"))),
        }
    }

    /// The merge table, as the owner's schema declares it.
    pub(crate) fn merge_table(&self) -> Result<Table, Error> {
        self.owner()
            .table(MERGE_RESOLUTIONS_TABLE)
            .cloned()
            .map_err(|_| {
                Error::new(
                    ErrorCode::Schema,
                    "an encrypted text column needs `__e2ee_merge_resolutions` in the schema",
                )
            })
    }

    /// The catalogue identities of a stored table and column (E2EE §1.3,
    /// `tableId` and `columnId`).
    pub(crate) async fn cell_identities(
        &self,
        stored: &str,
        column: &str,
    ) -> Result<(Uuid, Uuid), Error> {
        let namespace = self.namespace().await?.ok_or_else(|| {
            Error::new(
                ErrorCode::NotObserved,
                "the authority has no namespace to name a mark's table by",
            )
        })?;
        Ok((
            crate::names::identity(namespace, stored, None),
            crate::names::identity(namespace, stored, Some(column)),
        ))
    }

    /// The table a merge row's `tableId` names (E2EE §1.3): the table with
    /// encrypted text columns whose catalogue identity it is. `None` for any
    /// other identity, or before this store knows its namespace.
    pub(crate) async fn merge_target(&self, table_id: Uuid) -> Result<Option<Table>, Error> {
        let Some(namespace) = self.namespace().await? else {
            return Ok(None);
        };
        Ok(self
            .stored_view()
            .tables
            .values()
            .find(|table| {
                table.columns.iter().any(sealed_text)
                    && crate::names::identity(namespace, &table.stored, None) == table_id
            })
            .cloned())
    }

    /// A Core row's id: a name-based UUID of its key and role, so each is
    /// one row whoever derives it.
    fn merge_row(
        role: &str,
        table_id: Uuid,
        key: &[u8],
        row: RowUuid,
        column_id: Uuid,
        at: u64,
    ) -> RowUuid {
        let mut name = b"jazz-e2ee-merge-".to_vec();
        name.extend_from_slice(role.as_bytes());
        name.extend_from_slice(table_id.as_bytes());
        name.extend_from_slice(&(key.len() as u32).to_be_bytes());
        name.extend_from_slice(key);
        name.extend_from_slice(row.0.as_bytes());
        name.extend_from_slice(column_id.as_bytes());
        name.extend_from_slice(&at.to_be_bytes());
        RowUuid(Uuid::new_v5(&table_id, &name))
    }

    async fn insert_mark(
        &self,
        (stored, row, key, column): (&str, RowUuid, &[u8], &str),
        decided: &Decided,
        chain: &[Vec<u8>],
        retention: Option<&BTreeSet<String>>,
    ) -> Result<(), Error> {
        let some = |bytes: Vec<u8>| Value::Nullable(Some(Box::new(Value::Bytes(bytes))));
        let cells = [
            ("base", some(decided.base.encode())),
            ("held", some(decided.held.encode())),
            ("sent", some(decided.sent.encode())),
            (
                "chain",
                if chain.is_empty() {
                    Value::Nullable(None)
                } else {
                    some(encode_chain(chain))
                },
            ),
            (
                "inputs",
                Value::Bytes(
                    inputs_digest(&decided.base, &decided.held, &decided.sent, chain).to_vec(),
                ),
            ),
        ];
        self.insert_core_row(
            "mark",
            (stored, row, key, column),
            decided.at,
            cells,
            retention,
        )
        .await
    }

    /// The copy row of an encrypted text cell a branch-view write at `at`
    /// copied into head `key` from base version `copied` of `from` without
    /// authoring it, whose origin there is a mark (E2EE §5.7, "Inherited
    /// cells"): the cell's origin is the base version's.
    async fn insert_copy(
        &self,
        (stored, row, key, column): (&str, RowUuid, &[u8], &str),
        (from, copied): (&[u8], u64),
        at: u64,
        retention: Option<&BTreeSet<String>>,
    ) -> Result<(), Error> {
        let base = CellRef::Effective(from.to_vec(), copied);
        let cells = [
            (
                "base",
                Value::Nullable(Some(Box::new(Value::Bytes(base.encode())))),
            ),
            ("held", Value::Nullable(None)),
            ("sent", Value::Nullable(None)),
            ("chain", Value::Nullable(None)),
            ("inputs", Value::Bytes(copy_digest(&base).to_vec())),
        ];
        self.insert_core_row("copy", (stored, row, key, column), at, cells, retention)
            .await
    }

    /// Insert a row Core writes into `__e2ee_merge_resolutions` (a mark or
    /// a copy), as a system write at `at` in the upload's scope.
    async fn insert_core_row(
        &self,
        role: &str,
        (stored, row, key, column): (&str, RowUuid, &[u8], &str),
        at: u64,
        cells: [(&str, Value); 5],
        retention: Option<&BTreeSet<String>>,
    ) -> Result<(), Error> {
        let (table_id, column_id) = self.cell_identities(stored, column).await?;
        let id = Self::merge_row(role, table_id, key, row, column_id, at);
        // One mark per merged write and one copy per copied cell (E2EE
        // §1.3, the table's key): Core is their only writer and decides each
        // (cell, seq) once.
        #[cfg(debug_assertions)]
        {
            let merges = self.merge_table()?;
            let held = self
                .conn
                .cached_row(
                    &format!(
                        "SELECT count(*) FROM {} WHERE id = ?1",
                        quote(&merges.stored)
                    ),
                    crate::storage::params![id.0.as_bytes().to_vec()],
                    |r| r.get::<_, i64>(0),
                )
                .await
                .map_err(storage)?;
            debug_assert_eq!(
                held, 0,
                "a second {role} row for one cell and seq (E2EE §1.3)"
            );
        }
        let mut cells: BTreeMap<String, Value> = cells
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value))
            .collect();
        cells.extend([
            ("tableId".to_owned(), Value::Uuid(table_id)),
            ("branch".to_owned(), Value::Bytes(key.to_vec())),
            ("rowId".to_owned(), Value::Uuid(row.0)),
            ("columnId".to_owned(), Value::Uuid(column_id)),
            ("at".to_owned(), Value::I64(at as i64)),
            ("role".to_owned(), Value::String(role.to_owned())),
            ("kind".to_owned(), Value::Nullable(None)),
            ("value".to_owned(), Value::Nullable(None)),
        ]);
        let mut prepared = self.prepare_write(
            self.owner(),
            StagedOp::Insert(
                MERGE_RESOLUTIONS_TABLE.to_owned(),
                cells,
                InsertOptions {
                    row_id: Some(id),
                    ..Default::default()
                },
            ),
        )?;
        // A chain of large values is chunked like any large cell, never
        // kept inline in the row.
        let edits = self.chunk_large_cells(&mut prepared).await?;
        self.derived.borrow_mut().extend(edits.derived);
        self.pending_nodes.borrow_mut().extend(edits.pending_nodes);
        // Core's own write for the length of the apply, and no longer: the
        // guard restores the flag however the apply ends (an error, a
        // dropped future, a panic), so no later write is taken for Core's.
        struct CoreWrite<'a>(&'a Cell<bool>, bool);
        impl Drop for CoreWrite<'_> {
            fn drop(&mut self) {
                self.0.set(self.1);
            }
        }
        let core = CoreWrite(&self.core_merge_write, self.core_merge_write.replace(true));
        let applied = self
            .apply_as(&prepared, Who::Local, at, None, retention)
            .await;
        drop(core);
        self.clear_derived();
        applied?;
        Ok(())
    }

    /// Note a branch-view write that copied `table`'s row into head `to`
    /// from base `from` (as of `cut`, for a frozen base), authoring only
    /// `authored`: its encrypted text cells it carries unauthored may need
    /// copy rows, decided once the upload's marks are in.
    pub(super) async fn note_copy(
        &self,
        table: &Table,
        row: RowUuid,
        (from, to): (&[u8], &[u8]),
        cut: Option<&Cut>,
        authored: &BTreeMap<String, Value>,
        seq: u64,
    ) -> Result<(), Error> {
        // The authority's own write (a trusted backend's, say) records its
        // copies at once, in its own commit; an upload's wait for its marks.
        let own = !self.deciding.get() && self.authority.get() && !self.merging.get();
        if !self.deciding.get() && !own {
            return Ok(());
        }
        let columns: Vec<String> = table
            .columns
            .iter()
            .filter(|c| sealed_text(c) && !authored.contains_key(&c.name))
            .map(|c| c.stored.clone())
            .collect();
        // An upload notes every copy, whatever its columns: a later write of
        // the copied row in the same upload holds the copied cells
        // ([`Self::held_ref`]).
        if columns.is_empty() && own {
            return Ok(());
        }
        // The base version copied: the base's current one, or for a frozen
        // base the one its cut sees (as `copy_on_write` reads it).
        let copied = match (self.existing(&table.stored, row, from).await?, cut) {
            (Some((current, _)), None) => Some(current),
            (Some((current, _)), Some(cut))
                if cut.sees(self.current_rank(&table.stored, row, from, current).await?) =>
            {
                Some(current)
            }
            (_, Some(cut)) => self
                .version_at(&table.stored, row, from, cut)
                .await?
                .map(|(version, _)| version),
            (None, None) => None,
        };
        let Some(copied) = copied.filter(|at| at.accepted()) else {
            return Ok(());
        };
        let copy = (
            table.stored.clone(),
            row,
            from.to_vec(),
            to.to_vec(),
            copied.seq,
            columns,
        );
        if own {
            // Boxed: a copy row is itself a write applied within this one.
            // Its origins are not cached: the commit may yet be undone and
            // its seq reused.
            let cached = self.origins_uncached.replace(true);
            let inserted = Box::pin(self.insert_copies(copy, seq, None)).await;
            self.origins_uncached.set(cached);
            return inserted;
        }
        self.copies.borrow_mut().push(copy);
        Ok(())
    }

    /// Where column `column` of a row's image at `image` on branch `key`
    /// gets its value, as far as marks go (E2EE §5.7, "Is a cell
    /// pending?"): one indexed lookup of the cell's newest mark at or
    /// before the image; with none, nothing else is read. With a mark at
    /// `M`, the versions after `M` up to the image are read, stopping at the
    /// first that wrote the column. The answer for an image never changes,
    /// so it is cached.
    ///
    /// Only the head branch `key` is looked at. A cell a branch version
    /// copied from its base branch without authoring it has its origin on
    /// the base branch (E2EE §5.7, "Inherited cells"); following it there
    /// is step 5's, with the base version the copy was made from. Until
    /// then such a cell reads as its head's (`Unmarked` when the head has
    /// no mark of its own). The cache is bounded ([`OriginCache`]).
    pub(crate) async fn cell_origin(
        &self,
        (stored, row, key): (&str, RowUuid, &[u8]),
        column: &str,
        image: u64,
    ) -> Result<CellOrigin, Error> {
        let cached = (
            (stored.to_owned(), row, key.to_vec(), column.to_owned()),
            image,
        );
        if let Some(origin) = self.origins.borrow().get(&cached) {
            return Ok(origin.clone());
        }
        let origin = self.find_origin((stored, row, key), column, image).await?;
        // A pending mark's resolution may arrive later; every other answer
        // is final for its image.
        // Not during an admission, or the authority's own commit, which may
        // yet be undone and its seq reused.
        if !matches!(origin, CellOrigin::Pending(..))
            && !self.merging.get()
            && !self.origins_uncached.get()
        {
            self.origins.borrow_mut().insert(cached, origin.clone());
        }
        Ok(origin)
    }

    async fn find_origin(
        &self,
        (stored, row, key): (&str, RowUuid, &[u8]),
        column: &str,
        image: u64,
    ) -> Result<CellOrigin, Error> {
        let merges = self.merge_table()?;
        let (table_id, column_id) = self.cell_identities(stored, column).await?;
        let col = |name: &str| quote(merges.stored_name(name));
        let cell = format!(
            "{table_id} = ?1 AND {row_id} = ?2 AND {column_id} = ?3 AND {branch} = ?4 AND _branch = ?5",
            table_id = col("tableId"),
            row_id = col("rowId"),
            column_id = col("columnId"),
            branch = col("branch"),
        );
        let bind = |value: Value| crate::values::to_sql(&value);
        let key_params = || -> Result<_, Error> {
            Ok((
                bind(Value::Uuid(table_id))?,
                bind(Value::Uuid(row.0))?,
                bind(Value::Uuid(column_id))?,
                bind(Value::Bytes(key.to_vec()))?,
            ))
        };
        // The cell's newest mark or copy at or before the image: one
        // indexed lookup. A cell can have both only at different seqs (a
        // copy authors nothing; a mark is a write of the column).
        let (t, r, c, b) = key_params()?;
        let newest = self
            .conn
            .cached_row(
                &format!(
                    "SELECT {at}, {role}, {base} FROM {table} WHERE {cell} AND {role} IN ('mark', 'copy') \
                     AND {at} <= ?6 ORDER BY {at} DESC LIMIT 1",
                    at = col("at"),
                    role = col("role"),
                    base = col("base"),
                    table = quote(&merges.stored),
                ),
                crate::storage::params![t, r, c, b, Vec::<u8>::new(), image as i64],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Option<Vec<u8>>>(2)?,
                    ))
                },
            )
            .await
            .optional()
            .map_err(storage)?;
        #[cfg(any(test, feature = "testing"))]
        self.origin_lookups.set(self.origin_lookups.get() + 1);
        let Some((at, role, base)) = newest else {
            return Ok(CellOrigin::Unmarked);
        };
        let at = at as u64;
        // A copy row is never written for a cell its own version authors
        // (the upload's later writes of it are excluded), so the versions
        // after it are the ones to look at.
        if self
            .first_writer_after((stored, row, key), column, at, image)
            .await?
            .is_some()
        {
            return Ok(CellOrigin::Stored(key.to_vec(), image));
        }
        if role == "copy" {
            // The copy carries the base version's cell as stored: its
            // origin is that version's, on the base branch.
            let Some(CellRef::Effective(from, copied)) = base.as_deref().and_then(CellRef::decode)
            else {
                return Err(Error::new(
                    ErrorCode::Schema,
                    "a copy row of `__e2ee_merge_resolutions` names no base version",
                ));
            };
            return Box::pin(self.cell_origin((stored, row, &from), column, copied)).await;
        }
        let (t, r, c, b) = key_params()?;
        let resolved = self
            .conn
            .cached_row(
                &format!(
                    "SELECT count(*) FROM {table} WHERE {cell} AND {role} = 'resolution' AND {at} = ?6",
                    at = col("at"),
                    role = col("role"),
                    table = quote(&merges.stored),
                ),
                crate::storage::params![t, r, c, b, Vec::<u8>::new(), at as i64],
                |r| r.get::<_, i64>(0),
            )
            .await
            .map_err(storage)?
            > 0;
        Ok(if resolved {
            CellOrigin::Resolved(key.to_vec(), at)
        } else {
            CellOrigin::Pending(key.to_vec(), at)
        })
    }
}

/// The branch key a selector names, as history keys it.
#[cfg(feature = "testing")]
pub fn branch_key_for_test(branch: &crate::protocol::BranchSelector) -> Vec<u8> {
    crate::values::branch_key(&branch.values)
}

#[cfg(feature = "testing")]
impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Every merge decision this authority made that said "merge", in the
    /// order it made them, plaintext and encrypted columns alike.
    pub fn merge_decisions_for_test(&self) -> Vec<DecisionRecord> {
        self.inner.without_overlay().decision_log.borrow().clone()
    }

    /// Where column `column` of `table`'s row on branch key `key` gets its
    /// value in the row's image at seq `image` ([`Store::cell_origin`]).
    pub async fn cell_origin_for_test(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        column: &str,
        image: u64,
    ) -> Result<CellOrigin, Error> {
        let schema = self.operation_schema();
        let table = schema.table(table)?;
        let inner = self.inner.without_overlay();
        inner
            .cell_origin((&table.stored, row, key), table.stored_name(column), image)
            .await
    }

    /// The value the version a ref names stores for column `column` of
    /// `table`'s row (a `Sent` ref of a plaintext column reads the
    /// version's as-sent copy when a merge changed it).
    pub async fn stored_by_ref_for_test(
        &self,
        table: &str,
        row: RowUuid,
        column: &str,
        cell: &CellRef,
    ) -> Result<Option<Value>, Error> {
        let schema = self.operation_schema();
        let table = schema.table(table)?;
        let column = table
            .column(column)
            .ok_or_else(|| Error::new(ErrorCode::Schema, "no such column"))?;
        let inner = self.inner.without_overlay();
        let Some(cell) = inner
            .read_ref((&table.stored, row), cell, &column.stored)
            .await?
        else {
            return Ok(None);
        };
        crate::values::column_from_sql(column, cell.as_ref(), &inner.chunks).await
    }

    /// How many mark lookups and history versions cell origins and merge
    /// decisions have read: (lookups, versions).
    pub fn origin_costs_for_test(&self) -> (u64, u64) {
        let inner = self.inner.without_overlay();
        (inner.origin_lookups.get(), inner.decision_reads.get())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    /// The fixture of E2EE_CRYPTO_FORMAT, "Merge-input refs, version 1".
    #[test]
    fn refs_chain_and_digest_match_the_pinned_fixture() {
        let base = CellRef::Effective(Vec::new(), 1);
        let held = CellRef::Effective(Vec::new(), 2);
        let sent = CellRef::Sent(Vec::new(), 3);
        assert_eq!(hex(&base.encode()), "02000000000000000000000001");
        assert_eq!(hex(&held.encode()), "02000000000000000000000002");
        assert_eq!(hex(&sent.encode()), "01000000000000000000000003");
        assert_eq!(
            hex(&inputs_digest(&base, &held, &sent, &[])),
            "37b1ca0bb887e7aaec816dc1852e03c9"
        );
        assert_eq!(hex(&copy_digest(&base)), "a12005f64c6106837327be69fd584df6");
        let chain = vec![b"a".to_vec()];
        assert_eq!(hex(&encode_chain(&chain)), "000000010000000161");
        assert_eq!(
            hex(&inputs_digest(&base, &held, &sent, &chain)),
            "619f10082c83970d1809173bb9db4bad"
        );
        for cell in [
            &base,
            &held,
            &sent,
            &CellRef::Sent(b"main".to_vec(), u64::MAX),
        ] {
            assert_eq!(CellRef::decode(&cell.encode()).as_ref(), Some(cell));
        }
        assert_eq!(decode_chain(&encode_chain(&chain)), Some(chain));
    }

    #[test]
    fn malformed_refs_and_chains_are_refused() {
        let mut trailing = CellRef::Sent(Vec::new(), 3).encode();
        trailing.push(0);
        for bad in [&[][..], &[3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1], &trailing] {
            assert_eq!(CellRef::decode(bad), None, "{bad:?}");
        }
        for bad in [
            &[0, 0, 0, 1][..],
            &[0, 0, 0, 1, 0, 0, 0, 2, 0x61],
            &[0, 0, 0, 0, 9],
        ] {
            assert_eq!(decode_chain(bad), None, "{bad:?}");
        }
    }

    /// The origin cache keeps at most [`ORIGIN_CACHE_ENTRIES`] answers,
    /// dropping the oldest first; an answer stored again keeps its place.
    #[test]
    fn the_origin_cache_is_bounded_oldest_first() {
        let key = |n: usize| {
            (
                (
                    "t".to_owned(),
                    RowUuid(Uuid::nil()),
                    Vec::new(),
                    "c".to_owned(),
                ),
                n as u64,
            )
        };
        let mut cache = OriginCache::default();
        for n in 0..ORIGIN_CACHE_ENTRIES + 10 {
            cache.insert(key(n), CellOrigin::Unmarked);
            // Stored again: no second place in the order.
            cache.insert(key(n), CellOrigin::Unmarked);
        }
        assert_eq!(cache.len(), ORIGIN_CACHE_ENTRIES);
        assert!(cache.get(&key(9)).is_none(), "the oldest went first");
        assert!(cache.get(&key(10)).is_some());
        assert!(cache.get(&key(ORIGIN_CACHE_ENTRIES + 9)).is_some());
    }

    /// A plaintext column's decision has no mark, so a build without the
    /// test log never reads its chain: a chain value that isn't here is
    /// neither an error nor a fetch. A build with the log reads it (and
    /// fails on it, as before). jazz-db's own unit tests build without
    /// `testing`, so this is the one Rust test of the production branch.
    #[test]
    fn a_plaintext_decision_reads_no_chain_values() {
        use crate::db::{Db, DbConfig, DbIdentity};
        use crate::ids::{AuthorSubject, NodeUuid};
        use crate::options::block_on;
        use jazz_model::model::public_schema::SchemaBuilder;
        use jazz_types::large_values::{self as lv, LargeValueKind};

        let schema = crate::schema::JazzSchema::new(&SchemaBuilder::new().build()).unwrap();
        let db = block_on(Db::open(DbConfig::new(
            schema,
            DbIdentity {
                node: NodeUuid::from_bytes([1; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        let store = db.inner.as_ref();
        // Never stored here: reading it would need its nodes fetched.
        let absent = lv::prepare(LargeValueKind::String, &[b'x'; 100_000])
            .unwrap()
            .value_ref;
        let cell = CellRef::Effective(Vec::new(), 1);
        store.decisions.borrow_mut().insert(
            (
                "docs".to_owned(),
                RowUuid(Uuid::nil()),
                Vec::new(),
                "body".to_owned(),
            ),
            Some(Decided {
                at: 7,
                base: cell.clone(),
                held: cell.clone(),
                sent: CellRef::Sent(Vec::new(), 7),
                sealed: false,
                chain: vec![Value::Large(Box::new(absent))],
                last: Value::String("last".to_owned()),
            }),
        );
        let inserted = block_on(store.insert_marks(7, None));
        if cfg!(feature = "testing") {
            assert!(inserted.is_err(), "the test log reads the chain");
        } else {
            inserted.unwrap();
            assert!(store.chunks.take_demand().is_empty(), "nothing was read");
        }
        assert!(store.decisions.borrow().is_empty());
    }
}
