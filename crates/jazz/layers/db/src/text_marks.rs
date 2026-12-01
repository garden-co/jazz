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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CellOrigin {
    /// No mark at or before the image: the stored value is the effective
    /// one. Almost every cell.
    Unmarked,
    /// The version at this seq wrote the column after its newest mark.
    Written(u64),
    /// The mark at this seq, which has no resolution yet.
    Pending(u64),
    /// The mark at this seq, resolved.
    Resolved(u64),
}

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

impl Store {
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
                    .held_seq((&table.stored, row, held), seq)
                    .await?
                    .map(|version| CellRef::Effective(held.to_vec(), version))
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
            self.insert_mark((&stored, row, &key, &column), &decided, &chain, retention)
                .await?;
        }
        Ok(())
    }

    /// Forget the decisions of the upload being applied: before it, and
    /// once its marks are inserted or it did not land.
    pub(crate) fn forget_decisions(&self) {
        self.decisions.borrow_mut().clear();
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
    async fn logical_bytes(&self, column: &str, value: &Value) -> Result<Vec<u8>, Error> {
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
    fn merge_table(&self) -> Result<Table, Error> {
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
    async fn cell_identities(&self, stored: &str, column: &str) -> Result<(Uuid, Uuid), Error> {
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

    /// A mark's row id: a name-based UUID of its key, so a mark is one row
    /// per merged write whoever derives it.
    fn mark_row(table_id: Uuid, key: &[u8], row: RowUuid, column_id: Uuid, at: u64) -> RowUuid {
        let mut name = b"jazz-e2ee-merge-mark".to_vec();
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
        let (table_id, column_id) = self.cell_identities(stored, column).await?;
        let id = Self::mark_row(table_id, key, row, column_id, decided.at);
        // One mark per merged write (E2EE §1.3, the table's key): Core is
        // its only writer and decides each (cell, seq) once.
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
            debug_assert_eq!(held, 0, "a second mark for one merged write (E2EE §1.3)");
        }
        let some = |bytes: Vec<u8>| Value::Nullable(Some(Box::new(Value::Bytes(bytes))));
        let cells = BTreeMap::from([
            ("tableId".to_owned(), Value::Uuid(table_id)),
            ("branch".to_owned(), Value::Bytes(key.to_vec())),
            ("rowId".to_owned(), Value::Uuid(row.0)),
            ("columnId".to_owned(), Value::Uuid(column_id)),
            ("at".to_owned(), Value::I64(decided.at as i64)),
            ("role".to_owned(), Value::String("mark".to_owned())),
            ("base".to_owned(), some(decided.base.encode())),
            ("held".to_owned(), some(decided.held.encode())),
            ("sent".to_owned(), some(decided.sent.encode())),
            (
                "chain".to_owned(),
                if chain.is_empty() {
                    Value::Nullable(None)
                } else {
                    some(encode_chain(chain))
                },
            ),
            (
                "inputs".to_owned(),
                Value::Bytes(
                    inputs_digest(&decided.base, &decided.held, &decided.sent, chain).to_vec(),
                ),
            ),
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
        // kept inline in the mark row.
        let edits = self.chunk_large_cells(&mut prepared).await?;
        self.derived.borrow_mut().extend(edits.derived);
        self.pending_nodes.borrow_mut().extend(edits.pending_nodes);
        let applied = self
            .apply_as(&prepared, Who::Local, decided.at, None, retention)
            .await;
        self.clear_derived();
        applied?;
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
    /// no mark of its own). The cache is unbounded: only tests ask yet.
    #[cfg_attr(not(feature = "testing"), allow(dead_code))] // Step 5 serves it.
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
            return Ok(*origin);
        }
        let origin = self.find_origin((stored, row, key), column, image).await?;
        // A pending mark's resolution may arrive later; every other answer
        // is final for its image.
        if !matches!(origin, CellOrigin::Pending(_)) {
            self.origins.borrow_mut().insert(cached, origin);
        }
        Ok(origin)
    }

    #[cfg_attr(not(feature = "testing"), allow(dead_code))]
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
        // The cell's newest mark at or before the image: one indexed lookup.
        let (t, r, c, b) = key_params()?;
        let mark = self
            .conn
            .cached_row(
                &format!(
                    "SELECT max({at}) FROM {table} WHERE {cell} AND {role} = 'mark' AND {at} <= ?6",
                    at = col("at"),
                    role = col("role"),
                    table = quote(&merges.stored),
                ),
                crate::storage::params![t, r, c, b, Vec::<u8>::new(), image as i64],
                |r| r.get::<_, Option<i64>>(0),
            )
            .await
            .map_err(storage)?;
        self.origin_lookups.set(self.origin_lookups.get() + 1);
        let Some(mark) = mark.map(|mark| mark as u64) else {
            return Ok(CellOrigin::Unmarked);
        };
        if let Some(written) = self
            .first_writer_after((stored, row, key), column, mark, image)
            .await?
        {
            return Ok(CellOrigin::Written(written));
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
                crate::storage::params![t, r, c, b, Vec::<u8>::new(), mark as i64],
                |r| r.get::<_, i64>(0),
            )
            .await
            .map_err(storage)?
            > 0;
        Ok(if resolved {
            CellOrigin::Resolved(mark)
        } else {
            CellOrigin::Pending(mark)
        })
    }
}

/// The branch key a selector names, as history keys it.
#[cfg(feature = "testing")]
pub fn branch_key_for_test(branch: &crate::protocol::BranchSelector) -> Vec<u8> {
    crate::values::branch_key(&branch.values)
}

#[cfg(feature = "testing")]
impl Db {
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
}
