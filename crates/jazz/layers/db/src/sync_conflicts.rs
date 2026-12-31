//! What an accepted write was built on, and whether it maybe conflicts
//! (SPEC 4 §4.6, INV-HIST-21).
//!
//! Every uploaded write names, for each row it writes over a held image,
//! the version of the row that image was ([`BuiltOn`]): an accepted version, or
//! an unsettled commit of its sender's. A relay renames each base into
//! terms its upstream knows (its own commits), so the authority only ever
//! reads names of its own history and of its senders' commits.
//!
//! The authority resolves each base before it applies the write: an
//! accepted seq, or where the named commit landed. A write built on a
//! rejected commit, or on one it never received, is rejected too. It keeps,
//! in the version the write made (the row table and history alike), `_base`
//! (what it was built on, [`Built::stored`]) and `_touched`, the columns it
//! authored (a bitmask over the columns' positions in the row table, which
//! only ever grows by `ADD COLUMN`). From those and the row's history it
//! derives on demand whether the write overrode a version its writer never
//! saw, and which; nothing derived is stored. Text merging reads the same
//! base.
//!
//! The authority's own writes keep nothing: made over the current image,
//! they never maybe conflict, and in another write's analysis they author
//! every column.

use super::*;
use crate::storage::SqlConnection;

/// What the authority's accepted history says about one accepted write of a
/// row. Derived on demand; nothing of it is stored.
#[cfg(any(test, feature = "testing"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteConflict {
    /// The seq the write landed at.
    pub seq: u64,
    /// The commit that wrote it, as the authority received it: (sender
    /// node, sender tx); a relayed write's is the relay's.
    pub writer: ([u8; 16], u64),
    /// The newest accepted version of the row its writer had seen with
    /// every version before it: `None` for a write with no base, and for
    /// one whose writer saw no accepted version before the first it missed.
    pub resolved_base: Option<u64>,
    /// The seq of the row's accepted version immediately before the write.
    pub previous: Option<u64>,
    /// The write has a base, and an accepted version before it is one its
    /// writer never saw.
    pub maybe_conflicting: bool,
    /// The conflict analysis: the versions before the write its writer
    /// never saw whose authored columns overlap the write's, as (seq,
    /// writer), in seq order.
    pub overlapping: Vec<(u64, ([u8; 16], u64))>,
}

/// What an accepted write was built on, at the authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Built {
    /// The row's accepted version at this seq.
    Seq(u64),
    /// The version an unsettled commit wrote, which landed at this seq: its
    /// writer saw it as it was sent, and what it was built on.
    On(u64),
}

impl Built {
    /// What a branch view's first copy into its head was built on, when it
    /// landed over an edit its writer never saw (a version of the head, or one
    /// of the base): no version of the head. Seqs start at 1, so no
    /// version has this one.
    pub(crate) const COPY: Built = Built::Seq(0);

    /// As `_base` keeps it: an accepted seq as is, a landed commit's seq
    /// negated (seqs start at 1, so the two never meet), and
    /// [`Self::COPY`] as 0.
    fn stored(self) -> i64 {
        match self {
            Built::Seq(seq) => seq as i64,
            Built::On(seq) => -(seq as i64),
        }
    }

    fn from_stored(stored: i64) -> Self {
        if stored < 0 {
            Built::On(stored.unsigned_abs())
        } else {
            Built::Seq(stored as u64)
        }
    }
}

/// A text merge input named by version, from metadata alone (E2EE §5.7,
/// "Cell refs"): what a plaintext merge reads, and what an encrypted
/// column's mark records.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum CellRef {
    /// The value the version at (branch key, seq) stored for the column,
    /// exactly as its writer sent it.
    Sent(Vec<u8>, u64),
    /// The column's effective value in the image of the version at
    /// (branch key, seq).
    Effective(Vec<u8>, u64),
}

impl CellRef {
    /// The ref in the merge-input refs encoding, version 1
    /// (E2EE_CRYPTO_FORMAT, "Merge-input refs"): kind, then the branch key
    /// with its four-byte length, then the seq, big-endian.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let (kind, key, seq) = match self {
            CellRef::Sent(key, seq) => (1u8, key, *seq),
            CellRef::Effective(key, seq) => (2u8, key, *seq),
        };
        let mut out = Vec::with_capacity(13 + key.len());
        out.push(kind);
        out.extend_from_slice(&(key.len() as u32).to_be_bytes());
        out.extend_from_slice(key);
        out.extend_from_slice(&seq.to_be_bytes());
        out
    }

    /// A ref in that encoding; `None` when it is malformed (another kind
    /// byte, a short field or trailing bytes).
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let (&kind, rest) = bytes.split_first()?;
        let len = u32::from_be_bytes(rest.get(..4)?.try_into().ok()?) as usize;
        let key = rest.get(4..4 + len)?.to_vec();
        let seq = rest.get(4 + len..)?;
        let seq = u64::from_be_bytes(seq.try_into().ok()?);
        match kind {
            1 => Some(CellRef::Sent(key, seq)),
            2 => Some(CellRef::Effective(key, seq)),
            _ => None,
        }
    }
}

/// One accepted version of a row, as the conflict walk reads it.
struct Version {
    seq: u64,
    built: Option<Built>,
    /// Bitmask over the table's column codes; `None` authors every
    /// column, `_state` included.
    cols: Option<Vec<u8>>,
}

/// What a write's writer saw of its row: every version up to `floor`, and
/// the versions in `also`.
struct Knowledge {
    floor: u64,
    also: BTreeSet<u64>,
    /// Its writer's chain starts with a copy that landed over an edit the
    /// writer never saw ([`Built::COPY`]): merged there, so the row holds more
    /// than the writer's own links sent, whatever landed since.
    copy: bool,
}

impl Knowledge {
    /// What a write built on `built` saw: an accepted version and every
    /// version before it, or an unsettled commit's version and what that
    /// was built on, down the chain.
    #[cfg(any(test, feature = "testing"))]
    fn of(built: Built, versions: &[Version]) -> Self {
        let mut also = BTreeSet::new();
        let mut at = built;
        loop {
            match at {
                Built::Seq(floor) => {
                    let copy = at == Built::COPY && !also.is_empty();
                    return Self { floor, also, copy };
                }
                Built::On(on) => {
                    also.insert(on);
                    // A chain only runs back: a base newer than its write
                    // is not followed.
                    match versions.iter().find(|v| v.seq == on).and_then(|v| v.built) {
                        Some(next @ Built::Seq(seq) | next @ Built::On(seq)) if seq < on => {
                            at = next;
                        }
                        _ => {
                            return Self {
                                floor: 0,
                                also,
                                copy: false,
                            };
                        }
                    }
                }
            }
        }
    }

    fn saw(&self, seq: u64) -> bool {
        seq <= self.floor || self.also.contains(&seq)
    }
}

/// The authored-column name a deletion or restore writes.
const DELETION: &str = "_state";

/// Whether two writes' authored-column bitmasks overlap; `None` authors
/// every column, `_state` included.
#[cfg(any(test, feature = "testing"))]
fn authored_overlap(left: Option<&[u8]>, right: Option<&[u8]>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left.iter().zip(right).any(|(l, r)| l & r != 0),
        (Some(columns), None) | (None, Some(columns)) => columns.iter().any(|&b| b != 0),
        (None, None) => true,
    }
}

/// Whether a bitmask authors column `code`; `None` authors every column.
pub(crate) fn authors(cols: Option<&[u8]>, code: u32) -> bool {
    cols.is_none_or(|cols| {
        cols.get(code as usize / 8)
            .is_some_and(|byte| byte & (1 << (code % 8)) != 0)
    })
}

fn predecessor_rejected() -> Error {
    Error::with_reason(
        ErrorCode::WriteRejected,
        Reason::PredecessorRejected,
        "the write was built on a write the authority rejected or does not know",
    )
}

/// Another session's commit this relay lost or never got, named by an edit
/// made on top of it: refused as built on a write nobody can decide.
fn lost_predecessor() -> Error {
    Error::with_reason(
        ErrorCode::WriteRejected,
        Reason::PredecessorRejected,
        "the edit was made on top of another edit that this device cannot resolve",
    )
}

/// A base that names something no base may: a version outside the
/// receiver's history, an op the commit lacks, or another node's commit.
fn unknown_base(what: &str) -> Error {
    Error::new(
        ErrorCode::Protocol,
        format!("a write's base names {what} this store cannot resolve"),
    )
}

/// A commit's predecessor as the receiver recorded it: accepted (at a
/// seq), rejected, or never received, which a sender only names after its
/// predecessor was lost, so the write is rejected as over a rejected one.
fn predecessor(commit: Option<Option<Pos>>) -> Result<Pos, Error> {
    commit.flatten().ok_or_else(predecessor_rejected)
}

/// Which of a commit's ops write each (stored table, row), in op order.
pub(super) type RowOps = HashMap<(String, RowUuid), Vec<usize>>;

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Where the predecessor commit `tx` of `node` landed; refused if the
    /// authority rejected it (naming why) or never received it.
    async fn predecessor_at(&self, node: [u8; 16], tx: u64) -> Result<Pos, Error> {
        match self.settled(node, tx).await? {
            Some(None) => Err(self.rejected_predecessor(node, tx).await?),
            commit => predecessor(commit),
        }
    }

    /// The refusal of a write built on `node`'s commit `tx`, which the
    /// authority rejected: it names why that commit was rejected, so a
    /// writer told only of the later write still learns the cause (a
    /// permission refusal, say).
    async fn rejected_predecessor(&self, node: [u8; 16], tx: u64) -> Result<Error, Error> {
        let cause = match self.applied_fate(node, tx).await? {
            Some(Err(cause)) => super::from_wire_error(cause),
            _ => return Ok(predecessor_rejected()),
        };
        // A chain of writes on a refused one names the first refusal once.
        if cause.reason == Some(Reason::PredecessorRejected) {
            return Ok(cause);
        }
        let cause = if cause.is_authorization_denied() {
            // The wire message leads with its code; name it in words once.
            let message = cause.message.trim_start_matches("authorization_denied: ");
            format!("permission denied: {message}")
        } else {
            cause.message
        };
        Ok(Error::with_reason(
            ErrorCode::WriteRejected,
            Reason::PredecessorRejected,
            format!("the write was built on a write the authority rejected ({cause})"),
        ))
    }

    /// Which of `ops` write each row, indexed once per commit; a base
    /// names its row by the first.
    pub(super) fn row_ops(&self, ops: &[StagedOp]) -> RowOps {
        let mut by_row = RowOps::new();
        for (index, op) in ops.iter().enumerate() {
            // Replicated ops name their tables by stored names.
            if let Some(row) = op.row() {
                by_row
                    .entry((op.table().to_owned(), row))
                    .or_default()
                    .push(index);
            }
        }
        by_row
    }

    /// The code authored-column bitmasks give stored column `name` of
    /// `table`: its position in the row table, which only ever grows by
    /// `ADD COLUMN`, so a code never moves or is reused.
    pub(crate) async fn column_code(&self, table: &str, name: &str) -> Result<u32, Error> {
        if let Some(code) = self
            .column_codes
            .borrow()
            .get(table)
            .and_then(|t| t.get(name))
        {
            return Ok(*code);
        }
        let codes: HashMap<String, u32> = (async {
            let mut statement = self
                .conn
                .prepare(&format!("PRAGMA table_info({})", quote(table)), true)?;
            {
                statement
                    .query_map([], |r| Ok((r.get::<_, String>(1)?, r.get::<_, u32>(0)?)))
                    .await?
                    .collect()
                    .await
            }
        })
        .await
        .map_err(storage)?;
        let code = codes
            .get(name)
            .copied()
            .ok_or_else(|| unknown_base("a column"))?;
        self.column_codes
            .borrow_mut()
            .insert(table.to_owned(), codes);
        Ok(code)
    }

    /// The stored columns `ops` (the ones at `indexes`) author on stored
    /// table `table`'s row, as a bitmask over their codes; `None` when one
    /// of them writes a full image (an insert or a move).
    async fn authored(
        &self,
        ops: &[PreparedWrite],
        indexes: &[usize],
        table: &str,
    ) -> Result<Option<Vec<u8>>, Error> {
        let mut authored = BTreeSet::new();
        for op in indexes.iter().map(|&index| &ops[index]) {
            let op = &op.op;
            match op {
                StagedOp::Insert(..) | StagedOp::Move(..) => return Ok(None),
                StagedOp::Update(_, _, cells, _) | StagedOp::Upsert(_, _, cells, _, _) => {
                    authored.extend(cells.keys().cloned());
                }
                StagedOp::Delete(..) => {
                    authored.insert(DELETION.to_owned());
                }
                StagedOp::Restore(_, _, cells, _) => {
                    authored.insert(DELETION.to_owned());
                    if let Some(cells) = cells {
                        authored.extend(cells.keys().cloned());
                    }
                }
            }
        }
        let mut mask = Vec::new();
        for name in &authored {
            let code = self.column_code(table, name).await? as usize;
            if mask.len() <= code / 8 {
                mask.resize(code / 8 + 1, 0);
            }
            mask[code / 8] |= 1 << (code % 8);
        }
        Ok(Some(mask))
    }

    /// The session's commit `base` names, with its writer's node: `sender`'s
    /// own, or another session's. `None` for a version or a commit of this
    /// relay's own.
    pub(super) fn session_commit(
        &self,
        sender: ([u8; 16], u64),
        base: &WireBase,
    ) -> Option<([u8; 16], u64)> {
        match base.on {
            BuiltOn::Own { back } => Some((sender.0, sender.1.checked_sub(back)?)),
            BuiltOn::Commit { node, tx } if node != *self.identity.node.as_bytes() => {
                Some((node, tx))
            }
            _ => None,
        }
    }

    /// Whether `ops` build on a session's commit this relay never received,
    /// or lost with its store. Only the upstream can tell what became of it,
    /// so it decides the write (see [`Self::left_to_upstream`]).
    pub(super) async fn builds_on_unknown(
        &self,
        sender: ([u8; 16], u64),
        ops: &[WireOp],
    ) -> Result<bool, Error> {
        for base in ops.iter().flat_map(|op| &op.bases) {
            if let Some((node, tx)) = self.session_commit(sender, base)
                && !self.received_commit(node, tx).await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether `base`, of a write to `table` this relay uploads without
    /// applying it, names a commit it does not know, for the upstream to
    /// resolve. Never in a latest-only table: the upstream takes any base
    /// there (SPEC 4 §4.9), so another session's older commit that arrives
    /// later would replace the write, and nobody would hear of it. So only
    /// while this relay knows the versions the upstream deployed. Two gaps
    /// stay, both only when a table is switched to latest-only at that
    /// moment: while the upload is on its way, and while it waits for a link
    /// that went down before it was sent.
    async fn left_to_upstream(
        &self,
        sender: ([u8; 16], u64),
        table: &str,
        base: &WireBase,
    ) -> Result<bool, Error> {
        let decides = self.knows_deployed() && !self.latest_only(table);
        Ok(match self.session_commit(sender, base) {
            Some((node, tx)) if decides => !self.received_commit(node, tx).await?,
            _ => false,
        })
    }

    /// A session's bases, renamed for this relay's upstream (SPEC 4 §4.6),
    /// which knows the session's commits by their ids, as this relay
    /// uploads them: an accepted upstream seq and a base on one of the
    /// session's own commits stay; one of this relay's unsettled versions
    /// it shipped the session is named by the id of the commit that wrote
    /// it (this relay's own, or another session's it carries). A base on a
    /// commit this relay rejected rejects the write; one on a commit it does
    /// not know stays, if it left the write unapplied (`applied` false, see
    /// [`Self::left_to_upstream`]), and rejects it otherwise. An
    /// unsettled version of this relay's node that is not one of its
    /// commits (one from before a reset) cannot be named upstream: the
    /// write counts as built on the newest version of the row this relay
    /// holds accepted, so it may be flagged over a version its writer saw,
    /// never the other way round.
    pub(super) async fn relay_bases(
        &self,
        sender: ([u8; 16], u64),
        ops: &[PreparedWrite],
        bases: Vec<(usize, WireBase)>,
        applied: bool,
    ) -> Result<Vec<(usize, WireBase)>, Error> {
        let me = *self.identity.node.as_bytes();
        let pending = self.client().expect("a relay is a client").pending.clone();
        let mut out = Vec::with_capacity(bases.len());
        for (op, base) in bases {
            let (table, _) = self.based_row(ops, op)?;
            if !applied && self.left_to_upstream(sender, table, &base).await? {
                out.push((op, base));
                continue;
            }
            // A version this relay shipped the session: one of the
            // commits it carries, by the writer's id, is its own here.
            let on = match base.on {
                BuiltOn::Commit { node, tx } if node != sender.0 && node != me => {
                    let local = pending
                        .borrow()
                        .iter()
                        .find(|p| p.id == super::tx_id(node, tx))
                        .map(|p| p.tx);
                    match local {
                        Some(tx) => BuiltOn::Commit { node: me, tx },
                        None => match self.settled(node, tx).await? {
                            // The session was shipped the commit's own
                            // version, before the upstream decided it: it
                            // never saw what was accepted before it, which
                            // the seq it landed at would claim.
                            Some(Some(at)) if at.accepted() => {
                                let on = BuiltOn::Commit { node, tx };
                                out.push((op, WireBase { on, ..base }));
                                continue;
                            }
                            // Another session's refusal: why it was refused
                            // is not this session's to learn.
                            Some(None) => return Err(predecessor_rejected()),
                            _ => return Err(lost_predecessor()),
                        },
                    }
                }
                on => on,
            };
            let on = match on {
                BuiltOn::Seq(seq) => BuiltOn::Seq(seq),
                BuiltOn::Commit { node, tx } if node == me => {
                    let (table, row) = self.based_row(ops, op)?;
                    let row_key = (table.to_owned(), row, base.key.clone());
                    let own_pending = pending
                        .borrow()
                        .by_row
                        .get(&row_key)
                        .is_some_and(|txs| txs.contains(&tx));
                    match (own_pending, self.settled(me, tx).await?) {
                        (true, _) => {
                            let id = pending.borrow().upload_id(tx).expect("a pending commit");
                            BuiltOn::Commit {
                                node: *id.node.as_bytes(),
                                tx: id.time.0,
                            }
                        }
                        (false, Some(Some(at))) if at.accepted() => {
                            let (node, tx) = self.settled_writer(tx, at).await?;
                            BuiltOn::Commit { node, tx }
                        }
                        (false, Some(Some(_))) => BuiltOn::Commit { node: me, tx },
                        // This relay's commit may carry another
                        // session's write: name no cause.
                        (false, Some(None)) => return Err(predecessor_rejected()),
                        (false, None) => BuiltOn::Seq(
                            self.newest_accepted(table, row, &base.key)
                                .await?
                                .unwrap_or(0),
                        ),
                    }
                }
                BuiltOn::Own { back } => {
                    let tx = sender
                        .1
                        .checked_sub(back)
                        .ok_or_else(|| unknown_base("a commit"))?;
                    self.predecessor_at(sender.0, tx).await?;
                    BuiltOn::Own { back }
                }
                BuiltOn::Commit { node, tx } if node == sender.0 => {
                    self.predecessor_at(node, tx).await?;
                    BuiltOn::Commit { node, tx }
                }
                BuiltOn::Commit { .. } => {
                    return Err(unknown_base("another node's commit"));
                }
            };
            out.push((op, WireBase { on, ..base }));
        }
        Ok(out)
    }

    /// The id this relay's commit `tx` went up under, once it settled at
    /// `at`: the session's whose commit it carried, or its own.
    async fn settled_writer(&self, tx: u64, at: Pos) -> Result<([u8; 16], u64), Error> {
        let me = self.identity.node.as_bytes().to_vec();
        let carried = self
            .conn
            .cached_row(
                "SELECT n.node, t.tx FROM _jazz_transactions AS t JOIN _jazz_nodes AS n ON n.n = t.n \
                 WHERE t.t = ?1 AND n.node <> ?2",
                crate::storage::params![at.t(), me],
                |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, i64>(1)?)),
            )
            .await
            .optional()
            .map_err(storage)?;
        Ok(match carried {
            Some((node, tx)) => (
                (node.try_into())
                    .map_err(|_| crate::format::unsupported("bad node in _jazz_nodes"))?,
                tx as u64,
            ),
            None => (*self.identity.node.as_bytes(), tx),
        })
    }

    /// Refuse bases SPEC 8.2 does not allow: each travels on the commit's
    /// first op that writes its row, and names a row and branch key no
    /// other base names.
    pub(super) fn check_bases(
        &self,
        ops: &[PreparedWrite],
        by_row: &RowOps,
        bases: &[(usize, WireBase)],
    ) -> Result<(), Error> {
        let misplaced =
            |what: &str| Error::new(ErrorCode::Protocol, format!("a write's base {what}"));
        let mut named = HashSet::new();
        for (op, base) in bases {
            let (table, row) = self.based_row(ops, *op)?;
            let first = by_row
                .get(&(table.to_owned(), row))
                .and_then(|ops| ops.first());
            if first != Some(op) {
                return Err(misplaced("is not on the first op that writes its row"));
            }
            if !named.insert((table, row, base.key.as_slice())) {
                return Err(misplaced("names a row another base of its commit names"));
            }
        }
        Ok(())
    }

    /// The stored table and row a base names, by the op it travels on.
    fn based_row<'a>(
        &self,
        ops: &'a [PreparedWrite],
        op: usize,
    ) -> Result<(&'a str, RowUuid), Error> {
        let op = ops.get(op).ok_or_else(|| unknown_base("an op"))?;
        op.op
            .row()
            .map(|row| (op.op.table(), row))
            .ok_or_else(|| unknown_base("an op"))
    }

    /// The newest version of a row this store holds accepted upstream.
    async fn newest_accepted(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<Option<u64>, Error> {
        self.version_at_or_before(table, row, key, u64::MAX >> 1)
            .await
    }

    /// What each based row of an upload was built on, in this authority's
    /// history, keyed by the row: an accepted seq, or where the commit it
    /// names landed (the sender's own, or another's a relay shipped it). A
    /// base on a commit rejected, or one of the sender's never received,
    /// rejects the upload. Over a session link (`identity`), a base on
    /// another node's commit counts only for a node that identity writes as:
    /// any other, and one never received, rejects the upload alike, so a
    /// base cannot probe for another identity's commits.
    pub(super) async fn resolve_bases(
        &self,
        sender: ([u8; 16], u64),
        identity: Option<&AuthorSubject>,
        ops: &[PreparedWrite],
        bases: &[(usize, WireBase)],
    ) -> Result<HashMap<RowKey, Built>, Error> {
        let mut built = HashMap::new();
        for (op, base) in bases {
            let (table, row) = self.based_row(ops, *op)?;
            if self.latest_only(table) {
                // A latest-only write is blind (SPEC 4 §4.9), and the
                // dedupe entry of the commit it names may be gone: only a
                // base on the sender's own rejected commit rejects it.
                let own = match base.on {
                    BuiltOn::Own { back } => sender.1.checked_sub(back),
                    BuiltOn::Commit { node, tx } if node == sender.0 => Some(tx),
                    _ => None,
                };
                if let Some(tx) = own
                    && self.settled(sender.0, tx).await? == Some(None)
                {
                    return Err(self.rejected_predecessor(sender.0, tx).await?);
                }
                continue;
            }
            let on = match base.on {
                BuiltOn::Seq(seq) => Built::Seq(seq),
                BuiltOn::Own { back } => {
                    let tx = sender
                        .1
                        .checked_sub(back)
                        .ok_or_else(|| unknown_base("a commit"))?;
                    Built::On(self.predecessor_at(sender.0, tx).await?.seq)
                }
                BuiltOn::Commit { node, tx } if node == sender.0 => {
                    Built::On(self.predecessor_at(node, tx).await?.seq)
                }
                BuiltOn::Commit { node, tx } => match identity {
                    Some(identity) if !self.writes_as(node, identity).await? => {
                        return Err(predecessor_rejected());
                    }
                    Some(_) => Built::On(self.predecessor_at(node, tx).await?.seq),
                    None => match self.settled(node, tx).await? {
                        None => return Err(unknown_base("another node's commit")),
                        // A peer link may carry several sessions: another
                        // node's refusal names no cause.
                        Some(None) => return Err(predecessor_rejected()),
                        landed => Built::On(predecessor(landed)?.seq),
                    },
                },
            };
            built.insert((table.to_owned(), row, base.key.clone()), on);
        }
        Ok(built)
    }

    /// Where each based row of an upload this relay carries was built on,
    /// in its own history, for the echo inference alone (see `Echoable`):
    /// its sessions also build on its unsettled versions, named as its
    /// commits, and on another session's commit it has since settled
    /// upstream, which it resolves as `relay_bases` does. One it leaves to
    /// the upstream landed nowhere here.
    pub(super) async fn relay_landed(
        &self,
        sender: ([u8; 16], u64),
        ops: &[PreparedWrite],
        bases: &[(usize, WireBase)],
        applied: bool,
    ) -> Result<HashMap<RowKey, Pos>, Error> {
        let me = *self.identity.node.as_bytes();
        // A session commit this relay carries, by its writer's id: its
        // local tx here.
        let carried = |node: [u8; 16], tx: u64| {
            self.client().and_then(|client| {
                client
                    .pending
                    .borrow()
                    .iter()
                    .find(|p| p.id == super::tx_id(node, tx))
                    .map(|p| p.tx)
            })
        };
        let mut landed = HashMap::new();
        for (op, base) in bases {
            let (table, row) = self.based_row(ops, *op)?;
            if !applied && self.left_to_upstream(sender, table, base).await? {
                continue;
            }
            let at = match base.on {
                BuiltOn::Seq(seq) => Pos::at(seq),
                BuiltOn::Commit { node, tx } if node == me => self.own_pos(tx),
                BuiltOn::Commit { node, tx } if node != sender.0 && carried(node, tx).is_some() => {
                    self.own_pos(carried(node, tx).expect("carried"))
                }
                BuiltOn::Own { back } => {
                    let tx = sender
                        .1
                        .checked_sub(back)
                        .ok_or_else(|| unknown_base("a commit"))?;
                    self.predecessor_at(sender.0, tx).await?
                }
                BuiltOn::Commit { node, tx } if node == sender.0 => {
                    self.predecessor_at(node, tx).await?
                }
                // Another session's commit this relay carried and has since
                // settled: where it landed, as `relay_bases` names it.
                BuiltOn::Commit { node, tx } => match self.settled(node, tx).await? {
                    Some(Some(at)) if at.accepted() => at,
                    Some(None) => return Err(predecessor_rejected()),
                    _ => return Err(lost_predecessor()),
                },
            };
            landed.insert((table.to_owned(), row, base.key.clone()), at);
        }
        Ok(landed)
    }

    /// The head rows an upload copies from their view's base over an edit its
    /// writer never saw: the head has a version by then, or a live base has one
    /// the writer's chain of edits never saw ([`Built::COPY`]). Read before the
    /// upload is applied, for tables that merge text alone: no other write
    /// reads its base.
    pub(super) async fn copies_over_edits(&self) -> Result<Vec<RowKey>, Error> {
        let copies: Vec<_> = (self.inherited_merge_bases.borrow().iter())
            .map(|(head, base)| (head.clone(), base.clone()))
            .collect();
        let mut over = Vec::new();
        for ((table, row, head), (from, built, frozen)) in copies {
            let merges_text = (self.physical().tables.get(&table))
                .is_some_and(|table| table.stored().any(|c| c.merge.text_format().is_some()));
            if !merges_text {
                continue;
            }
            let over_edit = if self.newest_accepted(&table, row, &head).await?.is_some() {
                true
            } else if frozen {
                false
            } else {
                // The base as it is now, by the chain of the version the
                // writer copied: a newer version, or one their own edit of
                // the base was merged with.
                let (knew, window) = self
                    .chain_window((&table, row, &from), built, u64::MAX >> 1)
                    .await?;
                knew.copy || window.iter().any(|v| !knew.saw(v.seq))
            };
            if over_edit {
                over.push((table, row, head));
            }
        }
        Ok(over)
    }

    /// Keep, in each row version an accepted upload wrote at `seq`, what it
    /// was built on (a row of `copies` on [`Built::COPY`]) and the columns it
    /// authored.
    pub(super) async fn record_bases(
        &self,
        ops: &[PreparedWrite],
        by_row: &RowOps,
        (built, copies): (&HashMap<RowKey, Built>, &[RowKey]),
        seq: u64,
        rows: &[RowKey],
    ) -> Result<(), Error> {
        for row_key @ (table, row, key) in rows {
            let indexes = by_row
                .get(&(table.clone(), *row))
                .map_or(&[][..], Vec::as_slice);
            self.exec(
                &format!(
                    "UPDATE {} SET _base = ?1, _touched = ?2 WHERE id = ?3 AND _branch = ?4 AND _clock = ?5",
                    quote(table),
                ),
                crate::storage::params![
                    (built.get(row_key).copied())
                        .or_else(|| copies.contains(row_key).then_some(Built::COPY))
                        .map(Built::stored),
                    self.authored(ops, indexes, table).await?,
                    row.0.as_bytes().to_vec(),
                    key,
                    self.own_pos(seq).t()
                ],
            )
            .await.map_err(storage)?;
        }
        Ok(())
    }

    /// The current version of each branch of a row, as (key, seq).
    pub(super) async fn current_versions(
        &self,
        table: &str,
        row: RowUuid,
    ) -> Result<Vec<(Vec<u8>, Pos)>, Error> {
        let sql = format!("SELECT _branch, _clock FROM {} WHERE id = ?1", quote(table));
        let mut statement = self.conn.prepare(&sql, true).map_err(storage)?;
        let versions = statement
            .query_map([row.0.as_bytes().to_vec()], |r| {
                Ok((r.get::<_, Vec<u8>>(0)?, Pos::from_t(r.get(1)?)))
            })
            .await
            .map_err(storage)?
            .collect::<Vec<_>>()
            .await
            .map_err(storage)?;
        Ok(versions)
    }

    /// The accepted versions of a row, in seq order: its whole history,
    /// for conflict analysis in tests. A merge decision never reads this
    /// ([`Self::merge_base`]).
    #[cfg(any(test, feature = "testing"))]
    async fn accepted_versions(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<Vec<Version>, Error> {
        let sql = format!(
            "SELECT _clock, _base, _touched FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock >= 0 AND _clock < {upstream} \
             UNION ALL SELECT _clock, _base, _touched FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock >= 0 \
             AND _clock < {upstream} AND (_state & {STATE_AS_SENT}) = 0 ORDER BY 1",
            quote(table),
            quote(&format!("{table}__h")),
            upstream = super::band_start(super::PENDING),
        );
        let mut statement = self.conn.prepare(&sql, true).map_err(storage)?;
        let versions = statement
            .query_map(
                crate::storage::params![row.0.as_bytes().to_vec(), key],
                |r| {
                    Ok(Version {
                        seq: r.get::<_, i64>(0)? as u64,
                        built: r.get::<_, Option<i64>>(1)?.map(Built::from_stored),
                        cols: r.get(2)?,
                    })
                },
            )
            .await
            .map_err(storage)?
            .collect::<Vec<_>>()
            .await
            .map_err(storage)?;
        Ok(versions)
    }

    /// Whether each accepted write of a row maybe conflicts, and its
    /// conflict analysis (SPEC 4 §4.6, "Maybe conflicting"), in seq order:
    /// derived on demand and never stored.
    #[cfg(any(test, feature = "testing"))]
    async fn row_write_conflicts(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<Vec<WriteConflict>, Error> {
        let history = self.accepted_versions(table, row, key).await?;
        let writers: BTreeMap<u64, ([u8; 16], u64)> = self
            .tx_ids(&history.iter().map(|v| v.seq).collect())
            .await?
            .into_iter()
            .map(|(at, node, tx)| (at.seq, (node, tx)))
            .collect();
        let writer = |seq: u64| writers.get(&seq).copied().unwrap_or(([0; 16], seq));
        // A latest-only table dropped the versions a writer may have
        // missed, so each of its writes reads as blind (SPEC 4 §4.9).
        let blind = self.latest_only(table);
        let mut conflicts = Vec::with_capacity(history.len());
        for (index, version) in history.iter().enumerate() {
            let earlier = &history[..index];
            let previous = earlier.last().map(|v| v.seq);
            let Some(built) = version.built.filter(|_| !blind) else {
                // An insert, a blind write, the authority's own, or any
                // write to a latest-only table.
                conflicts.push(WriteConflict {
                    seq: version.seq,
                    writer: writer(version.seq),
                    resolved_base: None,
                    previous,
                    maybe_conflicting: false,
                    overlapping: Vec::new(),
                });
                continue;
            };
            let knew = Knowledge::of(built, &history);
            let seen = earlier.iter().take_while(|v| knew.saw(v.seq)).count();
            let missed: Vec<&Version> = earlier.iter().filter(|v| !knew.saw(v.seq)).collect();
            conflicts.push(WriteConflict {
                seq: version.seq,
                writer: writer(version.seq),
                resolved_base: seen.checked_sub(1).map(|last| earlier[last].seq),
                previous,
                maybe_conflicting: !missed.is_empty(),
                overlapping: missed
                    .iter()
                    .filter(|v| authored_overlap(version.cols.as_deref(), v.cols.as_deref()))
                    .map(|v| (v.seq, writer(v.seq)))
                    .collect(),
            });
        }
        Ok(conflicts)
    }

    /// The accepted versions of a row with seq in `from..to`, in seq
    /// order: one range read per history table, keyed by branch, row and
    /// seq (SPEC 4 §4.3). As-sent and pending versions are never versions.
    async fn versions_between(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        (from, to): (u64, u64),
    ) -> Result<Vec<Version>, Error> {
        let to = to.min(super::band_start(super::PENDING) as u64);
        if from >= to {
            return Ok(Vec::new());
        }
        let sql = format!(
            "SELECT _clock, _base, _touched FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock >= ?3 AND _clock < ?4 \
             UNION ALL SELECT _clock, _base, _touched FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock >= ?3 \
             AND _clock < ?4 AND (_state & {STATE_AS_SENT}) = 0 ORDER BY 1",
            quote(table),
            quote(&format!("{table}__h")),
        );
        let mut statement = self.conn.prepare(&sql, true).map_err(storage)?;
        let versions: Vec<Version> = statement
            .query_map(
                crate::storage::params![row.0.as_bytes().to_vec(), key, from as i64, to as i64],
                |r| {
                    Ok(Version {
                        seq: r.get::<_, i64>(0)? as u64,
                        built: r.get::<_, Option<i64>>(1)?.map(Built::from_stored),
                        cols: r.get(2)?,
                    })
                },
            )
            .await
            .map_err(storage)?
            .collect::<Vec<_>>()
            .await
            .map_err(storage)?;
        #[cfg(any(test, feature = "testing"))]
        self.decision_reads
            .set(self.decision_reads.get() + versions.len() as u64);
        Ok(versions)
    }

    /// The seq of a row's newest accepted version at or before `seq`: the
    /// version a chain floor names (SPEC 4 §4.3).
    pub(crate) async fn version_at_or_before(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        seq: u64,
    ) -> Result<Option<u64>, Error> {
        let sql = format!(
            "SELECT max(at) FROM (SELECT max(_clock) AS at FROM {} WHERE id = ?1 AND _branch = ?2 \
             AND _clock >= 0 AND _clock <= ?3 AND _clock < {upstream} \
             UNION ALL SELECT max(_clock) AS at FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock >= 0 \
             AND _clock <= ?3 AND _clock < {upstream} AND (_state & {STATE_AS_SENT}) = 0)",
            quote(table),
            quote(&format!("{table}__h")),
            upstream = super::band_start(super::PENDING),
        );
        let at = self
            .conn
            .cached_row(
                &sql,
                crate::storage::params![row.0.as_bytes().to_vec(), key, seq as i64],
                |r| r.get::<_, Option<i64>>(0),
            )
            .await
            .map_err(storage)?;
        Ok(at.map(|at| at as u64))
    }

    /// What a write built on `built` saw (following the write’s base chain), and the
    /// row's versions it needs to tell: from the lowest version its chain
    /// names up to `before`. Read downwards in ranges as the chain walks
    /// back, so it never reads a version below the chain's floor.
    async fn chain_window(
        &self,
        (table, row, key): (&str, RowUuid, &[u8]),
        built: Built,
        before: u64,
    ) -> Result<(Knowledge, Vec<Version>), Error> {
        let mut window: Vec<Version> = Vec::new();
        let mut lo = before;
        let mut also = BTreeSet::new();
        let mut at = built;
        let mut copy = false;
        let floor = loop {
            let (Built::Seq(seq) | Built::On(seq)) = at;
            if seq < lo {
                let mut below = self.versions_between(table, row, key, (seq, lo)).await?;
                below.append(&mut window);
                window = below;
                lo = seq;
            }
            match at {
                Built::Seq(floor) => break floor,
                Built::On(on) => {
                    also.insert(on);
                    // As in [`Knowledge::of`], a chain only runs back.
                    match window.iter().find(|v| v.seq == on).and_then(|v| v.built) {
                        // Known to have missed an edit: what is below it
                        // need not be read to tell.
                        Some(Built::COPY) => {
                            copy = true;
                            break 0;
                        }
                        Some(next @ (Built::Seq(seq) | Built::On(seq))) if seq < on => at = next,
                        _ => break 0,
                    }
                }
            }
        };
        Ok((Knowledge { floor, also, copy }, window))
    }

    /// The lowest version a write built on `built` names through its
    /// writer's chain of unsettled links ([`Self::chain_window`]): the
    /// version a merge of it falls back on. 0 when a link of the chain is
    /// no longer held.
    pub(crate) async fn chain_floor(
        &self,
        (table, row, key): (&str, RowUuid, &[u8]),
        built: Built,
    ) -> Result<u64, Error> {
        let (Built::Seq(top) | Built::On(top)) = built;
        let (knew, _) = self
            .chain_window((table, row, key), built, top.saturating_add(1))
            .await?;
        Ok(knew.floor)
    }

    /// The value stored column `column` of a row had in the version a write
    /// landing after `before` was built on, when merging the write needs it
    /// (SPEC 4 §4.6): a version before `before` the writer never saw
    /// authored the column, or the writer's chain starts with a copy that
    /// was itself merged ([`Built::COPY`]). `None` takes the fast path: nothing to merge
    /// with, so the write's value stands as sent. Only `_base` and `_touched`
    /// are read to decide; the value is read only when a merge is needed.
    ///
    /// The value is the newest one the writer's chain gave the column: an
    /// unsettled link that authored it, as the link sent it (its as-sent
    /// version when a text merge changed it, [`STATE_AS_SENT`], else its
    /// version as accepted), or else the version the chain's floor names.
    /// A link that left the column alone holds whatever the authority held,
    /// which its writer never saw, so the walk passes it by.
    ///
    /// The decision reads only the versions between the chain's lowest
    /// version and `before` ([`Self::chain_window`]), and the floor's
    /// version itself, never the row's whole history (SPEC 4 §4.3).
    pub(crate) async fn merge_base(
        &self,
        (table, row, key): (&str, RowUuid, &[u8]),
        built: Built,
        before: u64,
        column: &str,
    ) -> Result<Option<CellRef>, Error> {
        let (knew, window) = self.chain_window((table, row, key), built, before).await?;
        let code = self.column_code(table, column).await?;
        let missed = knew.copy
            || window
                .iter()
                .any(|v| !knew.saw(v.seq) && authors(v.cols.as_deref(), code));
        let base = if missed {
            self.built_ref((table, row, key), built, column, &window)
                .await?
        } else {
            None
        };
        #[cfg(feature = "testing")]
        self.check_whole_row_merge_base((table, row, key), built, before, column, &base)
            .await?;
        Ok(base)
    }

    /// The value stored column `column` of a row had in the version
    /// `built` names, as the writer whose chain it is saw it (see
    /// [`Self::merge_base`]), without asking whether a merge needs it.
    /// A write copied into a branch view's head reads its inherited base
    /// through this: the version of the base's row it was built on.
    pub(crate) async fn inherited_merge_base(
        &self,
        (table, row, key): (&str, RowUuid, &[u8]),
        built: Built,
        column: &str,
    ) -> Result<Option<CellRef>, Error> {
        let (Built::Seq(top) | Built::On(top)) = built;
        let (_, window) = self
            .chain_window((table, row, key), built, top.saturating_add(1))
            .await?;
        self.built_ref((table, row, key), built, column, &window)
            .await
    }

    /// The decision as the whole-row read made it before the bounded read
    /// replaced it (SPEC 4 §4.3), checked against the bounded one on every
    /// merge decision a test build makes: a differential test over every
    /// schedule the suites run. Both read the same history, so they agree,
    /// with one difference the bounded read makes on purpose: a chain that
    /// ends at a blind link saw nothing before that link, and a version
    /// below it no longer counts as missed. The whole-row read then merged
    /// over the newest chain link that authored the column, which is the
    /// value held, so its merge left the write as sent anyway.
    #[cfg(feature = "testing")]
    async fn check_whole_row_merge_base(
        &self,
        (table, row, key): (&str, RowUuid, &[u8]),
        built: Built,
        before: u64,
        column: &str,
        bounded: &Option<CellRef>,
    ) -> Result<(), Error> {
        let history = self.accepted_versions(table, row, key).await?;
        let knew = Knowledge::of(built, &history);
        let code = self.column_code(table, column).await?;
        let missed = |from: u64| {
            knew.copy
                || history
                    .iter()
                    .take_while(|v| v.seq < before)
                    .any(|v| v.seq >= from && !knew.saw(v.seq) && authors(v.cols.as_deref(), code))
        };
        let reads = self.decision_reads.get();
        let whole = if missed(0) {
            self.built_ref((table, row, key), built, column, &history)
                .await?
        } else {
            None
        };
        self.decision_reads.set(reads);
        if whole != *bounded {
            let lowest_link = knew.also.first().copied().unwrap_or(before);
            assert!(
                bounded.is_none()
                    && knew.floor == 0
                    && lowest_link < before
                    && !missed(lowest_link),
                "the bounded merge decision for {table} row {row:?} at {before} differs from the whole-row read",
            );
            self.blind_link_fast_paths
                .set(self.blind_link_fast_paths.get() + 1);
        }
        Ok(())
    }

    /// The merge input `built` names for column `column` (E2EE §5.7, "Cell
    /// refs"), from metadata alone: the newest link of the writer's chain
    /// that authored the column, as the link sent it, or else the version
    /// the chain's floor names, as stored. `None` when the chain ends at a
    /// link with no base before any link authored the column.
    async fn built_ref(
        &self,
        (table, row, key): (&str, RowUuid, &[u8]),
        built: Built,
        column: &str,
        history: &[Version],
    ) -> Result<Option<CellRef>, Error> {
        let code = self.column_code(table, column).await?;
        let mut link = built;
        loop {
            match link {
                Built::Seq(floor) => {
                    // `history` starts at the floor: the version at or just
                    // before it is the floor's own or the one below.
                    let at = match history.iter().rev().find(|v| v.seq <= floor) {
                        Some(v) => Some(v.seq),
                        None => {
                            let at = self.version_at_or_before(table, row, key, floor).await?;
                            #[cfg(any(test, feature = "testing"))]
                            self.decision_reads
                                .set(self.decision_reads.get() + u64::from(at.is_some()));
                            at
                        }
                    };
                    return Ok(at.map(|at| CellRef::Effective(key.to_vec(), at)));
                }
                Built::On(on) => {
                    let version = history.iter().find(|v| v.seq == on);
                    if version.is_none_or(|v| authors(v.cols.as_deref(), code)) {
                        return Ok(Some(CellRef::Sent(key.to_vec(), on)));
                    }
                    // As in [`Knowledge::of`], a chain only runs back. A
                    // link with no base (a blind write) saw nothing before
                    // it: no base, so the write's value stands as sent.
                    match version.and_then(|v| v.built) {
                        Some(next @ (Built::Seq(seq) | Built::On(seq))) if seq < on => link = next,
                        _ => return Ok(None),
                    }
                }
            }
        }
    }

    /// The stored cell of column `column` a ref names, on a plaintext
    /// column: a `Sent` link's as-sent version when a text merge changed
    /// it ([`STATE_AS_SENT`]), else the version itself.
    pub(crate) async fn read_ref(
        &self,
        (table, row): (&str, RowUuid),
        cell: &CellRef,
        column: &str,
    ) -> Result<Option<Sql>, Error> {
        let id = row.0.as_bytes().to_vec();
        let (key, at) = match cell {
            CellRef::Sent(key, at) | CellRef::Effective(key, at) => (key, *at),
        };
        if let CellRef::Sent(..) = cell {
            let sql = format!(
                "SELECT {} FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock = ?3",
                quote(column),
                quote(&format!("{table}__h")),
            );
            let cell = self
                .conn
                .cached_row(&sql, crate::storage::params![id, key, -(at as i64)], |r| {
                    r.get::<_, Sql>(0)
                })
                .await
                .optional()
                .map_err(storage)?;
            if cell.is_some() {
                return Ok(cell);
            }
        }
        let sql = format!(
            "SELECT {column} FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock = ?3 \
             UNION ALL SELECT {column} FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock = ?3",
            quote(table),
            quote(&format!("{table}__h")),
            column = quote(column),
        );
        self.conn
            .cached_row(&sql, crate::storage::params![id, key, at as i64], |r| {
                r.get::<_, Sql>(0)
            })
            .await
            .optional()
            .map_err(storage)
    }

    /// The first accepted version of a row on branch `key` after `after`
    /// and at or before `upto` that authored column `column` (E2EE §5.7,
    /// "Is a cell pending?"): one range read.
    #[cfg_attr(not(feature = "testing"), allow(dead_code))] // Step 5 serves origins.
    pub(crate) async fn first_writer_after(
        &self,
        (table, row, key): (&str, RowUuid, &[u8]),
        column: &str,
        after: u64,
        upto: u64,
    ) -> Result<Option<u64>, Error> {
        let code = self.column_code(table, column).await?;
        let versions = self
            .versions_between(table, row, key, (after + 1, upto.saturating_add(1)))
            .await?;
        Ok(versions
            .iter()
            .find(|v| authors(v.cols.as_deref(), code))
            .map(|v| v.seq))
    }

    /// The seq of the row's newest accepted version on branch `key` before
    /// `seq`: the version a write landing at `seq` over that branch's image
    /// holds (E2EE §5.7, `held`).
    pub(crate) async fn held_seq(
        &self,
        (table, row, key): (&str, RowUuid, &[u8]),
        seq: u64,
    ) -> Result<Option<u64>, Error> {
        match seq.checked_sub(1) {
            Some(below) => self.version_at_or_before(table, row, key, below).await,
            None => Ok(None),
        }
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// First-committer-wins for a serializable upload (SPEC 3 §3.7,
    /// `INV-TX-20`), checked once its writes are applied at `seq` and
    /// before they are kept: every accepted version of a row it wrote that
    /// its writer's view showed must be one its writer saw. Otherwise the
    /// write maybe conflicts (§4.6, `INV-HIST-21`), whatever columns either
    /// side authored, and the upload is refused as a serialization
    /// conflict rather than merged or written over the version it missed.
    ///
    /// What the writer saw of each branch key it wrote is its base there
    /// (following the write’s base chain); with no base there it held no image of the row
    /// and saw none of its versions. A branch-view write whose writer held
    /// no head version showed the base's row: over a live base it saw what
    /// its base on the base's key names (none without one), and a frozen
    /// base shows its version at the cut, which no later write moves.
    ///
    /// A latest-only table keeps only each row's newest version (§4.9),
    /// which a writer saw when it built on it: `latest` holds what its
    /// writes were built on ([`Self::latest_only_bases`]).
    ///
    /// Run after the unit's write checks, so a write its writer may not
    /// make fails as it always did, never as a conflict that would tell it
    /// the row exists.
    pub(super) async fn check_serializable_bases(
        &self,
        staged: &[StagedOp],
        ops: &[PreparedWrite],
        latest: &HashMap<RowKey, Built>,
        seq: u64,
    ) -> Result<(), Error> {
        for (table, row, key) in self.written_rows(staged, seq).await? {
            let named = |key: &[u8]| {
                let row_key = (table.clone(), row, key.to_vec());
                if self.latest_only(&table) {
                    latest.get(&row_key).copied()
                } else {
                    self.merge_bases.borrow().get(&row_key).copied()
                }
            };
            // No base: the writer saw no version there.
            let built = |key: &[u8]| named(key).unwrap_or(Built::Seq(0));
            if self.missed(&table, row, &key, built(&key), seq).await? {
                return Err(Error::serialization_conflict());
            }
            if named(&key).is_some() {
                // The head masks its base.
                continue;
            }
            if let Some((base_key, update)) = live_view_base(ops, &table, row, &key)?
                && self
                    .missed(&table, row, &base_key, built(&base_key), seq)
                    .await?
            {
                // An update is staged only over a row its writer holds, so
                // a current client always names the base row it copied:
                // only a client too old to name it sends one without.
                // An upsert or delete may be blind, which a retry fixes.
                return Err(match (named(&base_key), update) {
                    (None, true) => unnamed_view_base(),
                    _ => Error::serialization_conflict(),
                });
            }
        }
        Ok(())
    }

    /// What a serializable upload's writes to latest-only tables were built
    /// on, by row: an accepted seq, or where the sender's own commit it
    /// names landed. [`Self::resolve_bases`] keeps none (§4.9: the dedupe
    /// entry of a commit may be gone); a base it cannot resolve here is
    /// left out, so the write counts as built on no version.
    pub(super) async fn latest_only_bases(
        &self,
        sender: ([u8; 16], u64),
        identity: Option<&AuthorSubject>,
        ops: &[PreparedWrite],
        bases: &[(usize, WireBase)],
    ) -> Result<HashMap<RowKey, Built>, Error> {
        let mut built = HashMap::new();
        for (op, base) in bases {
            let (table, row) = self.based_row(ops, *op)?;
            if !self.latest_only(table) {
                continue;
            }
            let commit = match base.on {
                BuiltOn::Seq(seq) => {
                    built.insert((table.to_owned(), row, base.key.clone()), Built::Seq(seq));
                    continue;
                }
                BuiltOn::Own { back } => sender.1.checked_sub(back).map(|tx| (sender.0, tx)),
                BuiltOn::Commit { node, tx } if node == sender.0 => Some((sender.0, tx)),
                // Another node's commit (a tab building on another tab's
                // write its worker holds) counts as `resolve_bases` counts
                // it: over a trusted link, or for a node the link's identity
                // writes as. Any other names no version, so a base cannot
                // probe for another identity's commits.
                BuiltOn::Commit { node, tx } => match identity {
                    Some(identity) if !self.writes_as(node, identity).await? => None,
                    _ => Some((node, tx)),
                },
            };
            if let Some((node, tx)) = commit
                && let Some(Some(at)) = self.settled(node, tx).await?
            {
                built.insert((table.to_owned(), row, base.key.clone()), Built::On(at.seq));
            }
        }
        Ok(built)
    }

    /// Whether row `row` of `table` has, on branch key `key`, an accepted
    /// version before `before` that a writer built on `built` never saw.
    /// Reads the versions the chain names and those after its floor, never
    /// the row's whole history.
    async fn missed(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        built: Built,
        before: u64,
    ) -> Result<bool, Error> {
        let id = row.0.as_bytes().to_vec();
        // The chain, as [`Knowledge::of`] walks it.
        let mut also = BTreeSet::new();
        let mut at = built;
        let floor = loop {
            match at {
                Built::Seq(floor) => break floor,
                Built::On(on) => {
                    also.insert(on);
                    let sql = format!(
                        "SELECT _base FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock = ?3 \
                         UNION ALL SELECT _base FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock = ?3 \
                         AND (_state & {STATE_AS_SENT}) = 0",
                        quote(table),
                        quote(&format!("{table}__h")),
                    );
                    let next = self
                        .conn
                        .cached_row(&sql, crate::storage::params![id, key, on as i64], |r| {
                            r.get::<_, Option<i64>>(0)
                        })
                        .await
                        .optional()
                        .map_err(storage)?
                        .flatten()
                        .map(Built::from_stored);
                    match next {
                        Some(next @ (Built::Seq(seq) | Built::On(seq))) if seq < on => at = next,
                        // Deliberate: a link whose base cannot be read (a
                        // blind write, a pruned or absent version, or one
                        // newer than its write) ends the chain having seen
                        // nothing before it, so any older version not in the
                        // chain conflicts. Never assume more was seen.
                        _ => break 0,
                    }
                }
            }
        };
        let sql = format!(
            "SELECT _clock FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock > ?3 AND _clock < ?4 \
             UNION ALL SELECT _clock FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock > ?3 \
             AND _clock < ?4 AND (_state & {STATE_AS_SENT}) = 0",
            quote(table),
            quote(&format!("{table}__h")),
        );
        let mut statement = self.conn.prepare(&sql, true).map_err(storage)?;
        let after: Vec<i64> = statement
            .query_map(
                crate::storage::params![id, key, floor as i64, before as i64],
                |r| r.get::<_, i64>(0),
            )
            .await
            .map_err(storage)?
            .collect::<Vec<_>>()
            .await
            .map_err(storage)?;
        Ok(after.into_iter().any(|seq| !also.contains(&(seq as u64))))
    }
}

/// A serializable branch-view update that copied the base's row named no
/// version of it. A current client always names it (an update is staged
/// only over a row its writer holds); a client before 2.0.0-beta.6 never
/// does, so its retries conflict too.
fn unnamed_view_base() -> Error {
    Error::with_reason(
        ErrorCode::WriteRejected,
        Reason::SerializationConflict,
        "SerializationConflict (reason: Serializable transaction conflicted with another write; \
         a serializable branch-view update named no version of the base row it copied, \
         which clients before 2.0.0-beta.6 never name: upgrade the client)",
    )
}

/// The base key a branch-view write of `table`'s row `row` into head key
/// `head` showed the row from, when that base is live, and whether the
/// write is an update; `None` for any other write, and for a frozen base,
/// whose cut no later write moves.
fn live_view_base(
    ops: &[PreparedWrite],
    table: &str,
    row: RowUuid,
    head: &[u8],
) -> Result<Option<(Vec<u8>, bool)>, Error> {
    for prepared in ops {
        if prepared.op.table() != table || prepared.op.row() != Some(row) {
            continue;
        }
        let target = match &prepared.op {
            StagedOp::Update(.., opts) => &opts.target,
            StagedOp::Upsert(.., opts) => &opts.target,
            StagedOp::Delete(.., opts) => &opts.target,
            _ => continue,
        };
        let WriteTarget::BranchView {
            head: view_head,
            base: Some(BranchViewBase::Current(base)),
        } = target
        else {
            continue;
        };
        let layout = &prepared.layout.table;
        if layout.selector_key(view_head)? != head {
            continue;
        }
        let base = layout.selector_key(base)?;
        if base != head {
            let update = matches!(prepared.op, StagedOp::Update(..));
            return Ok(Some((base, update)));
        }
    }
    Ok(None)
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Whether each accepted write of `table`'s row `row` (on `branch`,
    /// `None` unbranched) maybe conflicts, and its conflict analysis, in seq
    /// order (SPEC 4 §4.6, INV-HIST-21). Derived from this store's accepted
    /// history on demand; meaningful on the authority.
    #[cfg(any(test, feature = "testing"))]
    pub async fn write_conflicts(
        &self,
        table: &str,
        row: RowUuid,
        branch: Option<&BranchSelector>,
    ) -> Result<Vec<WriteConflict>, Error> {
        let active_schema = self.operation_schema();
        let inner = self.inner.without_overlay();
        let stored = active_schema.stored_table(table)?.to_owned();
        let key = branch.map_or_else(Vec::new, |branch| crate::values::branch_key(&branch.values));
        inner.row_write_conflicts(&stored, row, &key).await
    }

    /// The value column `column` of `table`'s unbranched row `row` had in
    /// the version the accepted write at `seq` was built on, when merging
    /// that write needed it (SPEC 4 §4.6); `None` when it took the fast path
    /// or kept no base.
    #[cfg(feature = "testing")]
    pub async fn merge_base(
        &self,
        table: &str,
        row: RowUuid,
        seq: u64,
        column: &str,
    ) -> Result<Option<Value>, Error> {
        let active_schema = self.operation_schema();
        let inner = self.inner.without_overlay();
        let schema_table = active_schema.table(table)?;
        let stored = schema_table.stored.clone();
        let stored_column = schema_table.stored_name(column).to_owned();
        let built = inner
            .accepted_versions(&stored, row, &[])
            .await?
            .into_iter()
            .find(|v| v.seq == seq)
            .and_then(|v| v.built);
        let Some(built) = built else {
            return Ok(None);
        };
        let Some(base) = inner
            .merge_base((&stored, row, &[]), built, seq, &stored_column)
            .await?
        else {
            return Ok(None);
        };
        let Some(cell) = inner
            .read_ref((&stored, row), &base, &stored_column)
            .await?
        else {
            return Ok(None);
        };
        let column = schema_table
            .column(column)
            .ok_or_else(|| unknown_base("a column"))?;
        crate::values::column_from_sql(column, cell.as_ref(), &inner.chunks).await
    }

    /// How many history versions this store's merge decisions have read
    /// (SPEC 4 §4.3), for cost assertions.
    #[cfg(feature = "testing")]
    pub fn decision_reads_for_test(&self) -> u64 {
        self.inner.without_overlay().decision_reads.get()
    }

    /// How many merge decisions took the fast path only because the read
    /// is bounded: a chain ending at a blind link with a missed version
    /// below it (SPEC 4 §4.3).
    #[cfg(feature = "testing")]
    pub fn blind_link_fast_paths_for_test(&self) -> u64 {
        self.inner.without_overlay().blind_link_fast_paths.get()
    }

    /// How many as-sent versions of merged text writes this store keeps
    /// (SPEC 4 §4.3).
    #[cfg(feature = "testing")]
    pub async fn as_sent_versions_for_test(&self) -> Result<u64, Error> {
        self.inner.without_overlay().as_sent_versions().await
    }

    /// The `(_clock, _writer)` of every history version of `table`'s unbranched row
    /// `row`, in key order.
    #[cfg(feature = "testing")]
    pub async fn history_keys_for_test(
        &self,
        table: &str,
        row: RowUuid,
    ) -> Result<Vec<(i64, Vec<u8>)>, Error> {
        let active_schema = self.operation_schema();
        let inner = self.inner.without_overlay();
        let schema_table = active_schema.table(table)?;
        let sql = format!(
            "SELECT _clock, _writer FROM {} WHERE id = ?1 AND _branch = ?2 ORDER BY _clock, _writer",
            quote(&format!("{}__h", schema_table.stored)),
        );
        let mut statement = inner.conn.prepare(&sql, true).map_err(storage)?;
        statement
            .query_map(
                crate::storage::params![row.0.as_bytes().to_vec(), Vec::<u8>::new()],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?)),
            )
            .await
            .map_err(storage)?
            .collect::<Vec<_>>()
            .await
            .map_err(storage)
    }

    /// How many bytes column `column` of `table`'s unbranched row `row`
    /// stores inline now: a chunked value keeps only its descriptor.
    #[cfg(feature = "testing")]
    pub async fn stored_bytes_for_test(
        &self,
        table: &str,
        row: RowUuid,
        column: &str,
    ) -> Result<u64, Error> {
        let active_schema = self.operation_schema();
        let inner = self.inner.without_overlay();
        let schema_table = active_schema.table(table)?;
        let sql = format!(
            "SELECT length(CAST({} AS BLOB)) FROM {} WHERE id = ?1 AND _branch = ?2",
            quote(schema_table.stored_name(column)),
            quote(&schema_table.stored),
        );
        inner
            .conn
            .cached_row(
                &sql,
                crate::storage::params![row.0.as_bytes().to_vec(), Vec::<u8>::new()],
                |r| r.get::<_, i64>(0).map(|n| n as u64),
            )
            .await
            .map_err(storage)
    }
}
