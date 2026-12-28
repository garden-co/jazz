//! Commits that only encrypt rows again (E2EE §3.2, "Repair"), and the
//! writes made over one the authority has not answered.
//!
//! A repair says nothing about a row that its writer did not see before it:
//! the row's values are the same. So a write made over an unanswered one
//! must not share its fate, as a write built on a refused commit does
//! (SPEC 4 §4.6). The store that uploads to the authority keeps such a
//! write, and what was committed after it, until the repair is answered. If
//! the repair is refused, the write goes up as built on the version the
//! repair was itself built on.
//!
//! A tab may have made such a write before it was told, however late the
//! write arrives: a relay remembers what is beneath the repairs that were
//! refused, by the authority or by the relay itself, also over its own
//! restart.
//!
//! The mark is an entry of the commit's `own` list, 0, which no commit has:
//! it is stored with the commit, a tab's relay reads it, and an authority
//! passes over a commit it does not know.

use super::*;
use crate::storage::SqlConnection;

/// The entry of a serializable commit's `own` list that marks it.
pub(crate) const RESEALS: u64 = 0;

/// The most a repair may name as beneath its rows, counted as in
/// [`is_repair`]. A repair writes 100 rows at most, each once: this leaves 650
/// bytes for each, and bounds what a commit leaves behind for good once it is
/// refused.
const BENEATH_MAX_BYTES: usize = 64 * 1024;

/// The refused repairs, each with what is beneath it. None is ever dropped,
/// as no refused commit's fate is: a tab may send a write it made before it
/// was told however late, and nothing says that no such tab is left. Created
/// by the first one, not on open, so that opening an existing store without
/// writing leaves the file byte-identical.
const REFUSED_DDL: &str = "CREATE TABLE IF NOT EXISTS _jazz_refused_repairs \
     (node BLOB NOT NULL, tx INTEGER NOT NULL, beneath BLOB NOT NULL, \
     PRIMARY KEY (node, tx)) WITHOUT ROWID";

/// The bases a refused repair's rows had under it: none for a row it did
/// not name one for.
type Beneath = HashMap<RowKey, BuiltOn>;

/// The repairs this store sent or relays.
#[derive(Default)]
pub(super) struct Reseals {
    unanswered: HashSet<TxId>,
    /// Whether the store remembers a refused one.
    refused: bool,
}

/// Refused repairs a commit names, and those beneath them.
#[derive(Default)]
struct Refused(HashMap<TxId, Beneath>);

impl Reseals {
    /// Notes `commit` if it is a repair.
    pub(super) fn note(&mut self, commit: &SyncMessage) {
        if let SyncMessage::Commit { id, kind, ops, .. } = commit
            && is_repair(kind, ops)
        {
            self.unanswered.insert(*id);
        }
    }

    pub(super) fn is_unanswered(&self, id: &TxId) -> bool {
        self.unanswered.contains(id)
    }

    /// Whether `commit` was made over a repair that has no answer yet: it
    /// writes a row the repair wrote, or it is serializable and read one.
    pub(super) fn holds(&self, commit: &SyncMessage) -> bool {
        let SyncMessage::Commit { id, kind, ops, .. } = commit else {
            return false;
        };
        !self.unanswered.is_empty()
            && all_named(id, kind, ops)
                .iter()
                .any(|on| self.unanswered.contains(on))
    }

    pub(super) fn accepted(&mut self, id: &TxId) {
        self.unanswered.remove(id);
    }
}

impl Refused {
    /// Has each base and each read of commit `id` that names a refused repair
    /// name what is beneath it. The ops changed, and whether a read did.
    fn step_over(&self, id: &TxId, kind: &mut WireKind, ops: &mut [WireOp]) -> (Vec<usize>, bool) {
        let mut changed = Vec::new();
        for (index, op) in ops.iter_mut().enumerate() {
            let (table, row) = (op.write.table().to_owned(), op.write.row());
            let mut moved = false;
            op.bases.retain_mut(|base| {
                // One refused repair may be beneath another.
                for _ in 0..self.0.len() {
                    let Some(beneath) = named(id, base.on).and_then(|on| self.0.get(&on)) else {
                        break;
                    };
                    moved = true;
                    let at = (table.clone(), RowUuid::from_bytes(row), base.key.clone());
                    match beneath.get(&at) {
                        Some(on) => base.on = *on,
                        None => return false,
                    }
                }
                true
            });
            if moved {
                changed.push(index);
            }
        }
        (changed, self.reads_step_over(id, kind))
    }

    /// The repair changed no value, so what a transaction read of a row under
    /// it is what the version beneath it holds.
    fn reads_step_over(&self, id: &TxId, kind: &mut WireKind) -> bool {
        let WireKind::Serializable { reads, own, .. } = kind else {
            return false;
        };
        let mut moved = false;
        for (row, node, tx) in reads.iter_mut().flat_map(|read| &mut read.rows) {
            for _ in 0..self.0.len() {
                let Some(beneath) = node.and_then(|node| self.0.get(&tx_id(node, *tx))) else {
                    break;
                };
                // A read names a row without its branch: one the repair wrote
                // on several is left as it is.
                let mut beneath = beneath
                    .iter()
                    .filter(|((_, at, _), _)| at.0.as_bytes() == row)
                    .map(|(_, on)| on);
                let (Some(on), None) = (beneath.next(), beneath.next()) else {
                    break;
                };
                (*node, *tx) = match *on {
                    BuiltOn::Seq(seq) => (None, Pos::at(seq).t() as u64),
                    BuiltOn::Commit { node, tx } => (Some(node), tx),
                    // `beneath` names no commit this way.
                    BuiltOn::Own { .. } => break,
                };
                moved = true;
                // Its writer's own commits are found by this list.
                if *node == Some(*id.node.as_bytes()) && !own.contains(tx) {
                    own.push(*tx);
                }
            }
        }
        moved
    }
}

/// The commits that the bases and the reads of commit `id` name.
fn all_named(id: &TxId, kind: &WireKind, ops: &[WireOp]) -> Vec<TxId> {
    let reads = match kind {
        WireKind::Serializable { reads, .. } => &reads[..],
        WireKind::Mergeable => &[],
    };
    let bases = ops.iter().flat_map(|op| &op.bases);
    bases
        .filter_map(|base| named(id, base.on))
        .chain(
            reads
                .iter()
                .flat_map(|read| &read.rows)
                .filter_map(|&(_, node, tx)| Some(tx_id(node?, tx))),
        )
        .collect()
}

/// The commit base `on` of commit `id` names, if it names one.
fn named(id: &TxId, on: BuiltOn) -> Option<TxId> {
    let (node, tx) = match on {
        BuiltOn::Seq(_) => return None,
        BuiltOn::Own { back } => (*id.node.as_bytes(), id.time.0.checked_sub(back)?),
        BuiltOn::Commit { node, tx } => (node, tx),
    };
    Some(tx_id(node, tx))
}

/// Whether a commit is a repair: it has the mark, and names no more beneath its
/// rows than one does, two branch keys for an op (a move writes a row under
/// two) and [`BENEATH_MAX_BYTES`] in all. Any other is an ordinary commit,
/// whatever its mark says: what is written over it shares its fate.
fn is_repair(kind: &WireKind, ops: &[WireOp]) -> bool {
    let marked = matches!(kind, WireKind::Serializable { own, .. } if own.contains(&RESEALS));
    // A row's id and version take at most 48 bytes.
    let beneath = |op: &WireOp| -> usize {
        let table = op.write.table().len();
        let bases = op.bases.iter();
        bases.map(|base| table + base.key.len() + 48).sum()
    };
    marked
        && ops.iter().all(|op| op.bases.len() <= 2)
        && ops.iter().map(beneath).sum::<usize>() <= BENEATH_MAX_BYTES
}

/// What the rows of `commit` were built on, if it is a repair: the versions
/// beneath it, each named as anyone may name it.
pub(super) fn beneath(id: &TxId, kind: &WireKind, ops: &[WireOp]) -> Option<Beneath> {
    if !is_repair(kind, ops) {
        return None;
    }
    let mut beneath = Beneath::new();
    for op in ops {
        for base in &op.bases {
            let on = match named(id, base.on) {
                Some(on) => BuiltOn::Commit {
                    node: *on.node.as_bytes(),
                    tx: on.time.0,
                },
                None => base.on,
            };
            let row = RowUuid::from_bytes(op.write.row());
            beneath.insert((op.write.table().to_owned(), row, base.key.clone()), on);
        }
    }
    Some(beneath)
}

/// Stores a refused repair with what is beneath it: `(table, row, branch
/// key)` and version of each row, in that order.
async fn write_refused<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    id: &TxId,
    beneath: &Beneath,
) -> crate::storage::SqlResult<()> {
    let mut rows: Vec<_> = beneath.iter().collect();
    rows.sort_unstable_by_key(|(row, _)| *row);
    conn.execute(REFUSED_DDL, []).await?;
    conn.execute(
        "INSERT OR REPLACE INTO _jazz_refused_repairs (node, tx, beneath) VALUES (?1, ?2, ?3)",
        crate::storage::params![id.node.as_bytes().to_vec(), id.time.0 as i64, encode(&rows)],
    )
    .await?;
    Ok(())
}

/// Which of `ids` are refused repairs, and what is beneath each, down to
/// versions that are not. The table must exist.
async fn read_refused<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    mut ids: Vec<TxId>,
) -> Result<Refused, Error> {
    let mut refused = Refused::default();
    let mut looked = HashSet::new();
    while let Some(id) = ids.pop() {
        if !looked.insert(id) {
            continue;
        }
        let stored = conn
            .cached_row(
                "SELECT beneath FROM _jazz_refused_repairs WHERE node = ?1 AND tx = ?2",
                crate::storage::params![id.node.as_bytes().to_vec(), id.time.0 as i64],
                |r| r.get::<_, Vec<u8>>(0),
            )
            .await;
        let beneath: Vec<(RowKey, BuiltOn)> = match stored {
            Ok(beneath) => decode_stored(&beneath)?,
            Err(crate::storage::SqlError::QueryReturnedNoRows) => continue,
            Err(error) => return Err(storage(error)),
        };
        ids.extend(beneath.iter().filter_map(|(_, on)| named(&id, *on)));
        refused.0.insert(id, beneath.into_iter().collect());
    }
    Ok(refused)
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Remembers that repair `id` was refused, and what is beneath it.
    pub(super) async fn note_refused_reseal(
        &self,
        id: TxId,
        beneath: Beneath,
    ) -> Result<(), Error> {
        write_refused(&self.conn, &id, &beneath)
            .await
            .map_err(storage)?;
        if let Some(mut client) = self.client_mut() {
            client.reseals.unanswered.remove(&id);
            client.reseals.refused = true;
        }
        Ok(())
    }

    /// Whether a repair was refused before this store was opened.
    pub(super) async fn load_refused_reseals(&self, reseals: &mut Reseals) -> Result<(), Error> {
        reseals.refused =
            crate::schema_objects::has_table(&self.conn, "_jazz_refused_repairs").await?;
        Ok(())
    }

    /// A session sent commit `id`. What it built on a repair that was refused
    /// since is built on what is beneath that.
    pub(super) async fn step_over_refused(
        &self,
        id: &TxId,
        kind: &mut WireKind,
        ops: &mut [WireOp],
    ) -> Result<(), Error> {
        if self.client().is_some_and(|client| client.reseals.refused) {
            let refused = read_refused(&self.conn, all_named(id, kind, ops)).await?;
            refused.step_over(id, kind, ops);
        }
        Ok(())
    }

    /// The authority refused commit `id` (local `tx`): if it is a repair,
    /// the unsent writes made over it are built on what it was built on.
    pub(super) async fn step_over_refused_reseal(&self, id: &TxId, tx: u64) -> Result<(), Error> {
        if !self
            .client()
            .is_some_and(|client| client.reseals.is_unanswered(id))
        {
            return Ok(());
        }
        let commit = pending::read(&self.conn, tx).await?;
        let SyncMessage::Commit { kind, ops, .. } = &commit else {
            return Ok(());
        };
        let beneath = beneath(id, kind, ops).unwrap_or_default();
        self.note_refused_reseal(*id, beneath).await?;
        let refused = read_refused(&self.conn, vec![*id]).await?;
        let mut rebased = Vec::new();
        let mut reread = Vec::new();
        {
            let client = &mut *self.client_mut().expect("client");
            let queues = client.port.queues.clone();
            // Held ones too: the next send looks at them again.
            #[cfg(feature = "e2ee-client")]
            queues.recheck_held();
            for commit in queues.unsent.borrow_mut().iter_mut() {
                let SyncMessage::Commit { id, kind, ops, .. } = commit else {
                    continue;
                };
                let (changed, read) = refused.step_over(id, kind, ops);
                let Some(tx) = client.local_tx(id) else {
                    continue;
                };
                for index in changed {
                    rebased.push((tx, index, ops[index].bases.clone()));
                }
                if read {
                    reread.push((tx, kind.clone()));
                }
            }
        }
        for (tx, index, bases) in rebased {
            pending::replace_bases(&self.conn, tx, index, &bases).await?;
        }
        for (tx, kind) in reread {
            pending::replace_reads(&self.conn, tx, &kind).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::block_on;

    /// Contract: a repair is sent with entry 0 in its `own` list, at these
    /// bytes, and read back as one.
    #[test]
    fn the_mark_is_sent_as_entry_zero() {
        let commit = |own: &[u64]| SyncMessage::Commit {
            id: tx_id([1; 16], 2),
            clock: 3,
            kind: WireKind::Serializable {
                snapshot: 4,
                reads: Vec::new(),
                own: own.into(),
            },
            ops: Vec::new(),
            acting: Acting::Own,
        };
        let sent = |own: &[u64]| -> String {
            let frames = encode_frames(commit(own)).unwrap().concat();
            frames.iter().map(|byte| format!("{byte:02x}")).collect()
        };
        let id = "04021001010101010101010101010101010101";
        // Clock 3, serializable, snapshot 4, no reads; `own`; no ops.
        assert_eq!(
            sent(&[RESEALS, 5]),
            format!("{id}03010400") + "020005" + "0000"
        );
        assert_eq!(sent(&[5]), format!("{id}03010400") + "0105" + "0000");
        for (own, repair) in [(&[0, 5][..], true), (&[5], false), (&[], false)] {
            let mut reseals = Reseals::default();
            reseals.note(&commit(own));
            assert_eq!(reseals.is_unanswered(&tx_id([1; 16], 2)), repair);
        }
    }

    /// Contract: a commit that names more beneath its rows than a repair does
    /// is no repair: refused, it leaves nothing behind.
    #[test]
    fn a_commit_that_names_too_much_is_no_repair() {
        let commit = |ops: usize, bases: usize, key: usize| {
            let op = |row: usize| {
                let mut op = WireOp::from(WireWrite::Delete {
                    table: "notes".to_owned(),
                    row: (row as u128).to_be_bytes(),
                    target: WireTarget::Root,
                    at: None,
                });
                op.bases = (0..bases)
                    .map(|n| WireBase {
                        key: vec![n as u8; key],
                        on: BuiltOn::Seq(5),
                    })
                    .collect();
                op
            };
            SyncMessage::Commit {
                id: tx_id([1; 16], 2),
                clock: 3,
                kind: WireKind::Serializable {
                    snapshot: 4,
                    reads: Vec::new(),
                    own: vec![RESEALS],
                },
                ops: (0..ops).map(op).collect(),
                acting: Acting::Own,
            }
        };
        for (ops, bases, key, repair) in [
            (100, 1, 0, true),
            (100, 2, 200, true),
            (1, 3, 0, false),
            (1, 1, BENEATH_MAX_BYTES, false),
            (5_000, 1, 0, false),
        ] {
            let commit = commit(ops, bases, key);
            let mut reseals = Reseals::default();
            reseals.note(&commit);
            let SyncMessage::Commit { id, kind, ops, .. } = &commit else {
                unreachable!()
            };
            assert_eq!(reseals.is_unanswered(id), repair);
            assert_eq!(beneath(id, kind, ops).is_some(), repair);
        }
    }

    /// Contract: a refused repair is stored at these bytes and read back, so
    /// a store that holds one keeps what a tab writes over it. A failure here
    /// means such an edit would be lost after an update.
    #[test]
    fn the_layout_of_a_refused_repair_is_pinned() {
        let conn = Storage::open_in_memory().unwrap();
        let row = |table: &str, byte, key: &[u8]| {
            (
                table.to_owned(),
                RowUuid::from_bytes([byte; 16]),
                key.to_vec(),
            )
        };
        let on = BuiltOn::Commit {
            node: [7; 16],
            tx: 300,
        };
        let beneath = Beneath::from([
            (row("notes", 2, &[9]), on),
            (row("notes", 1, &[]), BuiltOn::Seq(5)),
        ]);
        let id = tx_id([3; 16], 4);
        block_on(write_refused(&conn, &id, &beneath)).unwrap();
        let read = |conn: &Storage<_>| block_on(read_refused(conn, vec![id])).unwrap().0;
        assert_eq!(read(&conn), HashMap::from([(id, beneath)]));

        let bytes = "02056e6f746573".to_owned()
            + "10"
            + &"01".repeat(16)
            + "00"
            + "0005"
            + "056e6f746573"
            + "10"
            + &"02".repeat(16)
            + "0109"
            + "02"
            + &"07".repeat(16)
            + "ac02";
        let written: String = block_on(conn.query_row(
            "SELECT lower(hex(beneath)) FROM _jazz_refused_repairs",
            [],
            |r| r.get(0),
        ))
        .unwrap();
        assert_eq!(written, bytes);
        let other = Storage::open_in_memory().unwrap();
        block_on(other.execute_batch(&format!(
            "CREATE TABLE _jazz_refused_repairs \
             (node BLOB NOT NULL, tx INTEGER NOT NULL, beneath BLOB NOT NULL, \
             PRIMARY KEY (node, tx)) WITHOUT ROWID; \
             INSERT INTO _jazz_refused_repairs VALUES (x'{}', 4, x'{bytes}');",
            "03".repeat(16),
        )))
        .unwrap();
        assert_eq!(read(&other), read(&conn));
    }

    /// Contract: however many repairs are refused after one, what a tab wrote
    /// over that one, or over one lying on it, or read of it, is still taken
    /// as built on the version beneath them.
    ///
    /// ```text
    /// version 5 ◄── repair 1 ✗ ◄── repair 2 ✗ ◄── the tab's write
    ///               ... thousands of others refused since ...
    /// ```
    #[test]
    fn a_write_over_an_old_refused_repair_is_built_on_what_is_beneath_it() {
        let conn = Storage::open_in_memory().unwrap();
        let (repairer, tab) = ([3; 16], tx_id([4; 16], 9));
        let row = RowUuid::from_bytes([1; 16]);
        let at = |on| Beneath::from([(("notes".to_owned(), row, Vec::new()), on)]);
        let repair = |tx| BuiltOn::Commit { node: repairer, tx };
        let refuse = |tx, on| {
            let id = tx_id(repairer, tx);
            block_on(write_refused(&conn, &id, &at(on))).unwrap();
        };
        refuse(1, BuiltOn::Seq(5));
        refuse(2, repair(1));
        for tx in 3..3_000 {
            refuse(tx, BuiltOn::Seq(6));
        }
        for on in [1, 2] {
            let mut op = WireOp::from(WireWrite::Delete {
                table: "notes".to_owned(),
                row: *row.0.as_bytes(),
                target: WireTarget::Root,
                at: None,
            });
            op.bases.push(WireBase {
                key: Vec::new(),
                on: repair(on),
            });
            let mut ops = vec![op];
            let mut kind = WireKind::Mergeable;
            let named = all_named(&tab, &kind, &ops);
            let refused = block_on(read_refused(&conn, named)).unwrap();
            let changed = refused.step_over(&tab, &mut kind, &mut ops);
            assert_eq!(changed, (vec![0], false));
            assert_eq!(ops[0].bases[0].on, BuiltOn::Seq(5), "over repair {on}");
        }
    }
}
