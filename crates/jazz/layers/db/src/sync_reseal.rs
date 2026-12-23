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

/// Whether a commit of this kind is a repair.
pub(super) fn is(kind: &Kind) -> bool {
    matches!(kind, Kind::Serializable { own, .. } if own.contains(&RESEALS))
}

/// Refused repairs a store remembers: a tab may still send a write it made
/// before it was told.
const REFUSED_KEPT: usize = 256;

/// Those repairs, oldest first, each with what is beneath it. Created by the
/// first one, not on open, so that opening an existing store without writing
/// leaves the file byte-identical.
const REFUSED_DDL: &str = "CREATE TABLE IF NOT EXISTS _jazz_refused_repairs \
     (n INTEGER PRIMARY KEY, node BLOB NOT NULL, tx INTEGER NOT NULL, beneath BLOB NOT NULL)";

/// The bases a refused repair's rows had under it: none for a row it did
/// not name one for.
type Beneath = HashMap<RowKey, BuiltOn>;

/// The repairs this store sent or relays.
#[derive(Default)]
pub(super) struct Reseals {
    unanswered: HashSet<TxId>,
    refused: VecDeque<(TxId, Beneath)>,
}

impl Reseals {
    /// Notes `commit` if it is a repair.
    pub(super) fn note(&mut self, commit: &SyncMessage) {
        if let SyncMessage::Commit {
            id,
            kind: WireKind::Serializable { own, .. },
            ..
        } = commit
            && own.contains(&RESEALS)
        {
            self.unanswered.insert(*id);
        }
    }

    pub(super) fn is_unanswered(&self, id: &TxId) -> bool {
        self.unanswered.contains(id)
    }

    /// Whether `commit` was made over a repair that has no answer yet.
    pub(super) fn holds(&self, commit: &SyncMessage) -> bool {
        let SyncMessage::Commit { id, ops, .. } = commit else {
            return false;
        };
        !self.unanswered.is_empty()
            && ops
                .iter()
                .flat_map(|op| &op.bases)
                .filter_map(|base| named(id, base.on))
                .any(|on| self.unanswered.contains(&on))
    }

    pub(super) fn accepted(&mut self, id: &TxId) {
        self.unanswered.remove(id);
    }

    fn refused(&mut self, id: TxId, beneath: Beneath) {
        self.unanswered.remove(&id);
        self.refused.push_back((id, beneath));
        if self.refused.len() > REFUSED_KEPT {
            self.refused.pop_front();
        }
    }

    /// Has each base of commit `id`'s `ops` that names a refused repair name
    /// what is beneath it. The ops changed.
    pub(super) fn step_over_refused(&self, id: &TxId, ops: &mut [WireOp]) -> Vec<usize> {
        let mut changed = Vec::new();
        for (index, op) in ops.iter_mut().enumerate() {
            let (table, row) = (op.write.table().to_owned(), op.write.row());
            let mut moved = false;
            op.bases.retain_mut(|base| {
                // One refused repair may be beneath another.
                for _ in 0..REFUSED_KEPT {
                    let Some((_, beneath)) = named(id, base.on)
                        .and_then(|on| self.refused.iter().find(|(refused, _)| *refused == on))
                    else {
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
        changed
    }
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

/// What the rows of `commit` were built on, if it is a repair: the versions
/// beneath it, each named as anyone may name it.
pub(super) fn beneath(id: &TxId, kind: &WireKind, ops: &[WireOp]) -> Option<Beneath> {
    if !matches!(kind, WireKind::Serializable { own, .. } if own.contains(&RESEALS)) {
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

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Remembers that repair `id` was refused, and what is beneath it.
    pub(super) async fn note_refused_reseal(
        &self,
        id: TxId,
        beneath: Beneath,
    ) -> Result<(), Error> {
        self.exec(REFUSED_DDL, []).await.map_err(storage)?;
        self.exec(
            "INSERT INTO _jazz_refused_repairs (node, tx, beneath) VALUES (?1, ?2, ?3)",
            crate::storage::params![
                id.node.as_bytes().to_vec(),
                id.time.0 as i64,
                encode(&beneath.iter().collect::<Vec<_>>())
            ],
        )
        .await
        .map_err(storage)?;
        self.exec(
            "DELETE FROM _jazz_refused_repairs WHERE n <= \
             (SELECT MAX(n) FROM _jazz_refused_repairs) - ?1",
            [REFUSED_KEPT as i64],
        )
        .await
        .map_err(storage)?;
        if let Some(mut client) = self.client_mut() {
            client.reseals.refused(id, beneath);
        }
        Ok(())
    }

    /// The refused repairs remembered from before a restart.
    pub(super) async fn load_refused_reseals(&self, reseals: &mut Reseals) -> Result<(), Error> {
        if !crate::schema_objects::has_table(&self.conn, "_jazz_refused_repairs").await? {
            return Ok(());
        }
        let mut statement = self
            .conn
            .prepare(
                "SELECT node, tx, beneath FROM _jazz_refused_repairs ORDER BY n",
                true,
            )
            .map_err(storage)?;
        let stored = statement
            .query_map([], |r| {
                Ok((
                    r.get::<_, Vec<u8>>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, Vec<u8>>(2)?,
                ))
            })
            .await
            .map_err(storage)?
            .collect::<Vec<_>>()
            .await
            .map_err(storage)?;
        drop(statement);
        for (node, tx, beneath) in stored {
            let beneath: Vec<(RowKey, BuiltOn)> = decode_stored(&beneath)?;
            let node = node
                .try_into()
                .map_err(|_| crate::format::unsupported("a refused repair's node"))?;
            reseals.refused(tx_id(node, tx as u64), beneath.into_iter().collect());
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
        let mut rebased = Vec::new();
        {
            let client = &mut *self.client_mut().expect("client");
            let queues = client.port.queues.clone();
            for commit in queues.unsent.borrow_mut().iter_mut() {
                let SyncMessage::Commit { id, ops, .. } = commit else {
                    continue;
                };
                for index in client.reseals.step_over_refused(id, ops) {
                    if let Some(tx) = client.local_tx(id) {
                        rebased.push((tx, index, ops[index].bases.clone()));
                    }
                }
            }
        }
        for (tx, index, bases) in rebased {
            pending::replace_bases(&self.conn, tx, index, &bases).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
