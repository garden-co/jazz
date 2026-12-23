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
                if let Some((_, beneath)) = named(id, base.on)
                    .and_then(|on| self.refused.iter().find(|(refused, _)| *refused == on))
                {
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

impl<Driver: SqlConnection + Send> Store<Driver> {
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
        let mut beneath = Beneath::new();
        if let SyncMessage::Commit { ops, .. } = &commit {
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
        }
        let mut rebased = Vec::new();
        {
            let client = &mut *self.client_mut().expect("client");
            client.reseals.refused(*id, beneath);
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
