//! Writes of this store whose large values it no longer holds.
//!
//! A store drops a large value's nodes once no version of a row names it,
//! and marks a node it wrote until the authority has it. A waiting commit
//! can so name a marked node that is gone: the authority accepted the
//! commit, the store did not keep that it did (its disk failed), and a later
//! edit let the text go. Such a commit is not sent without its nodes, since
//! an authority that does not know it would refuse it for good.
//!
//! The store asks instead, by an ordinary read of the history of the rows the
//! commit wrote. A version that names the commit says where it landed, and
//! the commit settles there. No such version says nothing: the history may
//! be cut short, or not readable by this user. The commit then stays, is
//! counted among the pending uploads, and is asked for again on the next
//! link. The app is told that its outcome is unknown, and a wait for it ends
//! so, as does a wait for one behind it.
//!
//! Everything after it waits with it, as behind any commit the store holds
//! back (INV-HIST-23): the authority may take a commit that comes after a
//! later one of its writer for a resend, and drop it.
//!
//! A session's commit is not asked about. The relay sends it with the nodes
//! it holds, and its session hears the answer.

use super::*;
use crate::storage::SqlConnection;

/// The versions one read of a commit's rows asks for, newest first, and the
/// most reads one commit makes on a link.
const PAGE: usize = 32;
const PAGES: usize = 8;
/// The most rows of a commit its reads name.
const ROWS: usize = 16;

/// What [`Store::pushes_for`] found of a commit's nodes.
pub(super) enum Push {
    /// The nodes' hashes and the batches that carry them.
    Ready(Vec<jazz_types::large_values::ContentHash>, Vec<SyncMessage>),
    /// Some are asked for: the commit waits for them.
    Fetching,
    /// This store wrote some and holds them no longer.
    Lost,
}

/// The commits asked about, all of it learned on one link.
#[derive(Default)]
pub(super) struct Lost {
    connection: u64,
    asked: HashMap<TxId, Ask>,
    /// The commits named while a read was out, and those named by the time
    /// the authority answered one.
    heard: HashMap<TxId, u64>,
    named: HashMap<TxId, u64>,
    /// Commits the host was told of: the authority answered and did not name
    /// them.
    unnamed: HashSet<TxId>,
    /// Rows waiting commits write that the authority said this user may not
    /// read, on whichever link.
    evicted: HashSet<RowKey>,
}

/// A read whose answer went with its link, that another store answered from
/// what it holds, or that failed on the way.
#[derive(Clone, Copy, PartialEq)]
struct NoAnswer;

enum Ask {
    /// Read for by `read`, the `page`th.
    Own { read: u64, page: usize },
    /// Accepted at a position: settled once these rows are here.
    Landed(u64, Vec<WholeRow>),
    /// Nothing more to ask on this link.
    Unknown,
}

impl Ask {
    /// The read still out for it.
    fn read(&self) -> Option<u64> {
        match self {
            Ask::Own { read, .. } => Some(*read),
            Ask::Landed(..) | Ask::Unknown => None,
        }
    }
}

impl Lost {
    /// The answer to a read names commit `id` at `at`.
    pub(super) fn hear(&mut self, id: TxId, at: Pos) {
        if at.accepted() && !self.asked.is_empty() {
            self.heard.insert(id, at.seq);
        }
    }

    /// Whether an authority answered for commit `id` and did not name it.
    pub(super) fn is_unnamed(&self, id: &TxId) -> bool {
        self.unnamed.contains(id)
    }

    /// The authority said this user may not read `row`, which a waiting commit
    /// writes.
    pub(super) fn evict(&mut self, row: RowKey) {
        self.evicted.insert(row);
    }

    pub(super) fn settled(&mut self, id: &TxId) {
        self.asked.remove(id);
        self.unnamed.remove(id);
    }

    /// A commit that landed and whose rows are all here.
    fn arrived(&self, whole: &HashMap<WholeRow, u64>) -> Option<(TxId, u64)> {
        self.asked.iter().find_map(|(id, ask)| match ask {
            Ask::Landed(at, rows) if rows.iter().all(|row| !whole.contains_key(row)) => {
                Some((*id, *at))
            }
            _ => None,
        })
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Asks about `commit`, whose nodes are gone, or reads the answer.
    pub(super) async fn ask_lost(&self, commit: &SyncMessage) -> Result<(), Error> {
        let SyncMessage::Commit { id, ops, .. } = commit else {
            return Ok(());
        };
        let id = *id;
        let ask = {
            let client = &mut *self.client_mut().expect("client");
            let connection = client.connection;
            let lost = &mut client.lost;
            if lost.connection != connection {
                for read in lost.asked.values().filter_map(Ask::read) {
                    client.answers.remove(&read);
                    client.answered_removals.remove(&read);
                }
                let unnamed = std::mem::take(&mut lost.unnamed);
                let evicted = std::mem::take(&mut lost.evicted);
                *lost = Lost {
                    connection,
                    unnamed,
                    evicted,
                    ..Lost::default()
                };
            }
            lost.asked.remove(&id)
        };
        let next = match ask {
            // One whose write failed, and is not stored, is not asked about:
            // it was never sent.
            None if !self.is_stored_pending(&id).await? => return Ok(()),
            None => self.ask_own(ops, 0).await,
            Some(Ask::Own { read, page }) => match (self.take_answer(read), self.named_at(&id)) {
                (None, _) => Ask::Own { read, page },
                (Some(_), Some(at)) => self.landed(&id, at).await?,
                (Some(Ok(PAGE)), None) if page + 1 < PAGES => self.ask_own(ops, page + 1).await,
                (Some(Err(NoAnswer)), None) => Ask::Unknown,
                (Some(Ok(_)), None) => {
                    self.tell_unnamed(&id)?;
                    Ask::Unknown
                }
            },
            Some(ask) => ask,
        };
        let client = &mut *self.client_mut().expect("client");
        client.lost.asked.insert(id, next);
        Ok(())
    }

    async fn is_stored_pending(&self, id: &TxId) -> Result<bool, Error> {
        let tx = self.client().expect("client").local_tx(id);
        let Some(tx) = tx else {
            return Ok(false);
        };
        self.conn
            .cached_row(
                "SELECT EXISTS (SELECT 1 FROM _jazz_pending WHERE tx = ?1)",
                [tx as i64],
                |r| r.get(0),
            )
            .await
            .map_err(storage)
    }

    fn named_at(&self, id: &TxId) -> Option<u64> {
        let client = self.client().expect("client");
        client.lost.named.get(id).copied()
    }

    /// The answer to `read`, once there is one: how many versions the
    /// authority listed, none where it refused the read.
    fn take_answer(&self, read: u64) -> Option<Result<usize, NoAnswer>> {
        let client = &mut *self.client_mut().expect("client");
        let answer = match client.answers.get(&read) {
            Some(None) => return None,
            Some(Some(Ok((_, listed, true)))) => Ok(listed.len()),
            Some(Some(Err(error))) if !passing(error.code) => Ok(0),
            _ => Err(NoAnswer),
        };
        client.answers.remove(&read);
        client.answered_removals.remove(&read);
        if answer.is_ok_and(|listed| listed > 0) {
            let lost = &mut client.lost;
            lost.named.extend(std::mem::take(&mut lost.heard));
        }
        Some(answer)
    }

    /// Commit `id` landed at `at`: the rows it wrote are asked for as they
    /// are now, so its writes show until those replace them.
    async fn landed(&self, id: &TxId, at: u64) -> Result<Ask, Error> {
        let rows: Vec<WholeRow> = {
            let client = self.client().expect("client");
            let pending = client.pending.borrow();
            client
                .local_tx(id)
                .and_then(|tx| pending.get(tx))
                .map_or_else(Vec::new, |pending| {
                    pending
                        .rows
                        .iter()
                        .map(|(table, row, key)| (table.clone(), *row.0.as_bytes(), key.clone()))
                        .collect()
                })
        };
        for row in &rows {
            self.ask_whole(row.clone(), at).await?;
        }
        Ok(Ask::Landed(at, rows))
    }

    /// Reads the `page`th newest versions of the rows `ops` wrote.
    async fn ask_own(&self, ops: &[WireOp], page: usize) -> Ask {
        // One accepted version of any row places the whole commit. A
        // deletion or a move is no version of a history.
        let written = ops
            .iter()
            .filter(|op| {
                matches!(
                    &op.write,
                    WireWrite::Insert { .. }
                        | WireWrite::Update { .. }
                        | WireWrite::Upsert { .. }
                        | WireWrite::Restore { cells: Some(_), .. }
                )
            })
            .find_map(|op| Some((op.write.table(), self.logical_name(op.write.table())?)));
        let Some((stored, table)) = written else {
            return Ask::Unknown;
        };
        let mut rows: Vec<[u8; 16]> = ops
            .iter()
            .filter(|op| op.write.table() == stored)
            .map(|op| op.write.row())
            .collect();
        rows.sort_unstable();
        rows.dedup();
        rows.truncate(ROWS);
        let read = self.read_history(&table, &rows, page * PAGE, PAGE).await;
        Ask::Own { read, page }
    }

    /// The name this store's schema gives stored table `stored`.
    fn logical_name(&self, stored: &str) -> Option<String> {
        self.owner()
            .tables
            .values()
            .find(|table| table.stored == stored)
            .map(|table| table.name.clone())
    }

    /// Asks the upstream for the newest `limit` versions of `rows` past the
    /// first `offset`, deleted rows' too.
    async fn read_history(
        &self,
        table: &str,
        rows: &[[u8; 16]],
        offset: usize,
        limit: usize,
    ) -> u64 {
        use crate::query::{Operand, OrderDirection, Predicate};
        let ids = rows
            .iter()
            .map(|row| Operand::Literal(Value::Uuid(uuid::Uuid::from_bytes(*row))))
            .collect();
        let query = Query::from(format!("{}{table}", crate::schema::history::HISTORY_PREFIX))
            .filter(Predicate::In(Operand::Column("id".into()), ids))
            .select([crate::schema::history::ACCEPTED_AT_COLUMN])
            .order_by(
                crate::schema::history::ACCEPTED_AT_COLUMN,
                OrderDirection::Desc,
            )
            .limit(limit)
            .offset(offset);
        self.read_once(query, true).await
    }

    /// Tells the host once that it is not known whether the upstream has
    /// commit `id`, and what it wrote. The commit stays pending.
    fn tell_unnamed(&self, id: &TxId) -> Result<(), Error> {
        let (tx, serializable, rows) = {
            let client = &mut *self.client_mut().expect("client");
            if !client.lost.unnamed.insert(*id) {
                return Ok(());
            }
            tracing::warn!(
                target: "jazz::sync",
                tx = id.time.0,
                "a pending commit names a large value this store no longer holds, and the \
                 upstream does not name it: it stays pending"
            );
            let Some(tx) = client.local_tx(id) else {
                return Ok(());
            };
            let pending = client.pending.borrow();
            let Some(commit) = pending.get(tx) else {
                return Ok(());
            };
            // The client runtime's are none of the app's.
            if runtime_commit(&commit.ops) {
                return Ok(());
            }
            let rows = commit.rows.iter().map(|(table, row, _)| (&**table, *row));
            (tx, commit.serializable, self.rejected_rows(rows))
        };
        let writers = match self.relayed_origins(tx)? {
            origins if origins.is_empty() => vec![(*id.node.as_bytes(), id.time.0)],
            origins => origins,
        };
        if let Some(told) = self.upstream_rejections.borrow_mut().as_mut() {
            told.extend(
                writers
                    .into_iter()
                    .map(|(writer, seq)| crate::db::UpstreamRejection {
                        writer,
                        seq,
                        error: unnamed(false),
                        serializable,
                        rows: rows.clone(),
                    }),
            );
        }
        Ok(())
    }

    /// `op` as it shows over an accepted version of its row: without the
    /// large values this store holds no longer, which nothing could show. The
    /// accepted version's show instead. `None` where nothing of it is left. An
    /// insert whose row has an accepted version is under that version whole.
    pub(super) async fn over_accepted(&self, op: &StagedOp) -> Result<Option<StagedOp>, Error> {
        let mut op = op.clone();
        let inserts = matches!(op, StagedOp::Insert(..));
        let cells = match &mut op {
            StagedOp::Insert(_, cells, _)
            | StagedOp::Update(_, _, cells, _)
            | StagedOp::Upsert(_, _, cells, ..)
            | StagedOp::Restore(_, _, Some(cells), _) => cells,
            _ => return Ok(Some(op)),
        };
        let mut gone = Vec::new();
        for (name, value) in cells.iter() {
            let mut value = value;
            while let Value::Nullable(Some(inner)) = value {
                value = inner;
            }
            if let Value::Large(value) = value
                && crate::large::is_gone(&self.conn, &value.root.object_hash.0).await?
            {
                gone.push(name.clone());
            }
        }
        for name in &gone {
            cells.remove(name);
        }
        let shows = gone.is_empty() || !(inserts || cells.is_empty());
        Ok(shows.then_some(op))
    }

    /// Takes `row`, replayed over nothing, out of the reads where the
    /// authority evicted it and its newest version names a large value this
    /// store holds no longer: nothing could show it, and a read that lists
    /// the row's value would fail as a whole. The commits that wrote it stay
    /// pending. Any other row stays, as its other columns can be read and the
    /// value written again.
    pub(super) async fn hide_lost(&self, at: &RowKey) -> Result<(), Error> {
        if !self.client().expect("client").lost.evicted.contains(at) {
            return Ok(());
        }
        let (table, row, key) = at;
        let Some(image) = self.current_image(table, *row, key).await? else {
            return Ok(());
        };
        if image.at.accepted() {
            return Ok(());
        }
        for (column, cell) in &image.cells {
            if let Some(value) = self.large_of(table, column, cell).await?
                && crate::large::is_gone(&self.conn, &value.root.object_hash.0).await?
            {
                return self.drop_row(table, *row, key, Pos::default(), false).await;
            }
        }
        Ok(())
    }

    /// The fate of a commit that landed and whose rows arrived, for this
    /// tick to apply with them. It is not to be sent any more.
    pub(super) fn take_landed(&self) -> Option<SyncMessage> {
        let client = &mut *self.client_mut()?;
        if client.lost.connection != client.connection {
            return None;
        }
        let (id, at) = client.lost.arrived(&client.whole)?;
        client.lost.settled(&id);
        client.port.queues.unsent.borrow_mut().retain(
            |commit| !matches!(commit, SyncMessage::Commit { id: other, .. } if *other == id),
        );
        Some(SyncMessage::Fate {
            id,
            outcome: Outcome::accepted(at, None),
            global: true,
        })
    }
}

/// Whether a read refused with `code` says nothing about its rows: a store or
/// link on the way failed, and the next link may answer.
fn passing(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::Storage
            | ErrorCode::Closed
            | ErrorCode::Protocol
            | ErrorCode::Backpressure
            | ErrorCode::NotObserved
    )
}

/// What the app is told of a commit the upstream did not name, or of one
/// `behind` it.
pub(super) fn unnamed(behind: bool) -> Error {
    let message = if behind {
        "this write is saved on the device and waits there to be sent, so don't make it again: an \
         earlier write holds it back, whose text the device no longer holds and of which the \
         server doesn't show whether it has it"
    } else {
        "the device no longer holds the text of this write, and the server doesn't show whether \
         it has the write. The server may already have applied it, so read the row before making \
         the write again"
    };
    Error::with_reason(
        ErrorCode::WriteRejected,
        crate::options::Reason::OutcomeUnknown,
        message,
    )
}
