//! Uploads the encryption hooks hold back (E2EE §5.4): a commit sealed
//! under a space key the authority has not settled yet waits in this store,
//! and what depends on it waits with it. Once the key is settled the commit
//! goes up as it is or, if another key won, with its cells sealed again.
//!
//! Held commits are ordinary pending ones: stored, visible here, loaded
//! again after a restart. Only the upload queue treats them apart, so a host
//! that ticks while something waits to be sent does not spin on them.
//!
//! - A commit already sent, before a restart too, goes again as it was: the authority knows it by
//!   its id, so one id never names two contents.
//! - A commit sealed again is stored that way before it is sent.
//! - Its bases stay: the authority merges it from what the app saw.
//! - A relay without the keys asks its replicas (see [`held_relay`]).

use super::*;
use crate::e2ee::{AppNames, E2eeHooks, SpaceAddress, UPLOAD_CELL_PREFIX, Upload};
use crate::storage::SqlConnection;
use std::time::Duration;

/// Why a commit is not sent yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeldFor {
    /// The key of this space is not settled.
    Key(SpaceAddress),
    /// It is sealed under a key this device does not hold (any more).
    UnknownKey,
    /// It builds on a held commit: it writes a row that one writes, names a
    /// row that one creates, or read one in a serializable transaction.
    Dependent,
    /// This store is a relay without the keys, and no replica that has them
    /// has said yet what becomes of it.
    Replica,
}

/// A commit this store holds back (see [`Db::held_uploads`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldUpload {
    pub id: TxId,
    pub held_for: HeldFor,
    /// The rows it writes, by table name.
    pub rows: Vec<(String, RowUuid)>,
}

/// How soon a commit is looked at again whose look failed: the store did,
/// or it lacks a part of a large value.
pub(super) const LOOK_AGAIN: Duration = Duration::from_secs(1);

/// The pending commits this store sent, noted before they went: after a
/// restart it does not know which of them the upstream has. Created by the
/// first.
const SENT_TABLE: &str = "_jazz_sent_uploads";
const SENT_DDL: &str =
    "CREATE TABLE IF NOT EXISTS _jazz_sent_uploads (tx INTEGER PRIMARY KEY) WITHOUT ROWID";
/// The last commit pending when this store was first opened by a version
/// that notes them.
const UNNOTED_THROUGH: &str = "uploads_unnoted_through";

/// The commits this store may have sent before it was last opened.
#[derive(Default)]
pub(super) struct SentBefore {
    noted: RefCell<HashSet<u64>>,
    unnoted_through: StdCell<u64>,
}

/// What the commits held so far keep back behind them.
#[derive(Default)]
struct Behind {
    /// Rows a held commit writes, by id: a later write of one waits.
    written: HashSet<[u8; 16]>,
    /// Rows a held commit may create: a later write that names one waits.
    created: HashSet<[u8; 16]>,
    /// Those of them it inserts, which are not there without it. The
    /// encryption runtime writes a space's key rows once it saw the space, or
    /// behind the commit that writes it, so only these hold them back.
    inserted: HashSet<[u8; 16]>,
    commits: HashSet<([u8; 16], u64)>,
}

impl Behind {
    fn hold(&mut self, commit: &SyncMessage) {
        let SyncMessage::Commit { id, ops, .. } = commit else {
            return;
        };
        self.commits.insert((*id.node.as_bytes(), id.time.0));
        for op in ops {
            let row = op.write.row();
            self.written.insert(row);
            if matches!(op.write, WireWrite::Insert { .. }) {
                self.inserted.insert(row);
            }
            if matches!(
                op.write,
                WireWrite::Insert { .. } | WireWrite::Upsert { .. } | WireWrite::Restore { .. }
            ) {
                self.created.insert(row);
            }
        }
    }

    fn keeps(&self, commit: &SyncMessage) -> bool {
        let SyncMessage::Commit { kind, ops, .. } = commit else {
            return false;
        };
        if self.commits.is_empty() {
            return false;
        }
        let keys = ops.iter().all(|op| {
            matches!(&op.write, WireWrite::Insert { table, .. }
                if KEY_TABLES.contains(&logical(table)))
        });
        ops.iter().any(|op| {
            self.written.contains(&op.write.row())
                || cell_lists(&op.write)
                    .into_iter()
                    .flat_map(BTreeMap::values)
                    .any(|value| self.names_created(value, keys))
        }) || matches!(kind, WireKind::Serializable { reads, .. }
        if reads.iter().flat_map(|read| &read.rows).any(|(_, node, tx)| {
            node.is_some_and(|node| self.commits.contains(&(node, *tx)))
        }))
    }

    /// Whether `value` names a row a held commit may create, or for a commit
    /// of `keys` alone, inserts.
    fn names_created(&self, value: &Value, keys: bool) -> bool {
        let rows = if keys { &self.inserted } else { &self.created };
        match value {
            Value::Uuid(id) => rows.contains(id.as_bytes()),
            Value::Nullable(Some(value)) => self.names_created(value, keys),
            Value::Array(values) | Value::Tuple(values) => {
                values.iter().any(|value| self.names_created(value, keys))
            }
            _ => false,
        }
    }
}

/// The tables of the encryption runtime's own rows of a space.
const KEY_TABLES: [&str; 3] = [
    "__e2ee_spaces",
    "__e2ee_space_successors",
    "__e2ee_space_deliveries",
];

fn logical(name: &str) -> &str {
    name.split_once('~').map_or(name, |(name, _)| name)
}

pub(super) fn cell_lists(write: &WireWrite) -> Vec<&BTreeMap<String, Value>> {
    match write {
        WireWrite::Insert { cells, .. }
        | WireWrite::Update { cells, .. }
        | WireWrite::Restore {
            cells: Some(cells), ..
        } => vec![cells],
        WireWrite::Upsert { cells, created, .. } => vec![cells, created],
        _ => Vec::new(),
    }
}

pub(super) fn cell_lists_mut(write: &mut WireWrite) -> Vec<&mut BTreeMap<String, Value>> {
    match write {
        WireWrite::Insert { cells, .. }
        | WireWrite::Update { cells, .. }
        | WireWrite::Restore {
            cells: Some(cells), ..
        } => vec![cells],
        WireWrite::Upsert { cells, created, .. } => vec![cells, created],
        _ => Vec::new(),
    }
}

/// `value` without its present-nullable wrappers.
pub(super) fn inner_mut(mut value: &mut Value) -> &mut Value {
    while let Value::Nullable(Some(inner)) = value {
        value = inner;
    }
    value
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Leaves those of `commits` that may go up now, in order; the others
    /// join the held ones, as does one whose look fails: it is looked at
    /// again soon, and holds up nothing else. If this fails, `commits` has
    /// what neither was sent nor is held.
    pub(super) async fn hold_uploads(&self, commits: &mut Vec<SyncMessage>) -> Result<(), Error> {
        let Some(hooks) = self.e2ee_hooks().cloned() else {
            return Ok(());
        };
        if self.non_durable.get() {
            self.vouch_uploads(&*hooks, commits).await;
            return Ok(());
        }
        let relays = self.asks_replicas();
        let queues = self.client().expect("client").port.queues.clone();
        if queues.held.borrow().is_empty()
            && queues.rechecked.borrow().is_empty()
            && !hooks.may_hold_uploads()
        {
            return Ok(());
        }
        let owner = self.owner();
        let looked: Vec<TxId> = commits.iter().filter_map(commit_id).collect();
        let mut behind = Behind::default();
        for (commit, _) in queues.held.borrow().iter() {
            behind.hold(commit);
        }
        // What builds on a commit refused here goes with it.
        let mut refused: Vec<(Behind, Error)> = Vec::new();
        let mut go = Vec::with_capacity(commits.len());
        let failed = |id: &TxId, held_for: Option<HeldFor>| {
            queues.look_again.set(Some(Instant::now() + LOOK_AGAIN));
            let before = queues.rechecked.borrow().get(id).cloned();
            held_for.or(before).unwrap_or(HeldFor::UnknownKey)
        };
        for mut commit in std::mem::take(commits) {
            let SyncMessage::Commit { id, ops, .. } = &commit else {
                go.push(commit);
                continue;
            };
            let id = *id;
            if self.client().expect("client").sent.has(&id) || self.sent_before(&id) {
                go.push(commit);
                continue;
            }
            if let Some((behind, error)) =
                refused.iter_mut().find(|(behind, _)| behind.keeps(&commit))
            {
                behind.hold(&commit);
                self.refuse_upload(id, error);
                continue;
            }
            if relays
                && !behind.keeps(&commit)
                && held_relay::sealed(&*hooks, &AppNames(&owner), ops)
            {
                let said = queues.replicas.borrow().said(&id).cloned();
                match said {
                    Some(UploadVerdict::Send) => go.push(commit),
                    Some(UploadVerdict::Resealed(resealed)) => {
                        let stored = self.store_resealed(&*hooks, &mut commit, &resealed);
                        let stored = stored.await;
                        if matches!(stored, Ok(true)) {
                            queues.replicas.borrow_mut().stored(id);
                            go.push(commit);
                        } else {
                            if stored.is_err() {
                                failed(&id, None);
                            }
                            behind.hold(&commit);
                            queues.held.borrow_mut().push((commit, HeldFor::Replica));
                        }
                    }
                    _ => {
                        behind.hold(&commit);
                        queues.held.borrow_mut().push((commit, HeldFor::Replica));
                    }
                }
                continue;
            }
            let verdict = if behind.keeps(&commit) {
                None
            } else {
                Some(self.upload_verdict(&*hooks, &id, ops).await)
            };
            let held_for = match verdict {
                None => HeldFor::Dependent,
                Some(Err(_)) => failed(&id, None),
                Some(Ok(Upload::Send)) => {
                    go.push(commit);
                    continue;
                }
                Some(Ok(Upload::Wait(space))) => HeldFor::Key(space),
                Some(Ok(Upload::WaitForUnknownKey)) => HeldFor::UnknownKey,
                Some(Ok(Upload::Reseal(space))) => match self.reseal(&*hooks, &mut commit).await {
                    Ok(true) => {
                        go.push(commit);
                        continue;
                    }
                    Ok(false) => HeldFor::Key(space),
                    Err(_) => failed(&id, Some(HeldFor::Key(space))),
                },
                Some(Ok(Upload::Refuse(error))) => {
                    let mut behind = Behind::default();
                    behind.hold(&commit);
                    self.refuse_upload(id, &error);
                    refused.push((behind, error));
                    continue;
                }
            };
            behind.hold(&commit);
            queues.held.borrow_mut().push((commit, held_for));
        }
        if let Some(at) = queues.look_again.get() {
            self.wakes.wake_at(at);
        }
        *commits = go;
        self.note_sent(&*hooks, &owner, commits).await?;
        // Only now: until here they were still listed as held.
        let mut rechecked = queues.rechecked.borrow_mut();
        let sent: HashSet<TxId> = commits.iter().filter_map(commit_id).collect();
        for id in looked {
            if rechecked.remove(&id).is_some() && sent.contains(&id) {
                queues.held_sent.set(queues.held_sent.get() + 1);
            }
        }
        drop(rechecked);
        if relays {
            let held = queues.held.borrow();
            let ids = held.iter().filter_map(|(commit, _)| commit_id(commit));
            if queues.replicas.borrow_mut().list(ids.collect()) {
                self.client_mut().expect("client").relay_ready = true;
            }
        }
        Ok(())
    }

    /// Queues the held commits for another look once one that failed is due.
    pub(super) fn look_again_if_due(&self) {
        let Some(client) = self.client() else {
            return;
        };
        let queues = &client.port.queues;
        if queues
            .look_again
            .get()
            .is_some_and(|at| at <= Instant::now())
        {
            queues.look_again.set(None);
            queues.recheck_held();
            queues.ask_again();
        }
    }

    /// Loads which of the pending commits up to `last` this store may have
    /// sent before it closed.
    pub(super) async fn load_sent_uploads(
        &self,
        client: &Client,
        last: Option<u64>,
    ) -> Result<(), Error> {
        if self.e2ee_hooks().is_none() || self.non_durable.get() {
            return Ok(());
        }
        let before = &client.port.queues.sent_before;
        let unnoted = match self.meta(UNNOTED_THROUGH).await? {
            Some(through) => through,
            None => {
                let through = last.unwrap_or(0);
                self.persist_meta(UNNOTED_THROUGH, through).await?;
                through
            }
        };
        before.unnoted_through.set(unnoted);
        if self.has_table(SENT_TABLE).await? {
            let mut statement = self
                .conn
                .prepare("SELECT tx FROM _jazz_sent_uploads", true)
                .map_err(storage)?;
            let sent = statement
                .query_map([], |row| row.get::<_, i64>(0))
                .await
                .map_err(storage)?;
            let sent = sent.collect::<Vec<_>>().await.map_err(storage)?;
            before
                .noted
                .replace(sent.into_iter().map(|tx| tx as u64).collect());
        }
        Ok(())
    }

    /// Whether commit `id` was sent before this store was last opened. Its
    /// key was settled then, so it goes again as it is.
    fn sent_before(&self, id: &TxId) -> bool {
        let client = self.client().expect("client");
        let before = &client.port.queues.sent_before;
        let tx = client.local_tx(id);
        tx.is_some_and(|tx| before.noted.borrow().contains(&tx))
    }

    /// Whether commit `id` may have reached the upstream: sent on this or an
    /// earlier link, or by an earlier version, which did not note it.
    pub(super) fn may_have_sent(&self, client: &Client, id: &TxId) -> bool {
        let before = &client.port.queues.sent_before;
        client.sent.has(id)
            || client.local_tx(id).is_some_and(|tx| {
                tx <= before.unnoted_through.get() || before.noted.borrow().contains(&tx)
            })
    }

    /// Notes, before they go, those of `commits` that could be held after a
    /// restart: sealed ones, and any while something is held.
    async fn note_sent(
        &self,
        hooks: &dyn E2eeHooks,
        owner: &Schema,
        commits: &[SyncMessage],
    ) -> Result<(), Error> {
        let txs: Vec<u64> = {
            let client = self.client().expect("client");
            let queues = &client.port.queues;
            let noted = queues.sent_before.noted.borrow();
            let holds = !queues.held.borrow().is_empty();
            commits
                .iter()
                .filter_map(|commit| match commit {
                    SyncMessage::Commit { id, ops, .. }
                        if holds || held_relay::sealed(hooks, &AppNames(owner), ops) =>
                    {
                        client.local_tx(id)
                    }
                    _ => None,
                })
                .filter(|tx| !noted.contains(tx))
                .collect()
        };
        if txs.is_empty() {
            return Ok(());
        }
        if !self.has_table(SENT_TABLE).await? {
            self.conn.execute_batch(SENT_DDL).await.map_err(storage)?;
            self.created_table(SENT_TABLE);
        }
        self.conn
            .db_scope("note_sent_uploads", async || {
                for tx in &txs {
                    self.exec(
                        "INSERT OR IGNORE INTO _jazz_sent_uploads (tx) VALUES (?1)",
                        [*tx as i64],
                    )
                    .await
                    .map_err(storage)?;
                }
                Ok::<_, Error>(())
            })
            .await?;
        let client = self.client().expect("client");
        client
            .port
            .queues
            .sent_before
            .noted
            .borrow_mut()
            .extend(txs);
        Ok(())
    }

    /// Commit `tx` is pending no longer.
    pub(super) async fn forget_sent(&self, tx: u64) -> Result<(), Error> {
        let noted = self.client().is_some_and(|client| {
            client
                .port
                .queues
                .sent_before
                .noted
                .borrow_mut()
                .remove(&tx)
        });
        if noted {
            self.exec("DELETE FROM _jazz_sent_uploads WHERE tx = ?1", [tx as i64])
                .await
                .map_err(storage)?;
        }
        Ok(())
    }

    /// The hooks' verdict on `ops`, their large sealed cells given by their
    /// first bytes.
    pub(super) async fn upload_verdict(
        &self,
        hooks: &dyn E2eeHooks,
        id: &TxId,
        ops: &[WireOp],
    ) -> Result<Upload, Error> {
        let gone = {
            let client = self.client().expect("client");
            self.may_have_sent(&client, id)
        };
        let owner = self.owner();
        let names = AppNames(&owner);
        let any = ops.iter().any(|op| {
            cell_lists(&op.write)
                .into_iter()
                .flatten()
                .any(|(column, value)| {
                    let mut value = value;
                    while let Value::Nullable(Some(inner)) = value {
                        value = inner;
                    }
                    matches!(value, Value::Large(_))
                        && names.sealed(hooks, op.write.table(), column)
                })
        });
        if !any {
            return Ok(hooks.upload(ops, &names, gone));
        }
        let mut ops = ops.to_vec();
        self.load_sealed(&mut ops, Some(UPLOAD_CELL_PREFIX)).await?;
        Ok(hooks.upload(&ops, &names, gone))
    }

    /// Tells the hooks the inserts of commit `tx`, now accepted, into
    /// Jazz's encryption tables.
    pub(super) fn tell_accepted_inserts(&self, client: &Client, tx: u64) {
        let Some(hooks) = self.e2ee_hooks() else {
            return;
        };
        let queue = client.pending.borrow();
        for op in queue.get(tx).into_iter().flat_map(|pending| &pending.ops) {
            if let StagedOp::Insert(table, _, options) = op
                && table.starts_with("__e2ee_")
                && let Some(row) = options.row_id
            {
                hooks.insert_accepted(table, row);
            }
        }
    }

    /// Refuses held commit `id` with `error`, and what was built on it.
    /// Whether it was held.
    pub(super) fn take_back(&self, id: TxId, error: &Error) -> bool {
        let gone: Vec<TxId> = {
            let Some(client) = self.client() else {
                return false;
            };
            let queues = &client.port.queues;
            let (held, unsent) = (queues.held.borrow(), queues.unsent.borrow());
            let waits = !self.may_have_sent(&client, &id)
                && (queues.rechecked.borrow().contains_key(&id)
                    || held.iter().any(|(commit, _)| is(commit, id)));
            let mut later = held.iter().map(|(commit, _)| commit).chain(unsent.iter());
            let Some(first) = later.find(|commit| waits && is(commit, id)) else {
                return false;
            };
            let mut behind = Behind::default();
            behind.hold(first);
            let mut gone = vec![id];
            for commit in later {
                if let SyncMessage::Commit { id, .. } = commit
                    && !client.sent.has(id)
                    && behind.keeps(commit)
                {
                    behind.hold(commit);
                    gone.push(*id);
                }
            }
            gone
        };
        let built_on = Error {
            reason: Some(Reason::PredecessorRejected),
            ..Error::new(
                ErrorCode::WriteRejected,
                format!(
                    "it was built on a write that was refused ({})",
                    error.message
                ),
            )
        };
        for (index, id) in gone.iter().enumerate() {
            self.refuse_upload(*id, if index == 0 { error } else { &built_on });
        }
        let client = self.client().expect("client");
        let queues = &client.port.queues;
        let stays = |commit: &SyncMessage| !gone.iter().any(|id| is(commit, *id));
        queues.held.borrow_mut().retain(|(commit, _)| stays(commit));
        queues.unsent.borrow_mut().retain(stays);
        queues
            .rechecked
            .borrow_mut()
            .retain(|id, _| !gone.contains(id));
        true
    }

    /// Gives commit `id` the fate of a refused one, here: its rows roll
    /// back and the app is told, as for a refusal of the authority. What
    /// depends on it goes with it.
    fn refuse_upload(&self, id: TxId, error: &Error) {
        let mut client = self.client_mut().expect("client");
        let through = client.known;
        client.refused.push(SyncMessage::Fate {
            id,
            outcome: Outcome::Refused {
                through,
                error: wire_error(error),
            },
            global: false,
        });
    }

    /// Seals `commit`'s cells again under the key the hooks now hold, and
    /// stores it that way. `false`: they cannot yet, and it is as it was.
    async fn reseal(&self, hooks: &dyn E2eeHooks, commit: &mut SyncMessage) -> Result<bool, Error> {
        let SyncMessage::Commit { ops, .. } = &*commit else {
            return Ok(false);
        };
        let mut sealed = ops.clone();
        self.load_sealed(&mut sealed, None).await?;
        if !hooks.reseal(&mut sealed, &AppNames(&self.owner()))? {
            return Ok(false);
        }
        self.store_resealed(hooks, commit, &sealed).await
    }

    /// Stores `commit` with the sealed cells `resealed` gives, whole and
    /// inline. `false`: they are not that commit's, and it is as it was.
    async fn store_resealed(
        &self,
        hooks: &dyn E2eeHooks,
        commit: &mut SyncMessage,
        resealed: &[WireOp],
    ) -> Result<bool, Error> {
        let SyncMessage::Commit { id, ops, .. } = commit else {
            return Ok(false);
        };
        let Some(tx) = self.client().expect("client").local_tx(id) else {
            return Ok(false);
        };
        let Some(mut sealed) =
            held_relay::with_cells(hooks, &AppNames(&self.owner()), ops, resealed)
        else {
            return Ok(false);
        };
        let whole: Vec<(usize, usize, String, Value)> = ops
            .iter()
            .enumerate()
            .flat_map(|(index, op)| {
                cell_lists(&op.write)
                    .into_iter()
                    .enumerate()
                    .flat_map(move |(list, cells)| {
                        cells.iter().map(move |(column, value)| {
                            let mut value = value.clone();
                            let inner = inner_mut(&mut value).clone();
                            (index, list, column.clone(), inner)
                        })
                    })
            })
            .filter(|(.., value)| matches!(value, Value::Large(_)))
            .collect();
        let replaced = tree_roots(&self.whole_ops(ops).await?);
        let SyncMessage::Commit { ops, .. } = commit else {
            return Ok(false);
        };
        self.conn
            .db_scope("reseal_upload", async || {
                for (index, op) in sealed.iter_mut().enumerate() {
                    self.chunk_resealed(hooks, index, op, &whole).await?;
                }
                pending::replace_ops(&self.conn, tx, &sealed).await?;
                crate::large::release(&self.conn, &replaced).await
            })
            .await?;
        // Its rows here still hold the cells it was sealed with first: the
        // fate gives them whole.
        if let Some(pending) = self
            .client()
            .expect("client")
            .pending
            .borrow_mut()
            .get_mut(tx)
        {
            pending.expected = None;
        }
        *ops = sealed;
        let roots = tree_roots(&self.whole_ops(ops).await?);
        self.client()
            .expect("client")
            .pending
            .borrow_mut()
            .replace_roots(tx, roots);
        Ok(true)
    }

    /// Stores `op`'s resealed cells that are too large to travel inline as
    /// trees, as the write path does.
    async fn chunk_resealed(
        &self,
        hooks: &dyn E2eeHooks,
        index: usize,
        op: &mut WireOp,
        whole: &[(usize, usize, String, Value)],
    ) -> Result<(), Error> {
        let name = op.write.table().to_owned();
        let owner = self.owner();
        let names = AppNames(&owner);
        let source = owner.by_stored(&name);
        for (list, cells) in cell_lists_mut(&mut op.write).into_iter().enumerate() {
            for (column, value) in cells {
                if !names.sealed(hooks, &name, column) {
                    continue;
                }
                let value = inner_mut(value);
                let Value::Bytes(bytes) = &*value else {
                    continue;
                };
                // A cell the hooks left alone keeps its tree.
                if let Some((.., large)) = whole
                    .iter()
                    .find(|(i, l, c, _)| *i == index && *l == list && c == column)
                    && let Value::Large(held) = large
                    && self.chunks.value_bytes(held).await? == *bytes
                {
                    *value = large.clone();
                    continue;
                }
                let max = source
                    .and_then(|table| table.by_stored(column))
                    .map_or(jazz_types::large_values::INLINE_VALUE_MAX_BYTES, |column| {
                        crate::large::inline_max(column)
                    });
                if bytes.len() <= max {
                    continue;
                }
                let prepared = jazz_types::large_values::prepare(
                    jazz_types::large_values::LargeValueKind::Bytes,
                    bytes,
                )
                .map_err(|error| rejected(format!("`{name}.{column}`: {error}")))?;
                crate::large::store(&self.conn, &self.chunks, &prepared, true).await?;
                *value = Value::Large(Box::new(prepared.value_ref));
            }
        }
        // An edit of the old cell's tree says nothing about the new one.
        op.deltas
            .retain(|delta| !names.sealed(hooks, &name, &delta.column));
        Ok(())
    }
}

pub(super) fn commit_id(message: &SyncMessage) -> Option<TxId> {
    match message {
        SyncMessage::Commit { id, .. } => Some(*id),
        _ => None,
    }
}

/// Whether `commit` is `id`.
pub(super) fn is(commit: &SyncMessage, id: TxId) -> bool {
    matches!(commit, SyncMessage::Commit { id: own, .. } if *own == id)
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Takes back commit `id`, one [`Self::held_uploads`] lists, and what
    /// was built on it since: they are refused here, connected or not, as if
    /// by the authority, with [`Reason::WriteDiscarded`] and, for what was
    /// built on it, [`Reason::PredecessorRejected`]. Their rows go back to
    /// what they were, and nobody else ever saw them. `false`, and nothing is
    /// taken back, if it waits no longer or may have been sent already: on
    /// an earlier link, or by an earlier version of this client.
    ///
    /// Behind a relay (a browser's worker) that happens there, and this
    /// returns once the relay did it.
    pub async fn discard_held_upload(&self, id: TxId) -> Result<bool, Error> {
        // Not while a send has them in its hands.
        let operation = self.write_operation().await;
        let error = Error {
            reason: Some(Reason::WriteDiscarded),
            ..Error::new(ErrorCode::WriteRejected, "the app discarded this write")
        };
        let inner = self.inner.without_overlay();
        if inner.non_durable.get() {
            drop(operation);
            return self.discard_asked(id, &error).await;
        }
        let runtimes = inner.client().is_none_or(|client| {
            let pending = client.pending.borrow();
            pending
                .iter()
                .any(|pending| pending.id == id && runtime_commit(&pending.ops))
        });
        if runtimes || !inner.take_back(id, &error) {
            return Ok(false);
        }
        drop(operation);
        // Applied and stored before this returns: an app that closes right
        // after does not find them waiting again.
        self.tick().await?;
        Ok(true)
    }

    /// Whether this store is a tab's, over a worker that other tabs share.
    pub fn is_non_durable_client(&self) -> bool {
        self.inner.non_durable.get()
    }

    /// Whether a transaction open here writes `row`, a row nobody else can
    /// see yet if the transaction creates it.
    pub fn open_transaction_writes(&self, row: RowUuid) -> bool {
        self.inner
            .batches
            .borrow()
            .values()
            .any(|batch| batch.ops.iter().any(|write| write.op.row() == Some(row)))
    }

    /// The app's commits this store holds back, oldest first, and why. The
    /// encryption runtime's own (a space's root) are not listed.
    pub fn held_uploads(&self) -> Vec<HeldUpload> {
        let pending = self.inner.pending.borrow();
        let upstream = self.inner.upstream.borrow();
        let (Some(pending), Some(port)) = (pending.as_ref(), upstream.as_ref()) else {
            return Vec::new();
        };
        let schema = self.operation_schema();
        let named = |stored: &str| match schema.by_stored(stored) {
            Some(table) => table.name.clone(),
            None => stored.to_owned(),
        };
        if self.inner.non_durable.get() {
            return self.asked_uploads(&port.queues, named);
        }
        let mut held_for = port.queues.rechecked.borrow().clone();
        for (commit, why) in port.queues.held.borrow().iter() {
            if let Some(id) = commit_id(commit) {
                held_for.insert(id, why.clone());
            }
        }
        let pending = pending.borrow();
        pending
            .iter()
            .filter(|entry| !runtime_commit(&entry.ops))
            .filter_map(|entry| {
                Some(HeldUpload {
                    id: entry.id,
                    held_for: held_for.remove(&entry.id)?,
                    rows: entry
                        .rows
                        .iter()
                        .map(|(table, row, _)| (named(table), *row))
                        .collect(),
                })
            })
            .collect()
    }

    /// How many commits this store held back and then let go up, since it
    /// opened. A read answered by the authority before one of them did not
    /// see it.
    pub fn held_uploads_sent(&self) -> u64 {
        let upstream = self.inner.upstream.borrow();
        upstream
            .as_ref()
            .map_or(0, |port| port.queues.held_sent.get())
    }

    /// Looks at the held commits again on the next send: a key was settled,
    /// or the account lost its place in a space.
    pub fn recheck_held_uploads(&self) {
        let upstream = self.inner.upstream.borrow();
        if let Some(port) = upstream.as_ref()
            && (port.queues.recheck_held() | port.queues.ask_again())
        {
            self.inner.wakes.wake_now();
        }
    }
}
