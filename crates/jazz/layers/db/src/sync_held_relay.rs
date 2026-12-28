//! Held uploads across a relay that holds no encryption keys (E2EE §5.4): a
//! browser's worker behind its tabs, a native relay behind its foreground.
//! The relay stores what its replicas commit and sends it to the authority,
//! but cannot tell which key a cell is sealed under. So it holds every sealed
//! commit until a replica with the keys says what becomes of it:
//!
//! ```text
//! replica ──Commit, SettleUpload(Send)──────────► relay ──► authority
//! replica ──Commit─────────────► relay: holds it
//! replica ◄──HeldUploads──────── relay
//! replica ──SettleUpload(Resealed)──► relay: stores and sends it
//! ```
//!
//! - A commit whose key is settled is said so right behind it: no round trip,
//!   and none stranded when its tab closes.
//! - Any replica of the account may answer for a commit of another, or of one
//!   that is gone.
//! - What a relay was told is in memory. Opened again, it asks again.
//! - A replica without [`crate::wire::FEATURE_HOLDS_UPLOADS`] is not asked,
//!   and its commits go up at once, as before.

use super::held::{LOOK_AGAIN, cell_lists, cell_lists_mut, inner_mut, is};
use super::*;
use crate::e2ee::{AppNames, E2eeHooks, UPLOAD_CELL_PREFIX, Upload};
use crate::storage::SqlConnection;
use crate::wire::FEATURE_HOLDS_UPLOADS;

/// How many commits one message asks about.
const ASKED_PER_MESSAGE: usize = 64;

/// On a relay: what its replicas said of the commits it holds.
#[derive(Default)]
pub(super) struct Replicas {
    said: HashMap<TxId, UploadVerdict>,
    /// The commits held, in order, as the replicas are told them.
    listed: Vec<TxId>,
    /// Advances when `listed` changes.
    version: u64,
}

impl Replicas {
    /// Commit `id` has its fate.
    pub(super) fn settle(&mut self, id: &TxId) {
        self.said.remove(id);
        let before = self.listed.len();
        self.listed.retain(|listed| listed != id);
        self.version += u64::from(self.listed.len() != before);
    }

    pub(super) fn said(&self, id: &TxId) -> Option<&UploadVerdict> {
        self.said.get(id)
    }

    /// Commit `id` is stored as its replica sealed it again.
    pub(super) fn stored(&mut self, id: TxId) {
        self.said.insert(id, UploadVerdict::Send);
    }

    /// The commits held now. Whether that changed.
    pub(super) fn list(&mut self, held: Vec<TxId>) -> bool {
        let changed = self.listed != held;
        if changed {
            self.listed = held;
            self.version += 1;
        }
        changed
    }
}

/// What a relay told one session of its held commits.
#[derive(Default)]
pub(super) struct HeldTold {
    version: u64,
    told: HashSet<TxId>,
    /// Those it wants whole.
    whole: Vec<TxId>,
    /// Those it wants refused.
    refuse: Vec<(TxId, Error)>,
}

#[derive(PartialEq)]
enum Refusable {
    Held,
    /// It was sent, or has its fate.
    Settled,
    /// Neither yet: this store has not looked at it, or not stored its
    /// refusal.
    Later,
}

/// On a replica: a commit its relay asks about.
pub(super) struct Asked {
    upload: AskedUpload,
    /// It was answered for good.
    answered: bool,
    held_for: HeldFor,
}

/// On a replica: a commit the app takes back, which its relay holds.
pub(super) struct Discard {
    id: TxId,
    error: WireError,
    sent: bool,
    /// Whether the relay still held it, once that said so.
    done: Rc<StdCell<Option<bool>>>,
}

impl Discard {
    fn unsent(&mut self) {
        self.sent = false;
    }

    pub(super) fn owed(&self) -> bool {
        !self.sent
    }
}

impl Client {
    /// What the relay is told to refuse: behind the commits themselves.
    pub(super) fn discards_to_send(&self) -> Vec<SyncMessage> {
        let mut discards = self.port.queues.discards.borrow_mut();
        discards
            .iter_mut()
            .filter(|discard| !discard.sent)
            .filter(|discard| self.sent.has(&discard.id) || !self.has_pending(&discard.id))
            .map(|discard| {
                discard.sent = true;
                SyncMessage::SettleUpload(SettledUpload {
                    id: discard.id,
                    verdict: UploadVerdict::Refused(discard.error.clone()),
                })
            })
            .collect()
    }

    fn has_pending(&self, id: &TxId) -> bool {
        self.pending
            .borrow()
            .iter()
            .any(|pending| pending.id == *id)
    }
}

/// Whether a relay asks about `ops` before it sends them: they write a
/// sealed cell, or a space's root.
pub(super) fn sealed(hooks: &dyn E2eeHooks, names: &AppNames<'_>, ops: &[WireOp]) -> bool {
    ops.iter().any(|op| {
        let table = op.write.table();
        matches!(op.write, WireWrite::Insert { .. }) && logical(table) == SPACES
            || cell_lists(&op.write)
                .into_iter()
                .flatten()
                .any(|(name, value)| {
                    names.sealed(hooks, table, name) && !matches!(value, Value::Nullable(None))
                })
    })
}

const SPACES: &str = "__e2ee_spaces";

fn logical(name: &str) -> &str {
    name.split('~').next().unwrap_or(name)
}

/// Whether the encryption runtime made this commit: a space's root alone.
fn root_alone(ops: &[WireOp]) -> bool {
    matches!(ops, [WireOp { write: WireWrite::Insert { table, .. }, .. }] if logical(table) == SPACES)
}

/// `ops` with the sealed cells `resealed` gives, its other cells as they
/// were. `None` if the two do not write the same rows.
pub(super) fn with_cells(
    hooks: &dyn E2eeHooks,
    names: &AppNames<'_>,
    ops: &[WireOp],
    resealed: &[WireOp],
) -> Option<Vec<WireOp>> {
    let mut out = ops.to_vec();
    if out.len() != resealed.len() {
        return None;
    }
    for (op, new) in out.iter_mut().zip(resealed) {
        let table = op.write.table().to_owned();
        if table != new.write.table() || op.write.row() != new.write.row() {
            return None;
        }
        let (old, new) = (cell_lists_mut(&mut op.write), cell_lists(&new.write));
        if old.len() != new.len() {
            return None;
        }
        for (old, new) in old.into_iter().zip(new) {
            for (name, value) in old {
                if names.sealed(hooks, &table, name) {
                    *value = new.get(name)?.clone();
                }
            }
        }
    }
    Some(out)
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Whether this store asks its replicas before it sends what they sealed.
    pub(super) fn asks_replicas(&self) -> bool {
        !self.non_durable.get()
            && self.client().is_some()
            && self
                .e2ee_hooks()
                .is_some_and(|hooks| hooks.relays_uploads())
    }

    /// Whether the relay this replica is linked to asks about its commits.
    fn relay_asks(&self) -> bool {
        self.non_durable.get()
            && self.client().is_some_and(|client| {
                client
                    .port
                    .transport
                    .borrow()
                    .as_ref()
                    .is_some_and(|transport| {
                        transport.borrow().features() & FEATURE_HOLDS_UPLOADS != 0
                    })
            })
    }

    /// Whether this replica sent commit `id` to its relay before. Only the
    /// relay knows whether it went on from there, and asks with that.
    fn sent_to_relay(&self, id: &TxId) -> bool {
        let client = self.client().expect("client");
        self.may_have_sent(&client, id)
    }

    /// `commits` with, behind each that may go up already, word of that. A
    /// replica holds none back itself: its relay does.
    pub(super) async fn vouch_uploads(
        &self,
        hooks: &dyn E2eeHooks,
        commits: &mut Vec<SyncMessage>,
    ) {
        if !self.relay_asks() {
            return;
        }
        let owner = self.owner();
        let mut go = Vec::with_capacity(commits.len());
        for commit in std::mem::take(commits) {
            let settled = match &commit {
                SyncMessage::Commit { id, ops, .. }
                    if sealed(hooks, &AppNames(&owner), ops)
                        && !self.sent_to_relay(id)
                        && matches!(
                            self.upload_verdict(hooks, id, ops).await,
                            Ok(Upload::Send)
                        ) =>
                {
                    Some(*id)
                }
                _ => None,
            };
            go.push(commit);
            go.extend(settled.map(|id| {
                SyncMessage::SettleUpload(SettledUpload {
                    id,
                    verdict: UploadVerdict::Send,
                })
            }));
        }
        *commits = go;
    }

    /// This replica is linked to its relay anew: what that asked and was
    /// told may be lost.
    pub(super) fn new_relay(&self) {
        let client = self.client().expect("client");
        let queues = &client.port.queues;
        self.forget_asked(&mut queues.asked.borrow_mut(), |_| true);
        let mut discards = queues.discards.borrow_mut();
        discards.iter_mut().for_each(Discard::unsent);
    }

    fn forget_asked(&self, asked: &mut Vec<Asked>, gone: impl Fn(&Asked) -> bool) {
        for asked in asked.extract_if(.., |asked| gone(asked)) {
            if let Some(hooks) = self.e2ee_hooks() {
                hooks.asked_no_longer(&asked.upload.ops);
            }
        }
    }

    /// The relay told which commits it holds.
    pub(super) fn receive_held(&self, told: HeldUploads) {
        let client = self.client().expect("client");
        let queues = &client.port.queues;
        let mut asked = queues.asked.borrow_mut();
        self.forget_asked(&mut asked, |asked| told.gone.contains(&asked.upload.id));
        let mut discards = queues.discards.borrow_mut();
        for (id, in_time) in told.refused {
            discards.retain(|discard| {
                if discard.id == id {
                    discard.done.set(Some(in_time));
                }
                discard.id != id
            });
        }
        for upload in told.held {
            let new = Asked {
                answered: false,
                held_for: HeldFor::Dependent,
                upload,
            };
            match asked
                .iter_mut()
                .find(|asked| asked.upload.id == new.upload.id)
            {
                Some(asked) => *asked = new,
                None => asked.push(new),
            }
        }
        queues.asked_again.set(!asked.is_empty());
    }

    /// Answers the relay, for the commits this replica can now decide. One
    /// it fails to seal again is looked at again soon.
    pub(super) fn answer_relay(&self) -> Vec<SyncMessage> {
        let client = self.client().expect("client");
        let queues = &client.port.queues;
        if !queues.asked_again.replace(false) {
            return Vec::new();
        }
        let Some(hooks) = self.e2ee_hooks() else {
            return Vec::new();
        };
        let owner = self.owner();
        let names = AppNames(&owner);
        let mut answers = Vec::new();
        let discards = queues.discards.borrow();
        for asked in queues
            .asked
            .borrow_mut()
            .iter_mut()
            .filter(|asked| !asked.answered)
            .filter(|asked| discards.iter().all(|discard| discard.id != asked.upload.id))
        {
            let AskedUpload {
                id,
                ops,
                whole,
                may_have_gone,
            } = &mut asked.upload;
            let verdict = match hooks.upload(ops, &names, *may_have_gone) {
                Upload::Send => UploadVerdict::Send,
                Upload::Wait(space) => {
                    asked.held_for = HeldFor::Key(space);
                    continue;
                }
                Upload::WaitForUnknownKey => {
                    asked.held_for = HeldFor::UnknownKey;
                    continue;
                }
                Upload::Refuse(error) => UploadVerdict::Refused(wire_error(&error)),
                Upload::Reseal(space) => {
                    asked.held_for = HeldFor::Key(space);
                    if !*whole {
                        UploadVerdict::Whole
                    } else {
                        let mut sealed = ops.clone();
                        match hooks.reseal(&mut sealed, &names) {
                            Ok(true) => {}
                            Ok(false) => continue,
                            Err(_) => {
                                let at = Instant::now() + LOOK_AGAIN;
                                queues.look_again.set(Some(at));
                                self.wakes.wake_at(at);
                                continue;
                            }
                        }
                        UploadVerdict::Resealed(sealed)
                    }
                }
            };
            asked.answered = !matches!(verdict, UploadVerdict::Whole);
            if asked.answered {
                asked.held_for = HeldFor::Dependent;
                queues.held_sent.set(queues.held_sent.get() + 1);
            }
            answers.push(SyncMessage::SettleUpload(SettledUpload {
                id: *id,
                verdict,
            }));
        }
        answers
    }

    /// Session `index` says what becomes of a commit this relay holds, or
    /// was just sent.
    pub(super) fn replica_says(&self, index: usize, said: SettledUpload) {
        let SettledUpload { id, verdict } = said;
        if !self.asks_replicas() || self.sessions.borrow()[index].identity != self.identity.author {
            return;
        }
        match verdict {
            UploadVerdict::Whole => {
                let session = &mut self.sessions.borrow_mut()[index].held_told;
                if session.told.contains(&id) {
                    session.whole.push(id);
                }
            }
            UploadVerdict::Refused(error) => {
                let session = &mut self.sessions.borrow_mut()[index].held_told;
                session.refuse.retain(|(refused, _)| *refused != id);
                session.refuse.push((id, from_wire_error(error)));
            }
            verdict => {
                let client = self.client().expect("client");
                // The newest first: it follows its commit.
                if !client.pending.borrow().iter().rev().any(|p| p.id == id) {
                    return;
                }
                let queues = &client.port.queues;
                queues.replicas.borrow_mut().said.insert(id, verdict);
                queues.recheck_held();
            }
        }
    }

    /// Session `index` sent commit `id`. One of a replica that cannot say
    /// what becomes of it goes up as it is.
    pub(super) fn relayed_unasked(&self, id: TxId) {
        if self.asks_replicas() {
            let client = self.client().expect("client");
            let mut replicas = client.port.queues.replicas.borrow_mut();
            replicas.said.insert(id, UploadVerdict::Send);
        }
    }

    /// Whether session `index`, over a link with `features`, is owed word of
    /// the held commits.
    pub(super) fn held_owed(&self, index: usize, features: crate::wire::WireFeatures) -> bool {
        if !self.asks_replicas() {
            return false;
        }
        let client = self.client().expect("client");
        let replicas = client.port.queues.replicas.borrow();
        let sessions = self.sessions.borrow();
        let session = &sessions[index];
        if !session.open || session.welcome_owed || session.known_catalogue.is_none() {
            return false;
        }
        if features & FEATURE_HOLDS_UPLOADS == 0 {
            return !replicas.listed.is_empty();
        }
        session.identity == self.identity.author
            && (session.held_told.version != replicas.version
                || !session.held_told.whole.is_empty()
                || session
                    .held_told
                    .refuse
                    .iter()
                    .any(|(id, _)| self.refusable(id) != Refusable::Later))
    }

    /// What this relay can do now about commit `id`, which a replica wants
    /// refused.
    fn refusable(&self, id: &TxId) -> Refusable {
        let client = self.client().expect("client");
        let queues = &client.port.queues;
        let held = || queues.held.borrow().iter().any(|(held, _)| is(held, *id));
        // Held, and looked at again by the next send: offline, there is none.
        let rechecked = || {
            queues.rechecked.borrow().contains_key(id)
                && queues.unsent.borrow().iter().any(|commit| is(commit, *id))
        };
        if self.may_have_sent(&client, id) {
            Refusable::Settled
        } else if held() || rechecked() {
            Refusable::Held
        } else if !client.has_pending(id) {
            Refusable::Settled
        } else {
            Refusable::Later
        }
    }

    /// Refuses what session `index` wants refused. Those that are, and those
    /// it is too late for.
    async fn refuse_asked(&self, index: usize) -> Result<Vec<(TxId, bool)>, Error> {
        let refuse = std::mem::take(&mut self.sessions.borrow_mut()[index].held_told.refuse);
        let mut settled = Vec::new();
        let mut later = Vec::new();
        for (id, error) in refuse {
            match self.refusable(&id) {
                Refusable::Settled => {
                    let fate = self.settled(*id.node.as_bytes(), id.time.0).await?;
                    settled.push((id, matches!(fate, Some(None))));
                    continue;
                }
                Refusable::Held => {
                    self.take_back(id, &error);
                    self.wakes.wake_now();
                }
                Refusable::Later => {}
            }
            later.push((id, error));
        }
        self.sessions.borrow_mut()[index]
            .held_told
            .refuse
            .extend(later);
        Ok(settled)
    }

    /// The replicas left are of earlier versions, which cannot answer: what
    /// this relay holds goes up as those would have sent it.
    pub(super) fn send_unasked(&self) {
        let client = self.client().expect("client");
        let queues = &client.port.queues;
        {
            let mut replicas = queues.replicas.borrow_mut();
            for id in replicas.listed.clone() {
                replicas.said.entry(id).or_insert(UploadVerdict::Send);
            }
            replicas.list(Vec::new());
        }
        if queues.recheck_held() {
            self.wakes.wake_now();
        }
    }

    /// What session `index` is owed of the held commits.
    pub(super) async fn tell_held(&self, index: usize) -> Result<Vec<SyncMessage>, Error> {
        let refused = self.refuse_asked(index).await?;
        let (gone, new) = {
            let client = self.client().expect("client");
            let replicas = client.port.queues.replicas.borrow();
            let session = &mut self.sessions.borrow_mut()[index].held_told;
            session.version = replicas.version;
            let whole = std::mem::take(&mut session.whole);
            let gone: Vec<TxId> = session
                .told
                .iter()
                .filter(|told| !replicas.listed.contains(told))
                .copied()
                .collect();
            for id in &gone {
                session.told.remove(id);
            }
            let new: Vec<(TxId, u64, bool)> = replicas
                .listed
                .iter()
                .filter_map(|id| {
                    let whole = whole.contains(id);
                    (session.told.insert(*id) || whole).then_some((
                        *id,
                        client.local_tx(id)?,
                        whole,
                    ))
                })
                .collect();
            (gone, new)
        };
        let mut messages = Vec::new();
        let mut next = HeldUploads {
            held: Vec::new(),
            gone,
            refused,
        };
        for (id, tx, whole) in new {
            let SyncMessage::Commit { mut ops, .. } = pending::read(&self.conn, tx).await? else {
                continue;
            };
            self.load_sealed(&mut ops, (!whole).then_some(UPLOAD_CELL_PREFIX))
                .await?;
            let may_have_gone = {
                let client = self.client().expect("client");
                self.may_have_sent(&client, &id)
            };
            next.held.push(AskedUpload {
                id,
                ops,
                whole,
                may_have_gone,
            });
            if whole || next.held.len() == ASKED_PER_MESSAGE {
                messages.push(SyncMessage::HeldUploads(std::mem::take(&mut next)));
            }
        }
        if !next.held.is_empty() || !next.gone.is_empty() || !next.refused.is_empty() {
            messages.push(SyncMessage::HeldUploads(next));
        }
        Ok(messages)
    }

    /// Puts the bytes of `ops`' sealed cells inline, at most `limit` of each.
    pub(super) async fn load_sealed(
        &self,
        ops: &mut [WireOp],
        limit: Option<u64>,
    ) -> Result<(), Error> {
        let Some(hooks) = self.e2ee_hooks().cloned() else {
            return Ok(());
        };
        let owner = self.owner();
        let names = AppNames(&owner);
        for op in ops {
            let table = op.write.table().to_owned();
            for (column, value) in cell_lists_mut(&mut op.write).into_iter().flatten() {
                if !names.sealed(&*hooks, &table, column) {
                    continue;
                }
                let value = inner_mut(value);
                match (&mut *value, limit) {
                    (Value::Large(held), limit) => {
                        let range = 0..limit.map_or(held.byte_length, |n| n.min(held.byte_length));
                        let start = self
                            .chunks
                            .run_range(held, range.clone(), |inputs| {
                                jazz_types::large_values::byte_range_attempt(
                                    held,
                                    range.clone(),
                                    inputs,
                                )
                            })
                            .await?;
                        *value = Value::Bytes(start);
                    }
                    (Value::Bytes(bytes), Some(limit)) if bytes.len() as u64 > limit => {
                        *value = Value::Bytes(bytes[..limit as usize].to_vec());
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// The app's commits this replica's relay holds, oldest first.
    pub(super) fn asked_uploads(
        &self,
        queues: &UpstreamQueues,
        named: impl Fn(&str) -> String,
    ) -> Vec<HeldUpload> {
        let discards = queues.discards.borrow();
        queues
            .asked
            .borrow()
            .iter()
            .filter(|asked| !root_alone(&asked.upload.ops))
            .filter(|asked| discards.iter().all(|discard| discard.id != asked.upload.id))
            .map(|asked| HeldUpload {
                id: asked.upload.id,
                held_for: asked.held_for.clone(),
                rows: asked
                    .upload
                    .ops
                    .iter()
                    .map(|op| (named(op.write.table()), RowUuid::from_bytes(op.write.row())))
                    .collect(),
            })
            .collect()
    }

    fn is_pending(&self, id: &TxId) -> bool {
        let inner = self.inner.without_overlay();
        inner.client().is_some_and(|client| client.has_pending(id))
    }

    /// Has the relay refuse commit `id`, with `error`, and waits until it
    /// did, over however many of its restarts. Whether it still held it.
    pub(super) async fn discard_asked(&self, id: TxId, error: &Error) -> Result<bool, Error> {
        let done = {
            let inner = self.inner.without_overlay();
            let Some(client) = inner.client() else {
                return Ok(false);
            };
            let queues = &client.port.queues;
            let mut discards = queues.discards.borrow_mut();
            if let Some(discard) = discards.iter().find(|discard| discard.id == id) {
                discard.done.clone()
            } else {
                let asked = queues.asked.borrow();
                let mut asked = asked.iter().map(|asked| &asked.upload);
                if !asked.any(|asked| asked.id == id && !root_alone(&asked.ops)) {
                    return Ok(false);
                }
                let done = Rc::new(StdCell::new(None));
                discards.push(Discard {
                    id,
                    error: wire_error(error),
                    sent: false,
                    done: done.clone(),
                });
                done
            }
        };
        self.inner.wakes.wake_now();
        let settled = self.poll_operation(|| match done.get() {
            None => Poll::Pending,
            // Its rows are rolled back here too.
            Some(true) if self.is_pending(&id) => Poll::Pending,
            Some(in_time) => Poll::Ready(in_time),
        });
        Ok(settled.await)
    }
}
