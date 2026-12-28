//! Reads that wait for the server (`SPEC/E2EE_CORE_HOOKS.md`, "Waiting
//! reads"): the runtime's [`WaitingReader`], which the binding entry points
//! run such a read through. Between the read's runs it establishes what the
//! first run left out and the device could still read (the keys of its
//! rows), bounded by the read's own deadline, then runs it once more (a
//! one-shot read) or lets its opening list the result as it is then (a
//! subscription). Whatever it brought is held durably (a key is stored as a
//! held key), so the same read answers the same offline and after a
//! restart. Every other read never comes here.

use std::collections::BTreeSet;
use std::future::{Future, poll_fn};
use std::rc::{Rc, Weak};
use std::task::Poll;
use std::time::Duration;

use futures::future::LocalBoxFuture;
use jazz::db::{
    Db, Error, HeldFor, OpeningHold, UnreadableRow, WaitingAnswer, WaitingReader, WaitingRun,
};
use jazz::e2ee::UnreadableCode;
use jazz::ids::RowUuid;
use jazz::tx::TxId;
use jazz_e2ee::protocol::records::space::SpaceAddress;
use web_time::Instant;

use crate::client::E2eeClient;
use crate::state::{Missing, Shared};

/// What a waiting read's run left out that waiting may still bring, by
/// kind: each kind is gathered from the rows the run left out by their
/// codes, and all are established together under the read's one deadline.
#[derive(Default)]
pub(crate) struct Lacking {
    /// Rows left out for a key this device does not hold
    /// (`key-pending`, `key-unavailable`, `space-pending`): the entries
    /// their run queued for the runtime, taken off its queue.
    keys: Vec<Missing>,
    /// The same, for rows whose entries a settle already in flight took
    /// (the runtime loop's): the read waits for that settle to end.
    settling: Vec<Missing>,
    /// Rows left out `merge-pending` while the inputs their run asked the
    /// upstream for are on the way: the read waits for the next answers
    /// after this many (`Db::merge_answers_received`).
    merges: Option<u64>,
}

/// The longest a read with no deadline of its own (a `Remote` read, or such
/// a subscription's opening) waits between its runs for what it left out:
/// as long as the runtime lets one of its own background steps run
/// (`BACKGROUND_STEP_LIMIT`). A key fetch that takes longer (a private
/// store that stalls, a fetch that never answers) must not hold the read
/// forever: it answers then, with the rest named.
pub const REMOTE_WAIT_LIMIT: Duration = Duration::from_secs(15);

/// The deadline a waiting read waits by: its own, or, without one,
/// [`REMOTE_WAIT_LIMIT`] from now.
fn bounded(deadline: Option<Instant>) -> Instant {
    deadline.unwrap_or_else(|| Instant::now() + REMOTE_WAIT_LIMIT)
}

/// The codes of rows left out for want of a key (protocol §4.3).
const KEY_CODES: [UnreadableCode; 3] = [
    UnreadableCode::KeyPending,
    UnreadableCode::KeyUnavailable,
    UnreadableCode::SpacePending,
];

impl Lacking {
    /// What the rows `left_out` lack: their keys only on a read's first
    /// wait (`keys`), their merge inputs on every wait.
    fn gather(client: &E2eeClient, db: &Db, left_out: &[UnreadableRow], keys: bool) -> Self {
        let merges = (left_out
            .iter()
            .any(|row| row.code == UnreadableCode::MergePending.as_str())
            && db.awaits_merge_answers())
        .then(|| db.merge_answers_received());
        if !keys {
            return Self {
                merges,
                ..Self::default()
            };
        }
        let rows: BTreeSet<(&str, RowUuid)> = left_out
            .iter()
            .filter(|row| KEY_CODES.iter().any(|code| code.as_str() == row.code))
            .map(|row| (row.table.as_str(), row.id))
            .collect();
        if rows.is_empty() {
            return Self {
                merges,
                ..Self::default()
            };
        }
        let ours = |entry: &Missing| rows.contains(&(entry.table.as_str(), entry.id));
        // The entries the run queued, taken to settle here; those a settle
        // in flight already took are waited for instead.
        let keys: Vec<Missing> = {
            let mut queue = client.shared.missing.borrow_mut();
            let (keys, kept): (std::collections::VecDeque<_>, _) =
                queue.drain(..).partition(|entry| ours(entry));
            *queue = kept;
            keys.into()
        };
        let settling = client
            .shared
            .settling
            .borrow()
            .iter()
            .filter(|entry| ours(entry))
            .cloned()
            .collect();
        Self {
            keys,
            settling,
            merges,
        }
    }

    fn is_empty(&self) -> bool {
        self.keys.is_empty() && self.settling.is_empty() && self.merges.is_none()
    }

    /// Establish every kind together: whether anything may read
    /// differently now. Dropped part-way, what was taken goes back.
    async fn establish(self, client: &E2eeClient, db: &Db) -> bool {
        let waited = !self.settling.is_empty();
        let settled = poll_fn(|_| {
            let settling = client.shared.settling.borrow();
            if self.settling.iter().any(|entry| settling.contains(entry)) {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        });
        // Merge answers: the next ones to arrive, kept in the private
        // store before the read runs again, so the same read answers the
        // same offline and after a restart.
        let merges = self.merges;
        let answered = async {
            let Some(seen) = merges else {
                return false;
            };
            poll_fn(|_| {
                if db.merge_answers_received() == seen {
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            // Kept as the runtime keeps them after its own pass; a save
            // that fails leaves them in memory for its next one.
            let _ = client.keep_merge_annotations().await;
            true
        };
        let (ours, (), answered) =
            futures::join!(client.establish_keys(db, self.keys), settled, answered);
        ours || waited || answered
    }
}

/// A waiting read in flight, counted in `Shared::waiting_reads` while it
/// lives: the session's background pass yields to it, so its key fetch
/// and its runs do not queue behind a step's reads, nor fetch a space a
/// step is fetching too. The last one to end asks the host for a tick, so
/// a step held back runs at the next turn.
struct InFlight {
    shared: Rc<Shared>,
    wake: Option<Rc<dyn Fn()>>,
}

impl InFlight {
    fn start(client: &E2eeClient, wake: Option<Rc<dyn Fn()>>) -> Self {
        let count = &client.shared.waiting_reads;
        count.set(count.get() + 1);
        Self {
            shared: Rc::clone(&client.shared),
            wake,
        }
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        let count = &self.shared.waiting_reads;
        count.set(count.get() - 1);
        if count.get() == 0
            && let Some(wake) = &self.wake
        {
            wake();
        }
    }
}

/// The runtime's [`WaitingReader`] (see [`E2eeClient::waiting_reader`]).
struct WaitingReads {
    client: Weak<E2eeClient>,
    db: Weak<Db>,
    /// Asks the host for a tick: an acquisition's read waits for the next
    /// send.
    wake: Option<Rc<dyn Fn()>>,
}

impl E2eeClient {
    /// What a binding entry point runs reads that wait for the server
    /// through (`Binding::set_waiting_reader`,
    /// `EncryptionRuntime::waiting_reader`): it acquires the keys a read
    /// left out on `db` within the read's deadline. `wake` asks the host
    /// for a tick.
    pub fn waiting_reader(
        self: &Rc<Self>,
        db: &Rc<Db>,
        wake: Option<Rc<dyn Fn()>>,
    ) -> Rc<dyn WaitingReader> {
        Rc::new(WaitingReads {
            client: Rc::downgrade(self),
            db: Rc::downgrade(db),
            wake,
        })
    }
}

impl Shared {
    /// The app's writes held back while their space's key is settling.
    fn settling_writes(&self, db: &Db) -> BTreeSet<TxId> {
        let uploads = self.uploads.borrow();
        db.held_uploads()
            .into_iter()
            .filter(|write| match &write.held_for {
                HeldFor::Key(space) => uploads.settling(&SpaceAddress {
                    scope_id: space.scope_id.clone(),
                    identifier: space.identifier.clone(),
                }),
                HeldFor::UnknownKey => uploads.unsought,
                HeldFor::Dependent | HeldFor::Replica => false,
            })
            .map(|write| write.id)
            .collect()
    }
}

impl WaitingReads {
    fn upgrade(&self) -> Option<(Rc<E2eeClient>, Rc<Db>)> {
        Some((self.client.upgrade()?, self.db.upgrade()?))
    }

    /// Waits while writes made before are held back until the authority
    /// answers for their space's key (protocol §5.4), so a read that runs
    /// after this sees them, as it sees every earlier write. Not for one that
    /// waits for another member, and for each write in one read at most.
    async fn await_uploads(&self, client: &E2eeClient, db: &Db) {
        let shared = &client.shared;
        let mut writes = shared.settling_writes(db);
        writes.retain(|id| !shared.outwaited.borrow().contains(id));
        let deadline = Some(bounded(None));
        poll_fn(|_| {
            if writes.is_empty() {
                return Poll::Ready(());
            }
            let settling = shared.settling_writes(db);
            writes.retain(|id| settling.contains(id));
            tick_if_owed(db, self.wake.as_ref());
            if writes.is_empty() {
                Poll::Ready(())
            } else if db.may_keep_waiting(deadline) {
                Poll::Pending
            } else {
                shared.outwaited.borrow_mut().append(&mut writes);
                Poll::Ready(())
            }
        })
        .await;
    }
}

/// Asks for a tick when `db` holds a request for the next send.
fn tick_if_owed(db: &Db, wake: Option<&Rc<dyn Fn()>>) {
    if let Some(wake) = wake
        && (db.owes_requests_sent() || db.owes_chunk_requests())
    {
        wake();
    }
}

impl WaitingReader for WaitingReads {
    fn read<'a>(
        &'a self,
        deadline: Option<Instant>,
        run: &'a WaitingRun<'a>,
    ) -> LocalBoxFuture<'a, Result<WaitingAnswer, Error>> {
        Box::pin(async move {
            let in_flight = || {
                let client = self.client.upgrade()?;
                Some(InFlight::start(&client, self.wake.clone()))
            };
            let mut counted = in_flight();
            // Only a `Remote` read has no deadline, and only it leaves out what
            // this device has not sent.
            let sent = match (deadline, self.upgrade()) {
                (None, Some((_, db))) => Some(db.held_uploads_sent()),
                _ => None,
            };
            let mut answer = run(false).await?;
            let Some((client, db)) = self.upgrade() else {
                return Ok(answer);
            };
            if let Some(sent) = sent {
                // The background pass is what settles their keys.
                drop(counted.take());
                self.await_uploads(&client, &db).await;
                counted = in_flight();
                if db.held_uploads_sent() != sent {
                    answer = run(true).await?;
                }
            }
            let _counted = counted;
            let deadline = Some(bounded(deadline));
            // Keys are acquired on the first wait; merge inputs on each,
            // since a derivation's inputs are found a mark at a time (a
            // pending input names the marks below it only once it is here).
            let mut first = true;
            loop {
                if !db.may_keep_waiting(deadline) {
                    return Ok(answer);
                }
                let lacking = Lacking::gather(&client, &db, &answer.1, first);
                first = false;
                if lacking.is_empty() {
                    return Ok(answer);
                }
                let mut establish = std::pin::pin!(lacking.establish(&client, &db));
                let changed = poll_fn(|cx| {
                    if let Poll::Ready(changed) = establish.as_mut().poll(cx) {
                        return Poll::Ready(changed);
                    }
                    tick_if_owed(&db, self.wake.as_ref());
                    if db.may_keep_waiting(deadline) {
                        Poll::Pending
                    } else {
                        // Cut at its deadline: a key may have arrived on the way.
                        Poll::Ready(true)
                    }
                })
                .await;
                if !changed {
                    return Ok(answer);
                }
                answer = run(true).await?;
            }
        })
    }

    fn hold_opening(&self, deadline: Option<Instant>) -> Box<dyn OpeningHold> {
        Box::new(Hold {
            reads: WaitingReads {
                client: self.client.clone(),
                db: self.db.clone(),
                wake: self.wake.clone(),
            },
            deadline,
            state: HoldState::Unstarted,
        })
    }
}

/// A waiting subscription's opening, held while what it left out is
/// established: the opening then lists the result as it is, the rows
/// that arrived meanwhile included.
struct Hold {
    reads: WaitingReads,
    deadline: Option<Instant>,
    state: HoldState,
}

enum HoldState {
    Unstarted,
    Establishing {
        db: Rc<Db>,
        establish: LocalBoxFuture<'static, bool>,
        /// Held while it establishes, so the background pass yields.
        _in_flight: InFlight,
    },
    Over,
}

impl OpeningHold for Hold {
    fn holds(&mut self, unreadable: &[UnreadableRow]) -> bool {
        if matches!(self.state, HoldState::Unstarted) {
            self.state = HoldState::Over;
            let Some((client, db)) = self.reads.upgrade() else {
                return false;
            };
            // Bounded from when the opening is ready, its server wait over.
            self.deadline = Some(bounded(self.deadline));
            if !self.establish(client, db, unreadable, true) {
                return false;
            }
        }
        loop {
            let HoldState::Establishing { db, establish, .. } = &mut self.state else {
                return false;
            };
            // Polled each time the host tries the stream (after every tick),
            // like the opening's own wait for the server.
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            match establish.as_mut().poll(&mut cx) {
                Poll::Pending => {
                    tick_if_owed(db, self.reads.wake.as_ref());
                    if db.may_keep_waiting(self.deadline) {
                        return true;
                    }
                    self.state = HoldState::Over;
                    return false;
                }
                // Established: merge inputs found a mark at a time may
                // leave rows `merge-pending` still, whose next inputs the
                // live read just asked for.
                Poll::Ready(_) => {
                    let db = Rc::clone(db);
                    self.state = HoldState::Over;
                    let Some(client) = self.reads.client.upgrade() else {
                        return false;
                    };
                    if !self.establish(client, db, unreadable, false) {
                        return false;
                    }
                }
            }
        }
    }
}

impl Hold {
    /// Start establishing what `unreadable` lacks (its keys too on the
    /// first wait): whether there is anything to wait for.
    fn establish(
        &mut self,
        client: Rc<E2eeClient>,
        db: Rc<Db>,
        unreadable: &[UnreadableRow],
        keys: bool,
    ) -> bool {
        if !db.may_keep_waiting(self.deadline) {
            return false;
        }
        let lacking = Lacking::gather(&client, &db, unreadable, keys);
        if lacking.is_empty() {
            return false;
        }
        let on = Rc::clone(&db);
        let in_flight = InFlight::start(&client, self.reads.wake.clone());
        let establish = Box::pin(async move { lacking.establish(&client, &on).await });
        self.state = HoldState::Establishing {
            db,
            establish,
            _in_flight: in_flight,
        };
        true
    }
}
