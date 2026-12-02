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
use jazz::db::{Db, Error, OpeningHold, UnreadableRow, WaitingAnswer, WaitingReader, WaitingRun};
use jazz::e2ee::UnreadableCode;
use jazz::ids::RowUuid;
use web_time::Instant;

use crate::client::E2eeClient;
use crate::state::Missing;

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
    /// What the rows `left_out` lack.
    fn gather(client: &E2eeClient, left_out: &[UnreadableRow]) -> Self {
        let rows: BTreeSet<(&str, RowUuid)> = left_out
            .iter()
            .filter(|row| KEY_CODES.iter().any(|code| code.as_str() == row.code))
            .map(|row| (row.table.as_str(), row.id))
            .collect();
        if rows.is_empty() {
            return Self::default();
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
        Self { keys, settling }
    }

    fn is_empty(&self) -> bool {
        self.keys.is_empty() && self.settling.is_empty()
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
        let (ours, ()) = futures::join!(client.establish_keys(db, self.keys), settled);
        ours || waited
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

impl WaitingReads {
    fn upgrade(&self) -> Option<(Rc<E2eeClient>, Rc<Db>)> {
        Some((self.client.upgrade()?, self.db.upgrade()?))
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
            let answer = run(false).await?;
            let Some((client, db)) = self.upgrade() else {
                return Ok(answer);
            };
            let deadline = Some(bounded(deadline));
            if !db.may_keep_waiting(deadline) {
                return Ok(answer);
            }
            let lacking = Lacking::gather(&client, &answer.1);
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
            run(true).await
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
    Establishing(Rc<Db>, LocalBoxFuture<'static, bool>),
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
            if !db.may_keep_waiting(self.deadline) {
                return false;
            }
            let lacking = Lacking::gather(&client, unreadable);
            if lacking.is_empty() {
                return false;
            }
            let on = Rc::clone(&db);
            let establish = Box::pin(async move { lacking.establish(&client, &on).await });
            self.state = HoldState::Establishing(db, establish);
        }
        let HoldState::Establishing(db, establish) = &mut self.state else {
            return false;
        };
        // Polled each time the host tries the stream (after every tick),
        // like the opening's own wait for the server.
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        if establish.as_mut().poll(&mut cx).is_pending() {
            tick_if_owed(db, self.reads.wake.as_ref());
            if db.may_keep_waiting(self.deadline) {
                return true;
            }
        }
        self.state = HoldState::Over;
        false
    }
}
