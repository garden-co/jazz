//! The users a trusted client acts for ([`crate::Jazz::for_user`]): each has a
//! store of their own, in memory, and a connection of their own that the
//! server admits as that user. TypeScript's `backend/user-connections.ts`.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt as _;
use futures_util::future::LocalBoxFuture;
use jazz::db::{UploadRefusal, UploadStatus};
use jazz::link::LinkPhase;
use jazz::tools::{
    ConnectionTurn, DurabilityTier, JazzClient, JazzError, MutationError, ReadGuard, Session,
    TransactionId, UserConnectionLimit, UserConnectionLimitKind, WritesElsewhere,
};
use tokio::sync::{Notify, OnceCell, oneshot, watch};
use tokio::time::Instant;

use crate::error::{Error, Result};
use crate::handle::DEFAULT_FIRST_LOAD_REMOTE_WAIT;

/// How a trusted client keeps the connections of the users it acts for
/// (`for_user`): [`crate::Config::user_connections`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct UserConnections {
    /// How long a user's connection stays open after its last use (default
    /// 30 s). One with a subscription, an open transaction or a write the
    /// server hasn't answered is in use, and stays open.
    pub idle: Duration,
    /// How many users' connections this client keeps open at most (default
    /// 256). At the limit, the one unused for longest closes for the next
    /// user. Each holds a store in memory and counts toward the connections
    /// the server accepts (1,024 in all): lower it when more than a few
    /// processes act for users of one app.
    pub max: usize,
    /// How many of them one user may have at most (default 16). A user has
    /// more than one only when `for_user` is called with different claims.
    pub max_per_user: usize,
    /// How long a read waits for a connection when every one is in use
    /// (default 5 s), before it fails with [`Error::UserConnectionLimit`].
    /// Also how long a read waits for the server to answer what the client
    /// and its other users wrote before it; then it goes ahead.
    pub wait: Duration,
}

impl Default for UserConnections {
    fn default() -> Self {
        Self {
            idle: Duration::from_secs(30),
            max: 256,
            max_per_user: 16,
            wait: Duration::from_secs(5),
        }
    }
}

impl UserConnections {
    /// Sets [`UserConnections::idle`].
    pub fn idle(mut self, idle: Duration) -> Self {
        self.idle = idle;
        self
    }

    /// Sets [`UserConnections::max`].
    pub fn max(mut self, max: usize) -> Self {
        self.max = max;
        self
    }

    /// Sets [`UserConnections::max_per_user`].
    pub fn max_per_user(mut self, max: usize) -> Self {
        self.max_per_user = max;
        self
    }

    /// Sets [`UserConnections::wait`].
    pub fn wait(mut self, wait: Duration) -> Self {
        self.wait = wait;
        self
    }

    pub(crate) fn check(&self) -> Result<()> {
        if self.max == 0 || self.max_per_user == 0 {
            return Err(Error::Config(
                "UserConnections::max and max_per_user must be at least 1".into(),
            ));
        }
        Ok(())
    }
}

/// The work a connection carries that is hardest to interrupt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Carries {
    Nothing,
    /// One-shot reads.
    Reads,
    Subscriptions,
    /// Uploads and open transactions.
    Writes,
}

/// One user's store and connection, as [`Pool`] handles it.
pub(crate) trait Connection: 'static {
    /// Whose it is, for the limit per user.
    fn user(&self) -> &str;
    /// Whether anything uses its store now, work that waits for a place
    /// included.
    fn in_use(&self) -> bool;
    /// What its connection carries, one-shot reads aside: the pool counts
    /// those.
    fn carries(&self) -> Carries;
    /// It may connect now.
    fn connect(&self);
    /// Give the place up and keep the store: work that waits goes on once
    /// it connects again.
    fn disconnect(&self);
    /// Close the connection and drop the store.
    fn close(self: Rc<Self>) -> LocalBoxFuture<'static, ()>;
}

/// How often a waiting read checks whether a connection came free.
const QUEUE_CHECK: Duration = Duration::from_millis(20);

type Granted = std::result::Result<ReadGuard, JazzError>;

/// Counts a one-shot read (or an opening subscription) of a connection.
struct Reading(Rc<Cell<usize>>);

impl Reading {
    fn guard(reads: &Rc<Cell<usize>>) -> ReadGuard {
        reads.set(reads.get() + 1);
        Box::new(Self(Rc::clone(reads)))
    }
}

impl Drop for Reading {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

struct Store<C> {
    connection: Rc<C>,
    /// When it was last in use.
    used: Instant,
    /// The one-shot reads its connection carries.
    reads: Rc<Cell<usize>>,
}

struct Queued {
    id: u64,
    waiters: Vec<(u64, oneshot::Sender<Granted>)>,
    /// Work that waits without a time limit (a write).
    pinned: bool,
    since: Instant,
}

struct State<C> {
    /// Open stores, connected or not.
    stores: BTreeMap<u64, Store<C>>,
    /// Those granted a place.
    open: BTreeSet<u64>,
    /// Of those, the ones that hand their place over once their reads end.
    yielding: BTreeSet<u64>,
    /// Closing, with whose they are: a place is free only once the
    /// connection is gone.
    closing: HashMap<u64, String>,
    queue: VecDeque<Queued>,
    next: u64,
    stopped: bool,
    draining: bool,
    /// The client left the server: nothing connects, or waits to.
    offline: bool,
}

/// The connections of the users one trusted client acts for. Each is granted
/// a place before it connects, and holds it until it closed. With no place
/// free, the least recently used one that nothing uses closes; otherwise the
/// next waits its turn. The queue is first come, first served, except that a
/// user at their own limit never holds up another.
///
/// Reads that overlap without a pause would keep a connection in use for
/// good. So once the first in the queue has waited half of `wait`, the least recently
/// used connection that carries only one-shot reads finishes those, hands its
/// place over and queues for its next reads.
pub(crate) struct Pool<C: Connection> {
    options: UserConnections,
    state: RefCell<State<C>>,
    /// Wakes the pool's own look at its connections ([`Pool::run`]).
    changed: Notify,
}

impl<C: Connection> Pool<C> {
    pub(crate) fn new(options: UserConnections) -> Rc<Self> {
        let pool = Rc::new(Self {
            options,
            state: RefCell::new(State {
                stores: BTreeMap::new(),
                open: BTreeSet::new(),
                yielding: BTreeSet::new(),
                closing: HashMap::new(),
                queue: VecDeque::new(),
                next: 0,
                stopped: false,
                draining: false,
                offline: false,
            }),
            changed: Notify::new(),
        });
        tokio::task::spawn_local(Self::run(Rc::downgrade(&pool)));
        pool
    }

    /// Closes what is idle and serves the queue, until the pool stops or is
    /// gone. Often while one waits.
    async fn run(pool: Weak<Self>) {
        let mut looked = Instant::now();
        loop {
            let Some(this) = pool.upgrade() else { return };
            let delay = {
                let state = this.state.borrow();
                if state.stopped {
                    return;
                }
                if !state.queue.is_empty() {
                    QUEUE_CHECK
                } else {
                    (this.options.idle / 10).clamp(Duration::from_millis(1), Duration::from_secs(1))
                }
            };
            tokio::select! {
                () = tokio::time::sleep_until(looked + delay) => {}
                // Sooner, maybe, but never later.
                () = this.changed.notified() => continue,
            }
            looked = Instant::now();
            this.look();
        }
    }

    fn look(self: &Rc<Self>) {
        let now = Instant::now();
        let mut idle = Vec::new();
        {
            let mut state = self.state.borrow_mut();
            if state.stopped {
                return;
            }
            let queued: BTreeSet<u64> = state.queue.iter().map(|queued| queued.id).collect();
            for (id, store) in &mut state.stores {
                if store.connection.in_use() || queued.contains(id) {
                    store.used = now;
                } else if now.duration_since(store.used) >= self.options.idle {
                    idle.push(*id);
                }
            }
            for id in idle {
                self.close(&mut state, id);
            }
        }
        self.serve();
    }

    /// An id for a connection about to open.
    pub(crate) fn reserve(&self) -> u64 {
        let mut state = self.state.borrow_mut();
        state.next += 1;
        state.next
    }

    /// Takes in a connection whose store just opened.
    pub(crate) fn add(&self, id: u64, connection: Rc<C>) {
        self.state.borrow_mut().stores.insert(
            id,
            Store {
                connection,
                used: Instant::now(),
                reads: Rc::default(),
            },
        );
        self.changed.notify_one();
    }

    /// Its store is in use now: its idle time starts over.
    pub(crate) fn touch(&self, id: u64) {
        if let Some(store) = self.state.borrow_mut().stores.get_mut(&id) {
            store.used = Instant::now();
        }
    }

    /// Every open store.
    pub(crate) fn connections(&self) -> Vec<Rc<C>> {
        let state = self.state.borrow();
        state
            .stores
            .values()
            .map(|store| Rc::clone(&store.connection))
            .collect()
    }

    /// Every open store but `other`'s.
    fn others(&self, other: Option<u64>) -> Vec<Rc<C>> {
        let state = self.state.borrow();
        let others = state.stores.iter().filter(|(id, _)| Some(**id) != other);
        others
            .map(|(_, store)| Rc::clone(&store.connection))
            .collect()
    }

    pub(crate) fn any(&self) -> bool {
        !self.state.borrow().stores.is_empty()
    }

    /// How many are granted a place.
    pub(crate) fn size(&self) -> usize {
        self.state.borrow().open.len()
    }

    /// Lets `id` connect as soon as there is a place, without waiting for
    /// it. `keep`: it keeps its turn in the queue until then; otherwise it
    /// only takes a place that can be had now.
    pub(crate) fn request(self: &Rc<Self>, id: u64, keep: bool) {
        {
            let mut state = self.state.borrow_mut();
            if state.stopped || state.placed(id) || !state.stores.contains_key(&id) {
                return;
            }
            if state.offline && !keep {
                return;
            }
            let queued = state.enqueue(id);
            queued.pinned |= keep;
        }
        self.serve();
        if !keep {
            self.state.borrow_mut().leave_if_unwanted(id);
        }
    }

    /// A one-shot read's guard once `id` may connect: at once when it may
    /// already. Otherwise it fails with [`JazzError::UserConnectionLimit`]
    /// after [`UserConnections::wait`]; dropping it takes it out of the
    /// queue.
    pub(crate) fn admission(
        self: &Rc<Self>,
        id: u64,
    ) -> std::result::Result<ReadGuard, LocalBoxFuture<'static, Granted>> {
        let waiter;
        let mut granted;
        {
            let mut state = self.state.borrow_mut();
            let Some(store) = state.stores.get(&id) else {
                return Err(async { Err(JazzError::ChannelClosed) }.boxed_local());
            };
            // Offline, reads answer as they do without a connection.
            if state.placed(id) || state.offline {
                return Ok(Reading::guard(&store.reads));
            }
            if state.stopped {
                return Err(async { Err(JazzError::ChannelClosed) }.boxed_local());
            }
            state.next += 1;
            waiter = state.next;
            let (sender, receiver) = oneshot::channel();
            granted = receiver;
            state.enqueue(id).waiters.push((waiter, sender));
        }
        self.serve();
        if let Ok(granted) = granted.try_recv() {
            return granted.map_err(|error| async { Err(error) }.boxed_local());
        }
        let leaves = Leaves {
            pool: Rc::downgrade(self),
            id,
            waiter,
        };
        let pool = Rc::downgrade(self);
        let options = self.options;
        Err(async move {
            let leaves = leaves;
            let waited = tokio::time::timeout(options.wait, &mut granted).await;
            if let Ok(granted) = waited {
                return granted.unwrap_or(Err(JazzError::ChannelClosed));
            }
            let Some(pool) = pool.upgrade() else {
                return Err(JazzError::ChannelClosed);
            };
            // One may have come free since the pool last looked.
            pool.serve();
            if let Ok(granted) = granted.try_recv() {
                return granted;
            }
            let state = pool.state.borrow();
            let per_user = state.stores.get(&leaves.id).is_some_and(|store| {
                state.held(Some(store.connection.user())) >= options.max_per_user
            });
            let (limit, max) = match per_user {
                true => (UserConnectionLimitKind::PerUser, options.max_per_user),
                false => (UserConnectionLimitKind::Total, options.max),
            };
            Err(UserConnectionLimit::new(limit, max, options.wait).into())
        }
        .boxed_local())
    }

    /// The client shuts down once every write uploaded: from here on writes
    /// in the queue go before subscriptions, which no longer keep a place
    /// from them.
    pub(crate) fn drain(self: &Rc<Self>) {
        self.state.borrow_mut().draining = true;
        self.serve();
    }

    /// Leaves the server with every connection, or lets them back.
    pub(crate) fn set_offline(self: &Rc<Self>, offline: bool) {
        {
            let state = &mut *self.state.borrow_mut();
            if std::mem::replace(&mut state.offline, offline) == offline {
                return;
            }
            if offline {
                for (id, store) in &state.stores {
                    if state.open.contains(id) {
                        store.connection.disconnect();
                    }
                }
                // What waits for a place reads as offline.
                for queued in &mut state.queue {
                    let reads = state.stores.get(&queued.id).map(|store| &store.reads);
                    for (_, waiter) in std::mem::take(&mut queued.waiters) {
                        let _ =
                            waiter.send(reads.map(Reading::guard).ok_or(JazzError::ChannelClosed));
                    }
                }
                state.queue.retain(|queued| queued.pinned);
                return;
            }
            let mut waiting = Vec::new();
            for (id, store) in &state.stores {
                if state.open.contains(id) {
                    store.connection.connect();
                } else if store.connection.in_use() {
                    waiting.push(*id);
                }
            }
            for id in waiting {
                state.enqueue(id).pinned = true;
            }
        }
        self.serve();
    }

    /// Grants no more places, fails whatever waits for one, and gives every
    /// open store up to the caller.
    pub(crate) fn stop(&self) -> Vec<Rc<C>> {
        let mut state = self.state.borrow_mut();
        state.stopped = true;
        state.queue.clear();
        state.open.clear();
        state.yielding.clear();
        self.changed.notify_one();
        std::mem::take(&mut state.stores)
            .into_values()
            .map(|store| store.connection)
            .collect()
    }

    /// Grants what places there are, in turn, and closes idle connections
    /// for the rest.
    fn serve(self: &Rc<Self>) {
        let mut state = self.state.borrow_mut();
        let state = &mut *state;
        if state.stopped || state.offline {
            return;
        }
        let UserConnections {
            max,
            max_per_user,
            wait,
            ..
        } = self.options;
        for id in state.yielding.clone() {
            let carries = state.carries(id);
            if carries == Carries::Nothing || (carries == Carries::Subscriptions && state.draining)
            {
                state.yielding.remove(&id);
                state.open.remove(&id);
                state.stores[&id].connection.disconnect();
            }
        }
        // Places already coming free for those ahead in the queue.
        let mut coming = state.closing.len();
        let mut coming_of: HashMap<String, usize> = HashMap::new();
        for user in state.closing.values() {
            *coming_of.entry(user.clone()).or_default() += 1;
        }
        let ids: Vec<u64> = state.queue.iter().map(|queued| queued.id).collect();
        for id in ids {
            // Its own place is still being handed over.
            if state.open.contains(&id) {
                continue;
            }
            let Some(store) = state.stores.get(&id) else {
                state.queue.retain(|queued| queued.id != id);
                continue;
            };
            let user = store.connection.user().to_owned();
            let user_full = state.held(Some(&user)) >= max_per_user;
            let full = state.held(None) >= max;
            if !user_full && !full {
                state.open.insert(id);
                let store = state.stores.get_mut(&id).expect("open");
                store.used = Instant::now();
                store.connection.connect();
                state.admit(id);
                continue;
            }
            let freed = match user_full {
                true => coming_of.get(&user).copied().unwrap_or(0),
                false => coming,
            };
            if freed > 0 {
                if user_full {
                    coming_of.insert(user, freed - 1);
                }
                coming = coming.saturating_sub(1);
                continue;
            }
            let within = user_full.then_some(user.as_str());
            if let Some(idle) = state.least_recently_used(within) {
                self.close(state, idle);
                continue;
            }
            let queued = state.queue.iter().find(|queued| queued.id == id);
            let (pinned, since) = queued.map_or((false, Instant::now()), |queued| {
                (queued.pinned, queued.since)
            });
            if match state.draining {
                true => pinned,
                false => since.elapsed() >= wait / 2,
            } {
                state.ask_to_yield(within);
            }
        }
        // Nobody waits for their places any more: those handing one over
        // keep it.
        if !state.yielding.is_empty()
            && state
                .queue
                .iter()
                .all(|queued| state.open.contains(&queued.id))
        {
            state.yielding.clear();
            let back: Vec<u64> = state.queue.iter().map(|queued| queued.id).collect();
            for id in back {
                state.admit(id);
            }
        }
        if !state.queue.is_empty() {
            self.changed.notify_one();
        }
    }

    /// Closes `id`, whose place is free once it is gone.
    fn close(self: &Rc<Self>, state: &mut State<C>, id: u64) {
        let Some(store) = state.stores.remove(&id) else {
            return;
        };
        state.yielding.remove(&id);
        if state.open.remove(&id) {
            state.closing.insert(id, store.connection.user().to_owned());
        }
        let pool = Rc::downgrade(self);
        let closing = store.connection.close();
        tokio::task::spawn_local(async move {
            closing.await;
            if let Some(pool) = pool.upgrade() {
                pool.state.borrow_mut().closing.remove(&id);
                pool.serve();
            }
        });
    }
}

impl<C: Connection> State<C> {
    fn placed(&self, id: u64) -> bool {
        self.open.contains(&id) && !self.yielding.contains(&id)
    }

    fn enqueue(&mut self, id: u64) -> &mut Queued {
        let at = match self.queue.iter().position(|queued| queued.id == id) {
            Some(at) => at,
            None => {
                self.queue.push_back(Queued {
                    id,
                    waiters: Vec::new(),
                    pinned: false,
                    since: Instant::now(),
                });
                self.queue.len() - 1
            }
        };
        &mut self.queue[at]
    }

    fn leave_if_unwanted(&mut self, id: u64) {
        self.queue
            .retain(|queued| queued.id != id || queued.pinned || !queued.waiters.is_empty());
    }

    /// Takes `id` out of the queue: its waiting reads go on.
    fn admit(&mut self, id: u64) {
        let Some(at) = self.queue.iter().position(|queued| queued.id == id) else {
            return;
        };
        let queued = self.queue.remove(at).expect("found");
        let reads = &self.stores[&id].reads;
        for (_, waiter) in queued.waiters {
            let _ = waiter.send(Ok(Reading::guard(reads)));
        }
    }

    /// The places `user` takes, or all of them.
    fn held(&self, user: Option<&str>) -> usize {
        let is = |of: &str| user.is_none_or(|user| user == of);
        self.open
            .iter()
            .filter(|id| is(self.stores[id].connection.user()))
            .count()
            + self.closing.values().filter(|of| is(of)).count()
    }

    fn carries(&self, id: u64) -> Carries {
        let store = &self.stores[&id];
        let reads = match store.reads.get() {
            0 => Carries::Nothing,
            _ => Carries::Reads,
        };
        store.connection.carries().max(reads)
    }

    /// Has one connection (of `user`) hand its place over, unless one
    /// already does.
    fn ask_to_yield(&mut self, user: Option<&str>) {
        let of = |id: &u64| user.is_none_or(|user| self.stores[id].connection.user() == user);
        if self.yielding.iter().any(of) {
            return;
        }
        let found = self
            .open
            .iter()
            .filter(|id| of(id))
            .filter(|id| match self.carries(**id) {
                Carries::Writes => false,
                Carries::Subscriptions => self.draining,
                Carries::Reads | Carries::Nothing => true,
            })
            .min_by_key(|id| self.stores[id].used)
            .copied();
        self.yielding.extend(found);
    }

    fn least_recently_used(&self, user: Option<&str>) -> Option<u64> {
        self.open
            .iter()
            .filter(|id| !self.yielding.contains(id))
            .filter(|id| {
                let store = &self.stores[id];
                user.is_none_or(|user| store.connection.user() == user)
                    && store.reads.get() == 0
                    && !store.connection.in_use()
            })
            .min_by_key(|id| self.stores[id].used)
            .copied()
    }
}

/// Takes a read that stopped waiting out of the queue.
struct Leaves<C: Connection> {
    pool: Weak<Pool<C>>,
    id: u64,
    waiter: u64,
}

impl<C: Connection> Drop for Leaves<C> {
    fn drop(&mut self) {
        let Some(pool) = self.pool.upgrade() else {
            return;
        };
        let mut state = pool.state.borrow_mut();
        if let Some(queued) = state.queue.iter_mut().find(|queued| queued.id == self.id) {
            queued.waiters.retain(|(waiter, _)| *waiter != self.waiter);
        }
        state.leave_if_unwanted(self.id);
    }
}

/// The user a handle acts for ([`crate::Jazz::for_user`]).
pub(crate) struct ActsFor {
    pub(crate) session: Session,
    /// What a client's store and connection are shared by: everything that
    /// decides what the user may do.
    key: String,
    /// When the backend learnt who the user is, in ms since the epoch. The
    /// server refuses a session from before the user's revocation, so a
    /// connection that opens again states the same time.
    since_ms: u64,
}

impl ActsFor {
    pub(crate) fn new(session: Session) -> Self {
        // `serde_json` keeps an object's keys sorted, unless a crate of the
        // app turns `preserve_order` on: then two orders are two stores.
        let key = serde_json::to_string(&session).unwrap_or_default();
        let since_ms = now_ms();
        Self {
            session,
            key,
            since_ms,
        }
    }
}

/// One user's client.
struct UserClient {
    client: JazzClient,
    user: String,
    /// The user's key ([`ActsFor`]), and what its handles find it by.
    of: String,
    key: RefCell<String>,
    since_ms: u64,
    /// The refusals of its credential seen so far.
    refusals: Cell<u64>,
    /// Why the server ended its session for good, once it did.
    ended: watch::Sender<Option<Arc<str>>>,
}

impl UserClient {
    fn has_ended(&self) -> bool {
        self.ended.borrow().is_some()
    }
}

impl Connection for UserClient {
    fn user(&self) -> &str {
        &self.user
    }

    fn in_use(&self) -> bool {
        self.client.is_shared() || self.carries() > Carries::Nothing
    }

    fn carries(&self) -> Carries {
        let activity = self.client.activity();
        // Uploads can't end once the server ended the session.
        if activity.transactions || (activity.uploads && !self.has_ended()) {
            Carries::Writes
        } else if activity.subscriptions {
            Carries::Subscriptions
        } else {
            Carries::Nothing
        }
    }

    fn connect(&self) {
        self.client.connect_link();
    }

    fn disconnect(&self) {
        self.client.disconnect();
    }

    fn close(self: Rc<Self>) -> LocalBoxFuture<'static, ()> {
        // From here on the user's handles open another.
        with(|users| {
            users.forget(&self);
            users.note_closed(&self.of);
            let mut last = self.client.upload_status();
            if self.has_ended() {
                if last.pending > 0 {
                    last.last_rejection = Some(UploadRefusal {
                        code: "write_rejected".into(),
                        message: self.ended.borrow().as_deref().unwrap_or_default().into(),
                        at: now_ms(),
                    });
                }
                last.rejected += u64::try_from(last.pending).unwrap_or(u64::MAX);
                last.pending = 0;
                last.oldest_pending_at = None;
                users.keep_refusals(&self.of, self.client.unsent_writes());
            }
            let mut settled = users.settled.borrow_mut();
            *settled = Some(match settled.take() {
                Some(before) => add_uploads(before, last),
                None => last,
            });
        });
        async move {
            // Nothing is pending: what the server refused goes to whoever
            // still asks for it.
            crate::lifecycle::report(self.client.take_mutation_errors());
            let refusals = self.client.take_unreported_refusals().await;
            with(|users| users.keep_refusals(&self.of, refusals));
            if let Err(error) = self.client.clone().shutdown().await {
                tracing::warn!(%error, "jazz: closing a user's idle client failed");
            }
        }
        .boxed_local()
    }
}

/// A user's client's connection, granted by the pool.
struct Turn {
    pool: Weak<Pool<UserClient>>,
    id: u64,
}

impl ConnectionTurn for Turn {
    fn admission(&self) -> std::result::Result<ReadGuard, LocalBoxFuture<'static, Granted>> {
        match self.pool.upgrade() {
            Some(pool) => pool.admission(self.id),
            None => Err(async { Err(JazzError::ChannelClosed) }.boxed_local()),
        }
    }

    fn request(&self, keep: bool) {
        if let Some(pool) = self.pool.upgrade() {
            pool.request(self.id, keep);
        }
    }
}

/// How many users' unreported refusals are kept once their client closed.
const REFUSED_USERS_MAX: usize = 1024;
/// The first wait before a refused credential is renewed again.
const RENEW_AGAIN: Duration = Duration::from_secs(1);
const RENEW_AGAIN_MAX: Duration = Duration::from_secs(5 * 60);

/// The writes the server refused, and why.
type Refusals = Vec<(TransactionId, JazzError)>;
type Opening = Rc<OnceCell<Rc<UserClient>>>;

/// See [`session_end`].
pub(crate) type SessionEnd = watch::Receiver<Option<Arc<str>>>;

/// A client that handles with the same access share.
#[derive(Clone)]
struct Shared {
    id: u64,
    /// The sign-in its connection states.
    since_ms: u64,
    opening: Opening,
}

/// The clients of the users one trusted client acts for, on its thread.
pub(crate) struct Users {
    main: JazzClient,
    pool: Rc<Pool<UserClient>>,
    clients: RefCell<HashMap<String, Shared>>,
    /// The uploads of the clients that closed: what the server refused.
    settled: RefCell<Option<UploadStatus>>,
    /// Refusals of clients that closed which no `wait_for_sync` reported,
    /// by user, oldest first.
    refused_writes: RefCell<VecDeque<(String, Refusals)>>,
    /// Users whose session the server refused for good, and how new that
    /// session was: only a newer one shares a client with later handles.
    refused: RefCell<HashMap<String, u64>>,
    /// When each user's client last closed while idle: handles from before
    /// open one for their own sign-in, which no later one shares.
    closed: RefCell<HashMap<String, u64>>,
    /// Renews the trusted client's credential.
    renew: Box<dyn Fn()>,
    /// When a refused credential may be renewed again, and the wait after.
    renewals: Cell<(Option<Instant>, Duration)>,
}

thread_local! {
    static USERS: RefCell<Option<Rc<Users>>> = const { RefCell::new(None) };
}

fn with<R>(call: impl FnOnce(&Rc<Users>) -> R) -> Option<R> {
    let users = USERS.with(|users| users.borrow().clone());
    users.as_ref().map(call)
}

/// Sets `main`'s users up on its thread, if it acts for any.
pub(crate) fn start(main: &JazzClient, options: UserConnections, renew: Box<dyn Fn()>) {
    if !main.opens_users() {
        return;
    }
    let users = Rc::new(Users {
        main: main.clone(),
        pool: Pool::new(options),
        clients: RefCell::default(),
        settled: RefCell::default(),
        refused_writes: RefCell::default(),
        refused: RefCell::default(),
        closed: RefCell::default(),
        renew,
        renewals: Cell::new((None, RENEW_AGAIN)),
    });
    main.read_after(writes_elsewhere(&users, None));
    USERS.with(|here| *here.borrow_mut() = Some(users));
}

/// Which writes `reader`'s reads wait for (`None`: the trusted client's own):
/// those the trusted client and its other users made so far and the server
/// hasn't answered, as on one connection. No one user may hold up the others:
/// a write stops counting once its connection is down, and the read goes
/// ahead after [`UserConnections::wait`]. One still queued for a connection
/// never counts.
fn writes_elsewhere(users: &Rc<Users>, reader: Option<u64>) -> WritesElsewhere {
    let users = Rc::downgrade(users);
    Rc::new(move || {
        let users = users.upgrade()?;
        let main = reader.map(|_| (users.main.clone(), users.main.unanswered_writes()));
        let main = main.filter(|(_, writes)| !writes.is_empty());
        let others: Vec<_> = users
            .pool
            .others(reader)
            .into_iter()
            .map(|user| (user.client.unanswered_writes(), user))
            .filter(|(writes, _)| !writes.is_empty())
            .collect();
        if main.is_none() && others.is_empty() {
            return None;
        }
        let wait = users.pool.options.wait;
        let answered = async move {
            let main = async {
                if let Some((main, writes)) = main {
                    main.writes_answered(writes).await;
                }
            };
            // At once for a connection that is down or still queued.
            let others = others.into_iter().map(|(writes, user)| async move {
                user.client.writes_answered(writes).await;
            });
            futures_util::future::join(main, futures_util::future::join_all(others)).await;
        };
        Some(
            async move {
                let _ = tokio::time::timeout(wait, answered).await;
            }
            .boxed_local(),
        )
    })
}

/// The client `user`'s calls run on: theirs, opened (or opened again after
/// it closed while idle) as needed. On a client that acts for no one, `main`
/// as that session.
pub(crate) async fn client_of(main: &JazzClient, user: &Arc<ActsFor>) -> Result<JazzClient> {
    let Some(users) = with(Rc::clone) else {
        if main.opens_users() {
            // It is stopping.
            return Err(Error::Stopped);
        }
        return Ok(main.for_session(user.session.clone()));
    };
    users.open(user).await
}

/// Tells, with why, once the server ended the session of the client `user`'s
/// calls run on now.
pub(crate) fn session_end(user: &ActsFor) -> Option<SessionEnd> {
    with(|users| {
        let clients = users.clients.borrow();
        let open = clients.get(&users.key(user))?.opening.get()?;
        Some(open.ended.subscribe())
    })
    .flatten()
}

/// The client `user`'s calls go on with, after the last one's session ended.
pub(crate) async fn reopen(user: &Arc<ActsFor>) -> Result<JazzClient> {
    let users = with(Rc::clone).ok_or(Error::Stopped)?;
    users.open(user).await
}

/// Connects `user`'s open client if there is a place for it now.
fn warm(user: &ActsFor) -> Result<()> {
    with(|users| {
        let id = users
            .clients
            .borrow()
            .get(&users.key(user))
            .map(|open| open.id);
        if let Some(id) = id {
            users.pool.request(id, false);
        }
    });
    Ok(())
}

/// The refusals of users' writes since the last call.
pub(crate) fn take_mutation_errors() -> Vec<MutationError> {
    each(JazzClient::take_mutation_errors)
        .into_iter()
        .flatten()
        .collect()
}

/// Waits until the server answered `write`, which a user's client made,
/// failing if it refused it and nobody heard so yet. One it doesn't know is
/// long answered. For `jazz-ffi`: not public API.
#[doc(hidden)]
pub async fn confirm_users_write(write: TransactionId) -> jazz::tools::Result<()> {
    let found = with(|users| {
        let open = users.pool.connections();
        if let Some(user) = open.iter().find(|user| user.client.committed_here(write)) {
            return Some(Ok(user.client.clone()));
        }
        let refused = open
            .iter()
            .find_map(|user| user.client.take_unreported(write));
        refused.or_else(|| users.take_refusal(write)).map(Err)
    });
    match found.flatten() {
        Some(Ok(client)) => {
            client
                .wait_for_transaction(write, DurabilityTier::GlobalServer)
                .await
        }
        Some(Err(refused)) => Err(refused),
        None => Ok(()),
    }
}

/// Users' writes the server hasn't answered.
pub(crate) fn pending_uploads() -> usize {
    each(JazzClient::pending_uploads).into_iter().sum()
}

/// Whether this client's thread has a user's client open.
pub(crate) fn any() -> bool {
    with(|users| users.settled.borrow().is_some() || users.pool.any()).unwrap_or(false)
}

/// The trusted client's uploads, and those of its users.
pub(crate) fn with_uploads(main: UploadStatus) -> UploadStatus {
    let settled = with(|users| users.settled.borrow().clone()).flatten();
    each(JazzClient::upload_status)
        .into_iter()
        .chain(settled)
        .fold(main, add_uploads)
}

fn add_uploads(mut a: UploadStatus, b: UploadStatus) -> UploadStatus {
    a.pending += b.pending;
    a.oldest_pending_at = match (a.oldest_pending_at, b.oldest_pending_at) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    a.rejected += b.rejected;
    a.pending_revision += b.pending_revision;
    if b.last_rejection.as_ref().map(|refusal| refusal.at)
        > a.last_rejection.as_ref().map(|refusal| refusal.at)
    {
        a.last_rejection = b.last_rejection;
    }
    a
}

/// How many users' connections are open.
pub(crate) fn open_connections() -> usize {
    with(|users| users.pool.size()).unwrap_or(0)
}

impl crate::Jazz {
    /// How many users' connections this client has open now. Not public API.
    #[doc(hidden)]
    pub async fn open_user_connections(&self) -> Result<usize> {
        self.own_handle()
            .with_client(|_| async { Ok(open_connections()) })
            .await
    }

    /// This client's own handle, whoever this one acts for.
    fn own_handle(&self) -> Self {
        Self {
            scope: None,
            ..self.clone()
        }
    }

    /// This user's handle, its connection opening if there is a place for
    /// it now: the first read needn't wait for it.
    pub(crate) async fn warmed(self) -> Result<Self> {
        if let Some(user) = self.scope.clone() {
            self.with_client(move |_| async move { warm(&user) })
                .await?;
        }
        Ok(self)
    }
}

/// The trusted client's bearer was renewed.
pub(crate) fn update_bearer(bearer: &str) {
    each(|client| {
        let _ = client.update_bearer(bearer.to_owned());
    });
}

pub(crate) fn set_offline(offline: bool) {
    with(|users| users.pool.set_offline(offline));
}

/// The client closes once every write uploaded: they go first.
pub(crate) fn drain() {
    with(|users| users.pool.drain());
}

/// Ends the waits of users' calls: the client stops.
pub(crate) fn end_waits() {
    each(JazzClient::end_waits);
}

/// Closes every user's client, once no call is left.
pub(crate) async fn shutdown() {
    let Some(users) = USERS.with(|users| users.borrow_mut().take()) else {
        return;
    };
    users.clients.borrow_mut().clear();
    for user in users.pool.stop() {
        crate::lifecycle::report(user.client.take_mutation_errors());
        if let Err(error) = user.client.clone().shutdown().await {
            tracing::warn!(%error, "jazz: closing a user's client failed");
        }
    }
}

fn each<R>(call: impl Fn(&JazzClient) -> R) -> Vec<R> {
    with(|users| {
        users
            .pool
            .connections()
            .iter()
            .map(|user| call(&user.client))
            .collect()
    })
    .unwrap_or_default()
}

/// Looks after what the server refused of users' connections: called every
/// so often on the client's thread.
pub(crate) fn check_refusals() {
    with(|users| users.check_refusals());
}

impl Users {
    /// What `user`'s client is shared by. A session the server refused for
    /// good keeps the client that was refused: a newer sign-in's is another.
    fn key(&self, user: &ActsFor) -> String {
        match self.refused.borrow().get(&user.key) {
            Some(refused) if user.since_ms <= *refused => return refused_key(&user.key),
            _ => {}
        }
        let closed = self.closed.borrow().get(&user.key).copied();
        // Nor does one from before the open client's own sign-in share it.
        let newer = self
            .clients
            .borrow()
            .get(&user.key)
            .map(|open| open.since_ms);
        if closed.is_some_and(|closed| user.since_ms <= closed)
            || newer.is_some_and(|newer| user.since_ms < newer)
        {
            return format!("{}{REOPENED}{}", user.key, user.since_ms);
        }
        user.key.clone()
    }

    fn note_closed(&self, key: &str) {
        let mut closed = self.closed.borrow_mut();
        if closed.len() >= CLOSED_USERS_MAX {
            closed.clear();
        }
        closed.insert(key.to_owned(), now_ms());
    }

    /// Whether the server refused the session `user`'s handle shared, but
    /// not one as new as its own: its next call opens another.
    fn moved_on(&self, user: &ActsFor) -> bool {
        self.check_refusals();
        let refused = self.refused.borrow();
        refused
            .get(&user.key)
            .is_some_and(|refused| user.since_ms > *refused)
    }

    async fn open(self: &Rc<Self>, user: &Arc<ActsFor>) -> Result<JazzClient> {
        // The server may have ended the session of the client it finds.
        let open = self.clients.borrow().get(&self.key(user)).cloned();
        if let Some(open) = open.and_then(|open| open.opening.get().cloned()) {
            self.check_refusal(&open);
        }
        let key = self.key(user);
        let Shared { id, opening, .. } = self
            .clients
            .borrow_mut()
            .entry(key.clone())
            .or_insert_with(|| Shared {
                id: self.pool.reserve(),
                since_ms: user.since_ms,
                opening: Opening::default(),
            })
            .clone();
        let opened = opening
            .get_or_try_init(async || {
                let turn = Rc::new(Turn {
                    pool: Rc::downgrade(&self.pool),
                    id,
                });
                let client = self
                    .main
                    .open_user(
                        user.session.clone(),
                        user.since_ms,
                        turn,
                        DEFAULT_FIRST_LOAD_REMOTE_WAIT,
                        self.take_refusals(&user.key),
                    )
                    .await?;
                client.track_mutation_errors();
                client.read_after(writes_elsewhere(self, Some(id)));
                let user = Rc::new(UserClient {
                    client,
                    of: user.key.clone(),
                    user: format!("{}\0{}", user.session.issuer, user.session.user_id),
                    key: RefCell::new(key.clone()),
                    since_ms: user.since_ms,
                    refusals: Cell::new(0),
                    ended: watch::Sender::new(None),
                });
                self.pool.add(id, Rc::clone(&user));
                Ok::<_, Error>(user)
            })
            .await;
        match opened {
            Ok(user) => {
                self.pool.touch(id);
                Ok(user.client.clone())
            }
            Err(error) => {
                let mut clients = self.clients.borrow_mut();
                if clients
                    .get(&key)
                    .is_some_and(|open| Rc::ptr_eq(&open.opening, &opening))
                    && !opening.initialized()
                {
                    clients.remove(&key);
                }
                Err(error)
            }
        }
    }

    fn forget(&self, user: &UserClient) {
        let mut clients = self.clients.borrow_mut();
        let key = user.key.borrow();
        let held = clients.get(&*key).and_then(|open| open.opening.get());
        if held.is_some_and(|held| std::ptr::eq(&**held, user)) {
            clients.remove(&*key);
        }
    }

    fn keep_refusals(&self, key: &str, refusals: Refusals) {
        if refusals.is_empty() {
            return;
        }
        let mut kept = self.refused_writes.borrow_mut();
        if let Some((_, of)) = kept.iter_mut().find(|(of, _)| of == key) {
            for (write, refusal) in refusals {
                if of.iter().all(|(known, _)| *known != write) {
                    of.push((write, refusal));
                }
            }
            return;
        }
        if kept.len() >= REFUSED_USERS_MAX {
            kept.pop_front();
        }
        kept.push_back((key.to_owned(), refusals));
    }

    fn take_refusals(&self, key: &str) -> Refusals {
        let mut kept = self.refused_writes.borrow_mut();
        let at = kept.iter().position(|(of, _)| of == key);
        at.and_then(|at| kept.remove(at))
            .map_or_else(Vec::new, |(_, refusals)| refusals)
    }

    fn take_refusal(&self, write: TransactionId) -> Option<JazzError> {
        let mut kept = self.refused_writes.borrow_mut();
        kept.iter_mut().find_map(|(_, refusals)| {
            let at = refusals.iter().position(|(of, _)| *of == write)?;
            Some(refusals.remove(at).1)
        })
    }

    fn check_refusals(&self) {
        let mut renewable = false;
        let mut live = false;
        for user in self.pool.connections() {
            match self.check_refusal(&user) {
                Some(LinkPhase::Live) => live = true,
                Some(LinkPhase::AwaitingCredential(reason)) if reason.is_renewable() => {
                    // A machine's token can expire while its own connection
                    // lives on: a user's that opens then needs a new one.
                    renewable = true;
                }
                _ => {}
            }
        }
        let now = Instant::now();
        match (renewable, self.renewals.get()) {
            (true, (None, wait)) => {
                (self.renew)();
                self.renewals.set((Some(now + wait), wait));
            }
            (true, (Some(at), wait)) if now >= at => {
                (self.renew)();
                let wait = (wait * 2).min(RENEW_AGAIN_MAX);
                self.renewals.set((Some(now + wait), wait));
            }
            (false, _) if live => self.renewals.set((None, RENEW_AGAIN)),
            _ => {}
        }
    }

    /// Where `user`'s link is, once a refusal it met is dealt with.
    fn check_refusal(&self, user: &UserClient) -> Option<LinkPhase> {
        let status = user.client.upstream_status()?;
        let refusals = user.client.auth_refusals();
        let refused_now = refusals > user.refusals.replace(refusals);
        if refused_now
            && let LinkPhase::AwaitingCredential(reason) = &status.phase
            && !reason.is_renewable()
        {
            let why = status.reason.as_deref().unwrap_or("no reason given");
            let why = format!("the server link stopped ({:?}): {why}", status.phase);
            user.ended.send_replace(Some(why.into()));
            self.refuse(user);
        }
        Some(status.phase)
    }

    /// The server refused this user's session for good (revoked): their
    /// handles so far keep this client, and a new sign-in gets another.
    fn refuse(&self, user: &UserClient) {
        let key = user.key.borrow().clone();
        let mut clients = self.clients.borrow_mut();
        if key.ends_with(REFUSED) {
            return;
        }
        let Some(open) = clients.remove(&key) else {
            return;
        };
        let mut refused = self.refused.borrow_mut();
        let newest = refused.entry(user.of.clone()).or_default();
        *newest = user.since_ms.max(*newest);
        clients.insert(refused_key(&user.of), open);
        user.key.replace(refused_key(&user.of));
        // A later handle's wait asks its own client, which doesn't know them.
        self.keep_refusals(&user.of, user.client.unsent_writes());
    }
}

const REFUSED: &str = "\0refused";
const REOPENED: &str = "\0reopened";
/// How many users' [`Users::closed`] is kept.
const CLOSED_USERS_MAX: usize = 10_000;

/// Whether to make a read of `user`'s that failed again (see
/// [`Users::moved_on`]).
pub(crate) fn moved_on(user: &ActsFor) -> bool {
    with(|users| users.moved_on(user)).unwrap_or(false)
}

fn now_ms() -> u64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    since.map_or(0, |since| {
        u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
    })
}

fn refused_key(key: &str) -> String {
    format!("{key}{REFUSED}")
}

#[cfg(test)]
mod tests {
    use tokio::task::{JoinHandle, LocalSet, spawn_local};

    use super::*;

    type Log = Rc<RefCell<Vec<String>>>;

    /// Records what the pool does with it.
    struct Fake {
        user: &'static str,
        name: &'static str,
        used: Cell<bool>,
        carries: Cell<Carries>,
        log: Log,
    }

    impl Fake {
        fn note(&self, what: &str) {
            self.log.borrow_mut().push(format!("{what} {}", self.name));
        }

        fn carry(&self, carries: Carries) {
            self.carries.set(carries);
            self.used.set(carries > Carries::Nothing);
        }
    }

    impl Connection for Fake {
        fn user(&self) -> &str {
            self.user
        }
        fn in_use(&self) -> bool {
            self.used.get()
        }
        fn carries(&self) -> Carries {
            self.carries.get()
        }
        fn connect(&self) {
            self.note("open");
        }
        fn disconnect(&self) {
            self.note("suspend");
        }
        fn close(self: Rc<Self>) -> LocalBoxFuture<'static, ()> {
            self.note("close");
            async {}.boxed_local()
        }
    }

    struct Users {
        pool: Rc<Pool<Fake>>,
        log: Log,
    }

    impl Users {
        fn new(options: UserConnections) -> Self {
            Self {
                pool: Pool::new(options),
                log: Log::default(),
            }
        }

        fn add(&self, user: &'static str, name: &'static str) -> (u64, Rc<Fake>) {
            let one = Rc::new(Fake {
                user,
                name,
                used: Cell::new(false),
                carries: Cell::new(Carries::Nothing),
                log: Rc::clone(&self.log),
            });
            let id = self.pool.reserve();
            self.pool.add(id, Rc::clone(&one));
            (id, one)
        }

        /// One with a subscription.
        fn live(&self, user: &'static str) -> (u64, Rc<Fake>) {
            let (id, one) = self.add(user, user);
            self.pool.request(id, false);
            one.carry(Carries::Subscriptions);
            (id, one)
        }

        async fn read(&self, id: u64) -> JoinHandle<Granted> {
            let admission = self.pool.admission(id);
            let read = spawn_local(async move {
                match admission {
                    Ok(guard) => Ok(guard),
                    Err(waiting) => waiting.await,
                }
            });
            tokio::task::yield_now().await;
            read
        }

        fn log(&self) -> Vec<String> {
            self.log.borrow().clone()
        }
    }

    async fn pass(ms: u64) {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }

    fn limit(granted: Granted) -> UserConnectionLimit {
        match granted {
            Err(JazzError::UserConnectionLimit(limit)) => limit,
            Err(error) => panic!("{error:?}"),
            Ok(_) => panic!("granted"),
        }
    }

    const S: Duration = Duration::from_secs(1);

    #[tokio::test(start_paused = true)]
    async fn closes_after_its_last_use_and_never_while_in_use() {
        LocalSet::new()
            .run_until(async {
                let users = Users::new(UserConnections::default());
                let (id, a) = users.live("a");
                pass(300_000).await;
                assert_eq!(users.log(), ["open a"]);
                a.carry(Carries::Nothing);
                let reading = users.read(id).await.await.unwrap().ok().unwrap();
                pass(28_000).await;
                drop(reading);
                pass(3_000).await;
                assert_eq!(users.log(), ["open a", "close a"]);
                assert_eq!(users.pool.size(), 0);
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn closes_the_least_recently_used_idle_one_for_the_next_user() {
        LocalSet::new()
            .run_until(async {
                let users = Users::new(UserConnections::default().max(3));
                let (_, _a) = users.live("a");
                let (b, _) = users.add("b", "b");
                let (c, _) = users.add("c", "c");
                for id in [b, c] {
                    pass(10).await;
                    users.pool.request(id, false);
                }
                pass(10).await;
                users.pool.touch(b);
                let (d, _) = users.add("d", "d");
                let read = users.read(d).await;
                assert!(read.await.unwrap().is_ok());
                assert_eq!(users.log()[3..], ["close c", "open d"]);
                assert_eq!(users.pool.size(), 3);
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_user_at_their_own_limit_holds_up_nobody_else() {
        LocalSet::new()
            .run_until(async {
                let options = UserConnections::default().max(4).max_per_user(1).wait(S);
                let users = Users::new(options);
                let (_, first) = users.live("a");
                let (second, _) = users.add("a", "a2");
                let read = users.read(second).await;
                let (b, _) = users.add("b", "b");
                assert!(users.pool.admission(b).is_ok());
                let error = limit(read.await.unwrap());
                assert_eq!(error.limit, UserConnectionLimitKind::PerUser);
                assert_eq!(error.max, 1);
                // It left the queue: a place that comes free isn't its.
                first.carry(Carries::Nothing);
                pass(100).await;
                assert_eq!(users.log(), ["open a", "open b"]);
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn serves_those_who_wait_in_order_and_skips_who_left() {
        LocalSet::new()
            .run_until(async {
                let users = Users::new(UserConnections::default().max(1));
                let (_, a) = users.live("a");
                let mut reads = Vec::new();
                for user in ["b", "c", "d"] {
                    let (id, _) = users.add(user, user);
                    reads.push(users.read(id).await);
                }
                reads.remove(0).abort();
                pass(1_000).await;
                a.carry(Carries::Nothing);
                pass(40).await;
                assert_eq!(users.log(), ["open a", "close a", "open c"]);
                // D's turn comes once C's read has ended.
                drop(reads.remove(0).await.unwrap().ok().unwrap());
                assert!(reads.remove(0).await.unwrap().is_ok());
                assert_eq!(users.log()[3..], ["close c", "open d"]);
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_fails_in_time_and_a_write_keeps_its_turn() {
        LocalSet::new()
            .run_until(async {
                let users = Users::new(UserConnections::default().max(1).wait(S * 2));
                let (_, a) = users.live("a");
                let (b, _) = users.add("b", "b");
                users.pool.request(b, true);
                let asked = Instant::now();
                let error = limit(users.read(b).await.await.unwrap());
                assert_eq!(asked.elapsed().as_secs(), 2);
                assert_eq!(error.limit, UserConnectionLimitKind::Total);
                pass(60_000).await;
                assert_eq!(users.log(), ["open a"]);
                a.carry(Carries::Nothing);
                pass(40).await;
                assert_eq!(users.log(), ["open a", "close a", "open b"]);
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn reads_that_never_pause_hand_their_place_over_to_a_waiting_write() {
        LocalSet::new()
            .run_until(async {
                let users = Users::new(UserConnections::default().max(2).wait(S));
                let (reader, _) = users.add("reader", "reader");
                let reading = users.read(reader).await.await.unwrap().ok().unwrap();
                let (_, _live) = users.live("live");
                let (writer, writes) = users.add("writer", "writer");
                writes.carry(Carries::Writes);
                users.pool.request(writer, true);
                // Until then the reader keeps its place, and after that for
                // the reads under way.
                pass(480).await;
                assert!(users.pool.admission(reader).is_ok());
                pass(60).await;
                let next = users.read(reader).await;
                pass(100).await;
                assert_eq!(users.log(), ["open reader", "open live"]);
                drop(reading);
                pass(40).await;
                assert_eq!(users.log()[2..], ["suspend reader", "open writer"]);
                writes.carry(Carries::Nothing);
                assert!(next.await.unwrap().is_ok());
                assert_eq!(users.log()[4..], ["close writer", "open reader"]);
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn draining_puts_queued_writes_before_subscriptions() {
        LocalSet::new()
            .run_until(async {
                let users = Users::new(UserConnections::default().max(1));
                let (_, _a) = users.live("a");
                let (b, writes) = users.add("b", "b");
                writes.carry(Carries::Writes);
                users.pool.request(b, true);
                pass(20_000).await;
                assert_eq!(users.log(), ["open a"]);
                users.pool.drain();
                pass(40).await;
                assert_eq!(users.log(), ["open a", "suspend a", "open b"]);
            })
            .await;
    }

    #[tokio::test(start_paused = true)]
    async fn stopping_and_going_offline_end_every_wait() {
        LocalSet::new()
            .run_until(async {
                let users = Users::new(UserConnections::default().max(1));
                let (_, _a) = users.live("a");
                let (b, _) = users.add("b", "b");
                // Offline, a read answers from its store.
                let read = users.read(b).await;
                users.pool.set_offline(true);
                assert!(read.await.unwrap().is_ok());
                users.pool.set_offline(false);
                assert_eq!(users.log(), ["open a", "suspend a", "open a"]);
                let read = users.read(b).await;
                assert_eq!(users.pool.stop().len(), 2);
                let ended = read.await.unwrap();
                assert!(matches!(ended, Err(JazzError::ChannelClosed)));
            })
            .await;
    }
}
