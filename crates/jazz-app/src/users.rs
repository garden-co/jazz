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
use jazz::db::UploadStatus;
use jazz::tools::{
    ConnectionTurn, JazzClient, JazzError, MutationError, ReadGuard, Session, UserConnectionLimit,
    UserConnectionLimitKind,
};
use tokio::sync::{Notify, OnceCell, oneshot};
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
/// good. So once the first in the queue has waited `wait`, the least recently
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
        let mut ahead = 0;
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
            let full = state.held(None) + ahead >= max;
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
                false => since.elapsed() >= wait,
            } {
                state.ask_to_yield(within);
            }
            // A place that comes free is this one's, not one behind it; a
            // user at their own limit isn't waiting for one of the total.
            if !user_full {
                ahead += 1;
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
        let since_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| {
                u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
            });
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
    key: RefCell<String>,
    since_ms: u64,
    /// The refusals of its credential seen so far.
    refusals: Cell<u64>,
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
        if activity.writes {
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
            let last = self.client.upload_status();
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
            with(|users| users.keep_refusals(&self.key.borrow(), refusals));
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

type Opening = Rc<OnceCell<Rc<UserClient>>>;

/// The clients of the users one trusted client acts for, on its thread.
pub(crate) struct Users {
    main: JazzClient,
    pool: Rc<Pool<UserClient>>,
    clients: RefCell<HashMap<String, (u64, Opening)>>,
    /// The uploads of the clients that closed: what the server refused.
    settled: RefCell<Option<UploadStatus>>,
    /// Refusals of clients that closed which no `wait_for_sync` reported,
    /// by user, oldest first.
    refused_writes: RefCell<VecDeque<(String, Vec<JazzError>)>>,
    /// Users whose session the server refused for good, and how new that
    /// session was: only a newer one shares a client with later handles.
    refused: RefCell<HashMap<String, u64>>,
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
        renew,
        renewals: Cell::new((None, RENEW_AGAIN)),
    });
    USERS.with(|here| *here.borrow_mut() = Some(users));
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

/// Connects `user`'s open client if there is a place for it now.
fn warm(user: &ActsFor) -> Result<()> {
    with(|users| {
        let id = users
            .clients
            .borrow()
            .get(&users.key(user))
            .map(|(id, _)| *id);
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
            Some(refused) if user.since_ms <= *refused => refused_key(&user.key),
            _ => user.key.clone(),
        }
    }

    async fn open(self: &Rc<Self>, user: &Arc<ActsFor>) -> Result<JazzClient> {
        let key = self.key(user);
        let (id, opening) = self
            .clients
            .borrow_mut()
            .entry(key.clone())
            .or_insert_with(|| (self.pool.reserve(), Opening::default()))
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
                        self.take_refusals(&key),
                    )
                    .await?;
                client.track_mutation_errors();
                let user = Rc::new(UserClient {
                    client,
                    user: format!("{}\0{}", user.session.issuer, user.session.user_id),
                    key: RefCell::new(key.clone()),
                    since_ms: user.since_ms,
                    refusals: Cell::new(0),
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
                    .is_some_and(|(_, held)| Rc::ptr_eq(held, &opening) && !held.initialized())
                {
                    clients.remove(&key);
                }
                Err(error)
            }
        }
    }

    fn forget(&self, user: &UserClient) {
        self.clients.borrow_mut().remove(&*user.key.borrow());
    }

    fn keep_refusals(&self, key: &str, refusals: Vec<JazzError>) {
        if refusals.is_empty() {
            return;
        }
        let mut kept = self.refused_writes.borrow_mut();
        if let Some((_, of)) = kept.iter_mut().find(|(of, _)| of == key) {
            of.extend(refusals);
            return;
        }
        if kept.len() >= REFUSED_USERS_MAX {
            kept.pop_front();
        }
        kept.push_back((key.to_owned(), refusals));
    }

    fn take_refusals(&self, key: &str) -> Vec<JazzError> {
        let mut kept = self.refused_writes.borrow_mut();
        let at = kept.iter().position(|(of, _)| of == key);
        at.and_then(|at| kept.remove(at))
            .map_or_else(Vec::new, |(_, refusals)| refusals)
    }

    fn check_refusals(&self) {
        let mut renewable = false;
        let mut live = false;
        for user in self.pool.connections() {
            let Some(status) = user.client.upstream_status() else {
                continue;
            };
            use jazz::link::LinkPhase;
            let refusals = user.client.auth_refusals();
            let refused_now = refusals > user.refusals.replace(refusals);
            match &status.phase {
                LinkPhase::Live => live = true,
                LinkPhase::AwaitingCredential(reason) if reason.is_renewable() => {
                    // A machine's token can expire while its own connection
                    // lives on: a user's that opens then needs a new one.
                    renewable = true;
                }
                LinkPhase::AwaitingCredential(_) if refused_now => self.refuse(&user),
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
        self.refused.borrow_mut().insert(key.clone(), user.since_ms);
        clients.insert(refused_key(&key), open);
        user.key.replace(refused_key(&key));
    }
}

const REFUSED: &str = "\0refused";

fn refused_key(key: &str) -> String {
    format!("{key}{REFUSED}")
}
