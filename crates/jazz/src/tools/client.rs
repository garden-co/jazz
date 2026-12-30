//! Rust client facade over the SQLite engine ([`crate::db::Db`]).
//!
//! One client context owns one local `Db` on the thread that connected it,
//! so a [`JazzClient`] runs inside a `tokio::task::LocalSet`. Every clone
//! shares that context. A local driver task ticks the database whenever there
//! is work (a local write, a new subscription, or frames from the native
//! transport) and on a short fallback interval for read deadlines. After each
//! tick it forwards subscription events and wakes callers waiting on sync
//! progress (remote reads, durability waits).
//!
//! The upstream link comes from a [`NativeTransportConnector`] chosen by the
//! process shell. When an established link stops, the client keeps working
//! locally and reconnects with backoff; the engine resubscribes and resends
//! unsettled writes on the new link.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::ops::Deref;
use std::pin::pin;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use base64::Engine;
use futures::FutureExt as _;
use futures::future::LocalBoxFuture;
use serde::Deserialize;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use uuid::Uuid;

use crate::db::{
    CurrentRow, Db, DbConfig, DbIdentity, DeleteOptions, Error as CoreError, ExactWriteTarget,
    FileOptions, FirstLoad, InsertOptions, ReadOpts, RemoteLinkHint, RemovedRow, RestoreOptions,
    SubscriptionEvent, SubscriptionOutputRow, SubscriptionStream as CoreSubscriptionStream,
    UpdateOptions, UpsertOptions, Upstream, WireTransportAdapter, WriteIdentity, WriteTarget,
};
use crate::ids::{AuthorSubject, NodeUuid, RowUuid};
use crate::link::{
    AttemptId, AuthFailureReason, LinkAction, LinkEvent, LinkFailure, LinkInput, LinkPolicy,
    LinkStatus, TimerToken, UpstreamLink,
};
use crate::model::public_api::types::{
    OrderedAdded, OrderedRemoved, OrderedUpdated, QueryResultField,
};
use crate::model::public_schema::{
    ColumnDescriptor, ColumnType, E2eeDeclarations, EncryptionEntry, OrderedRowDelta, QueryResult,
    Row, Schema, Session, TableName, TableSchema, Value, WriteContext, validate_json_value,
};
use crate::model::transaction::{OpenTransactionId, TransactionId};
use crate::object::{ObjectId, OutputOccurrenceId, ResultKey};
use crate::protocol::{BranchSelector, BranchViewBase, ReadViewSourceSpec, SnapshotRef};
use crate::query::Query;
use crate::records::Value as CoreValue;
use crate::schema::history;
use crate::tools::deployment::artifact::encryption::is_equality_token_column;
use crate::tools::native_transport_connector::{
    NativeTransportConnector, NativeTransportError, NativeTransportFuture, NativeTransportLink,
    NativeTransportRequest, NativeTransportTerminal, NativeTransportTerminalFuture,
};
use crate::tools::sync::{DurabilityTier, ReadTier};
use crate::tools::websocket_prelude_auth::AuthConfig;
use crate::tools::{
    AppContext, ClientStorage, JazzError, Result, SubscriptionHandle, SubscriptionRejectReason,
    SubscriptionStream, SubscriptionStreamItem,
};
use crate::tx::{DurabilityTier as CoreDurabilityTier, TxId};

/// The driver ticks at least this often while it runs, so read deadlines
/// (`FirstLoad::WaitForRemote`) expire without other work.
const FALLBACK_TICK: Duration = Duration::from_millis(50);
/// After a recoverable tick failure the driver retries after this delay,
/// doubling per consecutive failure up to [`TICK_RETRY_MAX_DELAY`].
const TICK_RETRY_BASE_DELAY: Duration = Duration::from_millis(10);
const TICK_RETRY_MAX_DELAY: Duration = Duration::from_secs(2);
/// Consecutive recoverable tick failures the driver rides out; one more
/// stops it as if the failure were fatal (INV-API-23). With the backoff
/// above that is about 2.5 s of failures in a row, after which the client
/// stays stopped: every call reports the error, and recovering means
/// opening a new client. `Db::tick` does not surface backpressure (the
/// transport absorbs it), so in practice the retries cover protocol and
/// transaction-conflict failures.
const TICK_RECOVERY_ATTEMPTS: u32 = 8;
/// The local store under `AppContext::data_dir`.
const STORE_FILE: &str = "jazz.sqlite";
/// The node id a persistent store's writes are uploaded under. It must
/// survive restarts: the server dedupes resent commits by node.
const CLIENT_ID_FILE: &str = "client_id";
/// The RocksDB store written before the SQLite engine.
const PRE_SQLITE_STORE: &str = "jazz-core.rocksdb";

/// The end-to-end encryption runtime a client drives: built by the layer
/// above (which knows the app's declarations and its private store), run
/// by the client between ticks.
pub trait EncryptionRuntime {
    /// Called after every tick: lets the runtime's loop go on as far as it
    /// can without waiting, and asks for a tick if it owes one.
    fn after_tick(&self);
    /// Open an upload, preparing the space first when the hooks ask.
    /// Await each attempt before starting another. A wait for the space's
    /// key ends when `ended` does (the client closing):
    /// [`JazzError::ChannelClosed`].
    fn begin_streaming_upload<'a>(
        &self,
        begin: &'a mut dyn FnMut() -> futures::future::LocalBoxFuture<
            'a,
            Result<crate::db::StreamingValueUpload>,
        >,
        ended: futures::future::LocalBoxFuture<'a, ()>,
    ) -> futures::future::LocalBoxFuture<'a, Result<crate::db::StreamingValueUpload>>;
    /// Called when the connection to the server goes away (`false`) or
    /// comes back (`true`): while it is down, a write seals under the key
    /// the device holds instead of waiting for a check that needs the
    /// server (E2EE protocol §3.5). Told as soon as the client sees the
    /// change, and once at the start if the link is down then (not while
    /// its first attempt is still connecting): a runtime never told takes
    /// the connection for up.
    fn link_changed(&self, _online: bool) {}
    /// Called once, when the link is first live and the runtime was told
    /// nothing before: the runtime took the connection for up already, so
    /// nothing changes for it (no [`Self::link_changed`]), but from here
    /// this client tells it when the link goes down, so a step that waits
    /// for the server may rely on that notice to end its wait.
    #[doc(hidden)]
    fn link_first_live(&self) {}
    /// Called when the client shuts down: ends the loop.
    fn stop(&self);
    /// What a read that waits for the server (a `Remote` read, a first load
    /// that waits for it, such a subscription's opening) runs through: it
    /// establishes what the read left out (the keys of its rows) within
    /// the read's deadline. `None`: such reads answer as any other.
    fn waiting_reader(&self) -> Option<Rc<dyn crate::db::WaitingReader>> {
        None
    }
}

/// Starts an [`EncryptionRuntime`] over the open database; the second
/// argument asks the client for a tick.
pub type StartEncryption = Box<dyn FnOnce(Rc<Db>, Rc<dyn Fn()>) -> Rc<dyn EncryptionRuntime>>;

/// What a client opens an app that declares encryption with.
#[cfg(feature = "e2ee-client")]
pub struct ClientEncryption {
    /// The hooks the database is opened with: a device's (the runtime's)
    /// or a backend's keyless ones.
    pub hooks: Rc<dyn crate::e2ee::E2eeHooks>,
    /// A device starts its runtime over the open database; a backend, which
    /// holds no keys, has none.
    pub start: Option<StartEncryption>,
    /// Add the signed-in creator as a member of each space they insert.
    pub add_creator_as_member: bool,
}

/// With the `e2ee-client` feature off a client has no hooks to open an
/// encrypted app with: there is nothing to carry.
#[cfg(not(feature = "e2ee-client"))]
pub struct ClientEncryption {
    _none: std::convert::Infallible,
}

/// What a read holds while it uses its client's connection.
#[doc(hidden)]
pub type ReadGuard = Box<dyn std::any::Any>;

/// How the client of one user a trusted client acts for
/// ([`JazzClient::open_user`]) gets its connection, which its host grants
/// and takes back. Owned by `jazz-app-support`: not public API.
#[doc(hidden)]
pub trait ConnectionTurn {
    /// Before a read that waits for the server: the guard it holds until it
    /// is done, at once when the client may connect already, otherwise once
    /// it may. Dropping the wait gives its turn up.
    fn admission(
        &self,
    ) -> std::result::Result<ReadGuard, futures::future::LocalBoxFuture<'static, Result<ReadGuard>>>;
    /// The client has work for the server that nothing waits for. `keep`: it
    /// keeps its turn until it is connected (a write, or a subscription that
    /// opened on local data); otherwise it takes a connection only if one
    /// can be had now.
    fn request(&self, keep: bool);
}

/// What a read from the server waits for first: the writes other clients of
/// the same trusted client made before it, taken note of when called. `None`
/// when the server answered them all. See [`JazzClient::read_after`].
#[doc(hidden)]
pub type WritesElsewhere = Rc<dyn Fn() -> Option<LocalBoxFuture<'static, ()>>>;

/// What a client's connection carries: see [`JazzClient::activity`].
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClientActivity {
    /// Commits the server hasn't answered, or uploads.
    pub uploads: bool,
    /// Open transactions.
    pub transactions: bool,
    /// Open subscriptions.
    pub subscriptions: bool,
}

/// How a trusted client opened, to open its users' clients the same way.
struct OpenedWith {
    context: AppContext,
    connector: Arc<dyn NativeTransportConnector>,
}

/// The user a trusted client acts for, for [`JazzClient::connect_inner`].
struct ActingFor {
    /// When the backend learnt who the user is, in ms since the epoch: the
    /// server refuses a session older than the user's revocation.
    authenticated_at_ms: u64,
    turn: Rc<dyn ConnectionTurn>,
    first_load: Duration,
    /// Refusals of an earlier client of the same user no
    /// [`JazzClient::wait_for_sync`] reported.
    unreported: Vec<(TransactionId, JazzError)>,
}

/// Jazz client for building applications.
///
/// Combines local storage with server sync.
pub struct JazzClient {
    /// Write metadata applied to mutations issued through this client.
    write_context: Option<WriteContext>,
    /// The branch view this client reads and writes through
    /// ([`JazzClient::on_branch`]); `None` is the root branch.
    branch: Option<BranchScope>,
    /// Ends this client's (and its scoped clones') waits on the server
    /// once any reads true: [`JazzClient::ending_waits_with`].
    waits_end: Vec<watch::Receiver<bool>>,
    shared: Rc<Shared>,
}

impl Clone for JazzClient {
    fn clone(&self) -> Self {
        Self {
            write_context: self.write_context.clone(),
            branch: self.branch.clone(),
            waits_end: self.waits_end.clone(),
            shared: self.shared.clone(),
        }
    }
}

/// A live branch head over an optional live or frozen base.
#[derive(Clone, Debug)]
struct BranchScope {
    head: BranchSelector,
    base: Option<BranchViewBase>,
}

struct Shared {
    db: Rc<Db>,
    /// The encryption runtime of an app that declares encryption, which the
    /// layer above built ([`JazzClient::connect_with`]).
    encryption: Option<Rc<dyn EncryptionRuntime>>,
    /// Whether the link was up when the encryption runtime last heard
    /// ([`EncryptionRuntime::link_changed`]); `None` while the first
    /// attempt connects.
    encryption_online: Cell<Option<bool>>,
    encryption_declarations: Option<E2eeDeclarations>,
    /// The app, named in slow-query reports.
    app: String,
    identity: DbIdentity,
    schema: Schema,
    /// Asks the driver for a tick.
    work: Arc<Notify>,
    /// Bumped after every tick; waiters re-poll on each change.
    progress: watch::Sender<u64>,
    /// True once the client is stopping: no wait on the server goes on
    /// ([`JazzClient::end_waits`]).
    waits_ended: watch::Sender<bool>,
    /// True while a test holds the upstream detached; the keeper neither
    /// keeps nor re-opens a link until it turns false.
    upstream_paused: watch::Sender<bool>,
    /// The credential the next connection attempt presents.
    credentials: watch::Sender<Credentials>,
    /// No server is configured, so nothing can confirm a write past Local.
    serverless: bool,
    /// On a trusted client: how it opens its users' ([`JazzClient::open_user`]).
    opened_with: Option<OpenedWith>,
    /// On such a user's client: who grants its connection.
    turn: Option<Rc<dyn ConnectionTurn>>,
    /// What its reads from the server wait for ([`JazzClient::read_after`]).
    writes_elsewhere: RefCell<Option<WritesElsewhere>>,
    /// How long a local-first read that names no wait waits for the server
    /// before its first answer; `None` answers at once.
    first_load: Option<Duration>,
    /// Refusals of an earlier client of the same user, oldest first, for
    /// [`JazzClient::wait_for_sync`].
    unreported: RefCell<std::collections::VecDeque<(TransactionId, JazzError)>>,
    /// Held by each open [`StreamingUpload`].
    uploads_open: Arc<()>,
    /// The upstream link is a trusted backend or admin link, which may
    /// attribute writes to other authors.
    trusted: bool,
    state: RefCell<State>,
}

#[derive(Default)]
struct State {
    closed: bool,
    /// Opened held ([`JazzClient::connect_with_native_transport_bearer_held`])
    /// and not released yet: only [`JazzClient::release_held`] lets it reach
    /// the server; `disconnect` and `reconnect` don't.
    held: bool,
    /// The host disconnected while held: released, the client stays off
    /// the server until it reconnects.
    disconnected_while_held: bool,
    upstream: Option<Upstream>,
    /// Open transactions and whether they staged a write.
    transactions: HashMap<OpenTransactionId, bool>,
    /// Open transactions begun mergeable; the others are serializable.
    mergeable_transactions: std::collections::HashSet<OpenTransactionId>,
    closed_transactions: HashMap<OpenTransactionId, ClosedTransaction>,
    /// Engine seqs of this client's commits, by public transaction id.
    writes: HashMap<TransactionId, u64>,
    forwarders: Vec<Forwarder>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    /// Whether the background tick loop runs. A client without an
    /// upstream starts it with its first subscription; until then its
    /// calls tick inline, so it needs no `LocalSet`.
    driven: bool,
    /// The last upstream connect attempt the keeper started. Attempt ids
    /// rise, so a waiter judges only attempts started after it looked.
    connect_started: u64,
    /// The last upstream connect attempt that failed, and its error.
    connect_failed: Option<(u64, String)>,
    /// The upstream link's last published status; `None` without a server.
    /// How many times the server refused the credential: each refusal,
    /// even one that leaves the status as it was.
    auth_refusals: u64,
    /// Why the database dropped the upstream link on its own
    /// ([`crate::db::Db::upstream_refusal`]), until an explicit reconnect
    /// admits a new one.
    upstream_refusal: Option<CoreError>,
    link_status: Option<LinkStatus>,
    /// Consecutive recoverable tick failures.
    tick_failures: u32,
    /// The failure that stopped the tick driver. Every later call reports
    /// it instead of waiting on sync that can no longer happen.
    stopped: Option<CoreError>,
}

/// How the tick driver treats a failed [`Db::tick`] (INV-API-23).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TickFailure {
    /// A passing condition (a full queue, a protocol hiccup the engine
    /// repairs by detaching the link): retry with bounded backoff.
    Recoverable,
    /// The store or schema is unusable: stop and report it.
    Fatal,
}

fn classify_tick_driver_error(error: &CoreError) -> TickFailure {
    use crate::db::ErrorCode::*;
    match error.code {
        // A refused upstream detaches only its link; the store is fine.
        Backpressure
        | Protocol
        | TransactionConflict
        | NotObserved
        | AuthorityChanged
        | StoreOpenedWithoutMigrations => TickFailure::Recoverable,
        Storage
        | UnsupportedStorageCodecs
        | Schema
        | Query
        | WriteRejected
        | HistoricalReadRequiresServer
        // The store closed under the driver: nothing more to tick.
        | Closed => TickFailure::Fatal,
    }
}

/// The driver's delay before retrying after `failures` consecutive
/// recoverable failures.
fn tick_retry_delay(failures: u32) -> Duration {
    TICK_RETRY_BASE_DELAY
        .saturating_mul(1 << failures.saturating_sub(1).min(16))
        .min(TICK_RETRY_MAX_DELAY)
}

/// The error a caller gets once the tick driver stopped on `error`.
fn stopped_driver_error(error: &CoreError) -> JazzError {
    let message = format!("the client's sync driver stopped: {error}");
    match error.code {
        // A store that closed under the driver reports as before `Closed`.
        crate::db::ErrorCode::Storage | crate::db::ErrorCode::Closed => JazzError::Storage(message),
        crate::db::ErrorCode::UnsupportedStorageCodecs => JazzError::UnsupportedStorage(message),
        _ => JazzError::Sync(message),
    }
}

#[derive(Clone, Copy, Debug)]
enum ClosedTransaction {
    Committed,
    RolledBack,
}

/// Items a public subscription stream holds before its forwarder stops
/// taking events from the core (where a backlog coalesces instead).
const SUBSCRIPTION_STREAM_ITEMS: usize = 16;

/// Moves one engine subscription's events to its public stream.
struct Forwarder {
    stream: CoreSubscriptionStream,
    /// The caller's query, which results are decoded against.
    query: Query,
    /// Bounded ([`SUBSCRIPTION_STREAM_ITEMS`]): while it is full, events
    /// wait in the core, which coalesces a backlog past its limit.
    sender: mpsc::Sender<SubscriptionStreamItem>,
    /// Set when the forwarder left events in the core because `sender` was
    /// full; the public stream asks for a tick once it reads.
    stalled: Rc<Cell<bool>>,
    cancellation: oneshot::Receiver<()>,
    /// The rows the public stream holds, in order.
    rows: Vec<SubscriptionOutputRow>,
    /// It asks for the server's answer and this client has no server:
    /// every delivery stays pending.
    unsettleable: bool,
}

impl Shared {
    fn encryption_entry(&self, table: &str) -> Option<&EncryptionEntry> {
        self.encryption_declarations.as_ref()?.tables.get(table)
    }

    fn state(&self) -> std::cell::RefMut<'_, State> {
        self.state.borrow_mut()
    }

    /// Drop the engine subscriptions whose public streams were dropped.
    /// Dropping one queues its unsubscription on the connection, so doing it
    /// as the public stream drops orders the unsubscription ahead of
    /// anything the caller asks next on the same connection.
    fn drop_cancelled(&self) {
        let cancelled: Vec<Forwarder> = {
            // A stream dropped while the state is borrowed is dropped by
            // the next tick instead.
            let Ok(mut state) = self.state.try_borrow_mut() else {
                return;
            };
            let mut cancelled = Vec::new();
            for mut forwarder in std::mem::take(&mut state.forwarders) {
                if forwarder.cancelled() {
                    cancelled.push(forwarder);
                } else {
                    state.forwarders.push(forwarder);
                }
            }
            cancelled
        };
        // Outside the state borrow: dropping each runs engine cleanup.
        drop(cancelled);
    }

    fn ensure_open(&self) -> Result<()> {
        let state = self.state.borrow();
        if state.closed {
            return Err(JazzError::Connection("client is shut down".to_owned()));
        }
        if let Some(error) = &state.stopped {
            return Err(stopped_driver_error(error));
        }
        Ok(())
    }

    fn tick_soon(&self) {
        self.work.notify_one();
    }

    /// Re-poll `poll` after every tick until it is ready.
    async fn until<T>(&self, mut poll: impl FnMut() -> Option<T>) -> Result<T> {
        let mut progress = self.progress.subscribe();
        loop {
            self.ensure_open()?;
            if let Some(value) = poll() {
                return Ok(value);
            }
            if !self.state.borrow().driven {
                self.tick().await;
                match self.state.borrow().tick_failures {
                    0 => tokio::task::yield_now().await,
                    failures => tokio::time::sleep(tick_retry_delay(failures)).await,
                }
                continue;
            }
            self.tick_soon();
            if progress.changed().await.is_err() {
                return Err(JazzError::ChannelClosed);
            }
        }
    }

    /// Start the background tick loop if it is not running.
    fn ensure_driven(self: &Rc<Self>) {
        if std::mem::replace(&mut self.state().driven, true) {
            return;
        }
        let driver = tokio::task::spawn_local(drive(Rc::downgrade(self), self.work.clone()));
        self.state().tasks.push(driver);
    }

    /// Await an engine future whose progress depends on ticks. Engine
    /// futures re-check their condition when polled and register no waker.
    async fn settle<T>(&self, future: impl std::future::Future<Output = T>) -> Result<T> {
        let mut future = pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        self.until(|| match future.as_mut().poll(&mut context) {
            Poll::Ready(value) => Some(value),
            Poll::Pending => None,
        })
        .await
    }

    /// [`Self::settle`] for a wait on the server: it fails once the link has
    /// stopped trying on its own ([`crate::link::LinkPhase::is_terminal`]:
    /// stopped, or refused a credential nothing can renew), instead of
    /// staying pending. An outage, and a refusal a new token can fix, keep
    /// it waiting (#3923).
    async fn settle_upstream<T>(&self, future: impl std::future::Future<Output = T>) -> Result<T> {
        let mut future = pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        self.until(|| match future.as_mut().poll(&mut context) {
            Poll::Ready(value) => Some(Ok(value)),
            Poll::Pending => self.upstream_ended().map(Err),
        })
        .await?
    }

    /// Tells the encryption runtime whether the link is up, when that
    /// changed since it was last told: up while it is live and not
    /// disconnected. A runtime that was never told takes the connection for
    /// up, so while the first attempt connects nothing is told, and the
    /// link first live is only noted; a link first seen down (disconnected,
    /// failed, stopped, or no server) is told, as is every change after.
    fn tell_encryption_link(&self) {
        use crate::link::LinkPhase;
        let Some(encryption) = &self.encryption else {
            return;
        };
        let paused = *self.upstream_paused.borrow();
        let phase = self
            .state
            .borrow()
            .link_status
            .as_ref()
            .map(|status| status.phase.clone());
        let online = !paused && phase == Some(LinkPhase::Live);
        match self.encryption_online.get() {
            // First live: the runtime took the connection for up already;
            // it is only noted that the link's state is reported from here.
            None if online => {
                self.encryption_online.set(Some(true));
                encryption.link_first_live();
            }
            // The first attempt is still on its way: as at any start.
            None if !paused && matches!(phase, None | Some(LinkPhase::Connecting)) => {}
            Some(told) if told == online => {}
            _ => {
                self.encryption_online.set(Some(online));
                encryption.link_changed(online);
            }
        }
    }

    /// Why the server ended the session this client states for a user of its
    /// host, if it did: no read is answered any more.
    fn session_ended(&self) -> Option<JazzError> {
        self.turn.as_ref()?;
        self.upstream_ended()
    }

    /// Why waits on the server can no longer succeed, if they cannot.
    fn upstream_ended(&self) -> Option<JazzError> {
        let state = self.state.borrow();
        let status = state.link_status.as_ref()?;
        if !status.phase.is_terminal() {
            return None;
        }
        Some(JazzError::Connection(format!(
            "the server link stopped ({:?}): {}",
            status.phase,
            status.reason.as_deref().unwrap_or("no reason given")
        )))
    }

    /// Tick the engine once. A recoverable failure is retried by the next
    /// tick; a fatal one, or one recoverable failure too many, stops the
    /// driver and is reported to every caller from then on.
    async fn tick(&self) {
        if self.state.borrow().stopped.is_some() {
            return;
        }
        // Before the tick flushes the connection: a stream dropped since the
        // last one unsubscribes in this flush, not the next.
        self.drop_cancelled();
        let result = self.db.tick().await;
        {
            let mut state = self.state();
            match result {
                Ok(()) => state.tick_failures = 0,
                Err(error) => match classify_tick_driver_error(&error) {
                    TickFailure::Recoverable if state.tick_failures < TICK_RECOVERY_ATTEMPTS => {
                        state.tick_failures += 1;
                        tracing::warn!(
                            %error,
                            failures = state.tick_failures,
                            "jazz client tick failed; retrying"
                        );
                    }
                    failure => {
                        tracing::error!(%error, ?failure, "jazz client sync driver stopped");
                        state.stopped = Some(error);
                    }
                },
            }
        }
        for line in self.db.take_slow_query_report(Some(&self.app)) {
            tracing::warn!(app = %self.app, "{line}");
        }
        self.forward();
        self.tell_encryption_link();
        // The encryption runtime goes on as far as it can without waiting.
        if let Some(encryption) = &self.encryption {
            encryption.after_tick();
        }
        // Waiters re-poll and see a stopped driver as an error.
        self.progress.send_modify(|generation| *generation += 1);
    }

    fn forward(&self) {
        let mut state = self.state();
        state.forwarders.retain_mut(|forwarder| {
            if forwarder.cancelled() {
                return false;
            }
            loop {
                // A full stream takes nothing more now: what the reader has
                // not read waits in the core, bounded by its backlog limit.
                if forwarder.sender.capacity() == 0 {
                    forwarder.stalled.set(true);
                    break;
                }
                let Some(event) = forwarder.stream.try_next_event() else {
                    break;
                };
                let item = match event {
                    SubscriptionEvent::Delta {
                        reset,
                        added,
                        updated,
                        removed,
                        settled,
                        coalesced,
                        ..
                    } => match forwarder.delta(self, reset, added, updated, removed) {
                        // Not yet settled at the tier the subscription asked for.
                        Ok(delta) => SubscriptionStreamItem::Delta(OrderedRowDelta {
                            pending: !settled || forwarder.unsettleable,
                            coalesced,
                            ..delta
                        }),
                        Err(error) => SubscriptionStreamItem::Rejected {
                            reason: SubscriptionRejectReason::UnsupportedShapeCapability {
                                detail: error.to_string(),
                            },
                        },
                    },
                    SubscriptionEvent::Rejected { reason, .. } => {
                        SubscriptionStreamItem::Rejected {
                            reason: SubscriptionRejectReason::UnsupportedShapeCapability {
                                detail: reason,
                            },
                        }
                    }
                    SubscriptionEvent::Closed => return false,
                };
                // The capacity checked above is this forwarder's: only it
                // sends, so the slot is still free.
                if forwarder.sender.try_send(item).is_err() {
                    return false;
                }
            }
            true
        });
    }
}

impl Forwarder {
    /// Its public stream was dropped.
    fn cancelled(&mut self) -> bool {
        !matches!(
            self.cancellation.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ) || self.sender.is_closed()
    }

    fn delta(
        &mut self,
        shared: &Shared,
        reset: bool,
        added_rows: Vec<SubscriptionOutputRow>,
        updated_rows: Vec<SubscriptionOutputRow>,
        removed_rows: Vec<RemovedRow>,
    ) -> Result<OrderedRowDelta> {
        let decoder = Decoder::new(shared, &self.query, Some(&shared.db));
        let mut delta = OrderedRowDelta::default();
        if reset {
            // A reset replaces the whole result: everything held leaves,
            // highest index first so each index is valid when applied.
            let previous = std::mem::take(&mut self.rows);
            for (index, row) in previous.iter().enumerate().rev() {
                delta.removed.push(OrderedRemoved {
                    id: decoder.key(row)?,
                    index,
                });
            }
        }
        for row in &removed_rows {
            let held = self.rows.iter().position(|held| {
                held.row_uuid() == row.row_uuid
                    && held.table() == row.table
                    && held.joined_rows() == row.joined.as_slice()
                    && held.union_arm() == row.union_arm.as_deref()
            });
            let id = match held {
                Some(at) => decoder.key(&self.rows.remove(at))?,
                None => jazz_db::values::occurrence_key(
                    row.row_uuid,
                    row.version,
                    &row.joined,
                    row.union_arm.as_deref(),
                ),
            };
            delta.removed.push(OrderedRemoved {
                id,
                index: row.index,
            });
        }
        for row in &updated_rows {
            let held = self.rows.iter().position(|held| {
                held.row_uuid() == row.row_uuid()
                    && held.table() == row.table()
                    && held.joined_rows() == row.joined_rows()
                    && held.union_arm() == row.union_arm()
            });
            // A row that only moved, or got a new version with the same
            // shown cells, carries no payload: they are what it was
            // delivered with.
            let changed = held.is_none_or(|at| {
                let before = &self.rows[at].row;
                before.is_deleted() != row.row.is_deleted() || !before.cells().eq(row.row.cells())
            });
            if let Some(at) = held {
                self.rows.remove(at);
            }
            // A row that only moved is not decoded.
            delta.updated.push(OrderedUpdated {
                id: decoder.key(&row.row)?,
                old_index: row.previous_index.unwrap_or(row.index),
                new_index: row.index,
                row: changed.then(|| decoder.subscription_row(row)).transpose()?,
                splices: row.splices.clone(),
            });
        }
        for row in &added_rows {
            let public = decoder.subscription_row(row)?;
            delta.added.push(OrderedAdded {
                id: public.id.clone(),
                index: row.index,
                row: public,
            });
        }
        let mut placements: Vec<SubscriptionOutputRow> =
            added_rows.into_iter().chain(updated_rows).collect();
        placements.sort_by_key(|row| row.index);
        for row in placements {
            let at = row.index.min(self.rows.len());
            self.rows.insert(at, row);
        }
        Ok(delta)
    }
}

/// Drives one client context until it shuts down or every facade is gone.
async fn drive(shared: Weak<Shared>, work: Arc<Notify>) {
    loop {
        {
            let Some(shared) = shared.upgrade() else {
                return;
            };
            if shared.state.borrow().closed {
                return;
            }
            shared.tick().await;
            let state = shared.state.borrow();
            if state.stopped.is_some() {
                return;
            }
            if state.tick_failures > 0 {
                let delay = tick_retry_delay(state.tick_failures);
                drop(state);
                drop(shared);
                tokio::time::sleep(delay).await;
                continue;
            }
        }
        tokio::select! {
            _ = work.notified() => {}
            _ = tokio::time::sleep(FALLBACK_TICK) => {}
        }
    }
}

/// What a connection attempt presents: its prelude's credentials, and the
/// `Authorization` header of its upgrade (an app's own bearer, which the
/// app's backend checks before it states the session to the core).
#[derive(Clone, Default)]
struct Credentials {
    auth: AuthConfig,
    authorization: Option<String>,
}

/// Drives the shared upstream link machine ([`UpstreamLink`]): this task owns
/// the socket and the timer, the machine decides when to connect, back off,
/// wait for a new credential or stop.
///
/// `paused` and `credentials` are subscribed before the first attempt, so a
/// change made before this task first runs is still seen.
async fn keep_upstream(
    shared: Weak<Shared>,
    connector: Arc<dyn NativeTransportConnector>,
    mut request: NativeTransportRequest,
    mut keeper: LinkKeeper,
    mut paused: watch::Receiver<bool>,
    mut credentials: watch::Receiver<Credentials>,
) {
    let mut connecting: Option<(AttemptId, NativeTransportFuture)> = None;
    let mut timer: Option<(TimerToken, std::pin::Pin<Box<tokio::time::Sleep>>)> = None;
    // Each tick may leave the database refusing the upstream on its own (a
    // server serving another history): the link then stops, as a binding
    // host stops it, instead of keeping a socket nothing syncs over.
    let mut progress = match shared.upgrade() {
        Some(shared) => shared.progress.subscribe(),
        None => return,
    };
    loop {
        for action in std::mem::take(&mut keeper.actions) {
            match action {
                LinkAction::Connect { attempt, .. } => {
                    if let Some(shared) = shared.upgrade() {
                        shared.state().connect_started = attempt.0;
                    }
                    connecting = Some((attempt, connector.connect(request.clone())));
                }
                LinkAction::Close(attempt) => {
                    if connecting
                        .as_ref()
                        .is_some_and(|(open, _)| *open == attempt)
                    {
                        connecting = None;
                    }
                    if keeper
                        .live
                        .as_ref()
                        .is_some_and(|(open, _)| *open == attempt)
                    {
                        keeper.live = None;
                        if let Some(shared) = shared.upgrade() {
                            detach(&shared);
                        }
                    }
                }
                LinkAction::ArmTimer { token, after_ms } => {
                    timer = Some((
                        token,
                        Box::pin(tokio::time::sleep(Duration::from_millis(after_ms))),
                    ));
                }
                LinkAction::CancelTimer(_) => timer = None,
            }
        }
        {
            let Some(shared) = shared.upgrade() else {
                return;
            };
            if shared.state.borrow().closed {
                return;
            }
            keeper.publish(&shared);
        }
        let input = tokio::select! {
            result = async { connecting.as_mut().expect("guarded").1.as_mut().await },
                if connecting.is_some() =>
            {
                let (attempt, _) = connecting.take().expect("guarded");
                match result {
                    Ok(link) => {
                        let Some(shared) = shared.upgrade() else {
                            return;
                        };
                        attach(&shared, link.transport).await;
                        shared.state().upstream_refusal = None;
                        keeper.live = Some((attempt, link.terminal));
                        LinkInput::Admitted(attempt)
                    }
                    Err(error) => {
                        tracing::debug!(%error, "jazz client upstream connect failed");
                        if let Some(shared) = shared.upgrade() {
                            shared.state().connect_failed = Some((attempt.0, error.to_string()));
                        }
                        LinkInput::Ended(attempt, link_failure(error))
                    }
                }
            }
            stopped = async { keeper.live.as_mut().expect("guarded").1.as_mut().await },
                if keeper.live.is_some() =>
            {
                tracing::debug!(?stopped, "jazz client upstream stopped");
                let (attempt, _) = keeper.live.take().expect("guarded");
                let mut for_user = false;
                if let Some(shared) = shared.upgrade() {
                    detach(&shared);
                    for_user = shared.turn.is_some();
                }
                LinkInput::Ended(attempt, terminal_failure(stopped, for_user))
            }
            changed = progress.changed(), if keeper.live.is_some() => {
                if changed.is_err() {
                    return;
                }
                let Some(shared) = shared.upgrade() else {
                    return;
                };
                let refusal = {
                    let state = shared.state.borrow();
                    state
                        .upstream
                        .as_ref()
                        .and_then(|upstream| shared.db.upstream_refusal(upstream))
                };
                let Some(refusal) = refusal else {
                    continue;
                };
                tracing::warn!(%refusal, "jazz client upstream refused by the database");
                let (attempt, _) = keeper.live.take().expect("guarded");
                detach(&shared);
                let message = refusal.to_string();
                shared.state().upstream_refusal = Some(refusal);
                LinkInput::Ended(attempt, LinkFailure::Fatal(message))
            }
            () = async { timer.as_mut().expect("guarded").1.as_mut().await },
                if timer.is_some() =>
            {
                let (token, _) = timer.take().expect("guarded");
                LinkInput::TimerFired(token)
            }
            changed = paused.changed() => {
                if changed.is_err() {
                    return;
                }
                LinkInput::SetOffline(*paused.borrow_and_update())
            }
            changed = credentials.changed() => {
                if changed.is_err() {
                    return;
                }
                let next = credentials.borrow_and_update().clone();
                request.auth = next.auth;
                request.authorization = next.authorization;
                LinkInput::CredentialUpdated
            }
        };
        keeper.handle(input);
    }
}

/// The client's [`UpstreamLink`] with the clock it is driven by, the actions
/// it still owes, and the established link it admitted.
struct LinkKeeper {
    link: UpstreamLink,
    started: tokio::time::Instant,
    actions: Vec<LinkAction>,
    live: Option<(AttemptId, NativeTransportTerminalFuture)>,
}

impl LinkKeeper {
    /// `held`: offline until released ([`JazzClient::release_held`]).
    fn new(held: bool) -> Self {
        let seed = Uuid::new_v4().as_u64_pair().0;
        let mut keeper = Self {
            link: UpstreamLink::new(LinkPolicy::default(), seed),
            started: tokio::time::Instant::now(),
            actions: Vec::new(),
            live: None,
        };
        if held {
            keeper.handle(LinkInput::SetOffline(true));
        }
        keeper.handle(LinkInput::ServerConfigured(true));
        keeper
    }

    fn handle(&mut self, input: LinkInput) {
        let now = self.started.elapsed().as_millis() as u64;
        let actions = self.link.handle(now, input);
        self.actions.extend(actions);
    }

    /// Hand the machine's view to the read gate and the status accessor.
    fn publish(&mut self, shared: &Shared) {
        crate::db::block_on(shared.db.set_remote_link_hint(self.link.remote_link_hint()));
        let mut changed = false;
        for event in self.link.drain_events() {
            match event {
                LinkEvent::Status(status) => {
                    shared.state().link_status = Some(status);
                    changed = true;
                }
                LinkEvent::AuthFailed { .. } => {
                    shared.state().auth_refusals += 1;
                    changed = true;
                }
                LinkEvent::AuthRestored => {}
            }
        }
        // Status readers (`JazzClient::status_changes`) re-read it.
        if changed {
            // Before anything reads the new status: a write that follows it
            // must not wait for the next tick to be online or offline.
            shared.tell_encryption_link();
            shared.progress.send_modify(|generation| *generation += 1);
        }
    }
}

/// A failed connection attempt, as the shared link classifies it. A
/// connector's `Terminal` (TLS, a proxy refusing the upgrade) can clear on
/// its own, so it is a refusal the link retries.
fn link_failure(error: NativeTransportError) -> LinkFailure {
    match error {
        NativeTransportError::AuthRejected(message) => LinkFailure::AuthRejected {
            reason: AuthFailureReason::from_message(&message),
            message,
        },
        NativeTransportError::Terminal(message) => LinkFailure::Refused(message),
        NativeTransportError::Retryable(message) => LinkFailure::Network(message),
        NativeTransportError::Wire(error) => LinkFailure::from_wire_error(&error, false),
    }
}

/// How an established link ended. Losing an admitted link is an outage,
/// whatever the transport calls it, unless the server refused the credential
/// or ended it with a wire error, which the link classifies.
fn terminal_failure(stopped: NativeTransportTerminal, for_user: bool) -> LinkFailure {
    match stopped {
        NativeTransportTerminal::Failed(error @ NativeTransportError::AuthRejected(_)) => {
            link_failure(error)
        }
        // The server ended the session. A client's own reconnects, for the
        // backend to say who is signed in now. One a trusted client states for
        // a user would state the same again: that is up to its `for_user`.
        NativeTransportTerminal::Failed(NativeTransportError::Wire(error)) if !for_user => {
            LinkFailure::Network(error.message)
        }
        NativeTransportTerminal::Failed(NativeTransportError::Wire(error)) => {
            LinkFailure::from_wire_error(&error, true)
        }
        NativeTransportTerminal::Failed(
            NativeTransportError::Terminal(message) | NativeTransportError::Retryable(message),
        )
        | NativeTransportTerminal::PeerClosed(message) => LinkFailure::Network(message),
        NativeTransportTerminal::OwnerDropped => {
            LinkFailure::Network("upstream connection dropped".to_owned())
        }
    }
}

async fn attach(shared: &Shared, transport: Box<dyn crate::wire::WireTransport + Send>) {
    let upstream = shared
        .db
        .connect_upstream(Box::new(WireTransportAdapter::current(transport)))
        .await;
    shared.state().upstream = Some(upstream);
    shared.tick_soon();
}

fn detach(shared: &Shared) -> bool {
    let upstream = shared.state().upstream.take();
    upstream.is_some_and(|upstream| shared.db.detach_connection(&upstream))
}

impl JazzClient {
    /// Open a local client with no target-specific network adapter.
    ///
    /// An empty `server_url` is an offline client. Native online applications
    /// use [`Self::connect_with_native_transport`] from their process or
    /// binding composition crate.
    pub async fn connect(context: AppContext) -> Result<Self> {
        Self::connect_inner(context, None, None, None, false, None).await
    }

    /// Connect using a transport selected at a native composition point.
    pub async fn connect_with_native_transport(
        context: AppContext,
        connector: Arc<dyn NativeTransportConnector>,
    ) -> Result<Self> {
        Self::connect_inner(context, Some(connector), None, None, false, None).await
    }

    /// Connect as a user of an app whose backend (`createJazz`) signs its
    /// users in with the app's own bearer token (or as a trusted backend
    /// client of it, stating a stand-in `backend_secret` and no session): the token travels as
    /// `Authorization: Bearer` on the upgrade, and `context.backend_session`
    /// states the user it names (with the account the backend's sign-in
    /// returned). The backend checks the one against the other and vouches
    /// for the session to the core; the client holds no backend secret.
    pub async fn connect_with_native_transport_bearer(
        context: AppContext,
        connector: Arc<dyn NativeTransportConnector>,
        bearer: String,
    ) -> Result<Self> {
        Self::connect_with(context, Some(connector), Some(bearer), None).await
    }

    /// [`Self::connect_with_native_transport_bearer`], but nothing reaches
    /// the server until [`Self::release_held`]: for a session the server has not
    /// verified yet (one opened offline from what this device remembers), so
    /// no request is made, and nothing uploads, under it. Local reads and
    /// writes work meanwhile; writes queue for upload.
    pub async fn connect_with_native_transport_bearer_held(
        context: AppContext,
        connector: Arc<dyn NativeTransportConnector>,
        bearer: String,
    ) -> Result<Self> {
        Self::connect_with_held(context, connector, bearer, None).await
    }

    /// Any of the connections above, optionally with end-to-end encryption
    /// ([`ClientEncryption`]): `connector` is the native transport (none for
    /// an offline client), `bearer` an app's own token (see
    /// [`Self::connect_with_native_transport_bearer`]).
    ///
    /// An app that declares encryption opens only with `encryption`. Build
    /// its hooks from the same app and schema version as `context.schema`,
    /// using the app ID and environment this client opens.
    pub async fn connect_with(
        context: AppContext,
        connector: Option<Arc<dyn NativeTransportConnector>>,
        bearer: Option<String>,
        encryption: Option<ClientEncryption>,
    ) -> Result<Self> {
        let Some(bearer) = bearer else {
            return Self::connect_inner(context, connector, None, encryption, false, None).await;
        };
        let Some(connector) = connector else {
            return Err(JazzError::Connection(
                "a bearer connection needs a native transport".to_owned(),
            ));
        };
        Self::connect_bearer(context, connector, bearer, encryption, false).await
    }

    /// [`Self::connect_with`] for a bearer, held as
    /// [`Self::connect_with_native_transport_bearer_held`] is: nothing
    /// reaches the server until [`Self::release_held`].
    pub async fn connect_with_held(
        context: AppContext,
        connector: Arc<dyn NativeTransportConnector>,
        bearer: String,
        encryption: Option<ClientEncryption>,
    ) -> Result<Self> {
        Self::connect_bearer(context, connector, bearer, encryption, true).await
    }

    async fn connect_bearer(
        context: AppContext,
        connector: Arc<dyn NativeTransportConnector>,
        bearer: String,
        encryption: Option<ClientEncryption>,
        held: bool,
    ) -> Result<Self> {
        // A trusted backend client states a stand-in secret its credential
        // on the upgrade vouches for, and the backend replaces with its own.
        let trusted = context.backend_secret.is_some() && context.backend_session.is_none();
        if context.backend_session.is_none() && !trusted {
            return Err(JazzError::Connection(
                "a bearer connection states the user's session (backend_session), or, for a \
                 trusted backend client, a stand-in backend_secret"
                    .to_owned(),
            ));
        }
        Self::connect_inner(
            context,
            Some(connector),
            Some(format!("Bearer {bearer}")),
            encryption,
            held,
            None,
        )
        .await
    }

    async fn connect_inner(
        context: AppContext,
        connector: Option<Arc<dyn NativeTransportConnector>>,
        authorization: Option<String>,
        encryption: Option<ClientEncryption>,
        held: bool,
        acting_for: Option<ActingFor>,
    ) -> Result<Self> {
        let has_server = !context.server_url.is_empty();
        let connector = match (has_server, connector) {
            (false, _) => None,
            (true, Some(connector)) => Some(connector),
            (true, None) => {
                return Err(JazzError::Connection(
                    "a server_url needs a native transport: use \
                     JazzClient::connect_with_native_transport"
                        .to_owned(),
                ));
            }
        };
        // A core governs a stated session only by the bundle it is pinned
        // to, and refuses one without: say so here, not as a refusal later.
        if has_server
            && context.backend_session.is_some()
            && authorization.is_none()
            && context.bundle.is_none()
        {
            return Err(JazzError::Connection(
                "a backend_session needs `bundle`: the published permissions bundle \
                 (as deploying the app returns it) its user is checked by"
                    .to_owned(),
            ));
        }
        let default_session = default_session_from_context(&context);
        let core_schema = crate::schema::JazzSchema::new(&context.schema)
            .map_err(|error| JazzError::Schema(error.to_string()))?;
        let identity = core_identity(&context, client_id(&context)?, default_session.as_ref())?;
        let mut config = DbConfig::new(core_schema, identity);
        // An app that declares encryption opens with the hooks the layer
        // above built from its declarations; without them it is refused.
        #[cfg(feature = "e2ee-client")]
        let encryption = match encryption {
            Some(encryption) => {
                config = config.with_e2ee(Rc::clone(&encryption.hooks));
                config.add_creator_as_member = encryption.add_creator_as_member;
                Some(encryption)
            }
            None => None,
        };
        #[cfg(not(feature = "e2ee-client"))]
        let _ = encryption;
        #[cfg(feature = "e2ee-client")]
        let encryption_declarations = encryption
            .as_ref()
            .map(|encryption| encryption.hooks.declarations().clone());
        #[cfg(not(feature = "e2ee-client"))]
        let encryption_declarations = None;
        crate::binding_host::refuse_encrypted_app(&config)
            .map_err(|error| JazzError::Schema(error.to_string()))?;
        config.migrations = context.migrations.clone();
        let db = match context.storage {
            ClientStorage::Memory => Db::open(config).await,
            ClientStorage::Persistent => {
                Db::open_at(
                    config,
                    &context.data_dir.join(STORE_FILE),
                    FileOptions::default(),
                )
                .await
            }
        }
        .map_err(|error| match error.code {
            crate::db::ErrorCode::UnsupportedStorageCodecs => {
                JazzError::UnsupportedStorage(error.message)
            }
            _ => JazzError::Storage(error.to_string()),
        })?;
        // Its writes queue for a server from the start, connected or not.
        crate::db::block_on(db.become_replica())
            .map_err(|error| JazzError::Storage(error.to_string()))?;
        if let Some(session) = default_session.as_ref() {
            crate::db::block_on(
                db.set_identity_claims(identity.author, session_claims_to_core_claims(session)?),
            );
        }
        let db = Rc::new(db);
        let work = Arc::new(Notify::new());
        // The runtime of an encrypted device, started over the open
        // database; it asks for a tick through `work`.
        #[cfg(feature = "e2ee-client")]
        let runtime = encryption.and_then(|encryption| {
            let wake = Arc::clone(&work);
            encryption
                .start
                .map(|start| start(Rc::clone(&db), Rc::new(move || wake.notify_one())))
        });
        #[cfg(not(feature = "e2ee-client"))]
        let runtime: Option<Rc<dyn EncryptionRuntime>> = None;
        let (progress, _) = watch::channel(0);
        let trusted = context.admin_secret.is_some()
            || (context.backend_secret.is_some()
                && context.backend_session.is_none()
                && context.jwt_token.is_none());
        let opened_with = match &connector {
            Some(connector) if trusted && context.admin_secret.is_none() => Some(OpenedWith {
                context: context.clone(),
                connector: Arc::clone(connector),
            }),
            _ => None,
        };
        let mut session = stated_session(&context, authorization.is_some(), acting_for.is_some())?;
        if let (Some(serde_json::Value::Object(session)), Some(user)) = (&mut session, &acting_for)
        {
            session.insert("authenticatedAt".into(), user.authenticated_at_ms.into());
        }
        let (turn, first_load, unreported) = match acting_for {
            Some(user) => (Some(user.turn), Some(user.first_load), user.unreported),
            None => (None, None, Vec::new()),
        };
        let shared = Rc::new(Shared {
            db,
            encryption: runtime,
            encryption_online: Cell::new(None),
            encryption_declarations,
            app: context.app_id.to_string(),
            identity,
            schema: context.schema.clone(),
            work: work.clone(),
            progress,
            waits_ended: watch::Sender::new(false),
            upstream_paused: watch::channel(held).0,
            credentials: watch::channel(Credentials {
                auth: AuthConfig {
                    // With the backend secret, a client's own proof is the
                    // backend relaying that client (a device account).
                    jwt_token: if context.backend_session.is_some() {
                        None
                    } else {
                        context.jwt_token.clone()
                    },
                    backend_secret: context.backend_secret.clone(),
                    admin_secret: context.admin_secret.clone(),
                    backend_session: session,
                    // A native client signs its proof for the app id it
                    // founds under.
                    local_first_founding: None,
                    local_first_audience: None,
                },
                authorization: authorization.clone(),
            })
            .0,
            serverless: connector.is_none(),
            opened_with,
            turn,
            writes_elsewhere: RefCell::default(),
            first_load,
            unreported: RefCell::new(unreported.into()),
            uploads_open: Arc::new(()),
            trusted,
            state: RefCell::new(State {
                held,
                ..State::default()
            }),
        });

        if connector.is_none() {
            // Still a replica: its writes queue for upload, so a store opened
            // without a server keeps them for the first one it connects to.
            crate::db::block_on(shared.db.set_remote_link_hint(RemoteLinkHint::NoServer));
        }
        if let Some(connector) = connector {
            let wake = work.clone();
            let paused = shared.upstream_paused.subscribe();
            let mut credentials = shared.credentials.subscribe();
            let initial = credentials.borrow_and_update().clone();
            let request = NativeTransportRequest {
                requested_link: NativeTransportLink::OrdinarySession,
                server_url: context.server_url.clone(),
                app_id: context.app_id,
                peer_identity: identity.author,
                auth: initial.auth,
                authorization: initial.authorization,
                bundle: context.bundle.clone(),
                wake: Arc::new(move || wake.notify_one()),
            };
            // Open returns with the local store, as TS's does: the first
            // attempt runs in the keeper like every later one, so a refusal
            // reaches the link's status (and ends waits it makes hopeless)
            // however fast or slow the server answers it.
            let mut keeper = LinkKeeper::new(held);
            keeper.publish(&shared);
            let keeper = tokio::task::spawn_local(keep_upstream(
                Rc::downgrade(&shared),
                connector,
                request,
                keeper,
                paused,
                credentials,
            ));
            shared.state().tasks.push(keeper);
            shared.ensure_driven();
        }
        // The runtime's loop runs between ticks, so a client with one is
        // driven from the start, with or without a server.
        if shared.encryption.is_some() {
            shared.ensure_driven();
        }
        Ok(Self {
            write_context: None,
            branch: None,
            waits_end: Vec::new(),
            shared,
        })
    }

    fn db(&self) -> Result<&Db> {
        self.shared.ensure_open()?;
        Ok(&self.shared.db)
    }

    fn transaction_id(&self) -> Option<OpenTransactionId> {
        self.write_context
            .as_ref()
            .and_then(|context| context.transaction_id)
    }

    /// The explicit session a read runs as, with its claims: carried by the
    /// read itself ([`crate::db::PreparedQuery::with_identity_claims`]), so each
    /// handle's reads evaluate with its own session's claims. Registering
    /// them per author would let another handle for the same user (other
    /// claims) change what this handle's live reads show.
    fn read_session(&self) -> Result<Option<(AuthorSubject, BTreeMap<String, CoreValue>)>> {
        let Some(session) = self
            .write_context
            .as_ref()
            .and_then(|context| context.session())
        else {
            return Ok(None);
        };
        Ok(Some((
            session.author_subject()?,
            session_claims_to_core_claims(session)?,
        )))
    }

    /// `query` prepared for this handle's reads: with its session's own
    /// claims when it acts for one, and that session's author.
    fn prepare_read(
        &self,
        query: &Query,
    ) -> Result<(crate::db::PreparedQuery, Option<AuthorSubject>)> {
        let prepared = self.prepare(query)?;
        Ok(match self.read_session()? {
            Some((author, claims)) => (prepared.with_identity_claims(author, claims), Some(author)),
            None => (prepared, None),
        })
    }

    /// The explicit session writes run as, with its claims registered for
    /// policy evaluation (and so carried to the core with its writes).
    ///
    /// Handles of one account can carry different claims over the same
    /// database, so the write names its own claims rather than relying on
    /// whichever were registered for the account last.
    fn session_identity(&self) -> Result<Option<WriteIdentity>> {
        let Some(session) = self
            .write_context
            .as_ref()
            .and_then(|context| context.session())
        else {
            return Ok(None);
        };
        let author = session.author_subject()?;
        let claims = session_claims_to_core_claims(session)?;
        crate::db::block_on(self.shared.db.set_identity_claims(author, claims.clone()));
        Ok(Some(WriteIdentity::session(author, claims)))
    }

    fn write_identity(&self) -> Result<WriteIdentity> {
        if let Some(context) = &self.write_context
            && let Some(attribution) = &context.attribution
        {
            if context.session.is_some() {
                return Err(JazzError::Write(
                    "attribution cannot override the permission session".into(),
                ));
            }
            let author = AuthorSubject::from_untrusted_canonical(attribution)
                .map_err(|error| JazzError::Write(error.to_string()))?;
            if author.account_id().is_none() {
                return Err(JazzError::Write(
                    "attribution requires an admitted account identity".into(),
                ));
            }
            if !self.shared.trusted && !self.shared.serverless {
                return Err(JazzError::Write(
                    "attribution requires a trusted serving node".into(),
                ));
            }
            return Ok(WriteIdentity::Attribution(author));
        }
        Ok(self.session_identity()?.unwrap_or(WriteIdentity::Database))
    }

    /// Validate a public write-context physical-millisecond timestamp.
    fn write_updated_at(&self) -> Result<Option<u64>> {
        let Some(context) = self.write_context.as_ref() else {
            return Ok(None);
        };
        let Some(updated_at) = context.updated_at() else {
            return Ok(None);
        };
        if context.transaction_id().is_some() {
            return Err(JazzError::Write(
                "updated_at is not supported for transaction-scoped writes".to_owned(),
            ));
        }
        if updated_at > crate::time::HLC_MAX_PHYSICAL_MS {
            return Err(JazzError::Write(format!(
                "updated_at {updated_at} exceeds the packed-HLC physical millisecond range"
            )));
        }
        Ok(Some(updated_at))
    }

    fn reject_updated_at_override(&self, operation: &str) -> Result<()> {
        if self.write_updated_at()?.is_some() {
            return Err(JazzError::Write(format!(
                "updated_at is not supported for {operation}"
            )));
        }
        Ok(())
    }

    fn table_schema(&self, table: &str) -> Result<&TableSchema> {
        self.shared
            .schema
            .get(&TableName::new(table))
            .ok_or_else(|| JazzError::Write(format!("unknown table {table}")))
    }

    fn core_cells(
        &self,
        table: &str,
        values: HashMap<String, Value>,
    ) -> Result<BTreeMap<String, CoreValue>> {
        let table_schema = self.table_schema(table)?;
        values
            .into_iter()
            .map(|(name, value)| {
                let column = table_schema.columns.column(&name).ok_or_else(|| {
                    JazzError::Write(format!("unknown column {name} on table {table}"))
                })?;
                Ok((name, public_to_core_value_for_column(value, column)?))
            })
            .collect()
    }

    fn ordered_values(&self, table: &str, values: &HashMap<String, Value>) -> Result<Vec<Value>> {
        let encryption = self.shared.encryption_entry(table);
        self.table_schema(table)?
            .columns
            .columns
            .iter()
            .map(|column| {
                let name = column.name_str();
                let (default, nullable) = match encryption.and_then(|entry| entry.columns.get(name))
                {
                    Some(column) => (&column.plain.default, column.plain.nullable),
                    None => (&column.default, column.nullable),
                };
                values
                    .get(name)
                    .cloned()
                    .or_else(|| default.clone())
                    .or_else(|| nullable.then_some(Value::Null))
                    // Keep a placeholder in the stored schema's column order
                    // for a token the encryption hooks generate.
                    .or_else(|| is_equality_token_column(encryption, name).then_some(Value::Null))
                    .ok_or_else(|| {
                        JazzError::Write(format!("insert is missing required column {name}"))
                    })
            })
            .collect()
    }

    /// Record a committed write and ask for its upload.
    fn committed(&self, seq: u64) -> TransactionId {
        let id = TransactionId::from_committed_tx(TxId {
            time: crate::time::TxTime(seq),
            node: self.shared.identity.node,
        });
        self.shared.state().writes.insert(id, seq);
        self.shared.tick_soon();
        if let Some(turn) = &self.shared.turn {
            turn.request(true);
        }
        id
    }

    fn staged(&self, transaction_id: OpenTransactionId) {
        self.shared
            .state()
            .transactions
            .insert(transaction_id, true);
    }

    fn ensure_transaction_open(&self, transaction_id: OpenTransactionId) -> Result<()> {
        let state = self.shared.state.borrow();
        if state.transactions.contains_key(&transaction_id) {
            return Ok(());
        }
        Err(JazzError::Write(
            match state.closed_transactions.get(&transaction_id) {
                Some(ClosedTransaction::Committed) => {
                    format!("open transaction {transaction_id} is already committed")
                }
                Some(ClosedTransaction::RolledBack) | None => format!(
                    "open transaction {transaction_id} has already been completed or was never opened"
                ),
            },
        ))
    }

    /// The open transaction a transaction-scoped handle stages into.
    fn open_transaction(&self) -> Result<Option<OpenTransactionId>> {
        let Some(transaction_id) = self.transaction_id() else {
            return Ok(None);
        };
        self.ensure_transaction_open(transaction_id)?;
        Ok(Some(transaction_id))
    }

    fn prepare(&self, query: &Query) -> Result<crate::db::PreparedQuery> {
        self.db()?
            .prepare_query(query)
            .map_err(|error| JazzError::Query(error.to_string()))
    }

    /// Subscribe to a query.
    ///
    /// Returns a stream of row deltas as the data changes.
    pub async fn subscribe(&self, query: Query) -> Result<SubscriptionStream> {
        self.subscribe_with_read_tier(query, ReadTier::Remote).await
    }

    /// Subscribe local first, waiting up to `first_load_remote_wait` for the
    /// server's answer before the first delivery.
    ///
    /// While the server could answer, the stream withholds its opening
    /// until the server has answered, the link is lost, or the wait elapses.
    /// Offline, without a server, or with a zero wait it opens on local data
    /// at once. Afterwards it behaves exactly like [`ReadTier::LocalFirst`].
    pub async fn subscribe_local_first(
        &self,
        query: Query,
        first_load_remote_wait: Duration,
    ) -> Result<SubscriptionStream> {
        self.subscribe_with_opts(query, local_first_opts(first_load_remote_wait))
            .await
    }

    /// One-shot local-first query that waits up to `first_load_remote_wait`
    /// for the server's answer, then answers locally.
    pub async fn query_local_first(
        &self,
        query: Query,
        first_load_remote_wait: Duration,
    ) -> Result<Vec<QueryResult>> {
        if self.transaction_id().is_some() {
            return self.query(query, ReadTier::LocalFirst).await;
        }
        self.query_with_opts(query, local_first_opts(first_load_remote_wait))
            .await
    }

    /// Subscribe using a product-level read tier.
    pub async fn subscribe_with_read_tier(
        &self,
        query: Query,
        tier: ReadTier,
    ) -> Result<SubscriptionStream> {
        self.subscribe_with_opts(query, ReadOpts::for_read_tier(tier))
            .await
    }

    /// Subscribe to a query with explicit core read options.
    pub async fn subscribe_with_opts(
        &self,
        query: Query,
        opts: ReadOpts,
    ) -> Result<SubscriptionStream> {
        if self.transaction_id().is_some() {
            return Err(JazzError::Query(
                "subscriptions in a transaction are not supported".to_owned(),
            ));
        }
        let mut opts = self.first_load_opts(opts);
        let unsettleable = self.shared.serverless && opts.tier != ReadTier::LocalOnly;
        let _turn = if waits_for_server(&opts) {
            self.turn_for(&mut opts).await?
        } else {
            None
        };
        let tier = opts.tier;
        let stream = self.open_core_subscription(&with_history_identity(&query), opts)?;
        let (sender, receiver) = mpsc::channel(SUBSCRIPTION_STREAM_ITEMS);
        let (cancel, cancellation) = oneshot::channel();
        let stalled = Rc::new(Cell::new(false));
        self.shared.state().forwarders.push(Forwarder {
            stream,
            query,
            sender,
            stalled: stalled.clone(),
            cancellation,
            rows: Vec::new(),
            unsettleable,
        });
        // One that opens on local data still goes on to the server's.
        if tier != ReadTier::LocalOnly
            && let Some(turn) = &self.shared.turn
        {
            turn.request(true);
        }
        self.shared.ensure_driven();
        self.shared.tick_soon();
        let shared = Rc::downgrade(&self.shared);
        let refill = Rc::downgrade(&self.shared);
        Ok(SubscriptionStream::new(
            receiver,
            cancel,
            Box::new(move || {
                if let Some(shared) = shared.upgrade() {
                    shared.drop_cancelled();
                    shared.tick_soon();
                }
            }),
            Box::new(move || {
                // The forwarder stopped at a full stream: forward the rest.
                if stalled.replace(false)
                    && let Some(shared) = refill.upgrade()
                {
                    shared.tick_soon();
                }
            }),
        ))
    }

    fn open_core_subscription(
        &self,
        query: &Query,
        opts: ReadOpts,
    ) -> Result<CoreSubscriptionStream> {
        let (prepared, session) = self.prepare_read(query)?;
        let opts = self.branch_opts(opts);
        let db = self.db()?;
        // An opening that waits for the server also waits, within the same
        // deadline, for what the encryption runtime establishes.
        let waiting = opts.waiting_deadline().and_then(|deadline| {
            let reader = self.shared.encryption.as_ref()?.waiting_reader()?;
            Some(reader.hold_opening(deadline))
        });
        let mut stream = crate::db::block_on(async {
            match session {
                Some(author) => db.subscribe_for_identity(&prepared, opts, author).await,
                None => db.subscribe(&prepared, opts).await,
            }
        })
        .map_err(|error| JazzError::Query(error.to_string()))?;
        if let Some(hold) = waiting {
            stream.hold_opening(hold);
        }
        Ok(stream)
    }

    /// One-shot query with read tier.
    pub async fn query(&self, query: Query, tier: ReadTier) -> Result<Vec<QueryResult>> {
        self.query_with_opts(query, ReadOpts::for_read_tier(tier))
            .await
    }

    /// Execute a query providing all read options.
    ///
    /// A [`ReadTier::Remote`] read, and a local-first read that waits for
    /// the server, return the first answer of a subscription held for the
    /// read: the server's settled result once it arrives.
    pub fn query_with_opts(
        &self,
        query: Query,
        opts: ReadOpts,
    ) -> impl std::future::Future<Output = Result<Vec<QueryResult>>> + '_ {
        // Concurrent reads would otherwise embed each SQL future in the caller's stack frame.
        Box::pin(self.read_query(query, opts))
    }

    async fn read_query(&self, query: Query, opts: ReadOpts) -> Result<Vec<QueryResult>> {
        let read = with_history_identity(&query);
        let mut opts = self.first_load_opts(self.branch_opts(opts));
        let rows = if let Some(transaction_id) = self.open_transaction()? {
            let hydrates = opts.tier == ReadTier::Remote
                || !self
                    .shared
                    .state
                    .borrow()
                    .mergeable_transactions
                    .contains(&transaction_id);
            let _turn = if hydrates { self.turn().await? } else { None };
            // A transaction opened for a session reads as that session.
            let (prepared, session) = self.prepare_read(&read)?;
            let db = self.db()?;
            // A client's serializable read hydrates from the authority,
            // which needs ticks to answer. A branch view composes over the
            // staged writes of a mergeable transaction; a serializable one
            // refuses it (its read set is the root view's alone).
            let tx = db.tx_ref(transaction_id);
            let read =
                tx.all_prepared_in(&prepared, false, session, opts.tier, &opts.read_view.source);
            self.unless_waits_end(async {
                match self.shared.turn {
                    Some(_) => self.shared.settle_upstream(read).await,
                    None => self.shared.settle(read).await,
                }
            })
            .await?
            .map_err(|error| {
                if opts.tier == ReadTier::Remote {
                    JazzError::QueryFailed(error)
                } else {
                    JazzError::Query(error.to_string())
                }
            })?
        } else if waits_for_server(&opts) {
            let _turn = self.turn_for(&mut opts).await?;
            let remote = opts.tier == ReadTier::Remote;
            let mut stream = self.open_core_subscription(&read, opts)?;
            let answer = self
                .unless_waits_end(self.shared.until(|| match stream.try_next_event() {
                    Some(event) => Some(Ok(event)),
                    None if remote => self.shared.session_ended().map(Err),
                    None => None,
                }))
                .await??;
            match answer {
                SubscriptionEvent::Delta { mut added, .. } => {
                    added.sort_by_key(|row| row.index);
                    added.into_iter().map(|row| row.row).collect()
                }
                SubscriptionEvent::Rejected { reason, .. } => return Err(JazzError::Query(reason)),
                SubscriptionEvent::Closed => {
                    return Err(JazzError::Query("the read closed before answering".into()));
                }
            }
        } else {
            if let Some(turn) = &self.shared.turn {
                turn.request(false);
            }
            let (prepared, session) = self.prepare_read(&read)?;
            let db = self.db()?;
            // Array relations nest in their parents' cells, as a
            // subscription's rows carry them, read as the same session as
            // the roots.
            let read_local =
                || crate::db::block_on(db.all_nested(&prepared, opts.clone(), session));
            // A row whose large values are still being fetched answers once
            // their chunks arrive, while the upstream that will send them is
            // connected.
            self.unless_waits_end(self.shared.until(|| match read_local() {
                Err(error) if error.is_missing_chunks() && db.awaiting_chunks() => None,
                result => Some(result),
            }))
            .await?
            .map_err(|error| JazzError::Query(error.to_string()))?
        };
        Decoder::new(&self.shared, &query, None).results(&rows)
    }

    /// A one-shot read of the database as it was at `opts`' [`ReadOpts::as_of`]
    /// moment, answered by the server (SPEC 11.1): the rows, and the
    /// authority position the read was answered at (a hybrid-clock
    /// timestamp: [`crate::db::shard::hlc_ms`] gives its time). Waits for the
    /// server while offline; refused inside a transaction.
    pub async fn query_as_of(
        &self,
        query: Query,
        opts: ReadOpts,
    ) -> Result<(Vec<QueryResult>, u64)> {
        if opts.as_of.is_none() {
            return Err(JazzError::Query("query_as_of needs ReadOpts::as_of".into()));
        }
        if self.open_transaction()?.is_some() {
            return Err(JazzError::Query(
                "Reading as of a past time inside a transaction is not supported: a \
                 transaction reads its own snapshot"
                    .into(),
            ));
        }
        let read = with_history_identity(&query);
        let opts = self.branch_opts(opts);
        let bytes =
            postcard::to_allocvec(&read).map_err(|error| JazzError::Query(error.to_string()))?;
        let scope = self.read_session()?;
        let _turn = self.turn().await?;
        let db = self.db()?;
        let (result, _, at) =
            self.unless_waits_end(self.shared.settle_upstream(
                db.all_serialized_query_answered(&bytes, opts, None, scope, None),
            ))
            .await?
            .map_err(JazzError::QueryFailed)?;
        let rows = match result {
            crate::db::SerializedReadResult::Rows(rows) => rows,
            crate::db::SerializedReadResult::Relation(snapshot) => snapshot.rows,
        };
        let at = at.ok_or_else(|| JazzError::Query("the read named no position".into()))?;
        Ok((Decoder::new(&self.shared, &query, None).results(&rows)?, at))
    }

    /// Read a byte range from a bytes or string cell.
    ///
    /// Only intersecting large-value chunks are read. Explicit backend
    /// sessions (`for_session`) and transaction-scoped reads are not
    /// supported.
    pub async fn read_value_range(
        &self,
        table: &str,
        object_id: ObjectId,
        column: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<u8>> {
        self.reject_branch("a byte-range read")?;
        if let Some(context) = &self.write_context {
            if context.transaction_id.is_some() {
                return Err(JazzError::Query(
                    "byte-range reads in a transaction are not supported".into(),
                ));
            }
            if context.session().is_some() {
                return Err(JazzError::Query(
                    "byte-range reads with an explicit session are not supported".into(),
                ));
            }
        }
        let _turn = self.turn().await?;
        let db = self.db()?;
        self.unless_waits_end(async {
            db.read_value_range(table, RowUuid(*object_id.uuid()), column, range)
                .await
                .map_err(|error| JazzError::Query(error.to_string()))
        })
        .await
    }

    /// Stream one bytes, text or JSON cell into a new row from a reader.
    ///
    /// `values` supplies the other columns and must omit `column`. The value
    /// is chunked as it streams and the row is published only after EOF.
    /// Transaction, explicit session and attribution contexts are not
    /// supported and are rejected before the reader is consumed.
    #[cfg(not(target_family = "wasm"))]
    pub async fn insert_streaming_value<R>(
        &self,
        table: &str,
        values: HashMap<String, Value>,
        column: &str,
        reader: R,
    ) -> Result<(ObjectId, TransactionId)>
    where
        R: std::io::Read + Send + 'static,
    {
        self.reject_updated_at_override("streaming inserts")?;
        self.reject_branch("a streaming insert")?;
        if let Some(context) = &self.write_context {
            if context.transaction_id.is_some() {
                return Err(JazzError::Write(
                    "streaming inserts in a transaction are not supported".into(),
                ));
            }
            if context.session().is_some() || context.attribution.is_some() {
                return Err(JazzError::Write(
                    "streaming inserts with an explicit session or attribution are not supported"
                        .into(),
                ));
            }
        }
        let kind = crate::db::StreamingMutationKind::Insert;
        let (id, mut upload) = self
            .begin_streaming_upload_for(kind, table, None, values, column)
            .await?;
        upload.upload = self
            .db()?
            .feed_streaming_value_from_reader(upload.upload, reader)
            .await
            .map_err(write_error)?;
        let (id, written) = self.finish_streaming_upload(upload, kind, Some(id)).await?;
        Ok((id, written.expect("standalone insert commits")))
    }

    /// Open an upload for a known mutation, reserving a new row ID if needed.
    /// Prepare a missing space key before touching the source. Finish with the
    /// returned row ID and the same mutation kind.
    pub async fn begin_streaming_upload_for(
        &self,
        kind: crate::db::StreamingMutationKind,
        table: &str,
        object_id: Option<ObjectId>,
        values: HashMap<String, Value>,
        column: &str,
    ) -> Result<(ObjectId, StreamingUpload)> {
        self.reject_updated_at_override("streaming uploads")?;
        let db = self.db()?;
        let row = object_id.map_or_else(|| db.next_row_id(), |id| RowUuid(*id.uuid()));
        let transaction = self.open_transaction()?;
        let cells = Cell::new(self.core_cells(table, values)?);
        let begin = || async {
            let mut attempt_cells = cells.take();
            let result = match transaction {
                Some(id) => {
                    db.tx_ref(id)
                        .begin_streaming_value_upload_for(
                            kind,
                            table,
                            row,
                            &mut attempt_cells,
                            column,
                            &WriteTarget::Root,
                        )
                        .await
                }
                None => {
                    db.begin_streaming_value_upload_for(
                        kind,
                        table,
                        row,
                        &mut attempt_cells,
                        column,
                        &WriteTarget::Root,
                    )
                    .await
                }
            };
            cells.set(attempt_cells);
            result.map_err(write_error)
        };
        let upload = match &self.shared.encryption {
            Some(runtime) => {
                runtime
                    .begin_streaming_upload(&mut || Box::pin(begin()), Box::pin(self.waits_ended()))
                    .await?
            }
            None => begin().await?,
        };
        Ok((
            ObjectId::from_uuid(row.0),
            StreamingUpload {
                upload,
                table: table.to_owned(),
                column: column.to_owned(),
                cells: cells.into_inner(),
                transaction,
                _open: Arc::clone(&self.shared.uploads_open),
            },
        ))
    }

    /// Begin a resumable upload of `column`'s value for a row with
    /// `values`' other cells: feed it with
    /// [`JazzClient::push_streaming_upload`] piece by piece (as an async
    /// stream yields them), then [`JazzClient::finish_streaming_upload`].
    /// Nothing commits until the finish; the value is never held whole.
    /// Begun on a transaction's client, the finish stages the row mutation
    /// in that transaction, which then holds the upload until it commits
    /// or rolls back.
    pub fn begin_streaming_upload(
        &self,
        table: &str,
        values: HashMap<String, Value>,
        column: &str,
    ) -> Result<StreamingUpload> {
        self.reject_updated_at_override("streaming uploads")?;
        let transaction = self.open_transaction()?;
        let cells = self.core_cells(table, values)?;
        let upload = self
            .db()?
            .begin_streaming_value_upload(table, &cells, column)
            .map_err(write_error)?;
        Ok(StreamingUpload {
            upload,
            table: table.to_owned(),
            column: column.to_owned(),
            cells,
            transaction,
            _open: Arc::clone(&self.shared.uploads_open),
        })
    }

    /// Feed the next piece of `upload`.
    pub async fn push_streaming_upload(
        &self,
        upload: &mut StreamingUpload,
        bytes: &[u8],
    ) -> Result<()> {
        self.db()?
            .push_streaming_value_upload(&mut upload.upload, bytes)
            .await
            .map_err(write_error)
    }

    /// Abandon `upload`, releasing what it stored.
    pub async fn abort_streaming_upload(&self, upload: StreamingUpload) -> Result<()> {
        self.db()?
            .abort_streaming_value_upload(upload.upload)
            .await
            .map_err(write_error)
    }

    /// Finish `upload` as `kind` of row `object_id` (a new row's id when
    /// `None`), committing the row with its streamed value. An upload begun
    /// in a transaction is staged in it instead (no commit id): it applies
    /// when the transaction commits.
    pub async fn finish_streaming_upload(
        &self,
        upload: StreamingUpload,
        kind: crate::db::StreamingMutationKind,
        object_id: Option<ObjectId>,
    ) -> Result<(ObjectId, Option<TransactionId>)> {
        let db = self.db()?;
        let row = object_id.map_or_else(|| db.next_row_id(), |id| RowUuid(*id.uuid()));
        if let Some(transaction_id) = upload.transaction {
            self.ensure_transaction_open(transaction_id)?;
            db.tx_ref(transaction_id)
                .finish_streaming_value_upload(
                    upload.upload,
                    kind,
                    &upload.table,
                    row,
                    upload.cells,
                    &upload.column,
                    self.write_identity()?,
                    None,
                    None,
                    None,
                )
                .await
                .map_err(write_error)?;
            self.staged(transaction_id);
            return Ok((ObjectId::from_uuid(row.0), None));
        }
        let write = db
            .finish_streaming_value_upload(
                upload.upload,
                kind,
                &upload.table,
                row,
                upload.cells,
                &upload.column,
                self.write_identity()?,
                None,
                None,
                None,
            )
            .await
            .map_err(write_error)?;
        Ok((
            ObjectId::from_uuid(write.row_uuid().0),
            Some(self.committed(write.mergeable_tx_id())),
        ))
    }

    /// Create a new row in a table.
    pub fn insert(
        &self,
        table: &str,
        values: HashMap<String, Value>,
    ) -> Result<(ObjectId, Vec<Value>, Option<TransactionId>)> {
        self.insert_with_id(table, Option::<Uuid>::None, values)
    }

    /// Create a new row in a table using a caller-supplied UUID.
    pub fn insert_with_id(
        &self,
        table: &str,
        object_id: impl Into<Option<Uuid>>,
        values: HashMap<String, Value>,
    ) -> Result<(ObjectId, Vec<Value>, Option<TransactionId>)> {
        self.reject_updated_at_override("inserts")?;
        let row_values = self.ordered_values(table, &values)?;
        let cells = self.core_cells(table, values)?;
        let row_id = object_id.into().map(RowUuid);
        let target = self.exact_target(table)?;
        let db = self.db()?;
        if let Some(transaction_id) = self.open_transaction()? {
            let write = crate::db::block_on(db.tx_ref(transaction_id).insert(
                table,
                cells,
                InsertOptions {
                    row_id,
                    identity: self.write_identity()?,
                    target: target.clone(),
                    ..Default::default()
                },
            ))
            .map_err(write_error)?;
            self.staged(transaction_id);
            return Ok((ObjectId::from_uuid(write.row_uuid().0), row_values, None));
        }
        let write = crate::db::block_on(db.insert(
            table,
            cells,
            InsertOptions {
                row_id,
                identity: self.write_identity()?,
                target,
                ..Default::default()
            },
        ))
        .map_err(write_error)?;
        Ok((
            ObjectId::from_uuid(write.row_uuid().0),
            row_values,
            Some(self.committed(write.mergeable_tx_id())),
        ))
    }

    /// Create or update a row using a caller-supplied UUID.
    pub fn upsert(
        &self,
        table: &str,
        object_id: Uuid,
        values: HashMap<String, Value>,
    ) -> Result<Option<TransactionId>> {
        let cells = self.core_cells(table, values)?;
        let updated_at_ms = self.write_updated_at()?;
        let row = RowUuid(object_id);
        let target = self.view_target();
        let db = self.db()?;
        if let Some(transaction_id) = self.open_transaction()? {
            crate::db::block_on(db.tx_ref(transaction_id).upsert(
                table,
                row,
                cells,
                UpsertOptions {
                    identity: self.write_identity()?,
                    updated_at_ms,
                    target: target.clone(),
                },
            ))
            .map_err(write_error)?;
            self.staged(transaction_id);
            return Ok(None);
        }
        let write = crate::db::block_on(db.upsert(
            table,
            row,
            cells,
            UpsertOptions {
                identity: self.write_identity()?,
                updated_at_ms,
                target,
            },
        ))
        .map_err(write_error)?;
        Ok(Some(self.committed(write.mergeable_tx_id())))
    }

    /// Update a row in the named table.
    ///
    /// The row need not have appeared in a previous query result. The table and
    /// ID identify the target; the database still applies write policies.
    pub fn update(
        &self,
        table: &str,
        object_id: ObjectId,
        updates: Vec<(String, Value)>,
    ) -> Result<Option<TransactionId>> {
        let cells = self.core_cells(table, updates.into_iter().collect())?;
        let updated_at_ms = self.write_updated_at()?;
        let row = RowUuid(*object_id.uuid());
        let target = self.view_target();
        let db = self.db()?;
        if let Some(transaction_id) = self.open_transaction()? {
            crate::db::block_on(db.tx_ref(transaction_id).update(
                table,
                row,
                cells,
                UpdateOptions {
                    identity: self.write_identity()?,
                    updated_at_ms,
                    target: target.clone(),
                },
            ))
            .map_err(write_error)?;
            self.staged(transaction_id);
            return Ok(None);
        }
        let write = crate::db::block_on(db.update(
            table,
            row,
            cells,
            UpdateOptions {
                identity: self.write_identity()?,
                updated_at_ms,
                target,
            },
        ))
        .map_err(write_error)?;
        Ok(Some(self.committed(write.mergeable_tx_id())))
    }

    /// The authority's advice on whether this client may do `action` (read,
    /// insert, update or delete a row), without doing it. Without a server
    /// nothing can advise: the answer is
    /// [`PermissionAdvice::Unknown`](crate::protocol::PermissionAdvice).
    pub async fn permission_advice(
        &self,
        action: PermissionAdviceRequest,
    ) -> Result<crate::protocol::PermissionAdvice> {
        if self.read_session()?.is_some() || self.transaction_id().is_some() {
            return Err(JazzError::Query(
                "permission advice for an explicit session or in a transaction is not supported"
                    .into(),
            ));
        }
        let action = match action {
            PermissionAdviceRequest::Read { table, row } => {
                crate::protocol::PermissionAdviceAction::Read {
                    table,
                    row: RowUuid(*row.uuid()),
                }
            }
            PermissionAdviceRequest::Insert { table, values } => {
                let cells = self.core_cells(&table, values)?;
                crate::protocol::PermissionAdviceAction::Insert { table, cells }
            }
            PermissionAdviceRequest::Update { table, row, values } => {
                let patch = self.core_cells(&table, values.into_iter().collect())?;
                crate::protocol::PermissionAdviceAction::Update {
                    table,
                    row: RowUuid(*row.uuid()),
                    patch,
                }
            }
            PermissionAdviceRequest::Delete { table, row } => {
                crate::protocol::PermissionAdviceAction::Delete {
                    table,
                    row: RowUuid(*row.uuid()),
                }
            }
        };
        let _turn = self.turn().await?;
        let db = self.db()?;
        let id = db.request_permission_advice(action, None);
        self.shared.tick_soon();
        self.unless_waits_end(self.shared.settle(db.permission_advice(id)))
            .await
    }

    /// [`JazzClient::update`] with edits of large-capable columns: a text
    /// column's [`crate::db::LargeValueUpdate::TextEdit`] (merged over what this
    /// store has, as the authority merges), splices within a page, JSON
    /// replacements by pointer. The patch and the edits apply as one row
    /// update; a failing edit leaves the row unchanged.
    pub fn update_with_edits(
        &self,
        table: &str,
        object_id: ObjectId,
        updates: Vec<(String, Value)>,
        edits: Vec<crate::db::LargeValueUpdate>,
    ) -> Result<Option<TransactionId>> {
        let cells = self.core_cells(table, updates.into_iter().collect())?;
        let updated_at_ms = self.write_updated_at()?;
        let row = RowUuid(*object_id.uuid());
        let db = self.db()?;
        let options = UpdateOptions {
            identity: self.write_identity()?,
            updated_at_ms,
            ..Default::default()
        };
        if let Some(transaction_id) = self.open_transaction()? {
            crate::db::block_on(
                db.tx_ref(transaction_id)
                    .update_with_large_value_mutations(table, row, cells, edits, options),
            )
            .map_err(write_error)?;
            self.staged(transaction_id);
            return Ok(None);
        }
        let write = crate::db::block_on(
            db.update_with_large_value_mutations(table, row, cells, edits, options),
        )
        .map_err(write_error)?;
        Ok(Some(self.committed(write.mergeable_tx_id())))
    }

    /// Delete a row in the named table.
    ///
    /// The row need not have appeared in a previous query result. The table and
    /// ID identify the target; the database still applies write policies.
    pub fn delete(&self, table: &str, object_id: ObjectId) -> Result<Option<TransactionId>> {
        self.reject_updated_at_override("deletes")?;
        let row = RowUuid(*object_id.uuid());
        let target = self.view_target();
        let db = self.db()?;
        if let Some(transaction_id) = self.open_transaction()? {
            crate::db::block_on(db.tx_ref(transaction_id).delete(
                table,
                row,
                DeleteOptions {
                    identity: self.write_identity()?,
                    target: target.clone(),
                    ..Default::default()
                },
            ))
            .map_err(write_error)?;
            self.staged(transaction_id);
            return Ok(None);
        }
        let write = crate::db::block_on(db.delete(
            table,
            row,
            DeleteOptions {
                identity: self.write_identity()?,
                target,
                ..Default::default()
            },
        ))
        .map_err(write_error)?;
        Ok(Some(self.committed(write.mergeable_tx_id())))
    }

    /// Restore a deleted row, preserving its content when `values` is `None`.
    /// Supplying values replaces its content atomically. Uses the same session
    /// and transaction context as other mutations, including write policies.
    /// Returns `None` when staged in an open transaction.
    pub fn restore(
        &self,
        table: &str,
        object_id: ObjectId,
        values: Option<Vec<(String, Value)>>,
    ) -> Result<Option<TransactionId>> {
        let cells = values
            .map(|values| self.core_cells(table, values.into_iter().collect()))
            .transpose()?;
        let updated_at_ms = self.write_updated_at()?;
        let row = RowUuid(*object_id.uuid());
        let target = self.exact_target(table)?;
        let db = self.db()?;
        if let Some(transaction_id) = self.open_transaction()? {
            crate::db::block_on(db.tx_ref(transaction_id).restore(
                table,
                row,
                cells,
                RestoreOptions {
                    identity: self.write_identity()?,
                    updated_at_ms,
                    target: target.clone(),
                },
            ))
            .map_err(write_error)?;
            self.staged(transaction_id);
            return Ok(None);
        }
        let write = crate::db::block_on(db.restore(
            table,
            row,
            cells,
            RestoreOptions {
                identity: self.write_identity()?,
                updated_at_ms,
                target,
            },
        ))
        .map_err(write_error)?;
        Ok(Some(self.committed(write.mergeable_tx_id())))
    }

    /// Begin a transaction and return a transaction-scoped client handle.
    ///
    /// Transactions are serializable: reads run at the snapshot the replica
    /// is known complete through, and the authority applies the writes only
    /// if every read and written row is unchanged since then. Staged writes
    /// are not visible to ordinary reads until the transaction commits.
    pub fn begin_transaction(&self) -> Result<JazzTransaction> {
        self.begin(false)
    }

    /// Begin a mergeable transaction: its writes commit together, each
    /// merging with concurrent ones as a plain write does (TS's default
    /// `transaction`). Its reads see local data with its own staged writes.
    pub fn begin_mergeable_transaction(&self) -> Result<JazzTransaction> {
        self.begin(true)
    }

    fn begin(&self, mergeable: bool) -> Result<JazzTransaction> {
        // Each staged write carries this handle's identity (checked when
        // staged, and named on the commit for the authority).
        self.write_identity()?;
        let db = self.db()?;
        let mut transaction_id = OpenTransactionId::new();
        {
            let state = self.shared.state.borrow();
            while state.transactions.contains_key(&transaction_id)
                || state.closed_transactions.contains_key(&transaction_id)
            {
                transaction_id = OpenTransactionId::new();
            }
        }
        if mergeable {
            crate::db::block_on(db.begin_mergeable(transaction_id)).map_err(write_error)?;
        } else {
            crate::db::block_on(db.begin_serializable(transaction_id)).map_err(write_error)?;
        }
        {
            let mut state = self.shared.state();
            state.transactions.insert(transaction_id, false);
            if mergeable {
                state.mergeable_transactions.insert(transaction_id);
            }
        }
        let write_context = self
            .write_context
            .clone()
            .unwrap_or_default()
            .with_transaction_id(transaction_id);
        Ok(JazzTransaction {
            transaction_id,
            client: self.with_write_context(write_context),
        })
    }

    /// Commit an open transaction by transaction id.
    pub fn commit_transaction(&self, transaction_id: OpenTransactionId) -> Result<TransactionId> {
        self.commit(transaction_id, false)
    }

    /// Commit an open transaction, allowing a serializable commit with only reads.
    #[doc(hidden)]
    pub fn commit_transaction_validating_reads(
        &self,
        transaction_id: OpenTransactionId,
    ) -> Result<TransactionId> {
        self.commit(transaction_id, true)
    }

    fn commit(
        &self,
        transaction_id: OpenTransactionId,
        commit_read_only: bool,
    ) -> Result<TransactionId> {
        self.ensure_transaction_open(transaction_id)?;
        let mergeable = self
            .shared
            .state
            .borrow()
            .mergeable_transactions
            .contains(&transaction_id);
        if (mergeable || !commit_read_only)
            && !self.shared.state.borrow().transactions[&transaction_id]
        {
            return Err(JazzError::Write(
                "transaction cannot commit without writes".to_string(),
            ));
        }
        let db = self.db()?;
        let receipt = if mergeable {
            crate::db::block_on(db.commit_mergeable_handle(transaction_id))
        } else {
            crate::db::block_on(db.commit_serializable_handle(transaction_id))
        };
        {
            let mut state = self.shared.state();
            state.transactions.remove(&transaction_id);
            state.mergeable_transactions.remove(&transaction_id);
            state
                .closed_transactions
                .insert(transaction_id, ClosedTransaction::Committed);
        }
        Ok(self.committed(receipt.map_err(write_error)?.0))
    }

    /// Roll back an open transaction by transaction id.
    ///
    /// Returns whether a local batch record existed for the transaction.
    pub fn rollback_transaction(&self, transaction_id: OpenTransactionId) -> Result<bool> {
        self.ensure_transaction_open(transaction_id)?;
        self.db()?
            .abandon_transaction_handle(transaction_id)
            .map_err(write_error)?;
        let mut state = self.shared.state();
        state.transactions.remove(&transaction_id);
        state.mergeable_transactions.remove(&transaction_id);
        state
            .closed_transactions
            .insert(transaction_id, ClosedTransaction::RolledBack);
        Ok(true)
    }

    /// The transactions of the thin session this client stands in for
    /// (SPEC 8.14): a client a thin session's backend opened in memory,
    /// linked to the core as that session, serves the session's
    /// transaction requests ([`crate::thin_transactions`]).
    pub fn thin_transactions(&self) -> Result<crate::thin_transactions::ThinTransactions> {
        crate::thin_transactions::ThinTransactions::new(self.shared.identity.author)
            .map_err(|error| JazzError::Connection(error.message))
    }

    /// Serve one of the thin session's transaction requests: a commit
    /// answers once the core accepted its upload.
    pub async fn serve_thin_transaction(
        &self,
        transactions: &mut crate::thin_transactions::ThinTransactions,
        request: &crate::thin::ThinRequest,
    ) -> Result<crate::thin::ThinBody> {
        let db = self.db()?;
        self.unless_waits_end(
            self.shared
                .settle(transactions.serve(db, request.id, &request.op)),
        )
        .await
    }

    /// End the thin session's open transactions and uploads: nothing of
    /// them reached the core.
    pub async fn release_thin_transactions(
        &self,
        transactions: crate::thin_transactions::ThinTransactions,
    ) -> Result<()> {
        let db = self.db()?;
        self.shared.settle(transactions.release(db)).await
    }

    /// How many of this client's commits await the server's verdict.
    pub fn pending_uploads(&self) -> usize {
        self.shared.db.pending_upload_count()
    }

    /// Wait until every write committed so far reached the server, failing
    /// if the authority rejected one (TS's `waitForSync`). Without a server
    /// there is nothing to wait for.
    pub async fn wait_for_sync(&self) -> Result<()> {
        if self.shared.serverless {
            return Ok(());
        }
        let db = self.db()?;
        // This handle's writes only: its session's, or the database's own.
        // A refusal that settled before the call counts (jazz#5728).
        let writer = match self.write_identity()? {
            WriteIdentity::Session(author, _) => Some(author),
            _ => None,
        };
        self.unless_waits_end(
            self.shared
                .settle_upstream(db.wait_for_sync(CoreDurabilityTier::Global, writer)),
        )
        .await?
        .map_err(|error| {
            JazzError::write_rejected(&error).unwrap_or_else(|| {
                JazzError::Write(format!(
                    "a write was rejected before reaching the server: {error}"
                ))
            })
        })?;
        match self.shared.unreported.borrow_mut().pop_front() {
            Some((_, refused)) => Err(refused),
            None => Ok(()),
        }
    }

    /// Wait until a commit of this client reaches `tier`, failing if the
    /// authority rejected it.
    pub async fn wait_for_transaction(
        &self,
        transaction_id: TransactionId,
        tier: DurabilityTier,
    ) -> Result<()> {
        self.await_transaction(transaction_id, tier, true).await
    }

    /// [`JazzClient::wait_for_transaction`], but a refusal it sees stays
    /// unreported: a later [`JazzClient::wait_for_sync`] reports it, unless
    /// [`JazzClient::mark_transaction_reported`] says its caller heard it.
    /// Owned by `jazz-app-support`: not public API.
    #[doc(hidden)]
    pub async fn observe_transaction(
        &self,
        transaction_id: TransactionId,
        tier: DurabilityTier,
    ) -> Result<()> {
        self.await_transaction(transaction_id, tier, false).await
    }

    /// The refusal of this client's commit was reported to a caller (see
    /// [`JazzClient::observe_transaction`]): [`JazzClient::wait_for_sync`]
    /// doesn't report it again. Not public API.
    #[doc(hidden)]
    pub fn mark_transaction_reported(&self, transaction_id: TransactionId) {
        let Ok(seq) = self.committed_seq(transaction_id) else {
            return;
        };
        if let Ok(db) = self.db() {
            db.mark_rejection_reported(seq);
        }
    }

    fn committed_seq(&self, transaction_id: TransactionId) -> Result<u64> {
        self.shared
            .state
            .borrow()
            .writes
            .get(&transaction_id)
            .copied()
            .ok_or_else(|| {
                JazzError::Write(format!(
                    "transaction {transaction_id} was not committed by this client"
                ))
            })
    }

    async fn await_transaction(
        &self,
        transaction_id: TransactionId,
        tier: DurabilityTier,
        reports: bool,
    ) -> Result<()> {
        let seq = self.committed_seq(transaction_id)?;
        let core_tier = match tier {
            DurabilityTier::Local => CoreDurabilityTier::Local,
            DurabilityTier::GlobalServer => CoreDurabilityTier::Global,
        };
        if self.shared.serverless && core_tier > CoreDurabilityTier::Local {
            return Err(JazzError::Write(format!(
                "{tier:?} durability is unreachable: this client has no server"
            )));
        }
        let db = self.db()?;
        let wait = async {
            if reports {
                db.wait_for_transaction(seq, core_tier).await
            } else {
                db.observe_transaction(seq, core_tier).await
            }
        };
        let settled = if core_tier > CoreDurabilityTier::Local {
            self.unless_waits_end(self.shared.settle_upstream(wait))
                .await?
        } else {
            self.shared.settle(wait).await?
        };
        settled.map(drop).map_err(|error| {
            // A rejection carries the authority's verdict as TS's code
            // and reason.
            JazzError::write_rejected(&error).unwrap_or_else(|| {
                JazzError::Write(format!(
                    "{} {tier:?} durability: {error}",
                    super::REJECTED_BEFORE
                ))
            })
        })
    }

    /// Unsubscribe from a subscription. Dropping the stream unsubscribes.
    pub async fn unsubscribe(&self, _handle: SubscriptionHandle) -> Result<()> {
        Ok(())
    }

    /// Get the current schema.
    pub fn schema(&self) -> Result<Schema> {
        Ok(self.shared.schema.clone())
    }

    /// The catalogue identity of table `table`: the `uuid` the authority
    /// mints for it, the same for every client and for the table's whole
    /// life. A member row names its space table by it (`scopeId`, E2EE
    /// protocol §1.3). Fails until the client has seen the authority's
    /// catalogue with this schema version in it (code `NotObserved`), and
    /// for a table the schema doesn't have.
    pub async fn table_identity(&self, table: &str) -> Result<ObjectId> {
        match self.db()?.table_identity(table).await {
            Ok(Some(identity)) => Ok(ObjectId::from_uuid(identity.0)),
            Ok(None) => Err(JazzError::Schema(format!("no table {table}"))),
            Err(error) => Err(JazzError::QueryFailed(error)),
        }
    }

    /// Present a new bearer token upstream. A live link reconnects with it;
    /// a link whose token the server refused connects again with it.
    pub fn update_auth_token(&self, jwt_token: String) -> Result<()> {
        self.shared.ensure_open()?;
        if self.shared.serverless || self.shared.trusted {
            return Err(JazzError::Connection(
                "only a client with a bearer-authenticated server can update its token".to_owned(),
            ));
        }
        if self.shared.credentials.borrow().authorization.is_some() {
            return Err(JazzError::Connection(
                "a bearer-connected client updates its bearer (update_bearer)".to_owned(),
            ));
        }
        self.shared
            .credentials
            .send_modify(|credentials| credentials.auth.jwt_token = Some(jwt_token));
        Ok(())
    }

    /// Present a new app bearer upstream, on a client connected with
    /// [`Self::connect_with_native_transport_bearer`]. A live link reconnects
    /// with it; a link whose bearer the backend refused connects again.
    pub fn update_bearer(&self, bearer: String) -> Result<()> {
        self.shared.ensure_open()?;
        if self.shared.credentials.borrow().authorization.is_none() {
            return Err(JazzError::Connection(
                "only a client connected with a bearer can update it".to_owned(),
            ));
        }
        self.shared.credentials.send_modify(|credentials| {
            credentials.authorization = Some(format!("Bearer {bearer}"));
        });
        Ok(())
    }

    /// The upstream link's status, including why it is not live and whether
    /// it waits for a new token. `None` for a client without a server.
    pub fn upstream_status(&self) -> Option<LinkStatus> {
        self.shared.state.borrow().link_status.clone()
    }

    /// Log query shapes whose runs take at least `threshold` as `tracing`
    /// warnings, one line per shape, at most every 10 s (`None` turns the log
    /// off). Defaults to [`crate::slow::DEFAULT_SLOW_QUERY_THRESHOLD`].
    pub fn set_slow_query_threshold(&self, threshold: Option<Duration>) {
        self.shared.db.set_slow_query_threshold(threshold);
    }

    /// Changes when [`Self::upstream_status`] or [`Self::upload_status`] may
    /// have: after each tick of the client and each change of the link's
    /// status. A counter, for readers to re-read the status on, instead of
    /// polling it. It closes when the client shuts down.
    pub fn status_changes(&self) -> watch::Receiver<u64> {
        self.shared.progress.subscribe()
    }

    /// This client's uploads: commits awaiting the server's verdict (since
    /// when), and those it refused since the client opened.
    pub fn upload_status(&self) -> crate::db::UploadStatus {
        self.shared.db.upload_status()
    }

    /// Why the database stopped the upstream link on its own, until a new
    /// link is admitted: [`crate::db::ErrorCode::AuthorityChanged`] when the
    /// server serves another history than this store (its store was
    /// recreated, or it is another app's server). The link is then
    /// [`crate::link::LinkPhase::Stopped`]; local reads and writes go on, and
    /// unsynced writes are kept.
    pub fn upstream_refusal(&self) -> Option<CoreError> {
        self.shared.state.borrow().upstream_refusal.clone()
    }

    /// How many times the server has refused this client's credential. A
    /// refusal of a renewed credential leaves [`Self::upstream_status`] as
    /// it was; this tells the two apart.
    pub fn auth_refusals(&self) -> u64 {
        self.shared.state.borrow().auth_refusals
    }

    /// Check if connected to server.
    pub fn is_connected(&self) -> bool {
        self.shared.state.borrow().upstream.is_some()
    }

    /// Create a client that uses the given write context for mutations.
    pub fn with_write_context(&self, write_context: WriteContext) -> JazzClient {
        JazzClient {
            write_context: Some(write_context),
            branch: self.branch.clone(),
            waits_end: self.waits_end.clone(),
            shared: self.shared.clone(),
        }
    }

    /// This client, reading and writing through the branch view `head`
    /// over `base`, as TS's `branch` and `base` options do.
    ///
    /// Reads see `head`'s rows, falling back to `base`'s (live, or frozen at
    /// a snapshot); `head`'s deletions hide inherited rows. Updates, upserts
    /// and deletes land in `head`, copying an inherited row there first.
    /// Inserts and restores land in `head`'s coordinate for the table: its
    /// values of the table's `branchBy` columns (an unbranched table's rows
    /// are shared by every branch, so they land in the root).
    ///
    /// Build the selectors with [`JazzClient::branch_selector`]. Reads inside a serializable transaction,
    /// streaming inserts and byte-range reads through a branch are not
    /// supported yet, and fail.
    pub fn on_branch(&self, head: BranchSelector, base: Option<BranchViewBase>) -> JazzClient {
        JazzClient {
            write_context: self.write_context.clone(),
            branch: Some(BranchScope { head, base }),
            waits_end: self.waits_end.clone(),
            shared: self.shared.clone(),
        }
    }

    /// The schema's branch columns: every table's `branchBy` columns,
    /// sorted. A selector for a read, update, upsert or delete names each.
    pub fn branch_columns(&self) -> Vec<String> {
        let mut columns: Vec<String> = self
            .shared
            .schema
            .values()
            .flat_map(|table| table.branch_by.iter().map(|by| by.as_str().to_owned()))
            .collect();
        columns.sort();
        columns.dedup();
        columns
    }

    /// A branch selector from values of every branch column
    /// ([`JazzClient::branch_columns`]), as TS's qualified `branch`. Each
    /// value is converted to its column's type (`Integer` for an `i32`
    /// column given an `i64`, say).
    pub fn branch_selector(
        &self,
        values: impl IntoIterator<Item = (String, Value)>,
    ) -> Result<BranchSelector> {
        let expected = self.branch_columns();
        let mut selector = BranchSelector::default();
        for (name, value) in values {
            let column = self
                .shared
                .schema
                .values()
                .filter(|table| table.branch_by.iter().any(|by| by.as_str() == name))
                .find_map(|table| table.columns.column(&name))
                .ok_or_else(|| JazzError::Schema(format!("{name} is not a branch column")))?;
            let value = match public_to_core_value_for_column(value, column)? {
                CoreValue::Nullable(Some(value)) => *value,
                CoreValue::Nullable(None) => {
                    return Err(JazzError::Schema(format!(
                        "branch column {name} cannot be null"
                    )));
                }
                value => value,
            };
            if selector
                .values
                .insert(
                    name.clone(),
                    crate::protocol::BranchColumnValue::from(value),
                )
                .is_some()
            {
                return Err(JazzError::Schema(format!("the branch names {name} twice")));
            }
        }
        if !selector.values.keys().eq(expected.iter()) {
            return Err(JazzError::Schema(format!(
                "a branch must give exactly the branch columns: {}",
                if expected.is_empty() {
                    "none (no table has branchBy)".to_owned()
                } else {
                    expected.join(", ")
                }
            )));
        }
        Ok(selector)
    }

    /// Capture this database's local read frontier, for a frozen branch
    /// base ([`BranchViewBase::snapshot`]), as TS's `captureSnapshot`.
    ///
    /// It includes the writes committed locally so far, accepted by the
    /// server or not, and none made later. Persist it with
    /// [`SnapshotRef::to_persisted`]; reading at it later needs the same
    /// dataset with enough history retained.
    pub async fn capture_snapshot(&self) -> Result<SnapshotRef> {
        let db = self.db()?;
        self.unless_waits_end(self.shared.settle(db.capture_snapshot()))
            .await?
            .map_err(|error| JazzError::Query(error.to_string()))
    }

    /// The write target of an update, upsert or delete.
    fn view_target(&self) -> WriteTarget {
        match &self.branch {
            None => WriteTarget::Root,
            Some(scope) => WriteTarget::BranchView {
                head: scope.head.clone(),
                base: scope.base.clone(),
            },
        }
    }

    /// The write target of an insert or restore into `table`: the head's
    /// values of the table's branch columns.
    fn exact_target(&self, table: &str) -> Result<ExactWriteTarget> {
        let Some(scope) = &self.branch else {
            return Ok(ExactWriteTarget::Root);
        };
        let branch_by = &self.table_schema(table)?.branch_by;
        if branch_by.is_empty() {
            return Ok(ExactWriteTarget::Root);
        }
        let values = branch_by
            .iter()
            .map(|column| {
                scope
                    .head
                    .values
                    .get(column.as_str())
                    .map(|value| (column.as_str().to_owned(), value.clone()))
                    .ok_or_else(|| {
                        JazzError::Write(format!(
                            "the branch does not name {table}'s branch column {}",
                            column.as_str()
                        ))
                    })
            })
            .collect::<Result<_>>()?;
        Ok(ExactWriteTarget::Branch(BranchSelector { values }))
    }

    /// `opts`, reading through this client's branch view unless they name
    /// another source.
    fn branch_opts(&self, mut opts: ReadOpts) -> ReadOpts {
        if let Some(scope) = &self.branch
            && matches!(opts.read_view.source, ReadViewSourceSpec::Current)
        {
            opts.read_view.source = ReadViewSourceSpec::BranchView {
                head: scope.head.clone(),
                base: scope.base.clone(),
            };
        }
        opts
    }

    /// Whether this client reads and writes through a branch view
    /// ([`JazzClient::on_branch`]).
    pub fn is_on_branch(&self) -> bool {
        self.branch.is_some()
    }

    fn reject_branch(&self, operation: &str) -> Result<()> {
        if self.branch.is_some() {
            return Err(JazzError::Query(format!(
                "{operation} through a branch is not supported yet"
            )));
        }
        Ok(())
    }

    /// Create a session-scoped client for backend operations.
    pub fn for_session(&self, session: Session) -> JazzClient {
        self.with_write_context(WriteContext::from_session(session))
    }

    /// Whether [`Self::open_user`] opens clients for users: this one is a
    /// trusted client of a server.
    #[doc(hidden)]
    pub fn opens_users(&self) -> bool {
        self.shared.opened_with.is_some()
    }

    /// Opens a client for `session`'s user, whom this trusted client acts
    /// for: a store of its own, in memory, and a connection of its own that
    /// the server admits as that user, so the server decides what it reads
    /// and writes. It connects only once `turn`'s owner says so
    /// ([`Self::connect_link`]). A local-first read that names no wait waits
    /// up to `first_load` for the server. `unreported` are refusals of an
    /// earlier client of this user, for [`Self::wait_for_sync`]. Owned by
    /// `jazz-app-support`: not public API.
    #[doc(hidden)]
    pub async fn open_user(
        &self,
        session: Session,
        authenticated_at_ms: u64,
        turn: Rc<dyn ConnectionTurn>,
        first_load: Duration,
        unreported: Vec<(TransactionId, JazzError)>,
    ) -> Result<JazzClient> {
        self.shared.ensure_open()?;
        let Some(OpenedWith { context, connector }) = &self.shared.opened_with else {
            return Err(JazzError::Connection(
                "only a trusted client of a server opens clients for its users".to_owned(),
            ));
        };
        let mut context = AppContext {
            client_id: None,
            storage: ClientStorage::Memory,
            account_id: session.account_id,
            backend_session: Some(session),
            ..context.clone()
        };
        // The server applies them; this store holds what it answered.
        for table in context.schema.values_mut() {
            table.policies = Default::default();
        }
        let authorization = self.shared.credentials.borrow().authorization.clone();
        Box::pin(Self::connect_inner(
            context,
            Some(Arc::clone(connector)),
            authorization,
            None,
            true,
            Some(ActingFor {
                authenticated_at_ms,
                turn,
                first_load,
                unreported,
            }),
        ))
        .await
    }

    /// Lets a client [`Self::open_user`] opened connect, the first time or
    /// after [`Self::disconnect`], without waiting for it. Not public API.
    #[doc(hidden)]
    pub fn connect_link(&self) {
        {
            let mut state = self.shared.state();
            state.held = false;
            state.disconnected_while_held = false;
        }
        self.shared
            .upstream_paused
            .send_if_modified(|paused| std::mem::replace(paused, false));
    }

    /// What needs this client's connection now. Not public API.
    #[doc(hidden)]
    pub fn activity(&self) -> ClientActivity {
        let state = self.shared.state.borrow();
        ClientActivity {
            uploads: self.shared.db.pending_upload_count() > 0
                || Arc::strong_count(&self.shared.uploads_open) > 1,
            transactions: !state.transactions.is_empty(),
            subscriptions: state
                .forwarders
                .iter()
                .any(|forwarder| !forwarder.sender.is_closed()),
        }
    }

    /// Whether anything holds this client beside the caller (a clone, a call
    /// in progress). Not public API.
    #[doc(hidden)]
    pub fn is_shared(&self) -> bool {
        Rc::strong_count(&self.shared) > 1
    }

    /// Whether this client committed `transaction_id`. Not public API.
    #[doc(hidden)]
    pub fn committed_here(&self, transaction_id: TransactionId) -> bool {
        self.shared
            .state
            .borrow()
            .writes
            .contains_key(&transaction_id)
    }

    /// Takes the refusals no [`Self::wait_for_sync`] reported yet, once
    /// nothing is pending: for the next client of the same user. Not public
    /// API.
    #[doc(hidden)]
    pub async fn take_unreported_refusals(&self) -> Vec<(TransactionId, JazzError)> {
        let mut refusals: Vec<_> = self.shared.unreported.borrow_mut().drain(..).collect();
        let Ok(db) = self.db() else {
            return refusals;
        };
        for seq in db.unreported_rejections() {
            let state = self.shared.state.borrow();
            let id = state.writes.iter().find(|(_, of)| **of == seq);
            let Some(id) = id.map(|(id, _)| *id) else {
                continue;
            };
            drop(state);
            if let Err(error) = self
                .wait_for_transaction(id, DurabilityTier::GlobalServer)
                .await
                && error.is_transaction_rejection()
            {
                refusals.push((id, error));
            }
        }
        refusals
    }

    /// Takes the refusal of `id` that an earlier client of this user left
    /// unreported. Not public API.
    #[doc(hidden)]
    pub fn take_unreported(&self, id: TransactionId) -> Option<JazzError> {
        let mut unreported = self.shared.unreported.borrow_mut();
        let at = unreported.iter().position(|(of, _)| *of == id)?;
        unreported.remove(at).map(|(_, refused)| refused)
    }

    /// `opts` with this client's wait for the server on a local-first read
    /// that names none.
    fn first_load_opts(&self, mut opts: ReadOpts) -> ReadOpts {
        if let Some(wait) = self.shared.first_load
            && opts.tier == ReadTier::LocalFirst
            && opts.first_load == FirstLoad::Deliver
        {
            opts.first_load = local_first_opts(wait).first_load;
        }
        opts
    }

    /// Before work that waits for the server: on a client whose connection
    /// its host grants, waits for it; then for the writes other clients made
    /// before the work started. The guard is held until the work is done.
    async fn turn(&self) -> Result<Option<ReadGuard>> {
        let earlier = self.earlier_writes();
        let guard = self.connection_turn().await?;
        if let Some(earlier) = earlier {
            self.unless_waits_end(earlier.map(Ok)).await?;
        }
        Ok(guard)
    }

    /// [`Self::turn`] for a read with `opts`. What a local-first one waits
    /// for other clients' writes counts towards its own time limit.
    async fn turn_for(&self, opts: &mut ReadOpts) -> Result<Option<ReadGuard>> {
        let FirstLoad::WaitForRemote { timeout_ms } = opts.first_load else {
            return self.turn().await;
        };
        if opts.tier == ReadTier::Remote {
            return self.turn().await;
        }
        let earlier = self.earlier_writes();
        let guard = self.connection_turn().await?;
        if let Some(earlier) = earlier {
            let started = tokio::time::Instant::now();
            let limit = Duration::from_millis(timeout_ms);
            self.unless_waits_end(async {
                let _ = tokio::time::timeout(limit, async {
                    tokio::select! {
                        () = earlier => {}
                        () = self.link_down() => {}
                    }
                })
                .await;
                Ok(())
            })
            .await?;
            let left = limit.saturating_sub(started.elapsed());
            opts.first_load = local_first_opts(left).first_load;
        }
        Ok(guard)
    }

    fn earlier_writes(&self) -> Option<LocalBoxFuture<'static, ()>> {
        let writes = self.shared.writes_elsewhere.borrow().clone()?;
        writes()
    }

    /// Has this client's reads from the server wait for `writes`, those the
    /// host's other clients made before them. Owned by `jazz-app-support`:
    /// not public API.
    #[doc(hidden)]
    pub fn read_after(&self, writes: WritesElsewhere) {
        self.shared.writes_elsewhere.replace(Some(writes));
    }

    /// The writes the server hasn't answered, for
    /// [`JazzClient::writes_answered`]. Not public API.
    #[doc(hidden)]
    pub fn unanswered_writes(&self) -> Vec<u64> {
        self.shared.db.pending_writes()
    }

    /// Once the server ended the session this client states for a user: its
    /// writes the server never answered, and why. Not public API.
    #[doc(hidden)]
    pub fn unsent_writes(&self) -> Vec<(TransactionId, JazzError)> {
        let node = self.shared.identity.node;
        let writes = self.unanswered_writes().into_iter();
        writes
            .filter_map(|seq| {
                let time = crate::time::TxTime(seq);
                let write = TransactionId::from_committed_tx(TxId { time, node });
                Some((write, self.shared.session_ended()?))
            })
            .collect()
    }

    /// Wait until the server answered `writes`, accepted or refused, or the
    /// link is down. Reports no refusal. Not public API.
    #[doc(hidden)]
    pub async fn writes_answered(&self, writes: Vec<u64>) {
        tokio::select! {
            _ = self.shared.settle_upstream(self.shared.db.writes_answered(writes)) => {}
            () = self.link_down() => {}
        }
    }

    /// Ready once this client's link is known to be down.
    async fn link_down(&self) {
        let mut progress = self.shared.progress.subscribe();
        loop {
            let paused = *self.shared.upstream_paused.borrow();
            let down = self
                .shared
                .state
                .borrow()
                .link_status
                .as_ref()
                .is_some_and(|status| match status.phase {
                    // Let go online, until its keeper runs.
                    crate::link::LinkPhase::Offline => paused,
                    ref phase => matches!(phase.remote_link_hint(), RemoteLinkHint::Failed),
                });
            if down || progress.changed().await.is_err() {
                return;
            }
        }
    }

    async fn connection_turn(&self) -> Result<Option<ReadGuard>> {
        let Some(turn) = &self.shared.turn else {
            return Ok(None);
        };
        self.shared.ensure_open()?;
        let guard = match turn.admission() {
            Ok(guard) => guard,
            Err(granted) => self.unless_waits_end(granted).await?,
        };
        // Just let go online, the link still reads as disconnected until its
        // keeper runs: a read that waits for the server would take that for
        // an outage.
        let mut progress = self.shared.progress.subscribe();
        self.unless_waits_end(async {
            loop {
                self.shared.ensure_open()?;
                let resuming = !*self.shared.upstream_paused.borrow()
                    && self
                        .shared
                        .state
                        .borrow()
                        .link_status
                        .as_ref()
                        .is_some_and(|status| status.phase == crate::link::LinkPhase::Offline);
                if !resuming {
                    return Ok(());
                }
                if progress.changed().await.is_err() {
                    return Err(JazzError::ChannelClosed);
                }
            }
        })
        .await?;
        Ok(Some(guard))
    }

    /// Shutdown this shared client context and release its resources.
    ///
    /// Every [`JazzClient`] clone for this context becomes unusable.
    pub async fn shutdown(self) -> Result<()> {
        let tasks = {
            let mut state = self.shared.state();
            if state.closed {
                return Ok(());
            }
            state.closed = true;
            state.forwarders.clear();
            std::mem::take(&mut state.tasks)
        };
        for task in tasks {
            task.abort();
        }
        detach(&self.shared);
        if let Some(encryption) = &self.shared.encryption {
            encryption.stop();
        }
        // Wake waiters so they observe the shutdown.
        self.shared
            .progress
            .send_modify(|generation| *generation += 1);
        self.shared
            .db
            .close()
            .await
            .map_err(|error| JazzError::Storage(error.to_string()))
    }
}

impl JazzClient {
    /// Leave the server, keeping local reads and writes working (TS's
    /// `db.disconnect()`); [`JazzClient::reconnect`] resumes sync with the
    /// same client. Returns whether a link was attached: without a server
    /// there is none, and nothing changes.
    pub fn disconnect(&self) -> bool {
        if self.shared.serverless {
            return false;
        }
        {
            let mut state = self.shared.state();
            if state.held {
                // Never attached; stays off the server once released too.
                state.disconnected_while_held = true;
                return false;
            }
        }
        self.shared.upstream_paused.send_replace(true);
        let detached = detach(&self.shared);
        crate::db::block_on(self.shared.db.set_remote_link_hint(RemoteLinkHint::Failed));
        // At once: a write right after this call is an offline write.
        self.shared.tell_encryption_link();
        detached
    }

    /// Lets a client opened held
    /// ([`JazzClient::connect_with_native_transport_bearer_held`]) reach its
    /// server, without waiting for the link: once whoever opened it has
    /// verified its session. The only way out of the hold:
    /// [`JazzClient::reconnect`] does not release it. A host that
    /// disconnected meanwhile stays disconnected until it reconnects.
    #[doc(hidden)]
    pub fn release_held(&self) {
        if self.shared.serverless {
            return;
        }
        let resume = {
            let mut state = self.shared.state();
            if !state.held {
                return;
            }
            state.held = false;
            !std::mem::take(&mut state.disconnected_while_held)
        };
        if resume {
            self.shared.upstream_paused.send_replace(false);
        }
    }

    /// Whether the client is held off its server, waiting for
    /// [`JazzClient::release_held`].
    #[doc(hidden)]
    pub fn is_held(&self) -> bool {
        self.shared.state.borrow().held
    }

    /// Resume sync after [`JazzClient::disconnect`], or restart a link
    /// that stopped (TS's `db.reconnect()`), waiting until the link is
    /// attached. Returns
    /// whether there was anything to reattach: without a server there is
    /// nothing, and it returns `false` at once.
    pub async fn reconnect(&self) -> Result<bool> {
        if self.shared.serverless {
            return Ok(false);
        }
        // Held: nothing reaches the server before the session is verified.
        // The host's wish to be connected is kept for the release.
        {
            let mut state = self.shared.state();
            if state.held {
                state.disconnected_while_held = false;
                return Ok(false);
            }
        }
        // An attempt the keeper started before this call (a retry during an
        // outage) may still fail after it: only attempts started from here
        // on answer it.
        let (started, attached, stopped) = {
            let state = self.shared.state.borrow();
            let stopped = state
                .link_status
                .as_ref()
                .is_some_and(|status| status.phase == crate::link::LinkPhase::Stopped);
            (state.connect_started, state.upstream.is_some(), stopped)
        };
        // Neither detached nor reconnecting: nothing to reattach.
        let resumed = self
            .shared
            .upstream_paused
            .send_if_modified(|paused| std::mem::replace(paused, false));
        if !resumed && attached {
            return Ok(false);
        }
        // A link that stopped (the database refused the server's history, a
        // fatal failure) restarts, as TS's `db.reconnect()` restarts it; one
        // backing off during an outage keeps its own retry going.
        if !resumed && stopped {
            self.shared
                .upstream_paused
                .send_modify(|paused| *paused = false);
        }
        // The first attempt either attaches or fails; the keeper retries
        // after a failure on its own.
        self.unless_waits_end(self.shared.until(|| {
            let state = self.shared.state.borrow();
            if state.upstream.is_some() {
                return Some(Ok(true));
            }
            match &state.connect_failed {
                Some((attempt, error)) if *attempt > started => {
                    Some(Err(JazzError::Connection(error.clone())))
                }
                _ => None,
            }
        }))
        .await?
    }

    /// Ends every wait on the server or network, of this client and all
    /// its clones, from now on: each fails [`JazzError::ChannelClosed`]
    /// unless what it waits for is already there. Local work goes on, for
    /// a shutdown to finish it. Owned by `jazz-app-support`: not public
    /// API.
    #[doc(hidden)]
    pub fn end_waits(&self) {
        self.shared.waits_ended.send_replace(true);
    }

    /// This client with its waits on the server also ended once `ends`
    /// reads true, as [`JazzClient::end_waits`] ends all: for a handle
    /// that closes while the client lives on, or a call its caller
    /// cancelled. Adds to the signals it has already. Not public API.
    #[doc(hidden)]
    pub fn ending_waits_with(mut self, ends: watch::Receiver<bool>) -> Self {
        self.waits_end.push(ends);
        self
    }

    /// Ready once this client's waits on the server are over, for a
    /// caller's own network wait beside them. Not public API.
    #[doc(hidden)]
    pub async fn waits_ended(&self) {
        let mut all = self.shared.waits_ended.subscribe();
        let scoped = async {
            // A signal whose sender went without ending anything never ends.
            let ends = self.waits_end.iter().cloned().map(|mut ends| {
                Box::pin(async move {
                    if ends.wait_for(|ended| *ended).await.is_err() {
                        std::future::pending::<()>().await;
                    }
                })
            });
            let ends: Vec<_> = ends.collect();
            if ends.is_empty() {
                std::future::pending::<()>().await;
            }
            futures::future::select_all(ends).await;
        };
        tokio::select! {
            _ = all.wait_for(|ended| *ended) => {}
            () = scoped => {}
        }
    }

    /// Whether this client's waits on the server are over already. Not
    /// public API.
    #[doc(hidden)]
    pub fn waits_are_over(&self) -> bool {
        *self.shared.waits_ended.borrow() || self.waits_end.iter().any(|ends| *ends.borrow())
    }

    /// A wait on the server. The answer wins over the end of waiting: it
    /// is polled first, so what is already there is still returned.
    fn unless_waits_end<T>(
        &self,
        wait: impl std::future::Future<Output = Result<T>>,
    ) -> impl std::future::Future<Output = Result<T>> {
        // Keep the SQL future out of the caller's cancellation select, even
        // before its first poll on a small client or session thread stack.
        let wait = Box::pin(wait);
        async move {
            tokio::select! {
                biased;
                answer = wait => answer,
                () = self.waits_ended() => Err(JazzError::ChannelClosed),
            }
        }
    }

    /// Keep the writes the server refuses, for
    /// [`JazzClient::take_mutation_errors`] (TS's `onMutationError`).
    /// Owned by `jazz-app-support`, like that: not public API.
    #[doc(hidden)]
    pub fn track_mutation_errors(&self) {
        self.shared.db.track_upstream_rejections();
    }

    /// This client's writes the server refused since the last call (with
    /// [`JazzClient::track_mutation_errors`] on), oldest first. Each is
    /// reported once; their payloads are released.
    ///
    /// Destructive, and owned by `jazz-app-support`: its reporter takes these for
    /// `Jazz::mutation_errors`, so another caller (say through
    /// `Jazz::with_client`) would steal refusals from it. Not public API.
    #[doc(hidden)]
    pub fn take_mutation_errors(&self) -> Vec<MutationError> {
        let node = self.shared.identity.node;
        let mut errors = Vec::new();
        for rejection in self.shared.db.take_upstream_rejections() {
            if rejection.writer != *node.as_bytes() {
                continue;
            }
            let _ = crate::db::block_on(self.shared.db.discard_rejected_transaction(rejection.seq));
            let (code, reason) =
                super::rejection_code_and_reason(&rejection.error).unwrap_or_else(|| {
                    // Any other refusal is a plain `write_rejected`, as TS
                    // reports it, with the core's diagnostic.
                    ("write_rejected".to_owned(), rejection.error.to_string())
                });
            errors.push(MutationError {
                transaction: TransactionId::from_committed_tx(TxId {
                    time: crate::time::TxTime(rejection.seq),
                    node,
                }),
                message: rejection.error.to_string(),
                code,
                reason,
                denied: rejection.error.is_authorization_denied(),
                serializable: rejection.serializable,
            });
        }
        errors
    }
}

#[cfg(feature = "testing")]
impl JazzClient {
    pub fn client_id(&self) -> Option<crate::tools::ClientId> {
        Some(crate::tools::ClientId(self.shared.identity.node.0))
    }

    pub async fn test_client(schema: Schema) -> crate::tools::JazzClient {
        let mut context = crate::tools::AppContext::test(schema);
        // This isolated fixture is a trusted backend. Ordinary accountless
        // contexts remain anonymous readers and cannot author rows.
        context.admin_secret = Some("test-admin".to_owned());
        crate::tools::JazzClient::connect(context)
            .await
            .expect("connect local JazzClient")
    }

    /// Make the engine's next ticks fail with `codes`, in order.
    pub fn fail_next_ticks_for_test(&self, codes: impl IntoIterator<Item = crate::db::ErrorCode>) {
        self.shared.db.fail_next_ticks_for_test(codes);
        self.shared.tick_soon();
    }

    /// The engine's sync state, for test failure messages.
    pub(crate) fn sync_debug_for_test(&self) -> String {
        self.shared.db.sync_debug()
    }

    /// Engine subscriptions this client still holds for public streams.
    pub(crate) fn live_subscriptions_for_test(&self) -> usize {
        self.shared.state().forwarders.len()
    }

    pub(crate) fn disconnect_upstream_for_test(&self) -> bool {
        self.disconnect()
    }

    /// Wait for a durability tier using an exact timeout rather than the
    /// load-tolerant test multiplier.
    pub async fn wait_for_transaction_with_timeout_for_test(
        &self,
        transaction_id: TransactionId,
        tier: DurabilityTier,
        timeout: Duration,
    ) -> Result<()> {
        tokio::time::timeout(timeout, self.wait_for_transaction(transaction_id, tier))
            .await
            .map_err(|_| JazzError::Sync(format!("timed out waiting for {tier:?}")))?
    }

    /// Let the keeper open a fresh link for the preserved client state and
    /// wait until it is attached.
    pub(crate) async fn reconnect_upstream_for_test(&self) -> Result<bool> {
        self.reconnect().await
    }
}

/// What [`JazzClient::permission_advice`] asks about.
#[derive(Debug, Clone)]
pub enum PermissionAdviceRequest {
    Read {
        table: String,
        row: ObjectId,
    },
    Insert {
        table: String,
        values: HashMap<String, Value>,
    },
    Update {
        table: String,
        row: ObjectId,
        values: Vec<(String, Value)>,
    },
    Delete {
        table: String,
        row: ObjectId,
    },
}

/// A large value being uploaded piece by piece: see
/// [`JazzClient::begin_streaming_upload`]. It lives on the client's thread.
pub struct StreamingUpload {
    upload: crate::db::StreamingValueUpload,
    table: String,
    column: String,
    cells: BTreeMap<String, CoreValue>,
    /// The transaction it was begun in, which its finish stages into.
    transaction: Option<OpenTransactionId>,
    /// Says that it is open ([`JazzClient::activity`]).
    _open: Arc<()>,
}

/// A write of this client the server refused: see
/// [`JazzClient::take_mutation_errors`].
///
/// Serializes as `{"transaction": "<id>", "message", "code", "reason",
/// "denied", "serializable"}`, the transaction as its string id. More
/// fields may come.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct MutationError {
    /// The refused commit, as its write returned it.
    #[serde(serialize_with = "serialize_display")]
    pub transaction: TransactionId,
    /// The core's diagnostic.
    pub message: String,
    /// TS's code (`MutationErrorEvent.code`): `permission_denied`,
    /// `serialization_conflict`, `transaction_conflict`,
    /// `client_clock_too_far_ahead`, `outcome_unknown` or `write_rejected`.
    pub code: String,
    /// TS's readable reason (`MutationErrorEvent.reason`).
    pub reason: String,
    /// Refused by a permission.
    pub denied: bool,
    /// A serializable transaction's commit.
    pub serializable: bool,
}

fn serialize_display<T: std::fmt::Display, S: serde::Serializer>(
    value: &T,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_str(value)
}

/// A transaction-scoped client handle.
pub struct JazzTransaction {
    transaction_id: OpenTransactionId,
    client: JazzClient,
}

impl JazzTransaction {
    /// Logical transaction id backing this transaction.
    pub fn transaction_id(&self) -> OpenTransactionId {
        self.transaction_id
    }

    /// The transaction-scoped client.
    pub fn client(&self) -> &JazzClient {
        &self.client
    }

    /// Commit this transaction.
    ///
    /// Returns the transaction id so callers can wait for durability with
    /// [`JazzClient::wait_for_transaction`] if needed.
    pub fn commit(self) -> Result<TransactionId> {
        self.client.commit_transaction(self.transaction_id)
    }

    /// Roll back this transaction locally.
    pub fn rollback(self) -> Result<bool> {
        self.client.rollback_transaction(self.transaction_id)
    }
}

impl Deref for JazzTransaction {
    type Target = JazzClient;

    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

/// A write's or transaction's synchronous failure. A rejection the core
/// decides before the write leaves the client (input it refuses, a taken
/// id, a local transaction conflict) carries TS's code, as TS's
/// synchronous writes do, with the core's detail as its reason.
fn write_error(error: CoreError) -> JazzError {
    #[cfg(feature = "e2ee-client")]
    if let Some(refusal) = crate::e2ee::E2eeRefusal::of(&error) {
        return JazzError::KeyRefusal {
            refusal,
            original: Box::new(write_failure(error)),
        };
    }
    write_failure(error)
}

fn write_failure(error: CoreError) -> JazzError {
    let Some((code, _)) = super::rejection_code_and_reason(&error) else {
        return JazzError::Write(error.to_string());
    };
    let detail = match error.reason {
        Some(reason) => error
            .message
            .strip_prefix(reason.as_str())
            .and_then(|rest| rest.strip_prefix(": "))
            .unwrap_or(&error.message),
        None => &error.message,
    };
    // The authority's wording ("…by server authorization") would be wrong
    // here: without a detail, the core's own diagnostic is the reason.
    let reason = if detail.is_empty() {
        error.to_string()
    } else {
        detail.to_owned()
    };
    JazzError::WriteRejected { code, reason }
}

/// Whether a read with `opts` waits for the server before it answers.
fn waits_for_server(opts: &ReadOpts) -> bool {
    opts.tier == ReadTier::Remote
        || matches!(opts.first_load, FirstLoad::WaitForRemote { timeout_ms } if timeout_ms > 0)
}

fn local_first_opts(first_load_remote_wait: Duration) -> ReadOpts {
    let mut opts = ReadOpts::for_read_tier(ReadTier::LocalFirst);
    opts.first_load = FirstLoad::WaitForRemote {
        timeout_ms: u64::try_from(first_load_remote_wait.as_millis()).unwrap_or(u64::MAX),
    };
    opts
}

/// The query as read: a projected history read also reads each version's
/// identity, which keys its results. Results decode against the caller's
/// projection.
fn with_history_identity(query: &Query) -> Query {
    let mut read = query.clone();
    if history::is_history_table(&read.table)
        && let Some(columns) = &mut read.select
        && !columns
            .iter()
            .any(|column| column == history::TRANSACTION_ID_COLUMN)
    {
        columns.push(history::TRANSACTION_ID_COLUMN.to_owned());
    }
    read
}

/// The node id this client's writes are uploaded under: the configured one,
/// or for a persistent store the one it was first opened with.
fn client_id(context: &AppContext) -> Result<Uuid> {
    if let Some(id) = context.client_id {
        return Ok(id.0);
    }
    // Minted nodes are random version-4 UUIDs (INV-DATA-5).
    if context.storage == ClientStorage::Memory {
        return Ok(Uuid::new_v4());
    }
    if context.data_dir.join(PRE_SQLITE_STORE).exists() {
        return Err(JazzError::UnsupportedStorage(format!(
            "{} holds a store from before the SQLite engine; delete it and resync from Core",
            context.data_dir.display()
        )));
    }
    std::fs::create_dir_all(&context.data_dir)?;
    let path = context.data_dir.join(CLIENT_ID_FILE);
    match std::fs::read_to_string(&path) {
        Ok(stored) => Uuid::parse_str(stored.trim()).map_err(|error| {
            JazzError::Storage(format!("invalid client id in {}: {error}", path.display()))
        }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let id = Uuid::new_v4();
            std::fs::write(&path, id.to_string())?;
            Ok(id)
        }
        Err(error) => Err(error.into()),
    }
}

// ---- identity ---------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct UnverifiedJwtClaims {
    iss: String,
    sub: String,
    #[serde(flatten)]
    extra: BTreeMap<String, serde_json::Value>,
}

fn session_from_unverified_jwt(token: &str) -> Option<Session> {
    let payload = token.split('.').nth(1)?;
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(payload))
        .ok()?;
    let claims: UnverifiedJwtClaims = serde_json::from_slice(&payload).ok()?;
    let user_id = claims.sub.as_str();
    if !crate::identity::principal_is_nonempty(user_id) {
        return None;
    }
    let auth_mode = match claims.iss.as_str() {
        AuthorSubject::DEVICE_ACCOUNT_ISSUER => {
            crate::model::public_api::session::AuthMode::DeviceAccount
        }
        AuthorSubject::ANONYMOUS_ISSUER => crate::model::public_api::session::AuthMode::Anonymous,
        _ => crate::model::public_api::session::AuthMode::External,
    };
    Some(Session {
        account_id: None,
        issuer: claims.iss.clone(),
        user_id: user_id.to_string(),
        claims: serde_json::Value::Object(
            claims
                .extra
                .into_iter()
                .filter(|(name, _)| !is_registered_jwt_claim(name))
                .collect(),
        ),
        auth_mode,
    })
}

/// The session the prelude states for the client's user, as the core reads
/// it: on the backend secret, or (`bearer`) on the word of the app's bearer,
/// which the app's backend checks it against.
///
/// `trusted`: a trusted client states it for a user it acts for, on its own
/// authority, so a backend client's stand-in secret goes with its bearer.
fn stated_session(
    context: &AppContext,
    bearer: bool,
    trusted: bool,
) -> Result<Option<serde_json::Value>> {
    let Some(session) = context.backend_session.as_ref() else {
        return Ok(None);
    };
    if bearer {
        if (context.backend_secret.is_some() && !trusted) || context.admin_secret.is_some() {
            return Err(JazzError::Connection(
                "a session stated on a bearer carries no backend or admin secret".to_owned(),
            ));
        }
    } else if context.backend_secret.is_none() || context.admin_secret.is_some() {
        return Err(JazzError::Connection(
            "a backend_session is stated with the backend secret alone".to_owned(),
        ));
    }
    serde_json::to_value(session)
        .map(Some)
        .map_err(|error| JazzError::Connection(error.to_string()))
}

fn default_session_from_context(context: &AppContext) -> Option<Session> {
    if let Some(session) = context.backend_session.as_ref() {
        return Some(session.clone());
    }
    if context.admin_secret.is_some() {
        return None;
    }
    context
        .jwt_token
        .as_deref()
        .and_then(session_from_unverified_jwt)
        .map(|mut session| {
            session.account_id = context.account_id;
            session
        })
}

fn core_identity(
    context: &AppContext,
    node: Uuid,
    default_session: Option<&Session>,
) -> Result<DbIdentity> {
    let author = match default_session {
        Some(session) => session.author_subject()?,
        // A backend/admin credential is an internal authority context, not
        // an unauthenticated end-user session.
        None if context.backend_secret.is_some() || context.admin_secret.is_some() => {
            AuthorSubject::SYSTEM
        }
        None => AuthorSubject::reserved(AuthorSubject::ANONYMOUS_ISSUER, &node.to_string())?,
    };
    Ok(DbIdentity {
        node: NodeUuid(node),
        author,
    })
}

fn session_claims_to_core_claims(session: &Session) -> Result<BTreeMap<String, CoreValue>> {
    let claims = match session.claims.clone() {
        serde_json::Value::Object(claims) => claims,
        _ => serde_json::Map::new(),
    };
    let mut core_claims = BTreeMap::new();
    for (name, value) in claims {
        if let Some(value) = crate::model::policy_claims::json_value_to_policy_claim(
            value,
            crate::model::policy_claims::NumericClaimOrigin::ExactJson,
        )
        .map_err(JazzError::Connection)?
        {
            core_claims.insert(crate::query::provider_claim_key(&name), value);
        }
    }
    core_claims.insert(
        crate::query::provider_claim_key("sub"),
        CoreValue::String(session.user_id.clone()),
    );
    core_claims.insert(
        crate::query::provider_claim_key("iss"),
        CoreValue::String(session.issuer.clone()),
    );
    core_claims.insert(
        "authMode".to_owned(),
        CoreValue::String(auth_mode_claim_value(session.auth_mode).to_owned()),
    );
    core_claims.extend(crate::model::policy_claims::author_policy_claims(
        session.author_subject()?,
    ));
    Ok(core_claims)
}

fn is_registered_jwt_claim(name: &str) -> bool {
    matches!(name, "iss" | "sub" | "aud" | "exp" | "nbf" | "iat" | "jti")
}

fn auth_mode_claim_value(auth_mode: crate::model::public_api::session::AuthMode) -> &'static str {
    match auth_mode {
        crate::model::public_api::session::AuthMode::External => "external",
        crate::model::public_api::session::AuthMode::DeviceAccount => "device-account",
        crate::model::public_api::session::AuthMode::Anonymous => "anonymous",
    }
}

// ---- values -----------------------------------------------------------------

fn public_to_core_value(value: Value) -> Result<CoreValue> {
    match value {
        Value::Boolean(value) => Ok(CoreValue::Bool(value)),
        Value::Text(value) => Ok(CoreValue::String(value)),
        Value::Integer(value) => Ok(CoreValue::I32(value)),
        Value::BigInt(value) => Ok(CoreValue::I64(value)),
        Value::Double(value) => Ok(CoreValue::F64(value)),
        Value::Timestamp(value) => Ok(CoreValue::U64(value)),
        Value::Uuid(value) => Ok(CoreValue::Uuid(*value.uuid())),
        Value::Bytea(value) => Ok(CoreValue::Bytes(value)),
        Value::Null => Ok(CoreValue::Nullable(None)),
        Value::Array(values) => values
            .into_iter()
            .map(public_to_core_value)
            .collect::<Result<Vec<_>>>()
            .map(CoreValue::Array),
        other => Err(JazzError::Write(format!(
            "client does not support public value {other:?}"
        ))),
    }
}

fn public_to_core_value_for_column_type(
    value: Value,
    column_type: &ColumnType,
) -> Result<CoreValue> {
    match (value, column_type) {
        (Value::Null, _) => Ok(CoreValue::Nullable(None)),
        (Value::Integer(value), ColumnType::Integer) => Ok(CoreValue::I32(value)),
        (Value::BigInt(value), ColumnType::Integer) => {
            i32::try_from(value).map(CoreValue::I32).map_err(|_| {
                JazzError::Write(format!("BIGINT value {value} is outside INTEGER range"))
            })
        }
        (Value::Integer(value), ColumnType::BigInt) => Ok(CoreValue::I64(i64::from(value))),
        (Value::BigInt(value), ColumnType::BigInt) => Ok(CoreValue::I64(value)),
        (Value::Array(values), ColumnType::Array { element }) => values
            .into_iter()
            .map(|value| public_to_core_value_for_column_type(value, element))
            .collect::<Result<Vec<_>>>()
            .map(CoreValue::Array),
        (value, _) => public_to_core_value(value),
    }
}

fn public_to_core_value_for_column(value: Value, column: &ColumnDescriptor) -> Result<CoreValue> {
    validate_json_value(&value, &column.column_type, column.name_str())
        .map_err(JazzError::Write)?;
    let value = public_to_core_value_for_column_type(value, &column.column_type)?;
    if column.nullable && !matches!(value, CoreValue::Nullable(_)) {
        Ok(CoreValue::Nullable(Some(Box::new(value))))
    } else {
        Ok(value)
    }
}

fn core_to_public_value(value: CoreValue) -> Result<Value> {
    match value {
        CoreValue::Bool(value) => Ok(Value::Boolean(value)),
        CoreValue::String(value) => Ok(Value::Text(value)),
        CoreValue::U32(value) => Ok(Value::Integer(i32::try_from(value).map_err(|_| {
            JazzError::Query(format!("U32 value {value} is outside INTEGER range"))
        })?)),
        CoreValue::I32(value) => Ok(Value::Integer(value)),
        CoreValue::I64(value) => Ok(Value::BigInt(value)),
        CoreValue::U64(value) | CoreValue::U48(value) => Ok(Value::Timestamp(value)),
        CoreValue::F64(value) => Ok(Value::Double(value)),
        CoreValue::Uuid(value) => Ok(Value::Uuid(ObjectId::from_uuid(value))),
        CoreValue::Bytes(value) => Ok(Value::Bytea(value)),
        CoreValue::Nullable(None) => Ok(Value::Null),
        CoreValue::Nullable(Some(value)) => core_to_public_value(*value),
        CoreValue::Array(values) => values
            .into_iter()
            .map(core_to_public_value)
            .collect::<Result<Vec<_>>>()
            .map(Value::Array),
        CoreValue::Tuple(values) => Ok(Value::Row {
            id: None,
            values: values
                .into_iter()
                .map(core_to_public_value)
                .collect::<Result<Vec<_>>>()?,
        }),
        CoreValue::Record(record) => {
            let identity_index = ["row_uuid", "id"]
                .into_iter()
                .find_map(|name| record.descriptor().field_index(name));
            let id = identity_index.and_then(|index| match record.get_idx(index) {
                Ok(CoreValue::Uuid(id)) => Some(ObjectId::from_uuid(id)),
                _ => None,
            });
            // `row_uuid` only keys a nested row; an `id` field is data.
            let hidden = identity_index.filter(|index| {
                record.descriptor().fields()[*index].name.as_deref() == Some("row_uuid")
            });
            let values = record
                .to_values()
                .map_err(|error| JazzError::Query(error.to_string()))?
                .into_iter()
                .enumerate()
                .filter(|(index, _)| Some(*index) != hidden)
                .map(|(_, value)| core_to_public_value(value))
                .collect::<Result<Vec<_>>>()?;
            Ok(Value::Row { id, values })
        }
        other => Err(JazzError::Query(format!(
            "client does not support value {other:?}"
        ))),
    }
}

fn core_to_public_value_for_column_type(
    value: CoreValue,
    column_type: &ColumnType,
) -> Result<Value> {
    match (value, column_type) {
        (CoreValue::Nullable(None), _) => Ok(Value::Null),
        (CoreValue::Nullable(Some(value)), column_type) => {
            core_to_public_value_for_column_type(*value, column_type)
        }
        (CoreValue::I32(value), ColumnType::Integer) => Ok(Value::Integer(value)),
        (CoreValue::I64(value), ColumnType::Integer) => i32::try_from(value)
            .map(Value::Integer)
            .map_err(|_| JazzError::Query(format!("I64 value {value} is outside INTEGER range"))),
        (CoreValue::I64(value), ColumnType::BigInt) => Ok(Value::BigInt(value)),
        (CoreValue::Array(values), ColumnType::Array { element }) => values
            .into_iter()
            .map(|value| core_to_public_value_for_column_type(value, element))
            .collect::<Result<Vec<_>>>()
            .map(Value::Array),
        (value, _) => core_to_public_value(value),
    }
}

// ---- results ----------------------------------------------------------------

/// Decodes engine rows into public results for the caller's query.
struct Decoder<'a> {
    shared: &'a Shared,
    query: &'a Query,
    /// Where a delivered row's provenance is read when the query does not
    /// project it.
    db: Option<&'a Db>,
    /// [`Decoder::fields`], computed once: it is the same for every row.
    fields: std::cell::OnceCell<Vec<(String, Option<ColumnType>)>>,
}

impl<'a> Decoder<'a> {
    fn new(shared: &'a Shared, query: &'a Query, db: Option<&'a Db>) -> Self {
        Self {
            shared,
            query,
            db,
            fields: std::cell::OnceCell::new(),
        }
    }

    fn output_fields(&self) -> Result<&[(String, Option<ColumnType>)]> {
        if let Some(fields) = self.fields.get() {
            return Ok(fields);
        }
        let fields = self.fields()?;
        Ok(self.fields.get_or_init(|| fields))
    }

    fn table_schema(&self, table: &str) -> Result<&TableSchema> {
        self.shared
            .schema
            .get(&TableName::new(
                history::history_source_table(table).unwrap_or(table),
            ))
            .ok_or_else(|| JazzError::Query(format!("unknown table {table}")))
    }

    /// The query's output fields in order, with their declared types where
    /// a column declares one.
    fn fields(&self) -> Result<Vec<(String, Option<ColumnType>)>> {
        let query = self.query;
        let table_schema = self.table_schema(&query.table)?;
        let column_type = |schema: &TableSchema, name: &str| {
            schema
                .columns
                .column(name)
                .map(|column| column.column_type.clone())
        };
        if let Some(aggregate) = &query.aggregate {
            let mut fields: Vec<_> = aggregate
                .group_by
                .iter()
                .map(|name| (name.clone(), column_type(table_schema, name)))
                .collect();
            fields.extend(
                aggregate
                    .aggregates
                    .iter()
                    .map(|output| (output.alias.clone(), None)),
            );
            return Ok(fields);
        }
        if let Some(flat_join) = &query.flat_join {
            let mut sources = vec![(
                flat_join
                    .root_alias
                    .clone()
                    .unwrap_or_else(|| query.table.clone()),
                query.table.clone(),
            )];
            sources.extend(flat_join.sources.iter().map(|source| {
                (
                    source.alias.clone().unwrap_or_else(|| source.table.clone()),
                    source.table.clone(),
                )
            }));
            let mut fields = Vec::new();
            for (source, table) in sources {
                let source_schema = self.table_schema(&table)?;
                let encryption = self.shared.encryption_entry(&table);
                for name in projected(&Query::from(table.as_str()), source_schema, encryption) {
                    let ty = column_type(source_schema, &name);
                    fields.push((format!("{source}.{name}"), ty));
                }
            }
            return Ok(fields);
        }
        let encryption = self
            .shared
            .encryption_entry(history::history_source_table(&query.table).unwrap_or(&query.table));
        let mut fields: Vec<_> = projected(query, table_schema, encryption)
            .into_iter()
            .map(|name| {
                let ty = column_type(table_schema, &name);
                (name, ty)
            })
            .collect();
        fields.extend(
            query
                .array_subqueries
                .iter()
                .map(|subquery| (subquery.column_name.clone(), None)),
        );
        Ok(fields)
    }

    fn key(&self, row: &CurrentRow) -> Result<ResultKey> {
        let id = ObjectId::from_uuid(row.row_uuid().0);
        if self.query.aggregate.is_none()
            && self.query.flat_join.is_none()
            && history::is_history_table(&self.query.table)
        {
            let Some(CoreValue::Tuple(version)) = cell(row, history::TRANSACTION_ID_COLUMN) else {
                return Err(JazzError::Query(
                    "history result is missing its transaction identity".into(),
                ));
            };
            let [CoreValue::U64(time), CoreValue::Uuid(node)] = version.as_slice() else {
                return Err(JazzError::Query(
                    "invalid history transaction identity".into(),
                ));
            };
            return Ok(ResultKey::from_occurrence(OutputOccurrenceId::history(
                id,
                crate::time::TxTime(*time),
                NodeUuid(*node),
            )));
        }
        Ok(row.occurrence_key())
    }

    fn values(&self, row: &CurrentRow) -> Result<Vec<QueryResultField>> {
        // A row's cells come in the order of the projection, so each field
        // is usually the next cell: look there first.
        let cells: Vec<(&str, Option<&CoreValue>)> = row.cells().collect();
        let mut next = 0;
        let mut cell = |name: &str| {
            let at = match cells.get(next) {
                Some((cell, _)) if *cell == name => Some(next),
                _ => cells.iter().position(|(cell, _)| *cell == name),
            }?;
            next = at + 1;
            Some(cells[at].1.cloned().unwrap_or(CoreValue::Nullable(None)))
        };
        self.output_fields()?
            .iter()
            .map(|(name, ty)| {
                let value = if name == "id" && self.query.aggregate.is_none() {
                    Value::Uuid(ObjectId::from_uuid(row.row_uuid().0))
                } else {
                    let value = cell(name).ok_or_else(|| {
                        JazzError::Query(format!("row is missing projected field {name}"))
                    })?;
                    match ty {
                        Some(ty) => core_to_public_value_for_column_type(value, ty)?,
                        None => core_to_public_value(value)?,
                    }
                };
                Ok(QueryResultField {
                    name: name.clone(),
                    value,
                })
            })
            .collect()
    }

    fn results(&self, rows: &[CurrentRow]) -> Result<Vec<QueryResult>> {
        rows.iter()
            .map(|row| Ok(QueryResult::new(self.key(row)?, self.values(row)?)))
            .collect()
    }

    /// A delivered row's provenance: its projected magic columns, or the
    /// stored row's stamps.
    fn provenance(&self, row: &CurrentRow) -> Result<crate::model::metadata::RowProvenance> {
        let projected = provenance(row);
        let Some(db) = self.db.filter(|_| projected.created_by == "jazz:unknown") else {
            return Ok(projected);
        };
        Ok(
            match jazz_db::options::block_on(db.row_provenance(row.table(), row.row_uuid()))
                .map_err(|error| JazzError::Query(error.to_string()))?
            {
                Some((created_at, created_by, updated_at, updated_by)) => {
                    crate::model::metadata::RowProvenance {
                        created_by,
                        created_at,
                        updated_by,
                        updated_at,
                    }
                }
                None => projected,
            },
        )
    }

    fn subscription_row(&self, row: &SubscriptionOutputRow) -> Result<Row> {
        let record = crate::binding_codec::row_record(&row.row)
            .map_err(|error| JazzError::Query(format!("encode subscription row: {error}")))?;
        let public = Row::new(
            self.key(&row.row)?,
            record.raw().to_vec(),
            TransactionId([0; 16]),
            self.provenance(&row.row)?,
        );
        Ok(public.with_fields(self.values(&row.row)?))
    }
}

/// The columns a read of `table` projects, in order.
fn projected(
    query: &Query,
    table: &TableSchema,
    encryption: Option<&EncryptionEntry>,
) -> Vec<String> {
    if let Some(columns) = &query.select {
        return columns.clone();
    }
    let mut columns: Vec<String> = table
        .columns
        .columns
        .iter()
        .filter(|column| !is_equality_token_column(encryption, column.name_str()))
        .map(|column| column.name_str().to_owned())
        .collect();
    if history::is_history_table(&query.table) {
        columns.extend(
            history::HistoryMetadataColumn::ALL
                .iter()
                .map(|column| column.name().to_owned()),
        );
    }
    columns
}

/// A projected cell by name; an unwritten cell reads as null.
fn cell(row: &CurrentRow, name: &str) -> Option<CoreValue> {
    row.cells()
        .find(|(cell, _)| *cell == name)
        .map(|(_, value)| value.cloned().unwrap_or(CoreValue::Nullable(None)))
}

/// Row provenance from projected magic columns, when the read projects them.
fn provenance(row: &CurrentRow) -> crate::model::metadata::RowProvenance {
    let unwrap = |value: Option<CoreValue>| match value {
        Some(CoreValue::Nullable(Some(value))) => Some(*value),
        other => other,
    };
    let timestamp = |name| match unwrap(cell(row, name)) {
        Some(CoreValue::U64(at)) => Some(at),
        _ => None,
    };
    let author = |name| match unwrap(cell(row, name)) {
        Some(CoreValue::String(author)) => Some(author),
        _ => None,
    };
    let created_at = timestamp("$createdAt").unwrap_or(0);
    let created_by = author("$createdBy").unwrap_or_else(|| "jazz:unknown".to_owned());
    crate::model::metadata::RowProvenance {
        updated_at: timestamp("$updatedAt").unwrap_or(created_at),
        updated_by: author("$updatedBy").unwrap_or_else(|| created_by.clone()),
        created_by,
        created_at,
    }
}

#[cfg(test)]
mod tests {
    /// A write refused before it leaves the client carries TS's code, with
    /// the core's detail as its reason; any other failure stays a `Write`.
    #[test]
    fn local_write_rejections_are_coded() {
        use crate::db::{Error, ErrorCode, Reason};
        let denied = Error::with_reason(
            ErrorCode::WriteRejected,
            Reason::AuthorizationDenied,
            "authorization_denied: policy denied INSERT on table notes",
        );
        match super::write_error(denied) {
            JazzError::WriteRejected { code, reason, .. } => {
                assert_eq!(code, "permission_denied");
                assert_eq!(reason, "policy denied INSERT on table notes");
            }
            other => panic!("expected a coded rejection, got {other:?}"),
        }
        let exists = Error::with_reason(
            ErrorCode::WriteRejected,
            Reason::RowAlreadyExists,
            "row 1 already exists",
        );
        assert!(matches!(
            super::write_error(exists),
            JazzError::WriteRejected { code, reason, .. }
                if code == "write_rejected" && reason == "row 1 already exists"
        ));
        let storage = Error::new(ErrorCode::Storage, "disk");
        assert!(matches!(super::write_error(storage), JazzError::Write(_)));
    }

    use super::*;
    use crate::tools::native_transport_connector::ConnectedNativeTransport;
    use crate::tools::public_schema::{ColumnType, SchemaBuilder, TableSchema};
    use crate::wire::{TransportError, WireTransport};
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use tokio::sync::oneshot;

    /// Alice's upload yields while another write holds the database operation
    /// lock, so that write can finish on the same thread. The client fixture
    /// uses the core directly to hold the lock across polls.
    #[cfg(feature = "e2ee-client")]
    #[test]
    fn streaming_upload_begin_yields_while_a_write_holds_the_lock() {
        use crate::db::{ErrorCode, StreamingMutationKind};
        use crate::time::TxTime;

        let (finished, result) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            runtime.block_on(async {
                let schema = SchemaBuilder::new()
                    .table(TableSchema::builder("notes").column("title", ColumnType::Text))
                    .build();
                let alice = JazzClient::test_client(schema).await;
                let db = alice.db().unwrap();
                let (release, released) = oneshot::channel();
                let key = TxId::new(TxTime(1), NodeUuid(Uuid::new_v4()));
                let mut write = pin!(db.write_as_origin(key, &AuthorSubject::SYSTEM, async |_| {
                    released.await.unwrap();
                    Err(CoreError::new(ErrorCode::WriteRejected, "abandoned write"))
                }));
                assert!(futures::poll!(&mut write).is_pending());

                let mut upload = pin!(alice.begin_streaming_upload_for(
                    StreamingMutationKind::Insert,
                    "notes",
                    None,
                    HashMap::new(),
                    "title",
                ));
                assert!(futures::poll!(&mut upload).is_pending());
                release.send(()).unwrap();
                assert!(write.await.is_err());
                assert!(upload.await.is_ok());
            });
            finished.send(()).unwrap();
        });
        assert_ne!(
            result.recv_timeout(Duration::from_secs(5)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout),
            "upload begin blocked Alice's thread"
        );
        worker.join().unwrap();
    }

    struct NoopTransport;

    impl WireTransport for NoopTransport {
        fn send_frame(&mut self, _frame: Vec<u8>) -> std::result::Result<(), TransportError> {
            Ok(())
        }
        fn try_recv_frame(&mut self) -> Option<Vec<u8>> {
            None
        }
    }

    type Outcome = std::result::Result<(), NativeTransportError>;

    /// Each attempt takes the next scripted outcome; an attempt past the
    /// script attaches a link that never speaks.
    struct ScriptedConnector {
        attempts: Mutex<VecDeque<oneshot::Receiver<Outcome>>>,
        started: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl NativeTransportConnector for ScriptedConnector {
        fn connect(&self, _request: NativeTransportRequest) -> NativeTransportFuture {
            self.started
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let outcome = self.attempts.lock().unwrap().pop_front();
            Box::pin(async move {
                let outcome = match outcome {
                    Some(outcome) => outcome.await.unwrap_or(Ok(())),
                    None => Ok(()),
                };
                match outcome {
                    Ok(()) => Ok(ConnectedNativeTransport {
                        transport: Box::new(NoopTransport),
                        protocol_version: crate::wire::WIRE_PROTOCOL_VERSION,
                        features: 0,
                        terminal: Box::pin(std::future::pending()),
                    }),
                    Err(error) => Err(error),
                }
            })
        }
    }

    /// A retry the keeper started before the reconnect call fails after it:
    /// the call waits for an attempt of its own instead of reporting that
    /// stale failure (`replica_settlement::connect_failure_keeps_authority_
    /// subscription_held_until_upstream_returns` raced on it).
    #[tokio::test]
    async fn reconnect_ignores_a_failure_from_an_attempt_started_before_it() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (first_tx, first) = oneshot::channel();
                let (retry_tx, retry) = oneshot::channel();
                first_tx
                    .send(Err(NativeTransportError::Retryable(
                        "server down".to_owned(),
                    )))
                    .unwrap();
                let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let connector = Arc::new(ScriptedConnector {
                    attempts: Mutex::new(VecDeque::from([first, retry])),
                    started: started.clone(),
                });
                let schema = SchemaBuilder::new()
                    .table(TableSchema::builder("notes").column("title", ColumnType::Text))
                    .build();
                let mut context = AppContext::test(schema);
                context.server_url = "http://upstream.invalid".to_owned();
                context.admin_secret = Some("admin-secret".to_owned());
                let client = JazzClient::connect_with_native_transport(context, connector)
                    .await
                    .expect("an unreachable server starts the client offline");

                // The keeper's own retry is in flight when the call starts.
                tokio::time::timeout(Duration::from_secs(30), async {
                    while started.load(std::sync::atomic::Ordering::SeqCst) < 2 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("the keeper retries");
                let reconnect = {
                    let client = client.clone();
                    tokio::task::spawn_local(
                        async move { client.reconnect_upstream_for_test().await },
                    )
                };
                tokio::task::yield_now().await;
                retry_tx
                    .send(Err(NativeTransportError::Retryable(
                        "stale outage".to_owned(),
                    )))
                    .unwrap();

                let attached = tokio::time::timeout(Duration::from_secs(30), reconnect)
                    .await
                    .expect("a later attempt answers the call")
                    .expect("reconnect task")
                    .expect("the stale failure is not this call's");
                assert!(attached);
                assert!(started.load(std::sync::atomic::Ordering::SeqCst) >= 3);
            })
            .await;
    }

    fn notes_context() -> AppContext {
        let schema = SchemaBuilder::new()
            .table(TableSchema::builder("notes").column("title", ColumnType::Text))
            .build();
        let mut context = AppContext::test(schema);
        context.server_url = "http://upstream.invalid".to_owned();
        context.admin_secret = Some("admin-secret".to_owned());
        context
    }

    fn scripted(
        attempts: Vec<oneshot::Receiver<Outcome>>,
    ) -> (Arc<ScriptedConnector>, Arc<std::sync::atomic::AtomicUsize>) {
        let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let connector = Arc::new(ScriptedConnector {
            attempts: Mutex::new(VecDeque::from(attempts)),
            started: started.clone(),
        });
        (connector, started)
    }

    fn note(title: &str) -> HashMap<String, Value> {
        HashMap::from([("title".to_owned(), Value::Text(title.to_owned()))])
    }

    /// An encryption runtime that only records what it is told of the link.
    #[cfg(feature = "e2ee-client")]
    mod link_notices {
        use super::*;
        use crate::e2ee::{
            E2eeDeclarations, E2eeHooks, EncryptionSettings, OpenOutcome, QueryPlan, ReadSite,
            SealError, StreamSealer, StreamTarget, WriteCells,
        };

        struct PlainHooks(E2eeDeclarations);

        impl E2eeHooks for PlainHooks {
            fn declarations(&self) -> &E2eeDeclarations {
                &self.0
            }
            fn seal_write(&self, _: &mut WriteCells<'_>) -> std::result::Result<(), SealError> {
                Ok(())
            }
            fn open_rows(
                &self,
                _: &ReadSite<'_>,
                _: &mut Vec<crate::db::CurrentRow>,
            ) -> std::result::Result<OpenOutcome, CoreError> {
                Ok(OpenOutcome::default())
            }
            fn plan_query(&self, _: &Query) -> std::result::Result<QueryPlan, CoreError> {
                Ok(QueryPlan::Plain)
            }
            fn seal_stream(
                &self,
                _: &StreamTarget<'_>,
            ) -> std::result::Result<Box<dyn StreamSealer>, SealError> {
                Err(SealError::Refused(CoreError::new(
                    crate::db::ErrorCode::Query,
                    "no streams",
                )))
            }
        }

        struct Heard(Rc<RefCell<Vec<bool>>>);

        impl EncryptionRuntime for Heard {
            fn after_tick(&self) {}
            fn begin_streaming_upload<'a>(
                &self,
                begin: &'a mut dyn FnMut() -> futures::future::LocalBoxFuture<
                    'a,
                    Result<crate::db::StreamingValueUpload>,
                >,
                _ended: futures::future::LocalBoxFuture<'a, ()>,
            ) -> futures::future::LocalBoxFuture<'a, Result<crate::db::StreamingValueUpload>>
            {
                begin()
            }
            fn link_changed(&self, online: bool) {
                self.0.borrow_mut().push(online);
            }
            fn stop(&self) {}
        }

        /// A client whose runtime records what it hears, over `connector`.
        async fn hearing(
            connector: Arc<ScriptedConnector>,
        ) -> (JazzClient, Rc<RefCell<Vec<bool>>>) {
            let heard = Rc::new(RefCell::new(Vec::new()));
            let context = notes_context();
            let declarations = E2eeDeclarations {
                app_id: context.app_id,
                environment: "test".to_owned(),
                settings: EncryptionSettings::default(),
                tables: BTreeMap::new(),
            };
            let runtime = Rc::clone(&heard);
            let encryption = ClientEncryption {
                hooks: Rc::new(PlainHooks(declarations)),
                start: Some(Box::new(move |_, _| {
                    Rc::new(Heard(runtime)) as Rc<dyn EncryptionRuntime>
                })),
                add_creator_as_member: false,
            };
            let client = JazzClient::connect_with(context, Some(connector), None, Some(encryption))
                .await
                .expect("open succeeds");
            (client, heard)
        }

        /// The link going live as the keeper reports it: `publish` with the
        /// status of an admitted attempt.
        fn publish_live(shared: &Shared) {
            let mut keeper = LinkKeeper::new(false);
            let attempt = keeper
                .actions
                .iter()
                .find_map(|action| match action {
                    LinkAction::Connect { attempt, .. } => Some(*attempt),
                    _ => None,
                })
                .expect("a configured server is connected to");
            keeper.handle(LinkInput::Admitted(attempt));
            keeper.publish(shared);
        }

        /// A link that comes back is told when its status is published, not
        /// at the next tick: a write between the two is an online write, and
        /// checks its space again after the reconnect. All synchronous here,
        /// so no tick runs between the steps.
        #[tokio::test]
        async fn a_link_back_live_is_told_when_its_status_is_published() {
            tokio::task::LocalSet::new()
                .run_until(async {
                    let (_hold, first) = oneshot::channel::<Outcome>();
                    let (connector, _) = scripted(vec![first]);
                    let (client, heard) = hearing(connector).await;
                    // Startup, the first attempt connecting: nothing told.
                    assert_eq!(*heard.borrow(), Vec::<bool>::new());
                    publish_live(&client.shared);
                    // Live for the first time: as the runtime took it already.
                    assert_eq!(*heard.borrow(), Vec::<bool>::new());

                    client.disconnect();
                    assert_eq!(*heard.borrow(), [false]);
                    client.shared.upstream_paused.send_replace(false);
                    publish_live(&client.shared);
                    assert_eq!(*heard.borrow(), [false, true]);
                })
                .await;
        }

        /// A client whose first attempt fails starts offline, and its runtime
        /// is told so: before, it was told nothing until the link was first
        /// live, and took a device that never reached the server for online.
        #[tokio::test]
        async fn a_link_first_seen_down_is_told() {
            tokio::task::LocalSet::new()
                .run_until(async {
                    let (fail, first) = oneshot::channel::<Outcome>();
                    let (_hold, retry) = oneshot::channel::<Outcome>();
                    fail.send(Err(NativeTransportError::Retryable(
                        "server down".to_owned(),
                    )))
                    .unwrap();
                    let (connector, _) = scripted(vec![first, retry]);
                    let (client, heard) = hearing(connector).await;
                    until_status(&client, |status| {
                        status.phase == crate::link::LinkPhase::Backoff
                    })
                    .await;
                    assert_eq!(*heard.borrow(), [false]);
                })
                .await;
        }

        /// What a runtime hears of the link: `Note` for the first live
        /// link noted ([`EncryptionRuntime::link_first_live`]), else what
        /// it is told.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Notice {
            Note,
            Told(bool),
        }

        struct Noting(Rc<RefCell<Vec<Notice>>>);

        impl EncryptionRuntime for Noting {
            fn after_tick(&self) {}
            fn begin_streaming_upload<'a>(
                &self,
                begin: &'a mut dyn FnMut() -> futures::future::LocalBoxFuture<
                    'a,
                    Result<crate::db::StreamingValueUpload>,
                >,
                _ended: futures::future::LocalBoxFuture<'a, ()>,
            ) -> futures::future::LocalBoxFuture<'a, Result<crate::db::StreamingValueUpload>>
            {
                begin()
            }
            fn link_changed(&self, online: bool) {
                self.0.borrow_mut().push(Notice::Told(online));
            }
            fn link_first_live(&self) {
                self.0.borrow_mut().push(Notice::Note);
            }
            fn stop(&self) {}
        }

        /// A client whose runtime records every notice, noted ones too,
        /// over `connector`.
        async fn noting(
            connector: Arc<ScriptedConnector>,
        ) -> (JazzClient, Rc<RefCell<Vec<Notice>>>) {
            let notices = Rc::new(RefCell::new(Vec::new()));
            let context = notes_context();
            let declarations = E2eeDeclarations {
                app_id: context.app_id,
                environment: "test".to_owned(),
                settings: EncryptionSettings::default(),
                tables: BTreeMap::new(),
            };
            let runtime = Rc::clone(&notices);
            let encryption = ClientEncryption {
                hooks: Rc::new(PlainHooks(declarations)),
                start: Some(Box::new(move |_, _| {
                    Rc::new(Noting(runtime)) as Rc<dyn EncryptionRuntime>
                })),
                add_creator_as_member: false,
            };
            let client = JazzClient::connect_with(context, Some(connector), None, Some(encryption))
                .await
                .expect("open succeeds");
            (client, notices)
        }

        /// The first live link is noted to the runtime, once, and not told:
        /// the runtime took the connection for up, so nothing changes for
        /// it, but it learns that this client tells it when the link goes
        /// down, so the first drop is told like every later one (a delivery
        /// pass's wait for the server relies on that notice to end).
        #[tokio::test]
        async fn a_first_live_link_is_noted_not_told() {
            tokio::task::LocalSet::new()
                .run_until(async {
                    let (_hold, first) = oneshot::channel::<Outcome>();
                    let (connector, _) = scripted(vec![first]);
                    let (client, notices) = noting(connector).await;
                    // Startup, the first attempt connecting: nothing heard.
                    assert_eq!(*notices.borrow(), []);
                    publish_live(&client.shared);
                    assert_eq!(*notices.borrow(), [Notice::Note]);
                    // Published again, still live: nothing more.
                    publish_live(&client.shared);
                    assert_eq!(*notices.borrow(), [Notice::Note]);

                    // The first drop is told.
                    client.disconnect();
                    assert_eq!(*notices.borrow(), [Notice::Note, Notice::Told(false)]);
                    client.shared.upstream_paused.send_replace(false);
                    publish_live(&client.shared);
                    assert_eq!(
                        *notices.borrow(),
                        [Notice::Note, Notice::Told(false), Notice::Told(true)]
                    );
                })
                .await;
        }
    }

    /// Re-read the link's status on each change until `ready` holds.
    async fn until_status(client: &JazzClient, ready: impl Fn(&LinkStatus) -> bool) -> LinkStatus {
        let mut changes = client.status_changes();
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Some(status) = client.upstream_status()
                    && ready(&status)
                {
                    return status;
                }
                changes.changed().await.expect("client open");
            }
        })
        .await
        .expect("the link reaches the status")
    }

    /// Open returns with the local store while the server has not answered
    /// (as TS's does), and local-first work goes on meanwhile.
    #[tokio::test]
    async fn open_does_not_wait_for_the_server() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (_hold, first) = oneshot::channel::<Outcome>();
                let (connector, started) = scripted(vec![first]);
                let client = tokio::time::timeout(
                    Duration::from_secs(5),
                    JazzClient::connect_with_native_transport(notes_context(), connector),
                )
                .await
                .expect("open returns before the server answers")
                .expect("open succeeds");

                assert_eq!(
                    client.upstream_status().map(|status| status.phase),
                    Some(crate::link::LinkPhase::Connecting)
                );
                client
                    .insert("notes", note("offline first"))
                    .expect("local write");
                let rows = client
                    .query(Query::from("notes"), ReadTier::LocalFirst)
                    .await
                    .expect("local-first read");
                assert_eq!(rows.len(), 1);
                assert!(!client.is_connected());
                tokio::task::yield_now().await;
                assert_eq!(started.load(std::sync::atomic::Ordering::SeqCst), 1);
            })
            .await;
    }

    /// Waiting for writes' answers ends when the link is lost before they
    /// come, and at once while it is down.
    #[tokio::test]
    async fn waiting_for_answers_ends_once_the_link_is_down() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (fail, first) = oneshot::channel();
                let (connector, _) = scripted(vec![first]);
                let client = JazzClient::connect_with_native_transport(notes_context(), connector)
                    .await
                    .unwrap();
                client.insert("notes", note("unsent")).unwrap();
                let mut answered = Box::pin(client.writes_answered(client.unanswered_writes()));
                for _ in 0..20 {
                    assert!(futures::poll!(answered.as_mut()).is_pending());
                    tokio::task::yield_now().await;
                }
                fail.send(Err(NativeTransportError::Retryable("refused".to_owned())))
                    .unwrap();
                tokio::time::timeout(Duration::from_secs(5), answered)
                    .await
                    .expect("the wait ends with the link");
                assert_eq!(client.unanswered_writes().len(), 1);
                let again = client.writes_answered(client.unanswered_writes());
                tokio::time::timeout(Duration::from_secs(5), again)
                    .await
                    .expect("a link that is down is not waited for");
            })
            .await;
    }

    /// A refusal of the credential nothing can renew reaches the status and
    /// ends the waits on the server, whenever the server answers: here after
    /// open returned. Before, a fast refusal failed the open and a slow one
    /// (past the handshake deadline) did not.
    #[tokio::test]
    async fn a_refusal_after_open_surfaces_as_status_and_ends_server_waits() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (refuse, first) = oneshot::channel();
                let (connector, _) = scripted(vec![first]);
                let client = JazzClient::connect_with_native_transport(notes_context(), connector)
                    .await
                    .expect("open does not wait for the verdict");
                let (_, _, write) = client.insert("notes", note("kept")).expect("local write");
                let write = write.expect("a committed write");

                refuse
                    .send(Err(NativeTransportError::AuthRejected(
                        "token revoked".to_owned(),
                    )))
                    .unwrap();
                let status = until_status(&client, |status| status.phase.is_terminal()).await;
                assert_eq!(
                    status.phase,
                    crate::link::LinkPhase::AwaitingCredential(AuthFailureReason::Revoked)
                );
                assert_eq!(client.auth_refusals(), 1);

                let sync = tokio::time::timeout(Duration::from_secs(5), client.wait_for_sync())
                    .await
                    .expect("the wait ends");
                assert!(
                    matches!(&sync, Err(JazzError::Connection(message)) if message.contains("token revoked")),
                    "{sync:?}"
                );
                let durable = tokio::time::timeout(
                    Duration::from_secs(5),
                    client.wait_for_transaction(write, DurabilityTier::GlobalServer),
                )
                .await
                .expect("the wait ends");
                assert!(matches!(durable, Err(JazzError::Connection(_))), "{durable:?}");
                // The store is untouched: local reads still see the write.
                let rows = client
                    .query(Query::from("notes"), ReadTier::LocalFirst)
                    .await
                    .expect("local-first read");
                assert_eq!(rows.len(), 1);
            })
            .await;
    }

    /// A refusal a new token can fix leaves waits pending until one comes,
    /// as an outage does (#3923).
    #[tokio::test]
    async fn a_renewable_refusal_keeps_server_waits_pending() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (refuse, first) = oneshot::channel();
                let (connector, _) = scripted(vec![first]);
                let client = JazzClient::connect_with_native_transport(notes_context(), connector)
                    .await
                    .expect("open");
                client
                    .insert("notes", note("pending"))
                    .expect("local write");
                refuse
                    .send(Err(NativeTransportError::AuthRejected(
                        "token expired".to_owned(),
                    )))
                    .unwrap();
                let status = until_status(&client, |status| {
                    matches!(status.phase, crate::link::LinkPhase::AwaitingCredential(_))
                })
                .await;
                assert!(!status.phase.is_terminal());
                assert!(
                    tokio::time::timeout(Duration::from_millis(300), client.wait_for_sync())
                        .await
                        .is_err(),
                    "a renewable refusal holds the wait"
                );
            })
            .await;
    }

    /// The first attempt is classified like every later one: a connector's
    /// `Terminal` (a proxy refusing the upgrade) is a refusal the link
    /// retries, not a failed open.
    #[tokio::test]
    async fn a_terminal_connect_error_on_the_first_attempt_is_retried() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let (refuse, first) = oneshot::channel();
                refuse
                    .send(Err(NativeTransportError::Terminal(
                        "proxy refused the upgrade".to_owned(),
                    )))
                    .unwrap();
                let (connector, started) = scripted(vec![first]);
                let client = JazzClient::connect_with_native_transport(notes_context(), connector)
                    .await
                    .expect("a refused first attempt does not fail the open");
                tokio::time::timeout(Duration::from_secs(30), async {
                    while !client.is_connected() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("the retry attaches");
                assert!(started.load(std::sync::atomic::Ordering::SeqCst) >= 2);
            })
            .await;
    }
}
