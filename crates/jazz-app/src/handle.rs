//! The `Send + Clone` handle, and the thread its client runs on.
//!
//! A [`JazzClient`] owns its database on the thread that opened it
//! (`Rc`/`RefCell`), so it cannot be shared across a multi-threaded
//! runtime. [`Jazz`] runs it on a thread of its own, with a current-thread
//! runtime and a `LocalSet`, and sends it jobs: closures that get a clone of
//! the client and run as local tasks there, so a slow read or a long-lived
//! subscription never holds up the others.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use futures_util::FutureExt as _;
use jazz::account_registry::AccountId;
use jazz::db::ReadOpts;
use jazz::tools::{
    AppContext, ClientStorage, DurabilityTier, JazzClient, ObjectId, QueryResult, ReadTier,
    Session, TableName, TransactionId,
};
use tokio::sync::{mpsc, oneshot, watch};

use crate::app::AppFiles;
use crate::auth::{Auth, DEVICE_TOKEN_TTL_SECS, TokenReason};
use crate::backend;
use crate::branch::BranchView;
use crate::config::{Config, Storage};
use crate::error::{Error, Result};
use crate::include::Row;
use crate::query::Query;
use crate::session::{
    self as user_session, Credential, Session as UserSession, SyncStatus, User, UserKind,
};
use crate::subscription::{self, Subscription};
use crate::table::{self, Implementations, Insert, Table, Update};
use crate::users::ActsFor;

type Job = Box<dyn FnOnce(JazzClient) -> Pin<Box<dyn Future<Output = ()>>> + Send>;

pub(crate) enum Command {
    Run(Job),
    /// Stop, giving the backend at most this long to answer the requests
    /// that end the client's HTTP stream sessions (see [`STREAM_SESSION_END`]).
    Shutdown(oneshot::Sender<Result<()>>, std::time::Duration),
}

/// How long [`Jazz::shutdown`] lets the local work of the calls already
/// made run before it cancels them: the backstop, as their waits on the
/// server end when it begins. Not a hard limit: it can't interrupt work
/// that doesn't yield.
const SHUTDOWN_DRAIN: std::time::Duration = std::time::Duration::from_secs(30);

/// How long shutdown waits for the backend to answer the requests that end
/// the client's HTTP stream sessions (see `HttpStreamFallbackConnector::settle`).
pub(crate) const STREAM_SESSION_END: std::time::Duration = std::time::Duration::from_secs(2);

/// The issuer `createJazz` names the users a backend acts as by.
const BACKEND_ISSUER: &str = "jazz:backend";

/// An open Jazz app: `Send + Clone`, so it can live in shared state such as
/// an Axum router's. Every clone talks to the same client.
///
/// The client stops when [`Jazz::shutdown`] is called or the last clone
/// (including those held by subscriptions) is dropped.
#[derive(Clone)]
pub struct Jazz {
    pub(crate) commands: mpsc::UnboundedSender<Command>,
    pub(crate) info: Arc<Info>,
    /// The user this handle acts for ([`Jazz::for_user`],
    /// `Endpoint::for_user`): its reads and writes run on that user's own
    /// client.
    pub(crate) scope: Option<Arc<ActsFor>>,
    /// Whether this handle acts for one of the backend's users.
    pub(crate) for_user: bool,
    /// The tier this handle's writes wait for ([`Jazz::durable`]); `None`
    /// returns once a write is committed locally.
    pub(crate) durability: Option<DurabilityTier>,
    /// Ends this handle's calls' waits on the server once any reads true
    /// ([`Jazz::ending_waits_with`]).
    pub(crate) waits_end: Vec<watch::Receiver<bool>>,
    /// Cuts this handle's calls short ([`Jazz::controlled`]).
    pub(crate) control: Option<crate::CallControl>,
}

#[cfg_attr(not(feature = "unstable-endpoint"), allow(dead_code))]
pub(crate) struct Info {
    bundle: Option<String>,
    account: Option<AccountId>,
    pub(crate) implementations: Implementations,
    /// No server: nothing confirms a write past the local store.
    pub(crate) serverless: bool,
    /// How reads that name no tier read.
    pub(crate) default_read: DefaultRead,
    /// Where the local store lives, for [`Jazz::delete_client_storage`].
    pub(crate) storage_dir: Option<std::path::PathBuf>,
    /// An end user's session ([`Config::user`]).
    pub(crate) session: Option<UserSession>,
    pub(crate) sync: watch::Receiver<SyncStatus>,
    /// What a backend holds to vouch for its users (`Endpoint`).
    pub(crate) backend: Option<BackendLink>,
    /// How this backend was opened, for the trusted client its endpoint
    /// acts for its users with.
    pub(crate) opened_with: Option<(AppFiles, Config)>,
    /// A backend client's way back to its main backend.
    pub(crate) backend_client: Option<crate::backend_client::BackendClientLink>,
    /// The store keeps nothing past the process.
    pub(crate) memory: bool,
    /// How this client takes part in end-to-end encryption.
    pub(crate) encryption: crate::encryption::Participation,
    /// The app's encryption declarations, for a device's plain view of the
    /// schema ([`Jazz::plain_schema`]).
    pub(crate) declarations: Option<Arc<jazz::tools::public_schema::E2eeDeclarations>>,
    /// Its client's run, for whoever opens or deletes its store.
    pub(crate) life: Arc<crate::lifecycle::Life>,
    /// Its [`crate::JazzSession`] replaced it, with that session's closing
    /// signal: calls fail with [`Error::Replaced`] while the session goes
    /// on, and with [`Error::Stopped`] once it closes.
    pub(crate) replaced: std::sync::OnceLock<watch::Receiver<bool>>,
}

/// A backend's way to the core, for the endpoint it serves its users with.
#[derive(Clone)]
#[cfg_attr(not(feature = "unstable-endpoint"), allow(dead_code))]
pub(crate) struct BackendLink {
    pub server: String,
    pub app_id: jazz::tools::AppId,
    pub backend_secret: String,
    pub admin_secret: String,
}

impl std::fmt::Debug for Jazz {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Jazz")
            .field("bundle", &self.info.bundle)
            .finish_non_exhaustive()
    }
}

impl Jazz {
    /// Opens the app `files` define.
    ///
    /// On a backend ([`Config::backend`]) it first publishes the app's
    /// permissions bundle and resolves the account of the user it acts as;
    /// its session is then pinned to that bundle.
    pub async fn open(files: AppFiles, config: Config) -> Result<Self> {
        Self::open_with(files, config, Implementations::default()).await
    }

    /// [`Jazz::open`] for an app with computed columns or transforms: the
    /// generated `open` passes their implementations.
    pub async fn open_with(
        files: AppFiles,
        config: Config,
        implementations: Implementations,
    ) -> Result<Self> {
        Self::open_as(files, config, implementations, Link::Own, None).await
    }

    /// [`Jazz::open`], with `ended` dropped once the client's thread has
    /// let go of the store: how a session that abandons the opening knows
    /// that it has.
    pub(crate) async fn open_tracked(
        files: AppFiles,
        config: Config,
        ended: oneshot::Sender<()>,
    ) -> Result<Self> {
        let implementations = Implementations::default();
        Self::open_as(files, config, implementations, Link::Own, Some(ended)).await
    }

    /// The client a backend's endpoint acts for its users with
    /// (`Endpoint::for_user`), as `createJazz`'s backend session:
    /// its link states only the backend's secret and the bundle it is pinned
    /// to, so the core trusts it to open connections for the sessions its calls
    /// name.
    #[cfg_attr(not(feature = "unstable-endpoint"), allow(dead_code))]
    pub(crate) async fn open_for_users(&self) -> Result<Self> {
        let Some((files, config)) = self.info.opened_with.clone() else {
            return Err(Error::Config(
                "an endpoint is served by the app's backend: open it with Config::backend".into(),
            ));
        };
        let config = Config {
            storage: Storage::Memory,
            ..config
        };
        Self::open_as(
            files,
            config,
            self.info.implementations.clone(),
            Link::TrustedForUsers,
            None,
        )
        .await
    }

    async fn open_as(
        files: AppFiles,
        config: Config,
        implementations: Implementations,
        link: Link,
        ended: Option<oneshot::Sender<()>>,
    ) -> Result<Self> {
        let files = match config.backend.as_ref().and_then(|b| b.permissions.clone()) {
            Some(permissions) => files.with_permissions(permissions),
            None => files,
        };
        if config.backend.is_some() && config.server_url.is_none() {
            return Err(Error::Config(
                "a backend needs the sync server's URL (Config::server)".into(),
            ));
        }
        if matches!(config.user, Some(Auth::Credential(_))) && !files.has_permissions() {
            return Err(Error::App(
                "a backend client needs the app's jazz.permissions.json (AppFiles::read, or \
                 AppFiles::with_permissions), as createJazzClient takes its permissions: it \
                 checks the users it acts for by them"
                    .into(),
            ));
        }
        if config.backend.is_some() && !files.has_permissions() {
            return Err(Error::App(
                "a backend needs the app's jazz.permissions.json".into(),
            ));
        }
        if config.backend.is_some() && config.user.is_some() {
            return Err(Error::Config(
                "open either as the app's backend or as an end user, not both".into(),
            ));
        }
        if config.user.is_some() && config.server_url.is_none() {
            return Err(Error::Config(
                "an end user needs the app's Jazz endpoint (Config::server), \
                 e.g. https://app.example/jazz"
                    .into(),
            ));
        }
        if config.user.is_some()
            && !config.allow_insecure_http
            && config.sends_credentials_in_plain_text()
        {
            return Err(Error::Config(
                "an end user's credentials would cross the network in plain text: use \
                 https:// (or wss://), or Config::allow_insecure_http for a dev server"
                    .into(),
            ));
        }
        if config.server_url.is_some() && config.backend.is_none() && config.user.is_none() {
            return Err(Error::Config(
                "a server needs someone to connect as: the app's backend (Config::backend) \
                 or an end user (Config::user)"
                    .into(),
            ));
        }
        config.user_connections.check()?;
        let serverless = config.server_url.is_none();
        let default_read = DefaultRead::of(&config);
        let storage_dir = match &config.storage {
            Storage::Dir(dir) => Some(dir.clone()),
            Storage::Memory => None,
        };
        let opened_with = config
            .backend
            .is_some()
            .then(|| (files.clone(), config.clone()));
        let (commands, receiver) = mpsc::unbounded_channel();
        let life = crate::lifecycle::Life::new(&commands);
        let (ready, opened) = oneshot::channel();
        std::thread::Builder::new()
            .name("jazz-client".into())
            .spawn({
                // The session stops the client through this, without keeping
                // it alive: it stops with its last handle all the same.
                let stopper = Stopper {
                    commands: commands.downgrade(),
                    life: life.clone(),
                };
                let dir = storage_dir.clone();
                move || {
                    let _ended = Ended(stopper.life.clone());
                    run(files, config, link, dir, receiver, ready, stopper);
                    // After the store.
                    drop(ended);
                }
            })
            .map_err(|error| Error::Config(format!("cannot start the client thread: {error}")))?;
        let Opened {
            bundle,
            account,
            session,
            sync,
            backend,
            backend_client,
            memory,
            encryption,
            declarations,
            storage_dir,
        } = opened.await.map_err(|_| Error::Stopped)??;
        Ok(Self {
            commands,
            info: Arc::new(Info {
                bundle,
                account,
                implementations,
                serverless,
                default_read,
                storage_dir,
                life,
                session,
                sync,
                backend,
                opened_with,
                backend_client,
                memory,
                encryption,
                declarations,
                replaced: std::sync::OnceLock::new(),
            }),
            scope: None,
            for_user: false,
            durability: None,
            waits_end: Vec::new(),
            control: None,
        })
    }

    /// The permissions bundle this backend published and is pinned to.
    pub fn bundle(&self) -> Option<&str> {
        self.info.bundle.as_deref()
    }

    /// The account of the user this backend acts as, or of the end user
    /// signed in.
    pub fn account(&self) -> Option<AccountId> {
        match &self.scope {
            Some(user) => user.session.account_id,
            None => self.info.account,
        }
    }

    /// This backend's handle, acting as `session`'s user: every read and
    /// write runs on a client of that user's own.
    #[cfg_attr(not(feature = "unstable-endpoint"), allow(dead_code))]
    pub(crate) fn scoped(&self, session: Session) -> Self {
        Self {
            commands: self.commands.clone(),
            info: self.info.clone(),
            scope: Some(Arc::new(ActsFor::new(session))),
            for_user: true,
            durability: self.durability,
            waits_end: self.waits_end.clone(),
            control: self.control.clone(),
        }
    }

    /// Whether this handle acts for one of the backend's users.
    pub fn acts_for_user(&self) -> bool {
        self.for_user
    }

    /// The catalogue identity of table `table`, which a member row's
    /// `scopeId` holds for its space table (see
    /// [`JazzClient::table_identity`]).
    pub async fn table_identity(&self, table: &str) -> Result<ObjectId> {
        let table = table.to_owned();
        self.with_client(move |client| async move { Ok(client.table_identity(&table).await?) })
            .await
    }

    /// Runs `job` with the untyped client on its thread: for what the typed
    /// API does not cover.
    pub async fn with_client<F, Fut, R>(&self, job: F) -> Result<R>
    where
        F: FnOnce(JazzClient) -> Fut + Send + 'static,
        Fut: Future<Output = Result<R>> + 'static,
        R: Send + 'static,
    {
        let control = self.control.clone();
        if let Some(reason) = control.as_ref().and_then(crate::CallControl::interruption) {
            // Cut short before it started: it does nothing.
            return Err(Error::Interrupted { reason });
        }
        let (reply, answer) = oneshot::channel();
        let scope = self.scope.clone();
        // Dropping this call (as `tokio::time::timeout` drops it) ends its
        // waits on the server on the client's thread: the job ends, what it
        // wrote may still apply, and a refusal of it is still reported.
        let (mut dropped, call_ends) = crate::control::EndOnDrop::new();
        let mut waits_end = self.waits_end.clone();
        waits_end.push(call_ends);
        waits_end.extend(control.as_ref().map(crate::CallControl::signal));
        let timer = control.clone();
        let job: Job = Box::new(move |client| {
            Box::pin(async move {
                // The control's deadline, kept on this thread.
                let timer = timer.map(|control| tokio::task::spawn_local(control.time_out()));
                // A panic in the job is its caller's error, not the end of
                // the client: the other jobs and the client run on.
                // Calling `job` happens inside the guard too: a closure
                // that panics before returning its future is caught.
                let refusals = crate::writes::Heard::default();
                let result = refusals
                    .collect(
                        std::panic::AssertUnwindSafe(async move {
                            let client = match &scope {
                                Some(user) => crate::users::client_of(&client, user).await?,
                                None => client,
                            };
                            let client = waits_end
                                .into_iter()
                                .fold(client, |client, ends| client.ending_waits_with(ends));
                            job(client).await
                        })
                        .catch_unwind(),
                    )
                    .await
                    .unwrap_or_else(|panic| Err(Error::Panicked(panic_message(&*panic))));
                if let Some(timer) = timer {
                    timer.abort();
                }
                // A caller that stopped waiting didn't hear what its
                // durable waits reported (`Heard`).
                let committed = refusals.committed();
                refusals.replied(reply.send((result, committed)).is_ok());
            })
        });
        self.commands
            .send(Command::Run(job))
            .map_err(|_| self.stopped())?;
        let (answer, committed) = answer.await.map_err(|_| self.stopped())?;
        dropped.disarm();
        let interrupted = control.as_ref().and_then(crate::CallControl::interruption);
        match (answer, interrupted) {
            // A wait on the server, ended by the call's control.
            (
                Err(Error::Stopped | Error::Jazz(jazz::tools::JazzError::ChannelClosed)),
                Some(reason),
            ) => {
                if committed {
                    Err(Error::StillQueued { reason })
                } else {
                    Err(Error::Interrupted { reason })
                }
            }
            // A wait on the server, ended as the client (or handle) closes.
            (Err(Error::Stopped | Error::Jazz(jazz::tools::JazzError::ChannelClosed)), _) => {
                Err(self.stopped())
            }
            (answer, _) => answer,
        }
    }

    /// Why calls fail now that the client stopped.
    fn stopped(&self) -> Error {
        match self.info.replaced.get() {
            // Replaced only while its session goes on: closed wins.
            Some(session_closing) if !*session_closing.borrow() => Error::Replaced,
            _ => Error::Stopped,
        }
    }

    /// Its [`crate::JazzSession`] is replacing it (or closing it, as
    /// `session_closing` then reads).
    pub(crate) fn mark_replaced(&self, session_closing: watch::Receiver<bool>) {
        let _ = self.info.replaced.set(session_closing);
    }

    /// Whether the caller runs on this app's client thread: inside a
    /// callback the client makes there (a foreign private store's), where
    /// waiting for the client deadlocks, as it waits for the caller. Not
    /// public API.
    #[doc(hidden)]
    pub fn on_client_thread(&self) -> bool {
        CLIENT_THREAD.get() == Arc::as_ptr(&self.info.life) as usize
    }

    /// On this app's client thread ([`Self::on_client_thread`]), the writes
    /// a [`Self::close`] with `timeout` would report lost now, without
    /// waiting for them: [`Error::Unsynced`]'s `pending`, by its rule (a
    /// store in memory, a server, and a non-zero `timeout`, which asks for
    /// them). `None` when it would lose none, or off that thread. Not
    /// public API.
    #[doc(hidden)]
    pub fn unsynced_here(&self, timeout: std::time::Duration) -> Option<usize> {
        if self.for_user || !self.on_client_thread() || timeout.is_zero() || self.info.serverless {
            return None;
        }
        let own =
            CLIENT_HERE.with(|here| here.borrow().as_ref().map(JazzClient::pending_uploads))?;
        // Its users' are in memory whatever its own storage.
        let lost = if self.info.memory { own } else { 0 } + crate::users::pending_uploads();
        (lost > 0).then_some(lost)
    }

    /// This handle with its calls' waits on the server ended once `ends`
    /// reads true: for a binding's handle that closes while the client
    /// lives on. Not public API.
    #[doc(hidden)]
    pub fn ending_waits_with(mut self, ends: watch::Receiver<bool>) -> Self {
        self.waits_end.push(ends);
        self
    }

    /// This handle, with its calls cut short by `control`: cancelled, or
    /// at its deadline. A view on the same app (its clones share the
    /// control); a binding makes one per suspending call. See
    /// [`crate::CallControl`].
    pub fn controlled(&self, control: crate::CallControl) -> Jazz {
        Jazz {
            control: Some(control),
            ..self.clone()
        }
    }

    /// Whether an end user's client still runs: it didn't sign out, and
    /// wasn't stopped.
    pub(crate) fn is_live(&self) -> bool {
        !self.commands.is_closed()
            && !self.session().is_some_and(|session| {
                matches!(session.state(), crate::session::SessionState::SignedOut)
            })
    }

    /// Sends `job` to the client's thread without waiting for it: for
    /// cleanups that must run even when nobody awaits them (from `Drop`).
    pub(crate) fn fire<F, Fut>(&self, job: F)
    where
        F: FnOnce(JazzClient) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let scope = self.scope.clone();
        let job: Job = Box::new(move |client| {
            Box::pin(async move {
                let client = match &scope {
                    Some(user) => crate::users::client_of(&client, user).await,
                    None => Ok(client),
                };
                if let Ok(client) = client {
                    job(client).await;
                }
            })
        });
        let _ = self.commands.send(Command::Run(job));
    }

    /// Every row `query` matches, read as TypeScript reads without a tier
    /// ([`DefaultRead`]): from the server on a backend or backend client;
    /// local first on an end user's client, whose first load waits briefly
    /// for the server; locally without a server.
    pub async fn all<T: Row>(&self, query: Query<T>) -> Result<Vec<T>> {
        let opts = self.info.default_read.opts(&query);
        self.all_opts(query, opts).await
    }

    /// Every row `query` matches, read at `tier`.
    pub async fn all_with<T: Row>(&self, query: Query<T>, tier: ReadTier) -> Result<Vec<T>> {
        let opts = read_opts(&query, tier);
        self.all_opts(query, opts).await
    }

    /// The rows `query` reads, made again if the server ended the session of
    /// a user's connection that this handle only shared.
    pub(crate) async fn rows(
        &self,
        query: jazz::query::Query,
        opts: ReadOpts,
        branch: Option<&BranchView>,
    ) -> Result<Vec<QueryResult>> {
        let read = |query, opts| {
            let branch = branch.cloned();
            self.with_client(move |client| async move {
                let client = BranchView::scope(branch.as_ref(), client)?;
                Ok(client.query_with_opts(query, opts).await?)
            })
        };
        match read(query.clone(), opts.clone()).await {
            Err(error) if self.moved_on(&error).await => {
                tracing::debug!(%error, "jazz: a user's read goes on over another connection");
                read(query, opts).await
            }
            rows => rows,
        }
    }

    async fn moved_on(&self, error: &Error) -> bool {
        let Some(user) = self.scope.clone() else {
            return false;
        };
        if !matches!(error, Error::Jazz(jazz::tools::JazzError::Connection(_))) {
            return false;
        }
        let moved = self.with_client(move |_| async move { Ok(crate::users::moved_on(&user)) });
        moved.await.unwrap_or(false)
    }

    async fn all_opts<T: Row>(&self, query: Query<T>, opts: ReadOpts) -> Result<Vec<T>> {
        let query = query.into_untyped()?;
        let implementations = self.info.implementations.clone();
        let rows = self.rows(query, opts, None).await?;
        self.with_client(move |_| async move {
            rows.into_iter()
                .map(|row| decode_result::<T>(row, &implementations))
                .collect()
        })
        .await
    }

    /// Every row `query` matched at `time`: the database as it was just
    /// after the commits the server accepted at or before it (TypeScript's
    /// `asOf`). Answered by the server, from its full history; a read with
    /// no server is refused. Returns the rows and the time the server
    /// answered at: `time`, or the latest it had settled when `time` is
    /// later. A row the reader could read then is returned only if the
    /// table's history rule (`readHistory`) lets them read it now too.
    /// Slower than a read of the present: it reads every row changed since
    /// `time`, in every table it touches.
    pub async fn all_as_of<T: Row>(
        &self,
        query: Query<T>,
        time: std::time::SystemTime,
    ) -> Result<(Vec<T>, std::time::SystemTime)> {
        if self.info.serverless {
            return Err(crate::error::Error::Config(
                "a read as of a past time needs a server; this app runs without one".into(),
            ));
        }
        let ms = time
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| {
                u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
            });
        let mut opts = read_opts(&query, ReadTier::Remote);
        opts.as_of = Some(jazz::db::AsOf::Time(ms));
        let query = query.into_untyped()?;
        let implementations = self.info.implementations.clone();
        self.with_client(move |client| async move {
            let (rows, at) = client.query_as_of(query, opts).await?;
            let rows = rows
                .into_iter()
                .map(|row| decode_result::<T>(row, &implementations))
                .collect::<Result<Vec<T>>>()?;
            // The time asked for, or the server's latest when that is earlier.
            let answered = std::time::UNIX_EPOCH
                + std::time::Duration::from_millis(ms.min(jazz::db::shard::hlc_ms(at)));
            Ok((rows, answered))
        })
        .await
    }

    /// The first row `query` matches.
    pub async fn one<T: Row>(&self, query: Query<T>) -> Result<Option<T>> {
        Ok(self.all(query.limit(1)).await?.into_iter().next())
    }

    /// The row of `T` with this id.
    pub async fn get<T: Table>(&self, id: ObjectId) -> Result<Option<T>> {
        self.one(Query::<T>::all().id(id)).await
    }

    /// Inserts a row. Returns it as stored, once committed locally (or, on
    /// a [`Jazz::durable`] handle, once it reached that tier).
    ///
    /// Like every write, it is sent to the client's thread when called.
    /// Dropping the returned future (as `tokio::time::timeout` does) ends
    /// its wait for a tier on that thread, but doesn't undo the write: once
    /// committed locally it may still apply, and a refusal of it is
    /// reported to [`Jazz::mutation_errors`] and the next
    /// [`Jazz::wait_for_sync`]. To learn that a call was cut short, make it
    /// through [`Jazz::controlled`] instead.
    pub async fn insert<N: Insert>(&self, new: N) -> Result<N::Row> {
        let implementations = self.info.implementations.clone();
        let settle = self.settler()?;
        self.with_client(move |client| async move {
            let (row, written) = insert_waiting(&client, new, &implementations).await?;
            settle.settle(&client, written).await?;
            Ok(row)
        })
        .await
    }

    /// Updates the row with this id.
    pub async fn update<U: Update>(&self, id: ObjectId, update: U) -> Result<()> {
        let implementations = self.info.implementations.clone();
        let settle = self.settler()?;
        self.with_client(move |client| async move {
            let cells = update.into_cells(&implementations)?;
            let written = crate::encryption::with_key_wait(&client, || {
                client.update(<U::Row as Table>::NAME, id, cells.clone())
            })
            .await?;
            settle.settle(&client, written).await
        })
        .await
    }

    /// Deletes the row of `T` with this id.
    pub async fn delete<T: Table>(&self, id: ObjectId) -> Result<()> {
        let settle = self.settler()?;
        self.with_client(move |client| async move {
            let written =
                crate::encryption::with_key_wait(&client, || client.delete(T::NAME, id)).await?;
            settle.settle(&client, written).await
        })
        .await
    }

    /// Subscribes to `query`: a stream of its changes, starting with the
    /// rows it matches now, read as [`Jazz::all`] reads by default.
    pub async fn subscribe<T: Row>(&self, query: Query<T>) -> Result<Subscription<T>> {
        let opts = self.info.default_read.opts(&query);
        self.subscribe_opts(query, opts).await
    }

    /// [`Jazz::subscribe`] at `tier`.
    pub async fn subscribe_with<T: Row>(
        &self,
        query: Query<T>,
        tier: ReadTier,
    ) -> Result<Subscription<T>> {
        let opts = read_opts(&query, tier);
        self.subscribe_opts(query, opts).await
    }

    async fn subscribe_opts<T: Row>(
        &self,
        query: Query<T>,
        opts: ReadOpts,
    ) -> Result<Subscription<T>> {
        let query = query.into_untyped()?;
        let (sender, receiver) = mpsc::channel(subscription::SUBSCRIPTION_ITEMS);
        let implementations = self.info.implementations.clone();
        self.with_client(move |client| async move {
            let stream = client.subscribe_with_opts(query, opts).await?;
            tokio::task::spawn_local(subscription::forward::<T>(stream, sender, implementations));
            Ok(())
        })
        .await?;
        Ok(Subscription::new(receiver, self.clone()))
    }

    /// Stops the client for every clone. The calls already made that wait
    /// on the server or the network (`wait_for_sync`, a global tier, a
    /// remote read) fail with [`Error::Stopped`] at once, though what they
    /// sent may still apply; their local work finishes first (for up to 30
    /// seconds, after which it fails with [`Error::Stopped`] too), then
    /// open subscriptions end. Calls made once
    /// shutdown has begun, including from a call still finishing, fail
    /// with [`Error::Stopped`]. Call it before the process exits when the app
    /// keeps a persistent store ([`crate::Storage::Dir`]), so its last
    /// writes are flushed and the store closed.
    ///
    /// The 30 seconds are not a hard limit: work that doesn't yield isn't
    /// interrupted, and shutdown also waits for the store to close. It
    /// doesn't wait for a host name lookup in progress, nor for the token
    /// provider's own threads or tasks.
    ///
    /// On a handle acting for a user ([`Jazz::for_user`], or
    /// `Endpoint::for_user`) it does nothing: the user's connection closes
    /// once unused ([`crate::UserConnections::idle`]), and with the trusted
    /// client's own `shutdown` or `close`, or `Endpoint::shutdown`.
    pub async fn shutdown(&self) -> Result<()> {
        if self.for_user {
            return Ok(());
        }
        self.shutdown_within(STREAM_SESSION_END).await
    }

    /// [`Self::shutdown`], giving the backend at most `session_end` to
    /// answer the requests that end the client's HTTP stream sessions:
    /// `close(timeout)` passes what is left of its `timeout`, and nothing
    /// (no wait at all) for `Duration::ZERO`.
    pub(crate) async fn shutdown_within(&self, session_end: std::time::Duration) -> Result<()> {
        if self.for_user {
            return Ok(());
        }
        self.begin_stopping();
        let (reply, done) = oneshot::channel();
        let outcome = match self.commands.send(Command::Shutdown(reply, session_end)) {
            Ok(()) => done.await.ok(),
            // Already stopping.
            Err(_) => None,
        };
        match outcome {
            Some(result) => result,
            // Another caller's shutdown, or the client's own stop: this one
            // too returns only once the store is let go of.
            None => {
                self.info.life.ended().await;
                Ok(())
            }
        }
    }

    /// Says the client is about to stop, so that an open of its store waits
    /// for it instead of being refused: for a binding whose close does more
    /// before it calls [`Jazz::shutdown`]. Not public API.
    #[doc(hidden)]
    pub fn begin_stopping(&self) {
        if !self.for_user {
            self.info.life.stop();
        }
    }
}

/// How a read that names no tier reads, as TypeScript's
/// `resolveEffectiveQueryExecutionOptions` decides it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DefaultRead {
    /// No server: local data.
    Local,
    /// An end user's client (TypeScript's browser and React Native
    /// clients): local data first, its first load waiting at most this
    /// long for the server, so it shows neither a stale nor an empty cache.
    LocalFirstWaiting(std::time::Duration),
    /// A backend or backend client (TypeScript's server runtimes): the
    /// server's answer.
    Remote,
}

/// How long an end user's first load waits for the server, as
/// TypeScript's `DEFAULT_CLIENT_FIRST_LOAD_REMOTE_WAIT_MS`.
pub const DEFAULT_FIRST_LOAD_REMOTE_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

impl DefaultRead {
    fn of(config: &Config) -> Self {
        match (&config.server_url, &config.backend, &config.user) {
            (None, _, _) => Self::Local,
            (Some(_), Some(_), _) | (Some(_), _, Some(Auth::Credential(_))) => Self::Remote,
            (Some(_), None, Some(_)) => Self::LocalFirstWaiting(DEFAULT_FIRST_LOAD_REMOTE_WAIT),
            (Some(_), None, None) => Self::Local,
        }
    }

    pub(crate) fn opts<T: Row>(self, query: &Query<T>) -> ReadOpts {
        match self {
            Self::Local => read_opts(query, ReadTier::LocalFirst),
            Self::Remote => read_opts(query, ReadTier::Remote),
            Self::LocalFirstWaiting(wait) => {
                let mut opts = read_opts(query, ReadTier::LocalFirst);
                opts.first_load = jazz::db::FirstLoad::WaitForRemote {
                    timeout_ms: wait.as_millis() as u64,
                };
                opts
            }
        }
    }
}

/// The read options of `query` at `tier`.
pub(crate) fn read_opts<T: Row>(query: &Query<T>, tier: ReadTier) -> ReadOpts {
    let mut opts = ReadOpts::for_read_tier(tier);
    opts.read_view.include_deleted = query.reads_deleted();
    opts
}

/// Inserts `new`, returning it as stored and its write (none when staged in
/// a transaction).
pub(crate) fn insert<N: Insert>(
    client: &JazzClient,
    new: N,
    implementations: &Implementations,
) -> Result<(N::Row, Option<TransactionId>)> {
    let name = <N::Row as Table>::NAME;
    let (id, values, written) = client.insert(name, new.into_cells(implementations)?)?;
    inserted::<N>(client, id, values, written, implementations)
}

/// [`insert`], waiting for the key of an encrypted space this device does not
/// hold yet (see [`crate::encryption::with_key_wait`]).
pub(crate) async fn insert_waiting<N: Insert>(
    client: &JazzClient,
    new: N,
    implementations: &Implementations,
) -> Result<(N::Row, Option<TransactionId>)> {
    let name = <N::Row as Table>::NAME;
    let cells = new.into_cells(implementations)?;
    // A space may use the row's own ID to look up its encryption key.
    let row_id = ObjectId::new();
    let (id, values, written) = crate::encryption::with_key_wait(client, || {
        client.insert_with_id(name, *row_id.uuid(), cells.clone())
    })
    .await?;
    inserted::<N>(client, id, values, written, implementations)
}

fn inserted<N: Insert>(
    client: &JazzClient,
    id: ObjectId,
    values: Vec<jazz::tools::Value>,
    written: Option<TransactionId>,
    implementations: &Implementations,
) -> Result<(N::Row, Option<TransactionId>)> {
    let fields = inserted_fields(client, <N::Row as Table>::NAME, values)?;
    Ok((table::decode(id, fields, implementations)?, written))
}

/// Names an insert's returned values using the stored schema's column order,
/// including any internal columns absent from the app's plaintext schema.
#[doc(hidden)]
pub fn inserted_fields(
    client: &JazzClient,
    name: &str,
    values: Vec<jazz::tools::Value>,
) -> Result<Vec<jazz::tools::QueryResultField>> {
    let schema = client.schema()?;
    let table = schema
        .get(&TableName::new(name))
        .ok_or_else(|| Error::App(format!("the app has no table {name}")))?;
    Ok(table
        .columns
        .columns
        .iter()
        .zip(values)
        .map(|(column, value)| jazz::tools::QueryResultField {
            name: column.name.as_str().to_owned(),
            value,
        })
        .collect())
}

pub(crate) fn decode_result<T: Row>(
    row: QueryResult,
    implementations: &Implementations,
) -> Result<T> {
    let id = row.key.row_id().ok_or_else(|| Error::Decode {
        table: <T::Table as Table>::NAME,
        message: "a joined result is not a row".into(),
    })?;
    table::decode(id, row.fields, implementations)
}

/// How a client's session stops it.
struct Stopper {
    /// Weak: it doesn't keep the client alive.
    commands: mpsc::WeakUnboundedSender<Command>,
    life: Arc<crate::lifecycle::Life>,
}

/// The client's thread, as [`crate::lifecycle::Life`] knows it: ended when
/// dropped, however the thread ends.
struct Ended(Arc<crate::lifecycle::Life>);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.end();
    }
}

/// Which link a backend opens.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(feature = "unstable-endpoint"), allow(dead_code))]
enum Link {
    /// Its own: the session of the user it acts as, pinned to its bundle.
    Own,
    /// Its endpoint's, trusted to act for its users (see
    /// [`Jazz::open_for_users`]).
    TrustedForUsers,
}

fn run(
    files: AppFiles,
    config: Config,
    link: Link,
    storage_dir: Option<std::path::PathBuf>,
    mut commands: mpsc::UnboundedReceiver<Command>,
    ready: oneshot::Sender<Result<Opened>>,
    stopper: Stopper,
) {
    // Held by `connect` once it knows whose store it opens, before anything
    // reads the store's node id or opens SQLite; let go of after the
    // runtime.
    let store = std::rc::Rc::new(std::cell::RefCell::new(None::<crate::lifecycle::StoreDir>));
    let life = stopper.life.clone();
    CLIENT_THREAD.set(Arc::as_ptr(&life) as usize);
    let client_serverless = config.server_url.is_none();
    let user_connections = config.user_connections;
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            drop(store);
            let _ = ready.send(Err(Error::Config(format!(
                "cannot start the client runtime: {error}"
            ))));
            return;
        }
    };
    let local = tokio::task::LocalSet::new();
    let held = store.clone();
    let stopped = local.block_on(&runtime, async move {
        // Clients of a main backend may sync over its HTTP stream, whose
        // sessions end with a request on this runtime: shutdown waits for
        // it (`settle`), before the runtime goes.
        let endpoint_connector =
            Arc::new(jazz_native_transport::HttpStreamFallbackConnector::new());
        // Borrowed only while polled: the hold's check and the select's
        // both read it.
        let ready = std::cell::RefCell::new(ready);
        let abandoned = || ready.borrow().is_closed();
        let place = Place {
            root: storage_dir,
            life: &life,
            abandoned: &abandoned,
            store: &held,
            dir: None,
        };
        let connected = tokio::select! {
            biased;
            connected = connect(
                files,
                config,
                link,
                stopper,
                Arc::clone(&endpoint_connector),
                place,
            ) => connected,
            // Nobody waits for the open any more (its session closed): it
            // asks the provider and the network nothing further, and lets
            // go of the store.
            () = std::future::poll_fn(|cx| ready.borrow_mut().poll_closed(cx)) => {
                return End::Abandoned;
            }
        };
        let ready = ready.into_inner();
        let (client, opened) = match connected {
            Ok(opened) => opened,
            // Answered below, with the store let go of.
            Err(error) => return End::Failed(ready, error),
        };
        CLIENT_HERE.with(|here| *here.borrow_mut() = Some(client.clone()));
        let renew: Box<dyn Fn()> = match &opened.session {
            Some(session) => Box::new(session.renewer()),
            None => Box::new(|| {}),
        };
        crate::users::start(&client, user_connections, renew);
        #[cfg(feature = "e2ee-client")]
        if opened.encryption == crate::encryption::Participation::Device {
            crate::encryption::spawn_start();
        }
        if ready.send(Ok(opened)).is_err() {
            let _ = client.shutdown().await;
            endpoint_connector.settle(STREAM_SESSION_END).await;
            return End::Abandoned;
        }
        // Refused writes no durable wait claimed go to `mutation_errors`.
        if !client_serverless {
            client.track_mutation_errors();
            tokio::task::spawn_local(crate::lifecycle::report_mutation_errors(client.clone()));
        }
        // Jobs run as local tasks, so a slow one never holds up the rest.
        // Subscription forwarders are spawned by their jobs and are not in
        // here: they end with the client.
        let mut jobs = tokio::task::JoinSet::new();
        let mut stopped = Vec::new();
        // What the shutdown asked for, or the default when every handle went.
        let mut session_end = STREAM_SESSION_END;
        loop {
            tokio::select! {
                command = commands.recv() => match command {
                    Some(Command::Run(job)) => {
                        jobs.spawn_local(job(client.clone()));
                    }
                    Some(Command::Shutdown(reply, budget)) => {
                        stopped.push(reply);
                        session_end = budget;
                        break;
                    }
                    None => break,
                },
                Some(_) = jobs.join_next(), if !jobs.is_empty() => {}
            }
        }
        // What waits on the server or the network ends here, on this
        // thread, so each wait's own bookkeeping runs; what is left to
        // drain is local work.
        client.end_waits();
        crate::users::end_waits();
        // Nothing new starts: a call made from here on (even by a job that
        // is draining) fails with `Stopped` instead of waiting on a job
        // that never runs.
        life.stop();
        commands.close();
        let drain = async {
            let mut open = true;
            loop {
                tokio::select! {
                    command = commands.recv(), if open => match command {
                        // Dropping the job drops its reply: `Stopped`.
                        Some(Command::Run(job)) => drop(job),
                        Some(Command::Shutdown(reply, _)) => stopped.push(reply),
                        None => open = false,
                    },
                    joined = jobs.join_next() => {
                        if joined.is_none() {
                            break;
                        }
                    }
                }
            }
        };
        // Local work already started finishes. The limit is the backstop
        // for work that doesn't.
        if tokio::time::timeout(SHUTDOWN_DRAIN, drain).await.is_err() {
            jobs.abort_all();
            while jobs.join_next().await.is_some() {}
        }
        // No job is left: roll back the transactions still open while the
        // client runs, so none is dropped with the thread's locals.
        crate::transaction::roll_back_parked();
        crate::lifecycle::run_before_stop(&client).await;
        CLIENT_HERE.with(|here| here.borrow_mut().take());
        crate::users::shutdown().await;
        let result = client.shutdown().await;
        endpoint_connector.settle(session_end).await;
        End::Stopped(result, stopped)
    });
    // The store's connections close with the last clone of the client, and
    // the tasks holding clones go with the `LocalSet`: only once both are
    // gone is the store closed, for `delete_client_storage` to remove (a
    // file it unlinks while SQLite still maps it is a SIGBUS).
    drop(local);
    // Without waiting for its blocking tasks: a host name lookup has no
    // timeout, and none of them holds the store.
    runtime.shutdown_background();
    drop(store);
    let (result, stopped) = match stopped {
        End::Stopped(result, replies) => (result, replies),
        End::Abandoned => return,
        End::Failed(ready, error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    let failure = result.as_ref().err().map(ToString::to_string);
    let mut replies = stopped.into_iter();
    if let Some(first) = replies.next() {
        let _ = first.send(result.map_err(Error::from));
    }
    // Every other caller learns the same outcome.
    for reply in replies {
        let _ = reply.send(match &failure {
            None => Ok(()),
            Some(error) => Err(Error::Server(format!("shutting down: {error}"))),
        });
    }
}

thread_local! {
    /// On a client's thread, its run's [`crate::lifecycle::Life`] (by
    /// address): what [`Jazz::on_client_thread`] reads.
    static CLIENT_THREAD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// On a client's thread, its client while it runs: what
    /// [`Jazz::unsynced_here`] counts.
    static CLIENT_HERE: std::cell::RefCell<Option<JazzClient>> = const { std::cell::RefCell::new(None) };
}

/// How a client's run ended.
enum End {
    Failed(oneshot::Sender<Result<Opened>>, Error),
    Abandoned,
    Stopped(jazz::tools::Result<()>, Vec<oneshot::Sender<Result<()>>>),
}

pub(crate) fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|message| (*message).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a panic without a message".to_owned())
}

struct Opened {
    bundle: Option<String>,
    account: Option<AccountId>,
    session: Option<UserSession>,
    sync: watch::Receiver<SyncStatus>,
    backend: Option<BackendLink>,
    backend_client: Option<crate::backend_client::BackendClientLink>,
    memory: bool,
    encryption: crate::encryption::Participation,
    declarations: Option<Arc<jazz::tools::public_schema::E2eeDeclarations>>,
    /// The dir of the store held (`<dir>/<account>/` for a user).
    storage_dir: Option<std::path::PathBuf>,
}

async fn connect(
    files: AppFiles,
    config: Config,
    link_kind: Link,
    stopper: Stopper,
    // A main backend (TS `createJazz`) may not upgrade sockets where it is
    // hosted: its clients fall back to its HTTP stream, as TS clients do.
    endpoint_connector: Arc<jazz_native_transport::HttpStreamFallbackConnector>,
    mut place: Place<'_>,
) -> Result<(JazzClient, Opened)> {
    // A client with encryption hooks reads the app's declarations too.
    #[cfg(feature = "e2ee-client")]
    let environment = config
        .encryption
        .as_ref()
        .map_or("dev".to_owned(), |encryption| {
            encryption.environment.clone()
        });
    #[cfg(feature = "e2ee-client")]
    let mut loaded = files.load(Some((config.app_id, &environment)))?;
    #[cfg(not(feature = "e2ee-client"))]
    let mut loaded = files.load(None)?;
    let plan = crate::encryption::Plan::new(loaded.declarations.take(), &config);
    let backend_side = config.backend.is_some() || matches!(config.user, Some(Auth::Credential(_)));
    let participation = plan.participation(backend_side);
    // Only an end user's device holds keys; a client with no user (local
    // only) has no account to hold them for.
    if participation == crate::encryption::Participation::Device && config.user.is_none() {
        return Err(Error::App(crate::encryption::NEEDS_DEVICE.to_owned()));
    }
    // The endpoint's client evaluates the sessions it acts for locally too:
    // its schema carries the permissions the backend publishes, as
    // `createJazz`'s backend session compiles them. Policies are not part
    // of the schema's hash.
    // So does a backend client, for the users it acts for (`for_user`), and
    // a scoped one for its own user: TS `createJazzClient` takes the app's
    // permissions for the same reason.
    let backend_client = matches!(config.user, Some(Auth::Credential(_)));
    let folds_permissions = link_kind == Link::TrustedForUsers || backend_client;
    if let (true, Some(app)) = (folds_permissions, &loaded.backend) {
        for (table, policies) in app.permissions().iter() {
            if let Some(schema) = loaded.schema.get_mut(table) {
                schema.policies = policies.clone();
            }
        }
    }
    let (storage, data_dir) = match config.storage {
        Storage::Memory => (ClientStorage::Memory, std::env::temp_dir()),
        Storage::Dir(dir) => (ClientStorage::Persistent, dir),
    };
    let mut context = AppContext {
        app_id: config.app_id,
        client_id: None,
        schema: loaded.schema,
        server_url: config.server_url.clone().unwrap_or_default(),
        data_dir,
        storage,
        account_id: None,
        jwt_token: None,
        backend_secret: None,
        backend_session: None,
        bundle: None,
        admin_secret: None,
        migrations: loaded.migrations,
    };
    let mut bundle = None;
    let mut admitted = None;
    let mut link = None;
    if let (Some(backend), Some(server), Some(app)) =
        (&config.backend, &config.server_url, &loaded.backend)
    {
        let published = backend::publish(server, config.app_id, backend, app).await?;
        context.backend_secret = Some(backend.backend_secret.clone());
        if link_kind == Link::Own {
            let account = backend::enrol(server, config.app_id, backend, BACKEND_ISSUER).await?;
            let mut session = Session::new(BACKEND_ISSUER, backend.user_id.clone());
            session.account_id = Some(account);
            context.account_id = Some(account);
            admitted = Some(account);
            context.backend_session = Some(session);
        }
        context.bundle = Some(published.clone());
        bundle = Some(published);
        link = Some(BackendLink {
            server: server.clone(),
            app_id: config.app_id,
            backend_secret: backend.backend_secret.clone(),
            admin_secret: backend.admin_secret.clone(),
        });
    }
    let connector = Arc::new(jazz_native_transport::NativeWebSocketConnector);
    let memory = context.storage == ClientStorage::Memory;
    let mut backend_client = None;
    // The permissions bundle this client's files make: a trusted backend
    // client checks it against the one its main backend serves.
    let own_bundle = loaded.backend.as_ref().map(|app| app.bundle().to_string());
    let (client, user) = match (config.user, &config.server_url) {
        (Some(Auth::Credential(credential)), Some(endpoint)) => {
            let (client, user, credential, link) = crate::backend_client::connect(
                context,
                endpoint_connector,
                credential,
                endpoint,
                own_bundle,
                &plan,
                &mut place,
            )
            .await?;
            if !user.account.is_system() {
                admitted = Some(user.account);
            }
            backend_client = Some(link);
            (client, Some((user, credential)))
        }
        (Some(auth), Some(endpoint)) => {
            let (client, user, credential) = connect_user(
                context,
                endpoint_connector,
                auth,
                endpoint,
                &plan,
                &mut place,
            )
            .await?;
            admitted = Some(user.account);
            (client, Some((user, credential)))
        }
        // An app with no user: its store at the dir, which mustn't be a
        // user's an earlier version kept there.
        _ if context.server_url.is_empty() => {
            place.hold(&mut context, Owner::Nobody)?;
            (
                JazzClient::connect_with(context, None, None, plan.keyless()).await?,
                None,
            )
        }
        // The app's backend.
        _ => {
            place.hold(&mut context, Owner::Machine)?;
            (
                JazzClient::connect_with(context, Some(connector), None, plan.keyless()).await?,
                None,
            )
        }
    };
    let sync = user_session::watch_sync(client.clone());
    let session = user.map(|(user, credential)| {
        let stop = Box::new(move || {
            stopper.life.stop();
            if let Some(commands) = stopper.commands.upgrade() {
                let (reply, _) = oneshot::channel();
                let _ = commands.send(Command::Shutdown(reply, STREAM_SESSION_END));
            }
        });
        user_session::start(
            client.clone(),
            user,
            credential,
            config.server_url.as_deref().unwrap_or_default(),
            sync.clone(),
            stop,
        )
    });
    Ok((
        client,
        Opened {
            bundle,
            account: admitted,
            session,
            sync,
            backend: link,
            backend_client,
            memory,
            encryption: participation,
            declarations: plan.declarations(),
            storage_dir: place.dir,
        },
    ))
}

/// Whose store an open holds.
pub(crate) enum Owner {
    /// An app with no user and no server.
    Nobody,
    /// The app's backend, or a trusted backend client: the dir itself.
    Machine,
    /// An end user or a scoped backend client: `<dir>/<account>/`.
    Account(AccountId),
}

/// Where the store goes, held once the open knows whose it is.
pub(crate) struct Place<'a> {
    /// `Storage::Dir`'s dir; `None` for memory.
    root: Option<std::path::PathBuf>,
    life: &'a Arc<crate::lifecycle::Life>,
    abandoned: &'a dyn Fn() -> bool,
    store: &'a std::cell::RefCell<Option<crate::lifecycle::StoreDir>>,
    /// The dir held.
    dir: Option<std::path::PathBuf>,
}

impl Place<'_> {
    /// Holds `owner`'s store and points `context` at it. Each account keeps
    /// its own: a client never reads another user's rows, nor uploads their
    /// pending writes as its own. A store an earlier version kept at the
    /// dir itself is left as it is.
    pub(crate) fn hold(&mut self, context: &mut AppContext, owner: Owner) -> Result<()> {
        let Some(root) = &self.root else {
            return Ok(());
        };
        let dir = match &owner {
            Owner::Account(account) => root.join(account.0.to_string()),
            Owner::Nobody | Owner::Machine => root.clone(),
        };
        let Some(store) = crate::lifecycle::StoreDir::hold(&dir, self.life, self.abandoned)? else {
            // Nobody waits for the open any more.
            return Err(Error::Stopped);
        };
        *self.store.borrow_mut() = Some(store);
        if matches!(owner, Owner::Nobody) {
            crate::lifecycle::refuse_a_users_store(&dir)?;
        }
        context.data_dir = dir.clone();
        self.dir = Some(dir);
        Ok(())
    }
}

/// The file in a device account's store that says its composite key was
/// published: from then on it signs in with that key only. Empty, and only a
/// cache, safe to lose: without it the client publishes again (the same key
/// is a no-op that answers the same account) and writes it again.
const PUBLISHED_KEY_MARK: &str = "device-account-key-published";

/// Connects as an end user through the app's Jazz endpoint, as a browser
/// does: a device account presents its own proof, which the backend vouches
/// for; a bearer's user is signed in first, then states their session with
/// the bearer on the upgrade, which the backend checks it against.
async fn connect_user(
    mut context: AppContext,
    connector: Arc<jazz_native_transport::HttpStreamFallbackConnector>,
    auth: Auth,
    endpoint: &str,
    plan: &crate::encryption::Plan,
    place: &mut Place<'_>,
) -> Result<(JazzClient, User, Credential)> {
    let app = context.app_id;
    match auth {
        Auth::Device(key) => {
            let account = key.account(app);
            place.hold(&mut context, Owner::Account(account))?;
            // Once its key is published (marked in the account's store),
            // the device signs in with the composite key only.
            let mark = place.dir.as_ref().map(|dir| dir.join(PUBLISHED_KEY_MARK));
            let composite = match mark.as_ref().is_some_and(|mark| mark.exists()) {
                true => true,
                false => {
                    let published = backend::publish_key(endpoint, app, &key).await?;
                    if published && let Some(mark) = &mark {
                        let _ = std::fs::write(mark, b"");
                    }
                    published
                }
            };
            context.jwt_token = Some(key.mint(app, DEVICE_TOKEN_TTL_SECS, composite)?);
            context.account_id = Some(account);
            let encryption = plan.device(account, Some(&key)).await?;
            let client =
                JazzClient::connect_with(context, Some(connector), None, encryption).await?;
            let user = User {
                account,
                issuer: jazz::tools::identity::DEVICE_ACCOUNT_ISSUER.to_owned(),
                subject: key.user_id(),
                claims: serde_json::json!({}),
                kind: UserKind::Device,
            };
            Ok((
                client,
                user,
                Credential::Device {
                    key,
                    app,
                    composite: std::sync::Arc::new(composite.into()),
                    mark,
                },
            ))
        }
        Auth::Credential(_) => unreachable!("a backend client connects through backend_client"),
        Auth::Bearer(provider) => {
            let token = provider
                .token(TokenReason::Connect)
                .await?
                .ok_or(Error::SignedOut)?;
            let signed_in = match backend::try_sign_in(endpoint, app, &token).await? {
                backend::SignIn::SignedIn(signed_in) => signed_in,
                backend::SignIn::NoOne => return Err(Error::SignedOut),
                backend::SignIn::Refused(error) | backend::SignIn::Failing(error) => {
                    return Err(error);
                }
                backend::SignIn::Unreachable(error) => {
                    return open_offline(
                        context, connector, provider, token, endpoint, plan, place, error,
                    )
                    .await;
                }
            };
            // Remembered for opening offline later: a store that can't keep
            // it still opens now.
            if let Some(root) = &place.root {
                let _ = crate::remembered::record(
                    root,
                    &token,
                    signed_in.account,
                    &signed_in.identity.issuer,
                    &signed_in.identity.subject,
                    &signed_in.claims,
                );
            }
            let user = User {
                account: signed_in.account,
                issuer: signed_in.identity.issuer,
                subject: signed_in.identity.subject,
                claims: signed_in.claims,
                kind: UserKind::Backend,
            };
            let client =
                connect_bearer(context, connector, &user, &token, plan, place, false).await?;
            Ok((
                client,
                user,
                Credential::Bearer {
                    provider,
                    token,
                    unverified: None,
                },
            ))
        }
    }
}

/// Opens the bearer's user's store, connecting with `token`; `held`: with
/// nothing reaching the server until the session releases it.
async fn connect_bearer(
    mut context: AppContext,
    connector: Arc<jazz_native_transport::HttpStreamFallbackConnector>,
    user: &User,
    token: &str,
    plan: &crate::encryption::Plan,
    place: &mut Place<'_>,
    held: bool,
) -> Result<JazzClient> {
    let mut session = Session::new(&user.issuer, &user.subject).with_claims(user.claims.clone());
    session.account_id = Some(user.account);
    context.account_id = Some(user.account);
    context.backend_session = Some(session);
    place.hold(&mut context, Owner::Account(user.account))?;
    // The device's keys are in its private store here, so an app that
    // declares encryption opens offline too.
    let encryption = plan.device(user.account, None).await?;
    let token = token.to_owned();
    Ok(if held {
        JazzClient::connect_with_held(context, connector, token, encryption).await?
    } else {
        JazzClient::connect_with(context, Some(connector), Some(token), encryption).await?
    })
}

/// The bearer's user, opened with no network: their store as the account
/// the bearer's `iss`/`sub` last signed in as on this device. The bearer is
/// not verified, so it only opens a store already here (anyone with the
/// files can read it). The client reaches the server only once the session
/// signs the bearer in again as that account; until then nothing uploads,
/// and writes queue.
#[allow(clippy::too_many_arguments)]
async fn open_offline(
    context: AppContext,
    connector: Arc<jazz_native_transport::HttpStreamFallbackConnector>,
    provider: crate::auth::Bearer,
    token: String,
    endpoint: &str,
    plan: &crate::encryption::Plan,
    place: &mut Place<'_>,
    unreachable: String,
) -> Result<(JazzClient, User, Credential)> {
    let cannot = |why: &str| {
        Error::Server(format!(
            "signing in: {unreachable}; opening offline needs an earlier sign-in with this \
             bearer's user on this device ({why})"
        ))
    };
    let Some(root) = place.root.clone() else {
        return Err(cannot("the store is in memory"));
    };
    if crate::remembered::token_identity(&token).is_none() {
        return Err(cannot("the bearer is not a JWT"));
    }
    let Some(remembered) = crate::remembered::lookup(&root, &token) else {
        return Err(cannot("no sign-in remembered"));
    };
    if !root
        .join(remembered.account.0.to_string())
        .join("jazz.sqlite")
        .exists()
    {
        return Err(cannot("their store is gone"));
    }
    let user = User {
        account: remembered.account,
        issuer: remembered.issuer,
        subject: remembered.subject,
        claims: remembered.claims,
        kind: UserKind::Backend,
    };
    let app = context.app_id;
    let client = connect_bearer(context, connector, &user, &token, plan, place, true).await?;
    let unverified = crate::session::Unverified {
        endpoint: endpoint.to_owned(),
        app,
        root,
    };
    Ok((
        client,
        user,
        Credential::Bearer {
            provider,
            token,
            unverified: Some(unverified),
        },
    ))
}

fn _assert_send_clone()
where
    Jazz: Send + Sync + Clone,
{
}
