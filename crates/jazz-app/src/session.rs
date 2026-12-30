//! An end user's session: who is signed in, whether their credential still
//! holds, and the upstream link's status. Moved here from the TypeScript
//! client (`runtime/auth-state.ts`, the renewal in `runtime/db.ts` and
//! `accounts/context.ts`), so every binding drives the same machine.
//!
//! The machine runs on the client's thread, next to the [`JazzClient`] it
//! renews credentials for. [`Session`] is its `Send + Clone` face: state and
//! status as values and streams, and commands sent to the machine.

use std::ops::ControlFlow;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;

use futures_core::Stream;
use jazz::account_registry::AccountId;
use jazz::link::{AuthFailureReason, LinkPhase, LinkStatus};
use jazz::tools::{AppId, JazzClient};
use tokio::sync::{mpsc, oneshot, watch};

use crate::auth::{Bearer, DEVICE_TOKEN_TTL_SECS, DeviceKey, TokenFuture, TokenReason, jwt_expiry};
use crate::error::{Error, Result};

/// Why the server refused a credential, as TypeScript's `AuthFailureReason`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum AuthFailure {
    Expired,
    Missing,
    Invalid,
    Disabled,
    Revoked,
}

impl AuthFailure {
    /// Whether a new credential can fix it (a revoked or disabled account
    /// cannot).
    pub fn is_renewable(self) -> bool {
        AuthFailureReason::from(self).is_renewable()
    }
}

impl From<AuthFailureReason> for AuthFailure {
    fn from(reason: AuthFailureReason) -> Self {
        match reason {
            AuthFailureReason::Expired => Self::Expired,
            AuthFailureReason::Missing => Self::Missing,
            AuthFailureReason::Invalid => Self::Invalid,
            AuthFailureReason::Disabled => Self::Disabled,
            AuthFailureReason::Revoked => Self::Revoked,
        }
    }
}

impl From<AuthFailure> for AuthFailureReason {
    fn from(reason: AuthFailure) -> Self {
        match reason {
            AuthFailure::Expired => Self::Expired,
            AuthFailure::Missing => Self::Missing,
            AuthFailure::Invalid => Self::Invalid,
            AuthFailure::Disabled => Self::Disabled,
            AuthFailure::Revoked => Self::Revoked,
        }
    }
}

/// Who is signed in, and whether their credential still holds. Serializes
/// as `{"status": "signedIn", "user": {..}}`, `{"status": "expired", "user":
/// {..}, "reason": "expired"}` or `{"status": "signedOut"}`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum SessionState {
    /// Signed in; the client renews the credential before it expires.
    SignedIn { user: User },
    /// The server refused the credential, and a fresh one did not help (or
    /// cannot: a revoked or disabled account). The data stays readable
    /// locally; [`Session::refresh`] tries again.
    Expired { user: User, reason: AuthFailure },
    /// Signed out: by [`crate::Jazz::sign_out`], or because the app's token
    /// provider names no one any more.
    SignedOut,
}

impl SessionState {
    pub fn user(&self) -> Option<&User> {
        match self {
            Self::SignedIn { user } | Self::Expired { user, .. } => Some(user),
            Self::SignedOut => None,
        }
    }
}

/// A signed-in user of the app, as TypeScript's `JazzUser`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct User {
    pub account: AccountId,
    /// `urn:jazz:local-first` for a device account, `jazz:backend` for a
    /// user the app's backend signed in.
    pub issuer: String,
    pub subject: String,
    /// The claims the app's backend gave the user (`{}` for a device).
    pub claims: serde_json::Value,
    pub kind: UserKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum UserKind {
    /// A local-first device account ([`crate::Auth::Device`]).
    Device,
    /// A user the app's backend signed in ([`crate::Auth::Bearer`]).
    Backend,
    /// The system: a trusted backend client ([`crate::Config::credential`]).
    System,
}

/// How the client syncs, as TypeScript's `SyncStatus` (serialized the same
/// way, camelCase).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct SyncStatus {
    /// The upstream connection.
    pub link: Link,
    /// Transactions this client committed that the server has neither
    /// accepted nor rejected yet, including ones recovered from local
    /// storage after a restart.
    pub pending_uploads: usize,
    /// When the oldest of them was committed, in Unix ms.
    pub oldest_pending_at: Option<u64>,
    /// This client's transactions the server rejected since it opened.
    pub rejected: u64,
    /// The latest thing that went wrong with sync since the client opened:
    /// a rejected transaction, or the link failing. It stays after the link
    /// recovers (`link` says how things are now).
    pub last_error: Option<SyncError>,
    /// Nothing waits for upload, and the link is connected (or there is no
    /// server).
    pub synced: bool,
    /// How many times the server refused the credential: a refusal of a
    /// renewed one leaves `link` as it was.
    #[serde(skip)]
    pub(crate) refusals: u64,
}

/// The upstream link, as TypeScript's `SyncStatus.link`: `{"state":
/// "connected"}`, `{"state": "offline", "reason": "network", "retrying":
/// true}` and so on. A dropped link that is retrying reads as `Connecting`
/// until the client publishes an outage, so a short blip never shows as
/// offline.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum Link {
    /// No server: the app runs locally.
    LocalOnly,
    Connecting,
    Connected,
    /// Not syncing; `retrying` when the client reconnects on its own.
    Offline {
        reason: Offline,
        retrying: bool,
        /// Why the server refused the credential, with `reason: auth`. An
        /// extension of TypeScript's shape, which has no such field.
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<AuthFailure>,
    },
}

/// Why the link is offline, as TypeScript's `OfflineReason` (but the
/// browser's `held-by-another-tab`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Offline {
    /// The network failed or the server is unreachable.
    Network,
    /// The server refused the credential.
    Auth,
    /// A fatal failure; nothing happens until the client is reopened.
    Stopped,
    /// The application took the client offline.
    Disconnected,
    /// The server serves another history than this client's local store
    /// (its store was recreated, or it is another app's server), so nothing
    /// syncs with it. Local reads and writes go on, and unsynced writes are
    /// kept; nothing is reset automatically. To sync with the new server,
    /// delete the local store ([`crate::Jazz::delete_client_storage`]) and
    /// open the client again; if the server was replaced by mistake, bring
    /// the old one back and reconnect.
    AuthorityChanged,
}

/// What went wrong with sync, as TypeScript's `SyncError`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum SyncError {
    /// The server rejected a transaction this client committed.
    Rejected {
        /// The public error code, such as `permission_denied`.
        code: String,
        message: String,
        /// When, in Unix ms.
        at: u64,
    },
    /// The link failed this way.
    Network {
        message: String,
        at: u64,
    },
    Auth {
        message: String,
        at: u64,
    },
    Stopped {
        message: String,
        at: u64,
    },
    AuthorityChanged {
        message: String,
        at: u64,
    },
}

impl SyncError {
    fn at(&self) -> u64 {
        match self {
            Self::Rejected { at, .. }
            | Self::Network { at, .. }
            | Self::Auth { at, .. }
            | Self::Stopped { at, .. }
            | Self::AuthorityChanged { at, .. } => *at,
        }
    }
}

/// The app-facing link, as TypeScript's `linkStatusFromUpstream`.
fn link_of(status: Option<&LinkStatus>, authority_changed: bool) -> Link {
    let offline = |reason, auth| Link::Offline {
        reason,
        retrying: reason == Offline::Network,
        auth,
    };
    let Some(status) = status else {
        return Link::LocalOnly;
    };
    match &status.phase {
        LinkPhase::NoServer => Link::LocalOnly,
        LinkPhase::Offline => offline(Offline::Disconnected, None),
        LinkPhase::Live => Link::Connected,
        LinkPhase::Connecting | LinkPhase::Backoff if status.outage_published => {
            offline(Offline::Network, None)
        }
        LinkPhase::Connecting | LinkPhase::Backoff => Link::Connecting,
        LinkPhase::AwaitingCredential(reason) => offline(Offline::Auth, Some((*reason).into())),
        // Stopped because the database refused a server serving another
        // history, as TypeScript reports it.
        LinkPhase::Stopped if authority_changed => offline(Offline::AuthorityChanged, None),
        LinkPhase::Stopped => offline(Offline::Stopped, None),
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

/// Assembles the status from what the client reports, remembering the
/// latest link failure (the client keeps only its rejections), as
/// TypeScript's `noteLinkFailure`: a failure is recorded the first time the
/// link is seen failing that way, and stays after the link recovers.
#[derive(Default)]
struct SyncTracker {
    /// How the link is failing now, if it is.
    failing_as: Option<Offline>,
    link_failure: Option<SyncError>,
}

impl SyncTracker {
    fn status(&mut self, client: &JazzClient) -> SyncStatus {
        let upstream = client.upstream_status();
        let refusal = client.upstream_refusal();
        let authority_changed = refusal
            .as_ref()
            .is_some_and(|refusal| refusal.code == jazz::db::ErrorCode::AuthorityChanged);
        let link = link_of(upstream.as_ref(), authority_changed);
        let failing = match &link {
            Link::Offline { reason, .. } => Some(*reason),
            _ => None,
        };
        if failing != self.failing_as {
            self.failing_as = failing;
            let message = refusal
                .map(|refusal| refusal.to_string())
                .filter(|_| authority_changed)
                .or_else(|| upstream.as_ref().and_then(|status| status.reason.clone()));
            if let Some(failure) = failing.and_then(|reason| link_failure(reason, message)) {
                self.link_failure = Some(failure);
            }
        }
        let uploads = crate::users::with_uploads(client.upload_status());
        let rejection = uploads.last_rejection.map(|refusal| SyncError::Rejected {
            code: refusal.code,
            message: refusal.message,
            at: refusal.at,
        });
        let last_error = match (rejection, self.link_failure.clone()) {
            (Some(rejection), Some(link)) if link.at() > rejection.at() => Some(link),
            (Some(rejection), _) => Some(rejection),
            (None, link) => link,
        };
        SyncStatus {
            synced: uploads.pending == 0 && matches!(link, Link::Connected | Link::LocalOnly),
            link,
            pending_uploads: uploads.pending,
            oldest_pending_at: uploads.oldest_pending_at.filter(|_| uploads.pending > 0),
            rejected: uploads.rejected,
            last_error,
            refusals: client.auth_refusals(),
        }
    }
}

/// The failure an offline link reports, as TypeScript's `linkFailureOf`:
/// none for a link the app took offline, and TypeScript's words when the
/// client gave none.
fn link_failure(reason: Offline, message: Option<String>) -> Option<SyncError> {
    let said = |fallback: &str| {
        message
            .clone()
            .filter(|message| !message.is_empty())
            .unwrap_or_else(|| fallback.to_owned())
    };
    let at = now_ms();
    match reason {
        Offline::Disconnected => None,
        Offline::Network => Some(SyncError::Network {
            message: said("The server is unreachable; retrying."),
            at,
        }),
        Offline::Auth => Some(SyncError::Auth {
            message: said("The server refused this client's credential."),
            at,
        }),
        Offline::Stopped => Some(SyncError::Stopped {
            message: said("The link stopped for good; only reopening the client tries again."),
            at,
        }),
        Offline::AuthorityChanged => Some(SyncError::AuthorityChanged {
            message: said("The server serves another history than this client's local store."),
            at,
        }),
    }
}

/// Publishes the client's sync status as it changes, until the client
/// shuts down.
/// How often the uploads of the users a client acts for are looked at.
const USERS_POLL: std::time::Duration = std::time::Duration::from_millis(50);

pub(crate) fn watch_sync(client: JazzClient) -> watch::Receiver<SyncStatus> {
    let mut tracker = SyncTracker::default();
    let mut changes = client.status_changes();
    let (sender, receiver) = watch::channel(tracker.status(&client));
    tokio::task::spawn_local(async move {
        loop {
            tokio::select! {
                changed = changes.changed() => if changed.is_err() {
                    return;
                },
                // The clients of the users it acts for aren't in `changes`.
                () = tokio::time::sleep(USERS_POLL), if crate::users::any() => {}
            }
            let status = tracker.status(&client);
            sender.send_if_modified(|current| {
                let changed = *current != status;
                *current = status;
                changed
            });
        }
    });
    receiver
}

/// What the session proves its user with, and renews.
pub(crate) enum Credential {
    Device {
        key: DeviceKey,
        app: AppId,
        /// Its composite key is published: it signs in with that only.
        /// Until then each renewal publishes it again.
        composite: Arc<AtomicBool>,
        /// Where the store marks the key published, if it keeps files.
        mark: Option<PathBuf>,
    },
    Bearer {
        provider: Bearer,
        token: String,
        /// Set for a session opened offline: the server has not signed
        /// this bearer in yet, so the client is held off the server.
        unverified: Option<Unverified>,
    },
}

/// What verifying a session opened offline needs.
pub(crate) struct Unverified {
    pub endpoint: String,
    pub app: AppId,
    /// The store dir, where sign-ins are remembered.
    pub root: std::path::PathBuf,
}

/// How verifying a session opened offline came out.
enum Verdict {
    /// The server signed the bearer in (as `token`); sign-ins are
    /// remembered at `root`.
    SignedIn {
        signed_in: crate::backend::SignedIn,
        token: String,
        root: std::path::PathBuf,
    },
    /// The server names no one, or refuses the bearer.
    Refused,
}

/// Longest wait between attempts to verify a session opened offline.
const VERIFY_RETRY_CAP: Duration = Duration::from_secs(30);

/// Signs the bearer of a session opened offline in, until the server
/// signs it in or says no (`401`, `403`): otherwise again with a backoff,
/// with a fresh token from the provider each time.
async fn verify(unverified: Unverified, provider: Bearer, mut token: String) -> Verdict {
    let mut attempt = 0;
    loop {
        match crate::backend::try_sign_in(&unverified.endpoint, unverified.app, &token).await {
            Ok(crate::backend::SignIn::SignedIn(signed_in)) => {
                return Verdict::SignedIn {
                    signed_in,
                    token,
                    root: unverified.root,
                };
            }
            // Only the server saying no to this bearer signs out: no one
            // (`401`) or refused (`403`). Anything else (no answer, a `5xx`,
            // a `429`, a captive portal's page) is tried again, held.
            Ok(crate::backend::SignIn::NoOne | crate::backend::SignIn::Refused(_)) | Err(_) => {
                return Verdict::Refused;
            }
            Ok(crate::backend::SignIn::Unreachable(_) | crate::backend::SignIn::Failing(_)) => {}
        }
        tokio::time::sleep(auth_retry_delay(attempt).min(VERIFY_RETRY_CAP)).await;
        attempt += 1;
        match provider.token(TokenReason::Connect).await {
            Ok(Some(next)) => token = next,
            Ok(None) => return Verdict::Refused,
            // The provider failed: try again with the token held.
            Err(_) => {}
        }
    }
}

impl Credential {
    /// When to renew the credential the client now holds: at 80% of its
    /// life, as the TypeScript client does.
    fn renew_in(&self) -> Option<Duration> {
        let lifetime = match self {
            Self::Device { .. } => DEVICE_TOKEN_TTL_SECS,
            Self::Bearer { token, .. } => {
                let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
                jwt_expiry(token)?.saturating_sub(now)
            }
        };
        // A bearer about to expire is renewed when the backend refuses it.
        (lifetime >= MIN_RENEWAL_LIFETIME_SECS).then(|| Duration::from_secs(lifetime * 4 / 5))
    }
}

/// A credential with less life left than this is renewed on refusal only.
const MIN_RENEWAL_LIFETIME_SECS: u64 = 30;

enum Command {
    Refresh(oneshot::Sender<Result<()>>),
    SignOut(oneshot::Sender<()>),
    /// The device account was linked: the session is now this user's.
    Linked(User, oneshot::Sender<()>),
}

/// What linking a device account needs: where the app's backend is, and
/// the key that proves the account.
struct Linking {
    endpoint: String,
    app: AppId,
    key: DeviceKey,
    composite: Arc<AtomicBool>,
    /// The client's runtime: the link's requests run there, whatever the
    /// caller's executor.
    runtime: tokio::runtime::Handle,
}

/// An end user's session with the app: `Send + Clone`, from
/// [`crate::Jazz::session`]. The FFI's `Session` object wraps it.
#[derive(Clone)]
pub struct Session {
    state: watch::Receiver<SessionState>,
    commands: mpsc::UnboundedSender<Command>,
    /// A device account's, which can be linked.
    linking: Option<std::sync::Arc<Linking>>,
    /// Set when a [`crate::JazzSession`] owns the client: its user is that
    /// session's to change.
    owned: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Session")
            .field(&*self.state.borrow())
            .finish()
    }
}

impl Session {
    pub fn state(&self) -> SessionState {
        self.state.borrow().clone()
    }

    /// The state now, then each change.
    pub fn changes(&self) -> impl Stream<Item = SessionState> + Send + Unpin + 'static {
        changes(self.state.clone())
    }

    /// Renews the credential now: a fresh device token, or a fresh bearer
    /// from the token provider ([`TokenReason::Refresh`]). Signs out if the provider
    /// names no one.
    pub async fn refresh(&self) -> Result<()> {
        let (reply, done) = oneshot::channel();
        self.commands
            .send(Command::Refresh(reply))
            .map_err(|_| Error::Stopped)?;
        done.await.map_err(|_| Error::Stopped)?
    }

    /// Asks for a fresh credential as [`Session::refresh`] does, without
    /// waiting for it and without keeping the session going.
    pub(crate) fn renewer(&self) -> impl Fn() + 'static {
        let commands = self.commands.downgrade();
        move || {
            if let Some(commands) = commands.upgrade() {
                let (reply, _) = oneshot::channel();
                let _ = commands.send(Command::Refresh(reply));
            }
        }
    }

    /// Links this device account to the user the app's backend names from
    /// `bearer` (TypeScript's `linkDeviceAccount`), so the account and its
    /// data carry over to their provider sign-in: opening with
    /// [`crate::Auth::bearer`] for that user reaches the same account. The
    /// session is then that user's ([`UserKind::Backend`]); this client
    /// keeps syncing on the device key, unless the backend revokes it on
    /// linking (`guestKeyAfterLink: "revoke"`), when the session expires and
    /// the app reopens with the bearer.
    ///
    /// Where the backend keeps linked keys (TS's default), linking the same
    /// device again with another user's bearer brings that user into this
    /// account too: link only a device that is its user's alone, or have
    /// the backend revoke keys on linking.
    ///
    /// Fails with [`Error::SignedOut`] when the bearer names no one, and
    /// with [`Error::Refused`] when the backend refuses the link for good
    /// (its user already has another account). Refused with
    /// [`Error::Unsupported`] on a [`crate::JazzSession`]'s client: use its
    /// [`crate::JazzSession::link_device_account`].
    pub async fn link(&self, bearer: &str) -> Result<User> {
        self.refuse_if_owned(
            "link",
            "linkDeviceAccount (JazzSession::link_device_account)",
        )?;
        self.link_account(bearer).await
    }

    /// The client's [`crate::JazzSession`] changes its user from now on.
    pub(crate) fn mark_owned(&self) {
        self.owned.store(true, std::sync::atomic::Ordering::Release);
    }

    /// A handle never ends or changes what it came from.
    fn refuse_if_owned(&self, what: &str, instead: &str) -> Result<()> {
        if self.owned.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Unsupported(format!(
                "{what} is not supported on a session's handle: its user is the session's \
                 to change; use the session's {instead}"
            )));
        }
        Ok(())
    }

    /// [`Self::link`], for the [`crate::JazzSession`] that owns the client
    /// too.
    pub(crate) async fn link_account(&self, bearer: &str) -> Result<User> {
        let linking = self.linking.as_ref().ok_or_else(|| {
            Error::Config("only a device account's session links (Auth::Device)".into())
        })?;
        let device = linking.key.account(linking.app);
        let request = {
            let (linking, bearer) = (linking.clone(), bearer.to_owned());
            async move {
                crate::backend::link(
                    &linking.endpoint,
                    linking.app,
                    &bearer,
                    &linking.key,
                    linking.composite.load(Ordering::Relaxed),
                )
                .await
            }
        };
        // Dropped with this call, which aborts the request.
        let mut requesting = tokio::task::JoinSet::new();
        requesting.spawn_on(request, &linking.runtime);
        let linked = tokio::select! {
            biased;
            Some(linked) = requesting.join_next() => linked.map_err(|_| Error::Stopped)??,
            // The session ended (the client is stopping, or signed out).
            () = self.commands.closed() => return Err(Error::Stopped),
        };
        if linked.account != device {
            // The backend has linked the user by now: say so, as the
            // session stays the device's.
            return Err(Error::Refused(format!(
                "the backend linked its user to account {}, not this device's {}; \
                 the link stands on the backend, and this session stays the device's",
                linked.account.0, device.0
            )));
        }
        let user = User {
            account: linked.account,
            issuer: linked.identity.issuer,
            subject: linked.identity.subject,
            claims: linked.claims,
            kind: UserKind::Backend,
        };
        let (reply, done) = oneshot::channel();
        self.commands
            .send(Command::Linked(user.clone(), reply))
            .map_err(|_| Error::Stopped)?;
        done.await.map_err(|_| Error::Stopped)?;
        Ok(user)
    }

    /// Stops renewing and reports `SignedOut`. [`crate::Jazz::sign_out`]
    /// also stops the client.
    pub(crate) async fn sign_out(&self) {
        let (reply, done) = oneshot::channel();
        if self.commands.send(Command::SignOut(reply)).is_ok() {
            let _ = done.await;
        }
    }
}

/// A watch's value now, then each change.
pub(crate) fn changes<T: Clone + Send + Sync + 'static>(
    receiver: watch::Receiver<T>,
) -> impl Stream<Item = T> + Send + Unpin + 'static {
    Box::pin(futures_util::stream::unfold(
        (receiver, true),
        |(mut receiver, first)| async move {
            if !first && receiver.changed().await.is_err() {
                return None;
            }
            let value = receiver.borrow_and_update().clone();
            Some((value, (receiver, false)))
        },
    ))
}

/// Stops the client, as [`crate::Jazz::shutdown`] does: when the token
/// provider signs the user out, nothing may sync as them any more.
pub(crate) type Stop = Box<dyn FnOnce()>;

/// Starts `user`'s session on the client's thread.
pub(crate) fn start(
    client: JazzClient,
    user: User,
    credential: Credential,
    endpoint: &str,
    sync: watch::Receiver<SyncStatus>,
    stop: Stop,
) -> Session {
    let linking = match &credential {
        Credential::Device {
            key,
            app,
            composite,
            ..
        } => Some(std::sync::Arc::new(Linking {
            endpoint: endpoint.to_owned(),
            app: *app,
            key: key.clone(),
            composite: composite.clone(),
            runtime: tokio::runtime::Handle::current(),
        })),
        Credential::Bearer { .. } => None,
    };
    let (state, receiver) = watch::channel(SessionState::SignedIn { user: user.clone() });
    let (commands, inbox) = mpsc::unbounded_channel();
    let mut credential = credential;
    let verifying: Option<Verifying> = match &mut credential {
        Credential::Bearer {
            provider,
            token,
            unverified,
        } => unverified
            .take()
            .map(|unverified| Box::pin(verify(unverified, provider.clone(), token.clone())) as _),
        Credential::Device { .. } => None,
    };
    let machine = Machine {
        verifying,
        client,
        user,
        credential,
        endpoint: endpoint.to_owned(),
        state,
        stop: Some(stop),
        renewal: None,
        pending: None,
        streak: 0,
        failures: 0,
        live_since: None,
        refusals: sync.borrow().refusals,
    };
    tokio::task::spawn_local(machine.run(sync, inbox));
    Session {
        state: receiver,
        commands,
        linking,
        owned: Default::default(),
    }
}

/// Delay before retry `attempt` (from 0): 1 s doubling, capped at 5 minutes,
/// as TypeScript's `authRetryDelay`.
fn auth_retry_delay(attempt: u32) -> Duration {
    Duration::from_millis((1_000u64 << attempt.min(20)).min(5 * 60_000))
}

/// A link admitted at least this long ago was not refused on arrival: its
/// refusal starts a new renewal streak.
const LIVED: Duration = Duration::from_secs(30);

/// A renewal waiting for its time.
struct Scheduled {
    at: Instant,
    reason: TokenReason,
}

/// A token the provider is still working on, and who waits for it.
struct Pending {
    reason: TokenReason,
    token: TokenFuture,
    replies: Vec<oneshot::Sender<Result<()>>>,
}

/// A session opened offline being verified ([`verify`]).
type Verifying = std::pin::Pin<Box<dyn std::future::Future<Output = Verdict>>>;

/// The session state machine, as the TypeScript client renews
/// (`accounts/context.ts`, `runtime/auth-renewal-backoff.ts`):
///
/// - a credential is renewed at 80% of its life;
/// - a renewable refusal renews it: at once, then with a backoff for each
///   refusal in a row (a streak ends once a credential lives), and the
///   session reads `Expired` from the second;
/// - a failed renewal (the provider erred) is retried with a backoff;
/// - a refusal no credential fixes (revoked, disabled) is `Expired` for good;
/// - a provider that names no one signs out, and stops the client.
///
/// The provider's future is polled beside the machine's other inputs, so a
/// slow provider (an interactive sign-in) never holds up a sign-out.
struct Machine {
    /// Set while a session opened offline waits for the server to sign its
    /// bearer in: until then the client is held off the server.
    verifying: Option<Verifying>,
    client: JazzClient,
    user: User,
    credential: Credential,
    /// The app's backend, where a device publishes its key.
    endpoint: String,
    state: watch::Sender<SessionState>,
    stop: Option<Stop>,
    renewal: Option<Scheduled>,
    pending: Option<Pending>,
    /// Refusals renewed since a credential last lived.
    streak: u32,
    /// Failed renewals in a row.
    failures: u32,
    live_since: Option<Instant>,
    /// The refusals seen so far ([`SyncStatus::refusals`]).
    refusals: u64,
}

impl Machine {
    async fn run(
        mut self,
        mut sync: watch::Receiver<SyncStatus>,
        mut inbox: mpsc::UnboundedReceiver<Command>,
    ) {
        self.schedule_ahead();
        let client = self.client.clone();
        let stopping = client.waits_ended();
        tokio::pin!(stopping);
        loop {
            let at = self.renewal.as_ref().map(|renewal| renewal.at);
            let flow = tokio::select! {
                // The client is stopping: nothing more to renew, and who
                // waits for a renewal hears `Stopped`.
                () = &mut stopping => ControlFlow::Break(()),
                changed = sync.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    let status = sync.borrow_and_update().clone();
                    self.on_link(status)
                }
                () = sleep_until(at), if self.pending.is_none() => {
                    let Scheduled { reason, .. } = self.renewal.take().expect("scheduled");
                    // A credential that lived to its renewal ends the streak.
                    if reason == TokenReason::Renew {
                        self.streak = 0;
                    }
                    self.renew(reason, None)
                }
                verdict = poll_verifying(&mut self.verifying) => {
                    self.verifying = None;
                    self.verified(verdict)
                }
                token = poll_pending(&mut self.pending) => {
                    let Pending { reason, replies, .. } =
                        self.pending.take().expect("pending");
                    self.received(reason, token, replies)
                }
                command = inbox.recv() => match command {
                    Some(Command::Refresh(reply)) => {
                        self.renew(TokenReason::Refresh, Some(reply))
                    }
                    Some(Command::Linked(user, reply)) => {
                        self.user = user;
                        let linked = match self.state.borrow().clone() {
                            SessionState::Expired { reason, .. } => SessionState::Expired {
                                user: self.user.clone(),
                                reason,
                            },
                            _ => SessionState::SignedIn {
                                user: self.user.clone(),
                            },
                        };
                        self.set(linked);
                        let _ = reply.send(());
                        ControlFlow::Continue(())
                    }
                    Some(Command::SignOut(reply)) => {
                        // The caller stops the client itself.
                        self.stop = None;
                        self.sign_out();
                        let _ = reply.send(());
                        ControlFlow::Break(())
                    }
                    None => ControlFlow::Break(()),
                },
            };
            if flow.is_break() {
                return;
            }
        }
    }

    fn on_link(&mut self, status: SyncStatus) -> ControlFlow<()> {
        // Only a new refusal is acted on: the status stays refused while a
        // renewal is on its way.
        let refused = status.refusals > self.refusals;
        self.refusals = status.refusals;
        match status.link {
            Link::Connected => {
                self.live_since.get_or_insert_with(Instant::now);
                self.set(SessionState::SignedIn {
                    user: self.user.clone(),
                });
            }
            Link::Offline {
                auth: Some(reason), ..
            } if refused => {
                if self
                    .live_since
                    .take()
                    .is_some_and(|since| since.elapsed() >= LIVED)
                {
                    self.streak = 0;
                }
                // Refused again right after a renewal, or for good.
                if self.streak > 0 || !reason.is_renewable() {
                    self.set(SessionState::Expired {
                        user: self.user.clone(),
                        reason,
                    });
                }
                if reason.is_renewable() && self.pending.is_none() {
                    let delay = match self.streak {
                        0 => Duration::ZERO,
                        streak => auth_retry_delay(streak - 1),
                    };
                    self.streak += 1;
                    self.renewal = Some(Scheduled {
                        at: Instant::now() + delay,
                        reason: TokenReason::Expired,
                    });
                }
            }
            Link::Offline { .. } | Link::LocalOnly | Link::Connecting => {}
        }
        ControlFlow::Continue(())
    }

    /// After the server answered for a session opened offline: the same
    /// account goes on, and the client may reach the server now; another
    /// account, or a refusal, signs out (stopping the client, which never
    /// reached the server).
    fn verified(&mut self, verdict: Verdict) -> ControlFlow<()> {
        let Verdict::SignedIn {
            signed_in,
            token: verified,
            root,
        } = verdict
        else {
            self.sign_out();
            return ControlFlow::Break(());
        };
        // What the server says now is what this device remembers.
        let _ = crate::remembered::record(
            &root,
            &verified,
            signed_in.account,
            &signed_in.identity.issuer,
            &signed_in.identity.subject,
            &signed_in.claims,
        );
        if signed_in.account != self.user.account {
            self.sign_out();
            return ControlFlow::Break(());
        }
        if let Credential::Bearer { token, .. } = &mut self.credential
            && *token != verified
        {
            crate::users::update_bearer(&verified);
            if self.client.update_bearer(verified.clone()).is_err() {
                self.sign_out();
                return ControlFlow::Break(());
            }
            *token = verified;
        }
        self.user.claims = signed_in.claims;
        self.client.release_held();
        self.set(SessionState::SignedIn {
            user: self.user.clone(),
        });
        ControlFlow::Continue(())
    }

    /// Gives the client a new credential: a device's at once, a bearer's
    /// once the provider gives it.
    fn renew(
        &mut self,
        reason: TokenReason,
        reply: Option<oneshot::Sender<Result<()>>>,
    ) -> ControlFlow<()> {
        let replies = reply.into_iter().collect();
        match &self.credential {
            Credential::Device {
                key,
                app,
                composite,
                ..
            } if composite.load(Ordering::Relaxed) && reason != TokenReason::Expired => {
                let renewed = key
                    .mint(*app, DEVICE_TOKEN_TTL_SECS, true)
                    .and_then(|token| Ok(self.client.update_auth_token(token)?));
                self.renewed(reason, renewed, replies);
                ControlFlow::Continue(())
            }
            // Its key isn't published (that publish failed), or its sign-in
            // was refused (a composite one: the server may have lost the key,
            // say on a new store): publish again, and sign in with the
            // composite key once it takes. A failed one drops the mark and
            // signs in with Ed25519 again; if the app refuses that, the
            // refusal renews again, after the streak's backoff.
            Credential::Device {
                key,
                app,
                composite,
                mark,
            } => {
                match &mut self.pending {
                    Some(pending) => pending.replies.extend(replies),
                    None => {
                        let (key, app, composite, mark, endpoint) = (
                            key.clone(),
                            *app,
                            composite.clone(),
                            mark.clone(),
                            self.endpoint.clone(),
                        );
                        let token: TokenFuture = Box::pin(async move {
                            let published =
                                crate::backend::publish_key(&endpoint, app, &key).await?;
                            if let Some(mark) = &mark {
                                let _ = match published {
                                    true => std::fs::write(mark, b""),
                                    false => std::fs::remove_file(mark),
                                };
                            }
                            composite.store(published, Ordering::Relaxed);
                            Ok(Some(key.mint(app, DEVICE_TOKEN_TTL_SECS, published)?))
                        });
                        self.pending = Some(Pending {
                            reason,
                            token,
                            replies,
                        });
                    }
                }
                ControlFlow::Continue(())
            }
            Credential::Bearer { provider, .. } => {
                match &mut self.pending {
                    // One request at a time: this caller waits for it too.
                    Some(pending) => pending.replies.extend(replies),
                    None => {
                        self.pending = Some(Pending {
                            reason,
                            token: provider.request(reason),
                            replies,
                        });
                    }
                }
                ControlFlow::Continue(())
            }
        }
    }

    fn received(
        &mut self,
        reason: TokenReason,
        token: Result<Option<String>>,
        replies: Vec<oneshot::Sender<Result<()>>>,
    ) -> ControlFlow<()> {
        let next = match token {
            Ok(Some(next)) => next,
            Ok(None) => {
                self.sign_out();
                for reply in replies {
                    let _ = reply.send(Ok(()));
                }
                return ControlFlow::Break(());
            }
            Err(error) => {
                self.renewed(reason, Err(error), replies);
                return ControlFlow::Continue(());
            }
        };
        let renewed = match &mut self.credential {
            // A device's token, minted after it published its key again.
            Credential::Device { .. } => self.client.update_auth_token(next).map_err(Error::from),
            Credential::Bearer { token, .. } => {
                // An unchanged bearer needs no new connection, unless it was
                // asked for because the last one was refused.
                let renewed = if reason.is_fresh() || next != *token {
                    crate::users::update_bearer(&next);
                    self.client.update_bearer(next.clone()).map_err(Error::from)
                } else {
                    Ok(())
                };
                if renewed.is_ok() {
                    *token = next;
                }
                renewed
            }
        };
        self.renewed(reason, renewed, replies);
        ControlFlow::Continue(())
    }

    /// After a renewal: the next one ahead of expiry, or a retry.
    fn renewed(
        &mut self,
        reason: TokenReason,
        result: Result<()>,
        replies: Vec<oneshot::Sender<Result<()>>>,
    ) {
        match result {
            Ok(()) => {
                self.failures = 0;
                // A refusal's renewal is already followed by the link.
                if self.renewal.is_none() {
                    self.schedule_ahead();
                }
                for reply in replies {
                    let _ = reply.send(Ok(()));
                }
            }
            Err(error) => {
                // A failed renewal must not end renewing: the credential
                // still expires, and nothing else would renew it.
                self.renewal = Some(Scheduled {
                    at: Instant::now() + auth_retry_delay(self.failures),
                    reason: if reason == TokenReason::Renew {
                        TokenReason::Renew
                    } else {
                        TokenReason::Expired
                    },
                });
                self.failures += 1;
                let message = error.to_string();
                let mut error = Some(error);
                for reply in replies {
                    let error = error
                        .take()
                        .unwrap_or_else(|| Error::Server(message.clone()));
                    let _ = reply.send(Err(error));
                }
            }
        }
    }

    /// Schedules the renewal at 80% of the credential's life.
    fn schedule_ahead(&mut self) {
        self.renewal = self.credential.renew_in().map(|after| Scheduled {
            at: Instant::now() + after,
            reason: TokenReason::Renew,
        });
    }

    fn sign_out(&mut self) {
        self.renewal = None;
        self.pending = None;
        // Stopping before anyone reads `SignedOut`: they may open the store again.
        if let Some(stop) = self.stop.take() {
            stop();
        }
        self.set(SessionState::SignedOut);
    }

    fn set(&self, state: SessionState) {
        self.state.send_if_modified(|current| {
            let changed = *current != state;
            *current = state;
            changed
        });
    }
}

async fn sleep_until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

async fn poll_verifying(verifying: &mut Option<Verifying>) -> Verdict {
    match verifying {
        Some(verifying) => verifying.as_mut().await,
        None => std::future::pending().await,
    }
}

async fn poll_pending(pending: &mut Option<Pending>) -> Result<Option<String>> {
    match pending {
        Some(pending) => pending.token.as_mut().await,
        None => std::future::pending().await,
    }
}

impl crate::Jazz {
    /// The end user's session, for a client opened with
    /// [`crate::Config::user`]: who is signed in, and whether their
    /// credential still holds.
    ///
    /// `None` on a handle acting for a user ([`crate::Jazz::for_user`]): the
    /// session is the backend client's it came from, shared by every user.
    pub fn session(&self) -> Option<&Session> {
        if self.for_user {
            return None;
        }
        self.info.session.as_ref()
    }

    /// How the client syncs now.
    pub fn sync_status(&self) -> SyncStatus {
        self.info.sync.borrow().clone()
    }

    /// How the client syncs now, then each change.
    pub fn sync_changes(&self) -> impl Stream<Item = SyncStatus> + Send + Unpin + 'static {
        changes(self.info.sync.clone())
    }

    /// Signs the end user out: the session reports `SignedOut`, and the
    /// client stops ([`crate::Jazz::shutdown`]). Their local store stays
    /// (in [`crate::Storage::Dir`]) for when they sign in again; a device
    /// account's key is the app's to keep or forget.
    ///
    /// Refused with [`Error::Unsupported`] on a handle from a
    /// [`crate::JazzSession`], which stays open: use
    /// [`crate::JazzSession::sign_out`].
    ///
    /// Refused with [`Error::Unsupported`] on a handle acting for a user
    /// ([`crate::Jazz::for_user`]): the session is every user's.
    pub async fn sign_out(&self) -> Result<()> {
        self.refuse_for_user("sign_out")?;
        let session = self.session().ok_or_else(|| {
            Error::Config("only an end user's client signs out (Config::user)".into())
        })?;
        session.refuse_if_owned("sign_out", "signOut (JazzSession::sign_out)")?;
        self.begin_stopping();
        session.sign_out().await;
        self.shutdown().await
    }
}
