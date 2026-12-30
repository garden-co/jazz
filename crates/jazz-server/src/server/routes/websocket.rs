//! Jazz core WebSocket boundary.
//!
//! This route intentionally does not share the legacy `SyncPayload` `/ws`
//! transport framing.
//! It accepts postcard-encoded batches of raw `jazz::wire::WireFrame` bytes,
//! matching the workspace engine binding/server carrier shape.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(test)]
use crate::portable::admission::ws_link_admission;
use crate::portable::admission::{
    RequestedWebSocketLink, SessionRevocation, WebSocketAdmission, WebSocketCredential,
    WebSocketPrelude,
};
use crate::portable::session::{session_claims, ws_peer_identity, ws_validate_session_identity};
#[cfg(test)]
use crate::portable::websocket_codec::decode_ws_frame_batch;
#[cfg(test)]
use crate::portable::websocket_codec::decode_ws_hello;
use crate::portable::websocket_codec::{
    decode_ws_encoded_frame_batch, encode_ws_frame_batches, ws_foreign_version_refusal,
};
#[cfg(test)]
use crate::runtime::ServerLinkAdmission;
use crate::runtime::{CommitUnitTrust, ServerRuntimeHandle, ServerSession};
use axum::{
    extract::FromRequestParts as _,
    extract::State,
    extract::ws::{CloseFrame, Message, WebSocketUpgrade, close_code},
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use futures::{SinkExt as _, StreamExt as _};
use jazz::ids::AuthorSubject;
use jazz::protocol_limits::MAX_WIRE_FRAME_BYTES;
#[cfg(test)]
use jazz::records::Value as CoreValue;
#[cfg(test)]
use jazz::tools::Session;
use jazz::wire::{WireError, WireErrorCode, WireErrorReason, WireFrame, WireRetry, encode_frame};
#[cfg(test)]
use jazz::wire::{WireHello, WirePeerRole, current_wire_features};
use tokio::sync::mpsc;

use super::metered_socket::{MeteredWebSocket, PeerActivity};
use crate::server::shutdown::ActiveWebSocketGuard;
use crate::server::{ServerState, WebSocketEntryRefused};

const WS_HANDSHAKE_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);
const WS_MAX_FRAME_BYTES: usize = MAX_WIRE_FRAME_BYTES;
const WS_MAX_MESSAGE_BYTES: usize = WS_MAX_FRAME_BYTES;
const WS_AT_CAPACITY_RETRY_AFTER_SECS: u64 = 5;
const WS_KEEPALIVE_PING_INTERVAL: std::time::Duration = std::time::Duration::from_secs(20);
const WS_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
/// How long a connection may go unheard before the per-identity cap counts
/// it as a zombie: one keepalive interval, plus grace for a pong delayed by
/// a busy peer or network. A live peer answers every keepalive ping.
const WS_ZOMBIE_SILENCE: std::time::Duration =
    WS_KEEPALIVE_PING_INTERVAL.saturating_add(std::time::Duration::from_secs(10));

/// A message-level duplex the sync session runs over: the axum WebSocket a
/// listener upgraded, or a socket an embedding host carries (see
/// `server::embedded`). Both speak the same WebSocket messages, so the session
/// loop and its wire format don't depend on which one it is.
pub(crate) trait SyncSocket:
    futures::Stream<Item = Result<Message, axum::Error>>
    + futures::Sink<Message, Error = axum::Error>
    + Unpin
    + Send
    + 'static
{
}

impl<T> SyncSocket for T where
    T: futures::Stream<Item = Result<Message, axum::Error>>
        + futures::Sink<Message, Error = axum::Error>
        + Unpin
        + Send
        + 'static
{
}

#[derive(Debug)]
pub(crate) struct WebSocketAdmissionState {
    registry: std::sync::Mutex<WebSocketAdmissionRegistry>,
    next_connection_id: AtomicU64,
    /// Origin of every admission's `last_heard` clock.
    clock_origin: std::time::Instant,
    /// Live public-session connections one identity may hold (see
    /// [`crate::server::DEFAULT_MAX_WEBSOCKET_CONNECTIONS_PER_IDENTITY`]).
    per_identity_cap: usize,
}

impl Default for WebSocketAdmissionState {
    fn default() -> Self {
        Self::new(crate::server::DEFAULT_MAX_WEBSOCKET_CONNECTIONS_PER_IDENTITY)
    }
}

impl WebSocketAdmissionState {
    pub(crate) fn new(per_identity_cap: usize) -> Self {
        Self {
            registry: std::sync::Mutex::new(WebSocketAdmissionRegistry::default()),
            next_connection_id: AtomicU64::new(1),
            clock_origin: std::time::Instant::now(),
            per_identity_cap,
        }
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.clock_origin.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

/// Jazz WebSocket endpoint.
///
/// This is a protocol boundary, not a compatibility shim for the legacy
/// `SyncPayload` websocket. The semantic `SyncMessage` loop is deliberately
/// gated on the server owning the state needed to open a real `jazz::Db`
/// peer.
pub(super) async fn ws_handler(
    State(state): State<Arc<ServerState>>,
    request: axum::extract::Request,
) -> Response {
    let (mut parts, _body) = request.into_parts();
    // `WebSocketUpgrade` checks the request and answers malformed upgrades
    // as axum does, but would wrap the upgraded IO itself. The upgrade handle
    // is shared, so keep one to wrap it in a `MeteredWebSocket` instead: the
    // idle timeout needs the raw socket's progress, not just whole messages.
    let on_upgrade = parts.extensions.get::<hyper::upgrade::OnUpgrade>().cloned();
    if let Err(rejection) = WebSocketUpgrade::from_request_parts(&mut parts, &state).await {
        return rejection.into_response();
    }
    let (Some(on_upgrade), Some(accept)) = (
        on_upgrade,
        parts
            .headers
            .get(axum::http::header::SEC_WEBSOCKET_KEY)
            .map(|key| tungstenite::handshake::derive_accept_key(key.as_bytes())),
    ) else {
        // Only an HTTP/2 upgrade has no key, and the listener speaks HTTP/1.
        return (
            axum::http::StatusCode::BAD_REQUEST,
            "websocket upgrade needs Sec-WebSocket-Key",
        )
            .into_response();
    };
    let headers = parts.headers;
    // Reserve the connection slot before upgrading, so a server at its
    // connection cap refuses with a plain HTTP status the client already
    // retries with backoff, instead of accepting a socket it cannot afford.
    let websocket_guard = match state
        .shutdown
        .try_enter_websocket_within(state.max_websocket_connections)
    {
        Ok(guard) => guard,
        Err(WebSocketEntryRefused::ShuttingDown) => {
            return (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(jazz::tools::transport_error::ErrorResponse::internal(
                    "server is shutting down".to_string(),
                )),
            )
                .into_response();
        }
        Err(WebSocketEntryRefused::AtCapacity) => {
            tracing::warn!(
                max_websocket_connections = state.max_websocket_connections,
                "refusing websocket upgrade: server is at its connection cap"
            );
            return (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                [(
                    axum::http::header::RETRY_AFTER,
                    WS_AT_CAPACITY_RETRY_AFTER_SECS.to_string(),
                )],
                axum::Json(jazz::tools::transport_error::ErrorResponse {
                    error: "server is at its websocket connection cap".to_string(),
                    code: jazz::tools::transport_error::ErrorCode::RateLimited,
                }),
            )
                .into_response();
        }
    };

    tokio::spawn(async move {
        match on_upgrade.await {
            Ok(upgraded) => {
                serve_upgraded_ws(
                    hyper_util::rt::TokioIo::new(upgraded),
                    state,
                    headers,
                    websocket_guard,
                )
                .await;
            }
            Err(error) => tracing::debug!(%error, "websocket upgrade failed"),
        }
    });
    Response::builder()
        .status(axum::http::StatusCode::SWITCHING_PROTOCOLS)
        .header(axum::http::header::CONNECTION, "upgrade")
        .header(axum::http::header::UPGRADE, "websocket")
        .header(axum::http::header::SEC_WEBSOCKET_ACCEPT, accept)
        .body(axum::body::Body::empty())
        .expect("static upgrade response headers are valid")
}

/// Serve a sync session over IO whose WebSocket upgrade is done, metering
/// its raw reads so a slow message is not taken for an idle peer.
async fn serve_upgraded_ws<IO>(
    io: IO,
    state: Arc<ServerState>,
    headers: HeaderMap,
    websocket_guard: ActiveWebSocketGuard,
) where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let config = tungstenite::protocol::WebSocketConfig::default()
        .max_frame_size(Some(WS_MAX_FRAME_BYTES))
        .max_message_size(Some(WS_MAX_MESSAGE_BYTES));
    let (socket, activity) = MeteredWebSocket::accept(io, config).await;
    handle_ws_connection(
        socket,
        state,
        headers,
        websocket_guard,
        Handshake::Network,
        Some(activity),
    )
    .await;
}

fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

/// What a backend-stated user session listens to for `jazz.revokeUser`
/// (compare [`AccountWatch`]).
enum RevocationWatch {
    /// Not a stated user session, or no registry: nothing to hear.
    Unwatched,
    /// Every recorded revocation, filtered to this session's user.
    Registry {
        revocation: SessionRevocation,
        revocations: tokio::sync::broadcast::Receiver<crate::server::accounts::SessionsRevoked>,
    },
}

/// Why [`RevocationWatch::wake`] returned.
enum RevocationWake {
    /// This session's user was revoked after it was authenticated.
    Revoked,
    /// Revocations were missed (the subscriber fell behind): look the user
    /// up in the registry.
    Recheck,
    /// The registry owner is gone: fail closed.
    RegistryGone,
}

impl RevocationWatch {
    /// Subscribe *before* the admission's revocation check.
    fn subscribe(
        revocation: Option<SessionRevocation>,
        accounts: Option<&crate::server::accounts::AccountRegistryOwner>,
    ) -> Self {
        match (revocation, accounts) {
            (Some(revocation), Some(registry)) => Self::Registry {
                revocation,
                revocations: registry.subscribe_revocations(),
            },
            _ => Self::Unwatched,
        }
    }

    /// Wait for a revocation that concerns this session. Other users'
    /// revocations are skipped without a registry lookup, so a revocation
    /// (or a transient registry failure while recording one) ends only the
    /// revoked user's sessions.
    async fn wake(&mut self) -> RevocationWake {
        let Self::Registry {
            revocation,
            revocations,
        } = self
        else {
            return std::future::pending().await;
        };
        loop {
            match revocations.recv().await {
                Ok(revoked) if revoked.ends(revocation) => return RevocationWake::Revoked,
                Ok(_) => {}
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    return RevocationWake::Recheck;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    *self = Self::Unwatched;
                    return RevocationWake::RegistryGone;
                }
            }
        }
    }

    /// What [`Self::wake`] would return at once, if anything.
    fn pending(&mut self) -> Option<RevocationWake> {
        use tokio::sync::broadcast::error::TryRecvError;
        let Self::Registry {
            revocation,
            revocations,
        } = self
        else {
            return None;
        };
        loop {
            match revocations.try_recv() {
                Ok(revoked) if revoked.ends(revocation) => return Some(RevocationWake::Revoked),
                Ok(_) => {}
                Err(TryRecvError::Empty) => return None,
                Err(TryRecvError::Lagged(_)) => return Some(RevocationWake::Recheck),
                Err(TryRecvError::Closed) => {
                    *self = Self::Unwatched;
                    return Some(RevocationWake::RegistryGone);
                }
            }
        }
    }
}

/// Whether `revocation`'s session is still admitted: no revocation mark for
/// its user is past the time it was authenticated, and a device account's
/// key is not retired.
async fn session_not_revoked(
    state: &ServerState,
    revocation: Option<&SessionRevocation>,
) -> Result<(), super::accounts::AdmissionError> {
    let (Some(revocation), Some(registry)) = (revocation, state.accounts.as_ref()) else {
        return Ok(());
    };
    let mark = registry
        .sessions_revoked_before(revocation.principal.clone())
        .await?;
    if crate::portable::accounts::session_revoked(mark, revocation.authenticated_at_ms) {
        return Err(super::accounts::AdmissionError::Revoked);
    }
    stated_key_not_revoked(state, Some(revocation)).await
}

/// The half of [`session_not_revoked`] a registry change can alter: whether a
/// device account's key is retired. (Revocation marks are announced on their
/// own channel: [`RevocationWatch`].)
async fn stated_key_not_revoked(
    state: &ServerState,
    revocation: Option<&SessionRevocation>,
) -> Result<(), super::accounts::AdmissionError> {
    let (Some(revocation), Some(registry)) = (revocation, state.accounts.as_ref()) else {
        return Ok(());
    };
    if revocation.is_device_account()
        && crate::portable::accounts::identity_revoked(
            registry.login(revocation.principal.clone()).await,
        )?
    {
        return Err(super::accounts::AdmissionError::refused(
            "account identity revoked",
            WireErrorReason::Revoked,
        ));
    }
    Ok(())
}

/// Whether a stated session goes on after `wake`.
async fn session_goes_on(
    state: &ServerState,
    revocation: Option<&SessionRevocation>,
    wake: RevocationWake,
) -> Result<(), super::accounts::AdmissionError> {
    match wake {
        RevocationWake::Revoked => Err(super::accounts::AdmissionError::Revoked),
        RevocationWake::Recheck => session_not_revoked(state, revocation).await,
        RevocationWake::RegistryGone => Err(super::accounts::AdmissionError::Unavailable),
    }
}

/// Per-message admission check for a live session the backend stated, as
/// [`account_admission_current`] is for an account's: a message is refused
/// once a revocation completed, whichever the connection hears of first. It
/// looks something up only when the registry announced a change; both watches
/// were subscribed before the session's admission check.
async fn stated_admission_current(
    state: &ServerState,
    revocation: Option<&SessionRevocation>,
    revocations: &mut RevocationWatch,
    key_changes: &mut AccountWatch,
) -> Result<(), super::accounts::AdmissionError> {
    if let Some(wake) = revocations.pending() {
        session_goes_on(state, revocation, wake).await?;
    }
    if let AccountWatch::Registry(changes) = key_changes
        && changes.has_changed().unwrap_or(true)
    {
        changes.borrow_and_update();
        stated_key_not_revoked(state, revocation).await?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct WebSocketAdmissionKey {
    app_id: jazz::tools::AppId,
    identity: AuthorSubject,
}

#[derive(Debug)]
struct WebSocketAdmissionEntry {
    id: u64,
    evict_tx: mpsc::UnboundedSender<WebSocketEviction>,
    /// When this connection's peer was last heard from (see
    /// [`WebSocketAdmissionState::now_ms`]), or [`WS_STILL_HANDSHAKING`]
    /// until the server's Hello is sent. A half-open socket stops advancing
    /// it, which is how the cap tells a zombie from a live link.
    last_heard: Arc<AtomicU64>,
}

#[derive(Debug)]
struct WebSocketEviction;

/// `last_heard` of a connection that hasn't finished its handshake: it is
/// never a zombie, so a burst over the cap never evicts a socket on its first
/// connect before it could be heard from at all.
const WS_STILL_HANDSHAKING: u64 = u64::MAX;

#[derive(Debug, Default)]
struct WebSocketAdmissionRegistry {
    by_key: HashMap<WebSocketAdmissionKey, VecDeque<WebSocketAdmissionEntry>>,
}

struct WebSocketAdmissionRegistration {
    /// Present only for a public session. Trusted backend links are not part of
    /// the per-session connection cap: a backend can own several independent
    /// client sessions.
    owner: Arc<WebSocketAdmissionState>,
    key: Option<WebSocketAdmissionKey>,
    id: u64,
    evict_rx: mpsc::UnboundedReceiver<WebSocketEviction>,
    last_heard: Arc<AtomicU64>,
    /// Keeps an unbounded registration's receiver pending without retaining an
    /// admission-registry entry.
    _unbounded_keepalive: Option<mpsc::UnboundedSender<WebSocketEviction>>,
}

impl WebSocketAdmissionRegistration {
    /// Record that the peer was heard from, so the cap never counts this
    /// link as a zombie.
    fn heard(&self) {
        self.heard_ago(std::time::Duration::ZERO);
    }

    /// Record that the peer was heard from `ago` before now.
    fn heard_ago(&self, ago: std::time::Duration) {
        let ago = u64::try_from(ago.as_millis()).unwrap_or(u64::MAX);
        self.last_heard
            .store(self.owner.now_ms().saturating_sub(ago), Ordering::Relaxed);
    }
}

impl Drop for WebSocketAdmissionRegistration {
    fn drop(&mut self) {
        if let Some(key) = self.key {
            ws_unregister_admission(&self.owner, key, self.id);
        }
    }
}

/// A public session refused because its identity already holds
/// `cap` live connections and none of them is a zombie.
#[derive(Debug, PartialEq, Eq)]
struct WebSocketAdmissionRefused {
    cap: usize,
}

impl WebSocketAdmissionRefused {
    /// Retryable: a slot frees when another connection of this identity
    /// closes or goes silent, and every client backs off on `backpressure`
    /// with `later`.
    fn into_wire(self) -> WireError {
        WireError::new(
            WireErrorCode::Backpressure,
            WireRetry::Later,
            format!(
                "websocket connection cap per user reached: this user already has {} open \
                 connections (tabs or devices); retrying until one closes",
                self.cap
            ),
        )
    }
}

/// Admit a connection under its identity's connection cap.
///
/// Live connections are never evicted: per-connection backpressure bounds what
/// each costs, and the cap only stops a pathological number of them. Past the
/// cap, a zombie of the same identity, a link not heard from for
/// [`WS_ZOMBIE_SILENCE`] (such as a half-open socket a reconnect left behind),
/// is evicted to make room, the quietest first. With no zombie, the newcomer
/// is refused with a retryable error instead, so tabs over the cap wait their
/// turn rather than evicting each other in a loop.
fn ws_register_admission(
    owner: Arc<WebSocketAdmissionState>,
    key: WebSocketAdmissionKey,
    enforce_session_cap: bool,
) -> Result<WebSocketAdmissionRegistration, WebSocketAdmissionRefused> {
    if !enforce_session_cap {
        let (keepalive, evict_rx) = mpsc::unbounded_channel();
        return Ok(WebSocketAdmissionRegistration {
            owner,
            key: None,
            id: 0,
            evict_rx,
            last_heard: Arc::default(),
            _unbounded_keepalive: Some(keepalive),
        });
    }
    let cap = owner.per_identity_cap;
    let now = owner.now_ms();
    let zombie_silence_ms = u64::try_from(WS_ZOMBIE_SILENCE.as_millis()).unwrap_or(u64::MAX);
    let mut registry = owner
        .registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let entries = registry.by_key.entry(key).or_default();
    while entries.len() >= cap {
        let zombie = entries
            .iter()
            .enumerate()
            .map(|(index, entry)| (index, entry.last_heard.load(Ordering::Relaxed)))
            .filter(|&(_, heard)| {
                heard != WS_STILL_HANDSHAKING && now.saturating_sub(heard) > zombie_silence_ms
            })
            .min_by_key(|&(index, heard)| (heard, index))
            .map(|(index, _)| index);
        let Some(evicted) = zombie.and_then(|index| entries.remove(index)) else {
            return Err(WebSocketAdmissionRefused { cap });
        };
        let _ = evicted.evict_tx.send(WebSocketEviction);
    }
    let id = owner.next_connection_id.fetch_add(1, Ordering::Relaxed);
    let (evict_tx, evict_rx) = mpsc::unbounded_channel();
    let last_heard = Arc::new(AtomicU64::new(WS_STILL_HANDSHAKING));
    entries.push_back(WebSocketAdmissionEntry {
        id,
        evict_tx,
        last_heard: Arc::clone(&last_heard),
    });
    drop(registry);

    Ok(WebSocketAdmissionRegistration {
        owner,
        key: Some(key),
        id,
        evict_rx,
        last_heard,
        _unbounded_keepalive: None,
    })
}

fn ws_unregister_admission(owner: &WebSocketAdmissionState, key: WebSocketAdmissionKey, id: u64) {
    let mut registry = owner
        .registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(entries) = registry.by_key.get_mut(&key) else {
        return;
    };
    entries.retain(|entry| entry.id != id);
    if entries.is_empty() {
        registry.by_key.remove(&key);
    }
}

#[cfg(test)]
fn ws_live_admissions_for(state: &ServerState, key: WebSocketAdmissionKey) -> usize {
    state
        .websocket_admissions
        .registry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .by_key
        .get(&key)
        .map_or(0, VecDeque::len)
}

async fn ws_admission(
    prelude: WebSocketPrelude,
    request_headers: &HeaderMap,
    state: &Arc<ServerState>,
) -> Result<WebSocketAdmission, super::accounts::AdmissionError> {
    let peer_identity = ws_peer_identity(&prelude.peer_identity)?;
    let requested_link = prelude.requested_link;
    let local_first_audience = prelude.local_first_audience;
    let local_first_founding = prelude.local_first_founding;
    let bundle = prelude
        .bundle
        .as_deref()
        .map(|text| {
            jazz::catalogue::BundleId::from_hex(text)
                .ok_or_else(|| format!("invalid permissions bundle id: {text}"))
        })
        .transpose()?;
    let mut vouched_upgrade = false;
    let mut auth = prelude.auth;
    // On a socket whose upgrade carried a backend credential (the HTTP gate
    // checked it), the prelude's own secret slots never count: the access
    // the backend stated decides which secrets the socket gets. A server
    // that trusts a workload admits only such sockets, guests included.
    if let (Some(check), Some(secrets)) = (
        state.backend_credential.as_deref(),
        state.workload_secrets.as_ref(),
    ) {
        match crate::middleware::workload::vouched(request_headers, secrets) {
            Some(access) => {
                vouched_upgrade = true;
                let (admin, backend) = access.secrets(secrets);
                auth.admin_secret = admin;
                auth.backend_secret = backend;
            }
            None if check.required() => {
                return Err(super::accounts::AdmissionError::refused(
                    "this server admits only sockets its trusted workload opens",
                    WireErrorReason::Invalid,
                ));
            }
            None => {}
        }
    }

    if let Some(admin_secret) = auth.admin_secret.as_deref() {
        crate::middleware::auth::validate_admin_secret(Some(admin_secret), &state.auth_config)
            .map_err(|(_, message)| {
                super::accounts::AdmissionError::refused(message, WireErrorReason::Invalid)
            })?;
        // Forwarded commits keep their own permission subjects. Admin
        // authentication is not a substitute for per-transaction authorization.
        let trust = CommitUnitTrust::TrustedAuthority;
        return Ok(WebSocketAdmission {
            identity: peer_identity,
            claims: BTreeMap::new(),
            trust,
            credential: WebSocketCredential::Admin,
            requested_link: RequestedWebSocketLink::OrdinarySession,
            // Served with full access; sessions it acts for are governed by
            // the bundle.
            bundle,
            revocation: None,
        });
    }

    // When the backend's `authenticate` started for a session it states
    // (Unix ms): what a revocation mark is compared with.
    let stated_authenticated_at = auth
        .backend_session
        .as_ref()
        .and_then(|session| session.get("authenticatedAt"))
        .and_then(serde_json::Value::as_u64);
    let mut headers = request_headers.clone();
    if let Some(jwt) = auth.jwt_token.as_deref() {
        let value = axum::http::HeaderValue::from_str(&format!("Bearer {jwt}"))
            .map_err(|error| format!("invalid jwt_token header value: {error}"))?;
        headers.insert(axum::http::header::AUTHORIZATION, value);
    }
    if let Some(secret) = auth.backend_secret.as_deref() {
        let value = axum::http::HeaderValue::from_str(secret)
            .map_err(|error| format!("invalid backend_secret header value: {error}"))?;
        headers.insert("X-Jazz-Backend-Secret", value);
    }
    if let Some(audience) = local_first_audience.as_deref() {
        let value = axum::http::HeaderValue::from_str(audience)
            .map_err(|error| format!("invalid local_first_audience value: {error}"))?;
        headers.insert(
            crate::middleware::auth::DEVICE_ACCOUNT_AUDIENCE_HEADER,
            value,
        );
    }
    if let Some(founding) = local_first_founding.as_deref() {
        let value = axum::http::HeaderValue::from_str(founding)
            .map_err(|error| format!("invalid local_first_founding value: {error}"))?;
        headers.insert(
            crate::middleware::auth::DEVICE_ACCOUNT_FOUNDING_HEADER,
            value,
        );
    }
    if let Some(session_value) = auth.backend_session.as_ref() {
        use base64::Engine as _;
        let json = serde_json::to_string(session_value)
            .map_err(|error| format!("failed to serialise backend_session: {error}"))?;
        let b64 = base64::engine::general_purpose::STANDARD.encode(json.as_bytes());
        let value = axum::http::HeaderValue::from_str(&b64)
            .map_err(|error| format!("invalid backend_session header value: {error}"))?;
        headers.insert("X-Jazz-Session", value);
    }

    let has_jwt = headers.get(axum::http::header::AUTHORIZATION).is_some();
    let has_session_header = headers.get("X-Jazz-Session").is_some();
    let backend_secret = headers
        .get("X-Jazz-Backend-Secret")
        .and_then(|value| value.to_str().ok());
    let backend_credential = matches!(
        (
            state.auth_config.backend_secret.as_deref(),
            backend_secret,
        ),
        (Some(expected), Some(provided))
            if crate::middleware::workload::constant_time_eq(expected, provided)
    );
    // A core admits its own backend only: the app's backend (`createJazz`)
    // decides who a user is and opens their sessions with its credential,
    // and relays a device account's proof with it (or on an upgrade its
    // trusted workload vouched for).
    if !backend_credential && !vouched_upgrade {
        return Err(match backend_secret {
            Some(_) => super::accounts::AdmissionError::refused(
                "Invalid backend secret",
                WireErrorReason::Invalid,
            ),
            // A credential the client sent (a token, a stated session) that
            // this core does not take is `invalid`, as createJazz reports it;
            // only a client that sent none is `missing`.
            None => super::accounts::AdmissionError::refused(
                "this core admits only its app's backend: connect through the app's createJazz handler",
                if has_jwt || has_session_header {
                    WireErrorReason::Invalid
                } else {
                    WireErrorReason::Missing
                },
            ),
        });
    }
    if !has_jwt && !has_session_header {
        if !backend_credential {
            return Err(super::accounts::AdmissionError::refused(
                "Session required. Provide a backend session or a device-account proof.",
                WireErrorReason::Missing,
            ));
        }
        return Ok(WebSocketAdmission {
            identity: peer_identity,
            claims: BTreeMap::new(),
            trust: CommitUnitTrust::TrustedBackend,
            credential: WebSocketCredential::Backend,
            requested_link: RequestedWebSocketLink::OrdinarySession,
            // The backend's own link: the sessions it acts for (its
            // `forUser` reads and writes) are governed by its bundle.
            bundle,
            revocation: None,
        });
    }

    // A composite proof is checked against the key its subject published.
    let published_key = match crate::middleware::auth::bearer_composite_subject(&headers) {
        Some(subject) => super::accounts::published_device_account_key(state, subject).await?,
        None => None,
    };
    let session = crate::middleware::auth::extract_session_with_key(
        &headers,
        state.app_id,
        &state.auth_config,
        published_key.as_deref(),
    )
    .await
    .map_err(super::accounts::AdmissionError::from)?;

    let Some(mut session) = session else {
        return Err(super::accounts::AdmissionError::refused(
            "Session required. Provide a backend session or a device-account proof.",
            WireErrorReason::Missing,
        ));
    };

    // A session the backend states is policy-scoped, and its authority is the
    // backend credential. A guest's own proof decides who it is: its key
    // must hold the account the registry assigned it. (Session extraction
    // already refuses a stated session without the backend secret; this keys
    // off both so the skip never rests on the header alone.)
    let backend_stated = backend_credential && has_session_header;
    if !backend_stated {
        // The steps of `crate::portable::guest::admit_guest`, in its order,
        // with the registry reached through its owner thread.
        let account =
            crate::portable::guest::enrolled_account(peer_identity).map_err(|message| {
                super::accounts::AdmissionError::refused(message, WireErrorReason::Invalid)
            })?;
        let principal = crate::portable::guest::principal_of(&session);
        if session.issuer == jazz::tools::identity::DEVICE_ACCOUNT_ISSUER {
            // Before anything is founded: an Ed25519-only proof the stage
            // no longer accepts founds nothing.
            super::accounts::admit_stage(state, &principal, published_key.is_some()).await?;
            super::accounts::admit_local_founder(state, &principal, &headers).await?;
        }
        let assignment = super::accounts::resolve_assignment(state, principal).await?;
        // A principal assigned to another account: the identity was
        // reassigned.
        crate::portable::guest::bind_account(&mut session, account, assignment).map_err(
            |message| super::accounts::AdmissionError::refused(message, WireErrorReason::Revoked),
        )?;
    } else if session.issuer == jazz::tools::identity::DEVICE_ACCOUNT_ISSUER {
        // A backend states a device account's session without what proved
        // it: unless it vouches for the account, the stage takes it as
        // Ed25519.
        let vouched = crate::portable::admission::vouches_for_device_account(&auth, backend_stated);
        let principal = crate::portable::guest::principal_of(&session);
        super::accounts::admit_stated_device_account(state, &principal, vouched).await?;
    }
    ws_validate_session_identity(&session, peer_identity).map_err(|message| {
        super::accounts::AdmissionError::refused(message, WireErrorReason::Invalid)
    })?;
    let revocation = backend_stated.then(|| SessionRevocation {
        principal: jazz::account_registry::Principal {
            issuer: session.issuer.clone(),
            subject: session.user_id.clone(),
        },
        authenticated_at_ms: stated_authenticated_at.unwrap_or_else(unix_now_ms),
    });
    Ok(WebSocketAdmission {
        identity: peer_identity,
        claims: session_claims(session)?,
        trust: CommitUnitTrust::Session,
        credential: if backend_stated {
            WebSocketCredential::Backend
        } else {
            WebSocketCredential::Session
        },
        requested_link,
        bundle,
        revocation,
    })
}

async fn account_still_admitted(
    state: &ServerState,
    identity: Option<AuthorSubject>,
) -> Result<(), super::accounts::AdmissionError> {
    let Some(identity) = identity else {
        return Ok(());
    };
    let Some(account) = identity.account_id() else {
        return Err(super::accounts::AdmissionError::Refused {
            message: "account identity revoked".into(),
            reason: jazz::wire::WireErrorReason::Revoked,
        });
    };
    let (issuer, subject) = identity.principal_parts();
    let assignment = super::accounts::resolve_assignment(
        state,
        jazz::account_registry::Principal { issuer, subject },
    )
    .await?;
    if assignment == account {
        Ok(())
    } else {
        Err(super::accounts::AdmissionError::Refused {
            message: "account identity revoked".into(),
            reason: jazz::wire::WireErrorReason::Revoked,
        })
    }
}

/// What wakes a live socket to re-check its account admission.
enum AccountWatch {
    /// The link carries no account identity (Backend, Admin): nothing can
    /// revoke it, so it never wakes.
    Unaccounted,
    /// Woken by every registry change. The registry owner thread holds the
    /// only sender, so a closed watch means the registry is gone.
    Registry(tokio::sync::watch::Receiver<u64>),
    /// An account identity on a server without a registry: re-checked every
    /// second (each check fails closed).
    Poll,
}

/// Why [`AccountWatch::wake`] returned.
#[derive(Debug, PartialEq, Eq)]
enum AccountWake {
    /// Something may have changed: re-check.
    Recheck,
    /// The registry owner is gone: nothing can confirm the account any more.
    RegistryGone,
}

impl AccountWatch {
    /// Subscribe *before* the admission check (see
    /// [`account_admission_current`]).
    fn subscribe(
        identity: Option<AuthorSubject>,
        accounts: Option<&crate::server::accounts::AccountRegistryOwner>,
    ) -> Self {
        match (identity, accounts) {
            (None, _) => Self::Unaccounted,
            (Some(_), Some(registry)) => Self::Registry(registry.subscribe()),
            (Some(_), None) => Self::Poll,
        }
    }

    /// Wait until the account should be re-checked. Never resolves for an
    /// unaccounted link, and resolves once (not in a loop) when the registry
    /// is gone: the caller must stop on [`AccountWake::RegistryGone`].
    async fn wake(&mut self) -> AccountWake {
        match self {
            Self::Unaccounted => std::future::pending().await,
            Self::Registry(changes) => match changes.changed().await {
                Ok(()) => AccountWake::Recheck,
                Err(_) => AccountWake::RegistryGone,
            },
            Self::Poll => {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                AccountWake::Recheck
            }
        }
    }
}

/// Per-message admission check for a live account socket.
///
/// Every registry mutation runs on the registry owner thread and bumps
/// `changes` before it replies, so an assignment that has not changed since
/// the last check cannot have been revoked. Only a changed (or closed)
/// registry needs the owner-thread lookup; this keeps one thread off every
/// connection's message path (#3387).
///
/// Contract: `changes` must have been subscribed *before* a full
/// `account_still_admitted` check that succeeded (the route does this at
/// admission). Otherwise a revocation that landed between the subscription
/// and the first frame would already be marked seen and never re-checked.
async fn account_admission_current(
    state: &ServerState,
    identity: Option<AuthorSubject>,
    watch: &mut AccountWatch,
) -> Result<(), super::accounts::AdmissionError> {
    if identity.is_none() {
        return Ok(());
    }
    if let AccountWatch::Registry(changes) = watch {
        match changes.has_changed() {
            Ok(false) => return Ok(()),
            Ok(true) => {
                changes.borrow_and_update();
            }
            Err(_) => {}
        }
    }
    account_still_admitted(state, identity).await
}

/// What a live connection hears of changes to who it serves.
struct ConnectionWatches {
    /// The account of a connection that signed in itself.
    account: Option<AuthorSubject>,
    account_changes: AccountWatch,
    /// A user session the backend stated: it watches session revocations
    /// alone, and a device account's key too, which can be retired meanwhile.
    session: Option<SessionRevocation>,
    revocations: RevocationWatch,
    stated_key_changes: AccountWatch,
}

impl ConnectionWatches {
    /// Subscribe *before* the connection's admission checks.
    fn subscribe(
        account: Option<AuthorSubject>,
        session: Option<SessionRevocation>,
        state: &ServerState,
    ) -> Self {
        let stated_key_changes = match &state.accounts {
            Some(registry)
                if session
                    .as_ref()
                    .is_some_and(SessionRevocation::is_device_account) =>
            {
                AccountWatch::Registry(registry.subscribe())
            }
            _ => AccountWatch::Unaccounted,
        };
        Self {
            account,
            account_changes: AccountWatch::subscribe(account, state.accounts.as_ref()),
            revocations: RevocationWatch::subscribe(session.clone(), state.accounts.as_ref()),
            session,
            stated_key_changes,
        }
    }

    /// Whether the connection is still admitted: checked for each message.
    async fn current(
        &mut self,
        state: &ServerState,
    ) -> Result<(), super::accounts::AdmissionError> {
        account_admission_current(state, self.account, &mut self.account_changes).await?;
        stated_admission_current(
            state,
            self.session.as_ref(),
            &mut self.revocations,
            &mut self.stated_key_changes,
        )
        .await
    }

    /// The messages `frames` go out in, while the connection is still
    /// admitted.
    async fn outgoing(
        &mut self,
        state: &ServerState,
        frames: &[Vec<u8>],
    ) -> Result<Vec<Vec<u8>>, WireError> {
        self.current(state)
            .await
            .map_err(|error| error.into_wire())?;
        encode_ws_frame_batches(frames).map_err(|error| {
            WireError::new(WireErrorCode::Internal, WireRetry::Never, error.to_string())
        })
    }
}

/// How long a new connection's peer may take to send its prelude and Hello.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Handshake {
    /// A peer over the network: one that sends nothing within
    /// [`WS_HANDSHAKE_READ_TIMEOUT`] is dropped, so stalled upgrades don't
    /// hold connection slots.
    Network,
    /// A client in this process, carried by the embedding host: it cannot
    /// be half-open, and its Hello waits on the host's event loop, which a
    /// burst of synchronous work can hold for longer than a network
    /// peer's handshake may take. Only the embedded server opens these.
    #[cfg(feature = "embedded-server")]
    InProcess,
}

/// `read`, within the handshake deadline a network peer has.
async fn within_handshake<T: Default>(
    handshake: Handshake,
    read: impl std::future::Future<Output = T>,
) -> T {
    match handshake {
        Handshake::Network => tokio::time::timeout(WS_HANDSHAKE_READ_TIMEOUT, read)
            .await
            .unwrap_or_default(),
        #[cfg(feature = "embedded-server")]
        Handshake::InProcess => read.await,
    }
}

async fn read_ws_auth_prelude<S: SyncSocket>(
    socket: &mut S,
    shutdown_rx: &mut tokio::sync::watch::Receiver<crate::server::ShutdownPhase>,
    state: &ServerState,
    handshake: Handshake,
) -> Option<Vec<u8>> {
    within_handshake(handshake, async {
        tokio::select! {
            msg = socket.next() => match msg {
                Some(Ok(Message::Binary(bytes))) => Some(bytes.to_vec()),
                Some(Ok(Message::Text(text))) => Some(text.as_bytes().to_vec()),
                _ => None,
            },
            changed = shutdown_rx.changed() => {
                if changed.is_ok() && state.shutdown.is_shutting_down() {
                    close_ws_for_shutdown(socket).await;
                }
                None
            }
        }
    })
    .await
}

async fn read_ws_frame_batch<S: SyncSocket>(
    socket: &mut S,
    shutdown_rx: &mut tokio::sync::watch::Receiver<crate::server::ShutdownPhase>,
    state: &ServerState,
    handshake: Handshake,
) -> Option<Vec<u8>> {
    within_handshake(handshake, async {
        tokio::select! {
            msg = socket.next() => match msg {
                Some(Ok(Message::Binary(bytes))) => Some(bytes.to_vec()),
                _ => None,
            },
            changed = shutdown_rx.changed() => {
                if changed.is_ok() && state.shutdown.is_shutting_down() {
                    close_ws_for_shutdown(socket).await;
                }
                None
            }
        }
    })
    .await
}

pub(crate) async fn handle_ws_connection<S: SyncSocket>(
    mut socket: S,
    state: Arc<ServerState>,
    request_headers: HeaderMap,
    _websocket_guard: ActiveWebSocketGuard,
    handshake: Handshake,
    // Raw socket progress below message framing, where the socket has one.
    peer_activity: Option<Arc<PeerActivity>>,
) {
    let mut shutdown_rx = state.shutdown.subscribe();
    if state.shutdown.is_shutting_down() {
        close_ws_for_shutdown(&mut socket).await;
        return;
    }

    let Some(auth_bytes) =
        read_ws_auth_prelude(&mut socket, &mut shutdown_rx, &state, handshake).await
    else {
        return;
    };
    // Every client sends its Hello right behind the prelude, without waiting.
    // Read it before answering anything: how an error frame is encoded is
    // itself scoped to the wire version, so a client on another version is
    // refused in its own layout before admission can reply in ours.
    let Some(first) = read_ws_frame_batch(&mut socket, &mut shutdown_rx, &state, handshake).await
    else {
        return;
    };
    // What the client reads: a refusal names its reason to a client that
    // offered `FEATURE_TYPED_ERROR_REASON`, even before the server's hello.
    // `first` is the websocket batch, not the frame: read it as the hello
    // below does.
    let client_features = crate::portable::websocket_codec::decode_ws_hello(&first)
        .map(|hello| hello.features)
        .unwrap_or(0);
    if let Some(refusal) = ws_foreign_version_refusal(&first) {
        let _ = send_ws_encoded_frames(&mut socket, &[refusal]).await;
        let _ = socket.close().await;
        return;
    }
    // A client that offered `FEATURE_EARLY_ACCEPT` hears from the core
    // before anything waits on its store, and again while it does: it can
    // tell a busy core from one it cannot reach.
    let early = EarlyFrames::new(client_features);
    if early.send_accepted(&mut socket).await.is_err() {
        return;
    }
    let prelude = match serde_json::from_slice::<WebSocketPrelude>(&auth_bytes)
        .map_err(|error| format!("invalid websocket prelude: {error}"))
    {
        Ok(prelude) => prelude,
        Err(error) => {
            send_ws_error(
                &mut socket,
                client_features,
                WireError::new(WireErrorCode::AuthFailed, WireRetry::Never, error),
            )
            .await;
            let _ = socket.close().await;
            return;
        }
    };
    let bootstrap_catalogue = prelude.bootstrap_catalogue;
    let admission = match early
        .reporting(&mut socket, ws_admission(prelude, &request_headers, &state))
        .await
    {
        Ok(admission) => admission,
        Err(error) => {
            send_ws_error(&mut socket, client_features, error.into_wire()).await;
            let _ = socket.close().await;
            return;
        }
    };
    // Scope connection limits by the authenticated policy identity, rather
    // than a caller-supplied subject or a shared backend identity.
    let mut admission_registration = match ws_register_admission(
        Arc::clone(&state.websocket_admissions),
        WebSocketAdmissionKey {
            app_id: state.app_id,
            identity: admission.identity,
        },
        admission.trust == CommitUnitTrust::Session,
    ) {
        Ok(registration) => registration,
        Err(refused) => {
            tracing::warn!(
                identity = ?admission.identity,
                cap = refused.cap,
                "refusing websocket: identity is at its connection cap with no silent connection to evict"
            );
            send_ws_error(&mut socket, client_features, refused.into_wire()).await;
            let _ = socket.close().await;
            return;
        }
    };

    // Only this native authority host opts in. A backend-stated user
    // session may carry an ordinary browser's Hello. A gateway authenticates
    // the upgrade separately, without changing the session's RLS identity.
    let mut host_features = jazz::wire::FEATURE_HEARTBEAT;
    if admission.requested_link == RequestedWebSocketLink::OrdinarySession
        && (matches!(
            admission.trust,
            CommitUnitTrust::TrustedBackend | CommitUnitTrust::TrustedAuthority
        ) || crate::middleware::auth::validate_admin_secret(
            request_headers
                .get(crate::middleware::workload::ADMIN_SECRET_HEADER)
                .and_then(|v| v.to_str().ok()),
            &state.auth_config,
        )
        .is_ok())
    {
        host_features |= jazz::wire::FEATURE_EXACT_SNAPSHOTS;
    }
    let hello = match crate::portable::handshake::negotiate_hello(
        &first,
        bootstrap_catalogue,
        host_features,
    ) {
        Ok(hello) => hello,
        Err(error) => {
            send_ws_error(&mut socket, client_features, error).await;
            let _ = socket.close().await;
            return;
        }
    };

    let Some(core_server_shell) = state.runtime_for_client() else {
        let message = if state.shutdown.is_shutting_down() {
            "runtime is shutting down; retry later"
        } else {
            match state.catalogue.known_schema_hashes(&state.catalogue_store) {
                Ok(hashes) if hashes.is_empty() => {
                    "no schema has been published for this app; start the app's createJazz backend, which publishes its schema, before connecting"
                }
                _ => "runtime is not ready to accept client connections; retry shortly",
            }
        };
        send_ws_error(
            &mut socket,
            client_features,
            WireError::new(WireErrorCode::NotReady, WireRetry::Later, message),
        )
        .await;
        let _ = socket.close().await;
        return;
    };
    let link = match crate::portable::handshake::link(&admission, &hello) {
        Ok(link) => link,
        Err(error) => {
            send_ws_error(&mut socket, client_features, error).await;
            let _ = socket.close().await;
            return;
        }
    };
    let thin = link.thin;
    let mut thin_reader = ThinReader {
        exact_snapshots: hello.features & jazz::wire::FEATURE_EXACT_SNAPSHOTS != 0,
        ..Default::default()
    };
    let opened = if thin {
        early
            .reporting(
                &mut socket,
                core_server_shell.open_thin_session_with_features(
                    admission.identity,
                    admission.claims,
                    admission.bundle,
                    admission.trust,
                    hello.features,
                ),
            )
            .await
    } else {
        early
            .reporting(
                &mut socket,
                core_server_shell.open_with_session_context(
                    admission.identity,
                    admission.claims,
                    admission.bundle,
                    admission.trust,
                    hello.features,
                    link.session_context,
                    link.link_admission,
                ),
            )
            .await
    };
    let session = match opened {
        Ok(session) => session,
        Err(error) => {
            send_ws_error(
                &mut socket,
                client_features,
                session_open_wire_error(&error),
            )
            .await;
            let _ = socket.close().await;
            return;
        }
    };
    let server_hello = link.server_hello;
    // From here the peer can be heard from; until now it ranked as the most
    // recent connection (see `WS_STILL_HANDSHAKING`).
    admission_registration.heard();
    if send_ws_encoded_frames(&mut socket, &[server_hello])
        .await
        .is_err()
    {
        return;
    }

    tracing::info!(
        protocol_version = hello.protocol_version,
        features = hello.features,
        identity = ?admission.identity,
        "websocket negotiated"
    );

    // Subscribed before the checks below: a revocation concurrent with them
    // must remain visible even if no application traffic arrives afterward.
    let mut watches = ConnectionWatches::subscribe(
        matches!(admission.credential, WebSocketCredential::Session).then_some(admission.identity),
        admission.revocation.clone(),
        &state,
    );
    let mut activity_rx = core_server_shell.subscribe_activity();
    let admitted = match account_still_admitted(&state, watches.account).await {
        Ok(()) => session_not_revoked(&state, watches.session.as_ref()).await,
        refused => refused,
    };
    if let Err(error) = admitted {
        send_ws_error(&mut socket, client_features, error.into_wire()).await;
        let _ = socket.close().await;
        core_server_shell.close(session);
        return;
    }
    let mut output = match core_server_shell.open_wire_stream(session) {
        Ok(output) => output,
        Err(error) => {
            send_ws_error(
                &mut socket,
                client_features,
                WireError::new(WireErrorCode::Internal, WireRetry::Later, error),
            )
            .await;
            core_server_shell.close(session);
            return;
        }
    };
    let (mut socket_writer, mut socket_reader) = socket.split();
    // One writer owns each partially sent carrier until completion. Four
    // bounded pump batches cap the queue while the reader remains independent
    // of a slow sink and can receive credit or chunks needed by a pending tick.
    let (writer_tx, mut writer_rx) = mpsc::channel::<Outgoing>(4);
    let (writer_stopped, mut writer_terminal) = tokio::sync::oneshot::channel();
    // The session's output counts as held until it is written to the
    // socket, a message at a time: a client reading slowly is seen reading
    // as each message goes, not only when a whole batch is taken. If the
    // writer fails or is aborted, the messages still queued for it are
    // never released: they stay counted until the session closes, which
    // the failed writer ends the connection with anyway.
    let egress = output.egress_release();
    if let Some(activity) = &peer_activity {
        activity.report_writes(output.written_bytes());
    }
    let mut writer = tokio::spawn(async move {
        let result = async {
            while let Some(batch) = writer_rx.recv().await {
                let mut written = batch.release.into_iter();
                for message in batch.messages {
                    socket_writer.send(message).await?;
                    egress.release(written.next().unwrap_or(0));
                }
            }
            socket_writer.close().await
        }
        .await;
        let _ = writer_stopped.send(result);
    });
    let _writer_guard = SocketWriterGuard(writer.abort_handle());
    let _ = core_server_shell.request_wire_tick(session);
    // A peer that stops reading and writing, such as a half-open TCP link,
    // would otherwise hold its session and budgets until the OS gives up.
    // Ping on a fixed cadence and drop the link once nothing at all has
    // arrived for the idle timeout; every WebSocket client answers pings.
    // "Nothing at all" is judged on raw bytes where the socket reports them
    // (`peer_activity`): a large message on a slow uplink can take longer
    // than the timeout to complete, and its bytes are the peer at work.
    let mut last_inbound = tokio::time::Instant::now();
    let heartbeat = hello.features & jazz::wire::FEATURE_HEARTBEAT != 0;
    let mut keepalive = tokio::time::interval_at(
        last_inbound + WS_KEEPALIVE_PING_INTERVAL,
        WS_KEEPALIVE_PING_INTERVAL,
    );
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    // A sync batch read while its session's ingress budget was full: the
    // socket is not read again until the owner has taken earlier frames.
    let mut held: Option<(Vec<Vec<u8>>, WireAdmission)> = None;

    'connection: loop {
        let stall_at = thin_reader.stall_deadline();
        tokio::select! {
            _ = &mut writer_terminal => break,
            // `jazz.revokeUser`, from any backend instance: an idle session
            // ends at once too, not on its next message.
            wake = watches.revocations.wake() => {
                if let Err(error) = session_goes_on(&state, watches.session.as_ref(), wake).await {
                    queue_ws_error(&writer_tx, client_features, error.into_wire());
                    break;
                }
            }
            _ = keepalive.tick() => {
                // A connection waiting for room reads nothing, its peer's
                // pongs included: that is not the peer going quiet.
                if thin_reader.waiting() || held.is_some() {
                    last_inbound = tokio::time::Instant::now();
                    admission_registration.heard();
                }
                if let Some(heard_at) = peer_activity.as_ref().map(|activity| activity.last_heard())
                    && heard_at > last_inbound
                {
                    last_inbound = heard_at;
                    admission_registration.heard_ago(heard_at.elapsed());
                }
                if last_inbound.elapsed() >= WS_IDLE_TIMEOUT {
                    tracing::debug!("closing idle websocket: no inbound traffic within the idle timeout");
                    let _ = writer_tx.try_send(Outgoing::from(vec![Message::Close(Some(CloseFrame {
                        code: close_code::AWAY, reason: "websocket idle timeout".into(),
                    }))]));
                    break;
                }
                // A full writer queue already proves the link is busy; the
                // next tick pings again. A client that cannot see pings (a
                // browser) asked for a heartbeat frame it can see instead.
                let _ = writer_tx.try_send(keepalive_beat(heartbeat).into());
            }
            wake = watches.stated_key_changes.wake() => {
                let admitted = match wake {
                    AccountWake::Recheck => {
                        stated_key_not_revoked(&state, watches.session.as_ref()).await
                    }
                    AccountWake::RegistryGone => Err(super::accounts::AdmissionError::Unavailable),
                };
                if let Err(error) = admitted {
                    queue_ws_error(&writer_tx, client_features, error.into_wire());
                    break;
                }
            }
            wake = watches.account_changes.wake() => {
                let admitted = match wake {
                    AccountWake::Recheck => account_still_admitted(&state, watches.account).await,
                    AccountWake::RegistryGone => Err(super::accounts::AdmissionError::Unavailable),
                };
                if let Err(error) = admitted {
                    queue_ws_error(&writer_tx, client_features, error.into_wire());
                    break;
                }
            }
            eviction = admission_registration.evict_rx.recv() => {
                if eviction.is_some() {
                    // A new connection of this identity, at its cap, found
                    // this one silent past a keepalive: most likely a
                    // half-open socket whose peer is gone. Should the peer be
                    // alive after all, it may come back like after any drop;
                    // a live link is never evicted in turn.
                    queue_ws_error(&writer_tx, client_features, WireError::new(
                        WireErrorCode::Backpressure, WireRetry::Later,
                        format!(
                            "websocket connection replaced: silent for over {} s while this \
                             user was at the connection cap per user",
                            WS_ZOMBIE_SILENCE.as_secs()
                        ),
                    ));
                    let _ = writer_tx.try_send(Outgoing::from(vec![Message::Close(Some(CloseFrame {
                        code: close_code::AWAY, reason: "websocket silent; replaced".into(),
                    }))]));
                }
                break;
            }
            changed = shutdown_rx.changed() => {
                if changed.is_ok() && state.shutdown.is_shutting_down() {
                    let _ = writer_tx.try_send(Outgoing::from(vec![Message::Close(Some(CloseFrame {
                        code: close_code::RESTART, reason: "server shutting down".into(),
                    }))]));
                    break;
                }
            }
            outgoing = async {
                let permit = writer_tx.reserve().await.ok()?;
                let result = output.recv_held().await?;
                Some((permit, result))
            } => {
                let Some((permit, (outgoing, held_bytes))) = outgoing else { break };
                let outgoing = match outgoing {
                    Ok(frames) => frames,
                    Err(error) => {
                        drop(permit);
                        queue_ws_error(&writer_tx, client_features, error);
                        break;
                    }
                };
                match watches.outgoing(&state, &outgoing).await {
                    Ok(batches) => {
                        if batches.is_empty() {
                            output.egress_release().release(held_bytes);
                        }
                        permit.send(Outgoing::releasing(batches, held_bytes));
                    }
                    Err(error) => {
                        drop(permit);
                        output.egress_release().release(held_bytes);
                        queue_ws_error(&writer_tx, client_features, error);
                        break;
                    }
                }
            }
            room = thin_reader.admitted() => {
                if let Err(error) = thin_reader.grant(&core_server_shell, session, room) {
                    queue_ws_error(&writer_tx, client_features, error);
                    break 'connection;
                }
            }
            _ = async {
                match stall_at {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => {
                queue_ws_error(&writer_tx, client_features, WireError::new(
                    WireErrorCode::Backpressure, WireRetry::Later,
                    "a split thin request stalled before its next part",
                ));
                break 'connection;
            }
            room = async {
                match &mut held {
                    Some((_, admission)) => admission.await,
                    None => std::future::pending().await,
                }
            } => {
                let (frames, _) = held.take().expect("a held batch is waiting");
                let received = room.and_then(|room| core_server_shell.receive_wire_frames(session, frames, room));
                if let Err(error) = received {
                    queue_ws_error(&writer_tx, client_features, WireError::new(WireErrorCode::Backpressure, WireRetry::Later, error));
                    break 'connection;
                }
            }
            msg = socket_reader.next(), if !thin_reader.waiting() && held.is_none() => {
                last_inbound = tokio::time::Instant::now();
                admission_registration.heard();
                match msg {
                Some(Ok(Message::Binary(bytes))) => {
                    if let Err(error) = watches.current(&state).await {
                        queue_ws_error(&writer_tx, client_features, error.into_wire());
                        break;
                    }
                    let frames = match decode_ws_encoded_frame_batch(&bytes) {
                        Ok(frames) => frames,
                        Err(_) => {
                            queue_ws_error(&writer_tx, client_features, WireError::new(
                                WireErrorCode::MalformedFrame, WireRetry::Never,
                                "failed to decode websocket frame batch",
                            ));
                            break;
                        }
                    };
                    if thin {
                        if let Err(error) = thin_reader.read(&core_server_shell, session, frames) {
                            queue_ws_error(&writer_tx, client_features, error);
                            break 'connection;
                        }
                        continue;
                    }
                    let bytes = frames.iter().map(Vec::len).sum::<usize>();
                    let received = match core_server_shell.try_admit_wire_frames(session, bytes) {
                        Ok(Some(room)) => core_server_shell.receive_wire_frames(session, frames, room),
                        Ok(None) => {
                            let runtime = core_server_shell.clone();
                            held = Some((frames, Box::pin(async move {
                                runtime.admit_wire_frames(session, bytes).await
                            })));
                            Ok(())
                        }
                        Err(error) => Err(error),
                    };
                    if let Err(error) = received {
                        queue_ws_error(&writer_tx, client_features, WireError::new(WireErrorCode::Backpressure, WireRetry::Later, error));
                        break 'connection;
                    }
                }
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                Some(Ok(Message::Ping(payload))) => {
                    if writer_tx.try_send(vec![Message::Pong(payload)].into()).is_err() { break; }
                }
                _ => {}
                }
            },
            changed = activity_rx.changed() => {
                if changed.is_err() || core_server_shell.request_wire_tick(session).is_err() { break; }
            }
        }
    }

    core_server_shell.close(session);
    drop(output);
    drop(writer_tx);
    if tokio::time::timeout(std::time::Duration::from_secs(1), &mut writer)
        .await
        .is_err()
    {
        writer.abort();
        let _ = writer.await;
    }
}

/// How long a split thin request may go without its next part before its
/// connection ends, so a stalled upload does not keep the server's room
/// for splits. Every part but the last is full, so this is also the
/// slowest a split may arrive (one wire frame per timeout).
#[cfg(not(test))]
const THIN_PART_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(90);
#[cfg(test)]
const THIN_PART_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// The wait for room for a sync batch in its session's ingress budget.
type WireAdmission = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<crate::runtime::WireIngress, String>> + Send>,
>;

type ThinAdmission = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<crate::runtime::ThinIngress, String>> + Send>,
>;

/// A thin connection's requests on their way to the runtime: each is
/// admitted (`admit_thin_request`) before its bytes are kept, a split one
/// at its first part. While a request waits for room the connection reads
/// nothing more, but keeps answering, pinging and watching for shutdown:
/// the wait is a future the connection loop polls beside its other work.
#[derive(Default)]
struct ThinReader {
    exact_snapshots: bool,
    /// Frames read and not yet handed on, oldest first, with their length.
    queue: VecDeque<(WireFrame, usize)>,
    assembler: jazz::thin::ThinAssembler,
    /// The room of the split being joined.
    joining: Option<crate::runtime::ThinIngress>,
    /// Room granted for the frame at the head of `queue`.
    granted: Option<crate::runtime::ThinIngress>,
    /// The wait for that room.
    admission: Option<ThinAdmission>,
    /// When the split being joined must have sent its next part.
    part_deadline: Option<tokio::time::Instant>,
}

fn thin_malformed(error: impl ToString) -> WireError {
    WireError::new(
        WireErrorCode::MalformedFrame,
        WireRetry::Never,
        error.to_string(),
    )
}

fn thin_stopped(error: String) -> WireError {
    WireError::new(WireErrorCode::Backpressure, WireRetry::Later, error)
}

impl ThinReader {
    /// Whether the connection waits for room, reading nothing meanwhile.
    fn waiting(&self) -> bool {
        self.admission.is_some()
    }

    /// The room being waited for (pending while there is no wait).
    async fn admitted(&mut self) -> Result<crate::runtime::ThinIngress, String> {
        match &mut self.admission {
            Some(admission) => admission.await,
            None => std::future::pending().await,
        }
    }

    /// When a stalled split ends the connection: none while not joining.
    fn stall_deadline(&self) -> Option<tokio::time::Instant> {
        self.part_deadline.filter(|_| !self.waiting())
    }

    /// Take a batch read off the socket, handing on what has room.
    fn read(
        &mut self,
        runtime: &ServerRuntimeHandle,
        session: ServerSession,
        frames: Vec<Vec<u8>>,
    ) -> Result<(), WireError> {
        for frame in frames {
            let decoded = jazz::wire::decode_frame(&frame)
                .map_err(|_| thin_malformed("a thin connection sends only thin requests"))?;
            self.queue.push_back((decoded, frame.len()));
        }
        self.advance(runtime, session)
    }

    /// Room came for the frame at the head of the queue: go on.
    fn grant(
        &mut self,
        runtime: &ServerRuntimeHandle,
        session: ServerSession,
        room: Result<crate::runtime::ThinIngress, String>,
    ) -> Result<(), WireError> {
        self.admission = None;
        self.granted = Some(room.map_err(thin_stopped)?);
        self.advance(runtime, session)
    }

    fn advance(
        &mut self,
        runtime: &ServerRuntimeHandle,
        session: ServerSession,
    ) -> Result<(), WireError> {
        while let Some((frame, len)) = self.queue.front() {
            // A request too large for one frame arrives in parts, back to back.
            let needs = match frame {
                WireFrame::ThinPart(part) if !self.assembler.is_joining() => {
                    Some((part.total().map_err(thin_malformed)?, true))
                }
                WireFrame::ThinPart(_) => None,
                _ if self.assembler.is_joining() => {
                    return Err(thin_malformed("a thin frame arrived inside a split one"));
                }
                _ => Some((*len, false)),
            };
            if let Some((bytes, split)) = needs
                && self.granted.is_none()
            {
                let runtime = runtime.clone();
                self.admission = Some(Box::pin(async move {
                    runtime.admit_thin_request(session, bytes, split).await
                }));
                return Ok(());
            }
            let (frame, _) = self.queue.pop_front().expect("a frame at the head");
            let (frame, room) = match frame {
                WireFrame::ThinPart(part) => {
                    if !self.assembler.is_joining() {
                        self.joining = self.granted.take();
                    }
                    let Some(joined) = self.assembler.push(part).map_err(thin_malformed)? else {
                        self.part_deadline = Some(tokio::time::Instant::now() + THIN_PART_TIMEOUT);
                        continue;
                    };
                    self.part_deadline = None;
                    let room = self.joining.take().expect("a joined frame was admitted");
                    let frame = jazz::wire::decode_postcard_frame(&joined)
                        .map_err(|_| thin_malformed("a split thin frame does not decode"))?;
                    (frame, room)
                }
                frame => (
                    frame,
                    self.granted.take().expect("a whole frame was admitted"),
                ),
            };
            match frame {
                WireFrame::ThinRequest(request)
                    if !self.exact_snapshots
                        && matches!(request.op, jazz::thin::ThinOp::CloseSnapshot { .. }) =>
                {
                    return Err(thin_malformed("exact snapshots were not negotiated"));
                }
                WireFrame::ThinRequest(request) => runtime
                    .receive_thin_request(session, request, room)
                    .map_err(thin_stopped)?,
                _ => return Err(thin_malformed("a thin connection sends only thin requests")),
            }
        }
        Ok(())
    }
}

// A cancelled socket task must not leave its writer owning the socket or queued catalogue.
struct SocketWriterGuard(tokio::task::AbortHandle);
impl Drop for SocketWriterGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// One keepalive tick's messages: a ping, and for a client that negotiated
/// [`jazz::wire::FEATURE_HEARTBEAT`] a heartbeat frame it can see.
/// Messages for the connection's writer, with the session output bytes
/// each one releases once written (none for the connection's own).
struct Outgoing {
    messages: Vec<Message>,
    release: Vec<usize>,
}

impl From<Vec<Message>> for Outgoing {
    fn from(messages: Vec<Message>) -> Self {
        Self {
            messages,
            release: Vec::new(),
        }
    }
}

impl Outgoing {
    /// `messages` carrying `bytes` of session output: each releases its
    /// own length, the last whatever is left (batching changes the sizes).
    fn releasing(batches: Vec<Vec<u8>>, bytes: usize) -> Self {
        let mut left = bytes;
        let count = batches.len();
        let release = batches
            .iter()
            .enumerate()
            .map(|(index, batch)| {
                let share = if index + 1 == count {
                    left
                } else {
                    batch.len().min(left)
                };
                left -= share;
                share
            })
            .collect();
        let messages = batches
            .into_iter()
            .map(|bytes| Message::Binary(bytes.into()))
            .collect();
        Self { messages, release }
    }
}

/// How often a core that has accepted a connection says what it still waits on.
const EARLY_PROGRESS_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
/// How long the wait runs before the core calls itself busy rather than opening.
const EARLY_BUSY_AFTER: std::time::Duration = std::time::Duration::from_secs(2);

/// The frames a core sends a client that offered `FEATURE_EARLY_ACCEPT`
/// (encoding `wire-early-accept-v1`) between reading its `Hello` and sending
/// its own: `Accepted` at once, then `Progress` while store-dependent work
/// (credential check, session open) is pending. Inert for any other client.
struct EarlyFrames {
    enabled: bool,
    accepted_at: tokio::time::Instant,
}

impl EarlyFrames {
    fn new(client_features: jazz::wire::WireFeatures) -> Self {
        Self {
            enabled: client_features & jazz::wire::FEATURE_EARLY_ACCEPT != 0,
            accepted_at: tokio::time::Instant::now(),
        }
    }

    async fn send<S: SyncSocket>(&self, socket: &mut S, frame: WireFrame) -> Result<(), ()> {
        let frame = encode_frame(&frame).expect("an early frame encodes");
        send_ws_encoded_frames(socket, &[frame])
            .await
            .map_err(|_| ())
    }

    async fn send_accepted<S: SyncSocket>(&self, socket: &mut S) -> Result<(), ()> {
        if !self.enabled {
            return Ok(());
        }
        self.send(socket, WireFrame::Accepted).await
    }

    /// Await `work`, sending `Progress` on a cadence until it finishes. A
    /// failed send leaves `work` to finish: the connection's own next write
    /// reports the broken socket.
    async fn reporting<S: SyncSocket, T>(
        &self,
        socket: &mut S,
        work: impl std::future::Future<Output = T>,
    ) -> T {
        if !self.enabled {
            return work.await;
        }
        tokio::pin!(work);
        let mut tick = tokio::time::interval_at(
            tokio::time::Instant::now() + EARLY_PROGRESS_INTERVAL,
            EARLY_PROGRESS_INTERVAL,
        );
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                out = &mut work => return out,
                _ = tick.tick() => {
                    let waited = self.accepted_at.elapsed();
                    let stage = if waited >= EARLY_BUSY_AFTER {
                        jazz::wire::WireProgressStage::CoreBusy
                    } else {
                        jazz::wire::WireProgressStage::OpeningSession
                    };
                    let _ = self
                        .send(
                            socket,
                            WireFrame::Progress(jazz::wire::WireProgress {
                                stage,
                                waited_ms: waited.as_millis() as u64,
                            }),
                        )
                        .await;
                }
            }
        }
    }
}

fn keepalive_beat(heartbeat: bool) -> Vec<Message> {
    let mut beat = vec![Message::Ping(Default::default())];
    if heartbeat {
        let frame = encode_frame(&WireFrame::Heartbeat).expect("a unit frame encodes");
        let batch = jazz::wire::encode_websocket_frame_batch(&[frame])
            .expect("a one-byte frame fits a batch");
        beat.push(Message::Binary(batch.into()));
    }
    beat
}

fn queue_ws_error(
    writer: &mpsc::Sender<Outgoing>,
    client_features: jazz::wire::WireFeatures,
    error: WireError,
) {
    if let Ok(frame) = jazz::wire::encode_error_frame_for_client(&error, client_features)
        && let Ok(batches) = encode_ws_frame_batches(&[frame])
    {
        let _ = writer.try_send(Outgoing::from(
            batches
                .into_iter()
                .map(|bytes| Message::Binary(bytes.into()))
                .collect::<Vec<_>>(),
        ));
    }
}

async fn send_ws_encoded_frames<S: SyncSocket>(
    socket: &mut S,
    frames: &[Vec<u8>],
) -> Result<(), axum::Error> {
    for batch in encode_ws_frame_batches(frames).map_err(axum::Error::new)? {
        socket.send(Message::Binary(batch.into())).await?;
    }
    Ok(())
}

/// Send `error` as a client whose `Hello` offered `client_features` reads it:
/// with its reason when it reads one.
async fn send_ws_error<S: SyncSocket>(
    socket: &mut S,
    client_features: jazz::wire::WireFeatures,
    error: WireError,
) {
    if let Ok(frame) = jazz::wire::encode_error_frame_for_client(&error, client_features) {
        let _ = send_ws_encoded_frames(socket, &[frame]).await;
    }
}

async fn close_ws_for_shutdown<S: SyncSocket>(socket: &mut S) {
    let _ = socket
        .send(Message::Close(Some(CloseFrame {
            code: close_code::RESTART,
            reason: "server shutting down".into(),
        })))
        .await;
}

/// What a client is told when its session was not opened. A session this
/// core refuses for who it is or how it connects (unpinned, another
/// identity: [`jazz::db::ErrorCode::Protocol`]) stays refused, so the
/// client must not retry it. One refused for the catalogue's state (a
/// bundle not published or admitted here yet:
/// [`jazz::db::ErrorCode::Schema`]) may open after a publish, and so may
/// anything else.
fn session_open_wire_error(error: &crate::runtime::SessionOpenError) -> WireError {
    use crate::runtime::SessionOpenError;
    match error {
        // The store refused this session as asked: unpinned, pinned to a
        // bundle it never published (a mistyped id, another app's), or to
        // one whose schema it never admitted. A backend publishes its
        // bundle before it opens sessions, so none of these clears by
        // retrying, and the client reports it instead of backing off.
        SessionOpenError::Refused(refusal) => WireError::new(
            WireErrorCode::AuthFailed,
            WireRetry::Never,
            refusal.to_string(),
        ),
        SessionOpenError::Runtime(message) => {
            WireError::new(WireErrorCode::Internal, WireRetry::Later, message.clone())
        }
        SessionOpenError::UpdateRequired | SessionOpenError::NullDefaultsRequired => error
            .update_required()
            .expect("an update refusal names its reason"),
        // Reconnects after a schema change are paced, alike on every host.
        SessionOpenError::Busy(_) => error.retry_later().expect("a busy refusal retries later"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::time::Duration;

    use futures::stream::FuturesUnordered;
    use jazz::db::{
        Db, DbConfig, DbIdentity, PreparedQuery, ReadOpts, SeededRowIdSource, SubscriptionEvent,
        SubscriptionStream, SyncMessage, Transport, WireTransport, WireTransportAdapter,
        WriteHandle,
    };
    use jazz::ids::{NodeUuid, RowAuthor};
    use jazz::protocol_limits::MAX_WIRE_BATCH_FRAMES;
    use jazz::schema::JazzSchema;
    use jazz::tx::DurabilityTier;
    use jazz::wire::decode_frame;
    use jazz::wire::{TransportError, WIRE_PROTOCOL_VERSION};
    use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};

    use crate::middleware::AuthConfig;
    use crate::server::{ServerBuilder, StorageBackend};
    use jazz::tools::public_schema::{
        ColumnType, PolicyExpr, Schema, SchemaBuilder, TablePolicies,
        TableSchema as PublicTableSchema,
    };

    /// A Backend or Admin link carries no account identity: a dead registry
    /// must not wake it (each wake used to resolve at once, a hot loop).
    /// An account link wakes exactly once with `RegistryGone` and fails closed.
    #[tokio::test]
    async fn account_watch_does_not_spin_once_the_registry_is_gone() {
        let registry = crate::server::accounts::AccountRegistryOwner::in_memory_for_test();
        let identity =
            AuthorSubject::reserved(jazz::tools::identity::DEVICE_ACCOUNT_ISSUER, "alice")
                .expect("author");
        let mut unaccounted = AccountWatch::subscribe(None, Some(&registry));
        let mut account = AccountWatch::subscribe(Some(identity), Some(&registry));
        registry.close().expect("close registry");

        assert!(
            tokio::time::timeout(Duration::from_millis(100), unaccounted.wake())
                .await
                .is_err(),
            "a link without an account identity never wakes"
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), account.wake())
                .await
                .expect("an account link wakes when the registry goes"),
            AccountWake::RegistryGone
        );
    }
    use jazz::tools::{AppId, AuthMode};

    const WS_STORM_SIZE: usize = 24;

    fn session_for(identity: AuthorSubject) -> Session {
        let (issuer, subject) = identity.principal_parts();
        let mut session = Session::new(issuer, subject);
        session.account_id = identity.account_id();
        session
    }

    fn issuer_and_subject(identity: AuthorSubject) -> (String, String) {
        identity.principal_parts()
    }
    const WS_SETTLE_DEADLINE: Duration = Duration::from_secs(5);
    const WS_PUMP_DEADLINE: Duration = Duration::from_secs(5);

    #[test]
    fn ws_frame_batch_round_trips_wire_frames() {
        let frames = vec![WireFrame::Hello(WireHello::current(
            WirePeerRole::Client,
            current_wire_features(),
        ))];
        let encoded = frames
            .iter()
            .map(encode_frame)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let batch = postcard::to_allocvec(&encoded).unwrap();

        assert_eq!(decode_ws_frame_batch(&batch).unwrap(), frames);
    }

    #[test]
    fn raw_handshake_frame_consumes_the_complete_carrier() {
        let frame = WireFrame::Hello(WireHello::current(
            WirePeerRole::Client,
            current_wire_features(),
        ));
        let WireFrame::Hello(hello) = &frame else {
            unreachable!()
        };
        let raw = encode_frame(&frame).expect("encode raw handshake frame");
        assert_eq!(&decode_ws_hello(&raw).unwrap(), hello);

        let mut suffixed = raw;
        suffixed.push(0);
        assert_eq!(
            decode_ws_hello(&suffixed).unwrap_err().code,
            WireErrorCode::MalformedFrame,
            "a raw frame plus a suffix must not acquire a second handshake interpretation"
        );
    }

    /// Bob runs a later wire version whose `Hello` body has a different
    /// layout. Alice's server reads only the shared version prefix and answers
    /// with the frozen `UnsupportedProtocolVersion` error Bob can decode,
    /// rather than `MalformedFrame` (SPEC 8 §8.1.1, #2468).
    #[test]
    fn later_wire_version_hello_gets_unsupported_version_not_malformed() {
        let next = WIRE_PROTOCOL_VERSION + 1;
        let mut later_hello = postcard::to_allocvec(&(0u32, next, next)).unwrap();
        // A body this version cannot parse: an unknown role and extra fields.
        later_hello.extend_from_slice(&[0x7f, 0xff, 0xff, 0x03, 0x2a]);
        let batch = postcard::to_allocvec(&vec![later_hello.clone()]).unwrap();

        for bytes in [later_hello, batch] {
            let error = decode_ws_hello(&bytes).unwrap_err();
            assert_eq!(error.code, WireErrorCode::UnsupportedProtocolVersion);
            assert_eq!(error.retry, WireRetry::Never);
        }
    }

    #[test]
    fn ws_peer_identity_requires_canonical_author_subject() {
        let identity =
            AuthorSubject::for_test_bytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]);
        assert_eq!(ws_peer_identity(identity.canonical()).unwrap(), identity);

        assert!(ws_peer_identity("not-hex").is_err());
    }

    #[test]
    fn ws_session_identity_must_match_peer_identity() {
        let peer = AuthorSubject::for_test_bytes([1; 16]);
        let matching = session_for(peer);
        let mismatching = session_for(AuthorSubject::for_test_bytes([2; 16]));
        let external_subject = "better-auth-user";
        let external_peer =
            AuthorSubject::authenticated("https://auth.example", external_subject).unwrap();
        let external_session = Session::new("https://auth.example", external_subject);

        assert!(ws_validate_session_identity(&matching, peer).is_ok());
        assert!(ws_validate_session_identity(&mismatching, peer).is_err());
        assert!(ws_validate_session_identity(&external_session, external_peer).is_ok());
        assert!(ws_validate_session_identity(&external_session, peer).is_err());
        assert!(ws_validate_session_identity(&external_session, AuthorSubject::SYSTEM).is_err());
        let same_subject_other_issuer =
            AuthorSubject::authenticated("https://other-auth.example", external_subject).unwrap();
        assert!(
            ws_validate_session_identity(&external_session, same_subject_other_issuer).is_err(),
            "a shared provider subject must not bridge issuer domains"
        );
        let local_first = Session::new(AuthorSubject::DEVICE_ACCOUNT_ISSUER, "local-user")
            .with_auth_mode(AuthMode::DeviceAccount);
        let local_first_peer =
            AuthorSubject::from_canonical(r#"["urn:jazz:local-first","local-user"]"#).unwrap();
        assert!(ws_validate_session_identity(&local_first, local_first_peer).is_ok());
        let anonymous = Session::new(AuthorSubject::ANONYMOUS_ISSUER, "anonymous-user")
            .with_auth_mode(AuthMode::Anonymous);
        let anonymous_peer =
            AuthorSubject::from_canonical(r#"["urn:jazz:anonymous","anonymous-user"]"#).unwrap();
        assert!(ws_validate_session_identity(&anonymous, anonymous_peer).is_ok());
    }

    #[test]
    fn websocket_session_claims_use_canonical_and_collision_proof_namespaces() {
        let mut session = Session::new("https://issuer.example", "verified-subject").with_claims(
            serde_json::json!({
                "user": "provider-spoof",
                "role": "writer",
                "iss": "spoofed-issuer",
                "sub": "spoofed-subject",
                "issuer": "application-issuer",
                "subject": "application-subject",
                "authMode": "spoofed-mode",
                "score": 7
            }),
        );
        let account = jazz::account_registry::AccountId(uuid::Uuid::from_bytes([0x91; 16]));
        session.account_id = Some(account);
        let claims = session_claims(session).expect("admit websocket claims");

        assert_eq!(
            claims.get("user"),
            Some(&CoreValue::Uuid(
                RowAuthor::from_persisted_subject(
                    AuthorSubject::authenticated("https://issuer.example", "verified-subject")
                        .expect("authenticated author")
                        .with_account(account),
                )
                .expect("admitted row author")
                .account_id()
                .0
            ))
        );
        assert_eq!(
            claims.get("\0claims:user"),
            Some(&CoreValue::String("provider-spoof".to_owned()))
        );
        assert_eq!(
            claims.get("\0claims:role"),
            Some(&CoreValue::String("writer".to_owned()))
        );
        assert_eq!(claims.get("\0claims:score"), Some(&CoreValue::U64(7)));
        assert_eq!(
            claims.get("\0claims:authMode"),
            Some(&CoreValue::String("spoofed-mode".to_owned()))
        );
        assert_eq!(
            claims.get("\0claims:issuer"),
            Some(&CoreValue::String("application-issuer".to_owned()))
        );
        assert_eq!(
            claims.get("\0claims:subject"),
            Some(&CoreValue::String("application-subject".to_owned()))
        );
        assert_eq!(
            claims.get("authMode"),
            Some(&CoreValue::String("external".to_owned()))
        );
        assert_eq!(
            claims.get("\0claims:iss"),
            Some(&CoreValue::String("https://issuer.example".to_owned()))
        );
        assert_eq!(
            claims.get("\0claims:sub"),
            Some(&CoreValue::String("verified-subject".to_owned()))
        );
        for forbidden in [
            "role", "iss", "sub", "issuer", "subject", "user_id", "author",
        ] {
            assert!(
                !claims.contains_key(forbidden),
                "raw alias leaked: {forbidden}"
            );
        }
    }

    #[test]
    fn websocket_limits_match_the_wire_protocol_limit() {
        assert_eq!(WS_MAX_FRAME_BYTES, MAX_WIRE_FRAME_BYTES);
        assert_eq!(WS_MAX_MESSAGE_BYTES, MAX_WIRE_FRAME_BYTES);
    }

    // Cancellation is a task ownership boundary, observable here without a
    // timing-dependent TCP disconnect race.
    #[tokio::test]
    async fn socket_writer_is_cancelled_when_its_owner_is_dropped() {
        let (released_tx, released_rx) = tokio::sync::oneshot::channel::<()>();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let writer = tokio::spawn(async move {
            let _released = released_tx;
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        });
        let guard = SocketWriterGuard(writer.abort_handle());
        started_rx.await.unwrap();
        drop(guard);
        tokio::time::timeout(Duration::from_secs(2), released_rx)
            .await
            .expect("cancelled owner must release its writer resources")
            .unwrap_err();
        assert!(writer.await.unwrap_err().is_cancelled());
    }

    async fn make_ws_test_state() -> Arc<ServerState> {
        ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .with_schema(Schema::new())
            .build()
            .await
            .expect("build websocket test state")
            .state
    }

    fn public_table_policies() -> TablePolicies {
        TablePolicies::new()
            .with_select(PolicyExpr::True)
            .with_insert(PolicyExpr::True)
            .with_update(Some(PolicyExpr::True), PolicyExpr::True)
            .with_delete(PolicyExpr::True)
    }

    fn ws_public_schema_convert() -> JazzSchema {
        let source = SchemaBuilder::new()
            .table(
                PublicTableSchema::builder("todos")
                    .column("title", ColumnType::Text)
                    .column("done", ColumnType::Boolean)
                    .policies(public_table_policies()),
            )
            .build();
        jazz::schema::JazzSchema::new(&source).expect("websocket public schema compiles")
    }

    fn ws_private_docs_schema_convert() -> JazzSchema {
        let source = SchemaBuilder::new()
            .table(
                PublicTableSchema::builder("docs")
                    .column("title", ColumnType::Text)
                    .column("owner", ColumnType::Text)
                    .policies(public_table_policies().with_select(PolicyExpr::eq_session(
                        "owner",
                        vec!["identity".to_owned(), "subject".to_owned()],
                    ))),
            )
            .build();
        jazz::schema::JazzSchema::new(&source)
            .expect("websocket private docs public schema compiles")
    }

    async fn make_ws_convergence_test_state() -> Arc<ServerState> {
        let source = ws_public_schema_convert().public_schema().clone();
        let state = ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .build()
            .await
            .expect("build websocket convergence test state")
            .state;
        publish_source_bundle(&state, &source).await;
        state
    }

    // Internal admission-boundary test: scoped-link selection is made before
    // the server shell opens, so a public WebSocket client can only observe
    // its later feature-negotiated consequence.
    #[tokio::test]
    async fn ws_scope_isolated_request_requires_session_and_preserves_only_that_request() {
        let state = make_ws_test_state().await;
        let identity = AuthorSubject::for_test_bytes([0x72; 16]);
        let (issuer, user_id) = issuer_and_subject(identity);
        let scoped_session = ws_admission(
            WebSocketPrelude {
                peer_identity: identity.canonical().to_owned(),
                bootstrap_catalogue: false,
                requested_link: RequestedWebSocketLink::ScopeIsolatedClientRelay,
                auth: jazz::tools::websocket_prelude_auth::AuthConfig {
                    backend_secret: Some("backend-secret".to_owned()),
                    backend_session: Some(serde_json::json!({
                        "account_id": identity.account_id(),
                        "issuer": issuer,
                        "user_id": user_id,
                        "claims": {},
                        "authMode": "external",
                    })),
                    ..Default::default()
                },
                local_first_audience: None,
                local_first_founding: None,
                bundle: None,
            },
            &HeaderMap::new(),
            &state,
        )
        .await
        .expect("authenticated session scope request");
        assert_eq!(scoped_session.credential, WebSocketCredential::Backend);
        assert_eq!(scoped_session.trust, CommitUnitTrust::Session);
        assert_eq!(
            scoped_session.requested_link,
            RequestedWebSocketLink::ScopeIsolatedClientRelay,
            "a verified session must retain its scope-isolated request for feature negotiation"
        );
        assert!(matches!(
            ws_link_admission(
                &scoped_session,
                jazz::wire::FEATURE_SCOPE_ISOLATED_CLIENT_RELAY,
                73,
            )
            .expect("session plus scope feature selects scoped server admission"),
            ServerLinkAdmission::ScopeIsolatedClientRelay {
                admission_epoch: 73
            }
        ));
        assert!(matches!(
            ws_link_admission(&scoped_session, 0, 73),
            Err(WireError {
                code: WireErrorCode::UnsupportedFeature,
                retry: WireRetry::Never,
                ..
            })
        ));

        let backend_scope_request = ws_admission(
            WebSocketPrelude {
                peer_identity: AuthorSubject::SYSTEM.canonical().to_owned(),
                bootstrap_catalogue: false,
                requested_link: RequestedWebSocketLink::ScopeIsolatedClientRelay,
                auth: jazz::tools::websocket_prelude_auth::AuthConfig {
                    backend_secret: Some("backend-secret".to_owned()),
                    ..Default::default()
                },
                local_first_audience: None,
                local_first_founding: None,
                bundle: None,
            },
            &HeaderMap::new(),
            &state,
        )
        .await
        .expect("backend authentication ignores client-only scope request");
        assert_eq!(
            backend_scope_request.credential,
            WebSocketCredential::Backend
        );
        assert_eq!(
            backend_scope_request.requested_link,
            RequestedWebSocketLink::OrdinarySession,
            "backend credentials must not select scope-isolated client admission"
        );
        assert!(matches!(
            ws_link_admission(
                &backend_scope_request,
                jazz::wire::FEATURE_SCOPE_ISOLATED_CLIENT_RELAY,
                73,
            )
            .expect("normalized backend request selects the ordinary server link"),
            ServerLinkAdmission::OrdinarySession
        ));
    }

    #[tokio::test]
    async fn ws_admin_authority_capability_is_distinct_from_backend_attribution() {
        let state = make_ws_test_state().await;
        let relay = ws_admission(
            WebSocketPrelude {
                peer_identity: AuthorSubject::SYSTEM.canonical().to_owned(),
                bootstrap_catalogue: false,
                requested_link: RequestedWebSocketLink::OrdinarySession,
                auth: jazz::tools::websocket_prelude_auth::AuthConfig {
                    admin_secret: Some("admin-secret".to_owned()),
                    ..Default::default()
                },
                local_first_audience: None,
                local_first_founding: None,
                bundle: None,
            },
            &HeaderMap::new(),
            &state,
        )
        .await
        .expect("admit authenticated delegated client link");
        assert_eq!(relay.credential, WebSocketCredential::Admin);
        assert_eq!(relay.trust, CommitUnitTrust::TrustedAuthority);
        assert_eq!(
            ws_link_admission(&relay, 0, 1).unwrap(),
            ServerLinkAdmission::AuthorityQueryDelegate
        );

        let admin_scope_request = ws_admission(
            WebSocketPrelude {
                peer_identity: AuthorSubject::SYSTEM.canonical().to_owned(),
                bootstrap_catalogue: false,
                requested_link: RequestedWebSocketLink::ScopeIsolatedClientRelay,
                auth: jazz::tools::websocket_prelude_auth::AuthConfig {
                    admin_secret: Some("admin-secret".to_owned()),
                    ..Default::default()
                },
                local_first_audience: None,
                local_first_founding: None,
                bundle: None,
            },
            &HeaderMap::new(),
            &state,
        )
        .await
        .expect("admin authentication ignores the client-only scope request");
        assert_eq!(
            admin_scope_request.requested_link,
            RequestedWebSocketLink::OrdinarySession,
            "admin credentials must not select scope-isolated client admission"
        );

        let backend = ws_admission(
            WebSocketPrelude {
                peer_identity: AuthorSubject::SYSTEM.canonical().to_owned(),
                bootstrap_catalogue: false,
                requested_link: RequestedWebSocketLink::OrdinarySession,
                auth: jazz::tools::websocket_prelude_auth::AuthConfig {
                    backend_secret: Some("backend-secret".to_owned()),
                    ..Default::default()
                },
                local_first_audience: None,
                local_first_founding: None,
                bundle: None,
            },
            &HeaderMap::new(),
            &state,
        )
        .await
        .expect("ordinary backend uses ordinary session admission");
        assert_eq!(backend.trust, CommitUnitTrust::TrustedBackend);
        assert_eq!(
            ws_link_admission(&backend, 0, 1).unwrap(),
            ServerLinkAdmission::OrdinarySession
        );
    }

    #[tokio::test]
    async fn ws_backend_session_must_match_peer_identity() {
        let state = make_ws_test_state().await;
        let authenticated = AuthorSubject::for_test_bytes([0x51; 16]);
        let forged_peer = AuthorSubject::for_test_bytes([0x52; 16]);
        let (issuer, user_id) = issuer_and_subject(authenticated);
        let prelude = WebSocketPrelude {
            peer_identity: forged_peer.canonical().to_owned(),
            bootstrap_catalogue: false,
            requested_link: RequestedWebSocketLink::OrdinarySession,
            auth: jazz::tools::websocket_prelude_auth::AuthConfig {
                backend_secret: Some("backend-secret".to_owned()),
                backend_session: Some(serde_json::json!({
                    "account_id": authenticated.account_id(),
                    "issuer": issuer,
                    "user_id": user_id,
                    "claims": {},
                    "authMode": "external",
                })),
                ..Default::default()
            },
            local_first_audience: None,
            local_first_founding: None,
            bundle: None,
        };

        let error = ws_admission(prelude, &HeaderMap::new(), &state)
            .await
            .expect_err("mismatched authenticated session and peer_identity must be rejected");

        assert!(
            error
                .to_string()
                .contains("peer_identity must match authenticated session author"),
            "unexpected websocket admission error: {error}"
        );
    }

    // Internal admission-boundary test: server-shell policy reads are not yet
    // observable through a public websocket client helper, so this pins
    // the security invariant at the route admission point that feeds
    // ServerRuntimeHandle::open(identity, claims, trust).

    fn pinned_prelude(identity: AuthorSubject, backend_secret: Option<&str>) -> WebSocketPrelude {
        let (issuer, user_id) = issuer_and_subject(identity);
        WebSocketPrelude {
            peer_identity: identity.canonical().to_owned(),
            bootstrap_catalogue: false,
            requested_link: RequestedWebSocketLink::OrdinarySession,
            auth: jazz::tools::websocket_prelude_auth::AuthConfig {
                backend_secret: backend_secret.map(str::to_owned),
                backend_session: Some(serde_json::json!({
                    "account_id": identity.account_id(),
                    "issuer": issuer,
                    "user_id": user_id,
                    "claims": {},
                    "authMode": "external",
                })),
                ..Default::default()
            },
            local_first_audience: None,
            local_first_founding: None,
            bundle: Some("ab".repeat(32)),
        }
    }

    #[tokio::test]
    async fn ws_backend_pins_its_sessions_to_a_bundle() {
        let state = make_ws_test_state().await;
        let identity = AuthorSubject::for_test_bytes([0x62; 16]);
        let admission = ws_admission(
            pinned_prelude(identity, Some("backend-secret")),
            &HeaderMap::new(),
            &state,
        )
        .await
        .expect("a pinned backend session is admitted");
        assert_eq!(admission.trust, CommitUnitTrust::Session);
        assert_eq!(
            admission.bundle,
            Some(jazz::catalogue::BundleId([0xab; 32]))
        );
    }

    #[tokio::test]
    async fn ws_a_workload_vouched_upgrade_may_pin_its_session() {
        use crate::middleware::workload::{BackendAccess, VOUCHED_HEADER, vouched_value};
        let state = make_ws_test_state().await;
        let secrets = state.workload_secrets.as_ref().expect("internal secrets");
        let identity = AuthorSubject::for_test_bytes([0x64; 16]);
        let mut headers = HeaderMap::new();
        headers.insert(
            VOUCHED_HEADER,
            vouched_value(secrets, BackendAccess::Backend)
                .parse()
                .unwrap(),
        );
        // The vouched upgrade stands in for the backend secret.
        let admission = ws_admission(pinned_prelude(identity, None), &headers, &state)
            .await
            .expect("a vouched upgrade pins its session");
        assert_eq!(
            admission.bundle,
            Some(jazz::catalogue::BundleId([0xab; 32]))
        );

        // A vouch the gate did not issue counts for nothing.
        let mut forged = HeaderMap::new();
        forged.insert(VOUCHED_HEADER, "not-the-backend session".parse().unwrap());
        let Err(error) = ws_admission(pinned_prelude(identity, None), &forged, &state).await else {
            panic!("a forged vouch may not pin a session");
        };
        assert!(
            format!("{error:?}").contains("admits only its app's backend"),
            "{error:?}"
        );
    }

    /// A vouched upgrade whose access grants no backend secret (a guest's
    /// socket) may not state a session: it never skips the guest's own
    /// account check, and is never labelled the backend's.
    #[tokio::test]
    async fn ws_a_session_access_vouch_may_not_state_a_session() {
        use crate::middleware::workload::{BackendAccess, VOUCHED_HEADER, vouched_value};
        let state = make_ws_test_state().await;
        let secrets = state.workload_secrets.as_ref().expect("internal secrets");
        let identity = AuthorSubject::for_test_bytes([0x65; 16]);
        let mut headers = HeaderMap::new();
        headers.insert(
            VOUCHED_HEADER,
            vouched_value(secrets, BackendAccess::Session)
                .parse()
                .unwrap(),
        );
        let Err(error) = ws_admission(pinned_prelude(identity, None), &headers, &state).await
        else {
            panic!("a session-access vouch may not state a session");
        };
        assert!(
            format!("{error:?}").contains("Backend secret required"),
            "{error:?}"
        );
    }

    /// A core admits only its app's backend. A client's own proof, a
    /// backend session without the secret, or an external JWT reaches it
    /// only through the backend (`createJazz`), never directly.
    #[tokio::test]
    async fn ws_a_client_connecting_directly_to_the_core_is_refused() {
        let state = ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .with_schema(Schema::new())
            .with_classical_keys(crate::portable::device_account_keys::ClassicalKeys::Accept)
            .build()
            .await
            .expect("build websocket test state")
            .state;
        let seed = [0x71; 32];
        let proof = jazz::tools::identity::mint_jazz_self_signed_token(
            &seed,
            jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
            &state.app_id.to_string(),
            3_600,
        )
        .expect("mint device-account proof");
        let subject = jazz::tools::identity::derive_user_id(&seed).to_string();
        let guest = AuthorSubject::reserved(jazz::tools::identity::DEVICE_ACCOUNT_ISSUER, &subject)
            .expect("device-account author")
            .with_account(jazz::account_registry::device_account_id(
                *state.app_id.uuid(),
                &subject,
            ));
        let prelude = |auth: jazz::tools::websocket_prelude_auth::AuthConfig| WebSocketPrelude {
            peer_identity: guest.canonical().to_owned(),
            bootstrap_catalogue: false,
            requested_link: RequestedWebSocketLink::OrdinarySession,
            auth,
            local_first_audience: None,
            local_first_founding: None,
            bundle: None,
        };
        for auth in [
            jazz::tools::websocket_prelude_auth::AuthConfig {
                jwt_token: Some(proof.clone()),
                ..Default::default()
            },
            jazz::tools::websocket_prelude_auth::AuthConfig {
                backend_session: Some(serde_json::json!({
                    "issuer": "https://issuer.example",
                    "user_id": "alice",
                    "claims": {},
                })),
                ..Default::default()
            },
            jazz::tools::websocket_prelude_auth::AuthConfig::default(),
        ] {
            let Err(error) = ws_admission(prelude(auth), &HeaderMap::new(), &state).await else {
                panic!("a direct client must be refused");
            };
            assert!(
                error.to_string().contains("admits only its app's backend"),
                "{error}"
            );
        }

        // An external JWT is refused even with the backend's secret: the
        // backend verifies its users' tokens itself.
        let external = prelude(jazz::tools::websocket_prelude_auth::AuthConfig {
            jwt_token: Some("eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.c2ln".to_owned()),
            backend_secret: Some("backend-secret".to_owned()),
            ..Default::default()
        });
        let Err(error) = ws_admission(external, &HeaderMap::new(), &state).await else {
            panic!("an external JWT must be refused");
        };
        assert!(
            error.to_string().contains("verifies no external JWTs"),
            "{error}"
        );

        // The same proof, relayed by the backend, admits the guest.
        let relayed = prelude(jazz::tools::websocket_prelude_auth::AuthConfig {
            jwt_token: Some(proof),
            backend_secret: Some("backend-secret".to_owned()),
            ..Default::default()
        });
        let admission = ws_admission(relayed, &HeaderMap::new(), &state)
            .await
            .expect("a relayed guest is admitted");
        assert_eq!(admission.trust, CommitUnitTrust::Session);
    }

    #[tokio::test]
    async fn ws_bundle_pin_without_the_backend_credential_is_refused() {
        let state = make_ws_test_state().await;
        let identity = AuthorSubject::for_test_bytes([0x63; 16]);
        for secret in [None, Some("not-the-secret")] {
            let Err(error) =
                ws_admission(pinned_prelude(identity, secret), &HeaderMap::new(), &state).await
            else {
                panic!("a client may not pick its own bundle");
            };
            let message = format!("{error:?}");
            assert!(
                message.contains("admits only its app's backend")
                    || message.contains("Invalid backend secret"),
                "{message}"
            );
        }
        let mut malformed = pinned_prelude(identity, Some("backend-secret"));
        malformed.bundle = Some("nope".to_owned());
        let Err(error) = ws_admission(malformed, &HeaderMap::new(), &state).await else {
            panic!("a malformed bundle id is refused");
        };
        assert!(format!("{error:?}").contains("invalid permissions bundle id"));
    }

    #[tokio::test]
    async fn ws_backend_session_admits_session_claims_for_policy_reads() {
        let state = make_ws_test_state().await;
        let identity = AuthorSubject::for_test_bytes([0x61; 16]);
        let (issuer, user_id) = issuer_and_subject(identity);
        let prelude = WebSocketPrelude {
            peer_identity: identity.canonical().to_owned(),
            bootstrap_catalogue: false,
            requested_link: RequestedWebSocketLink::OrdinarySession,
            auth: jazz::tools::websocket_prelude_auth::AuthConfig {
                backend_secret: Some("backend-secret".to_owned()),
                backend_session: Some(serde_json::json!({
                    "account_id": identity.account_id(),
                    "issuer": issuer,
                    "user_id": user_id,
                    "claims": {
                        "role": "reader",
                        "teams": ["eng", "ops"],
                        "beta": true,
                        "login_count": 7,
                    },
                    "authMode": "external",
                })),
                ..Default::default()
            },
            local_first_audience: None,
            local_first_founding: None,
            bundle: None,
        };

        let admission = ws_admission(prelude, &HeaderMap::new(), &state)
            .await
            .expect("backend session websocket admission");

        assert_eq!(admission.identity, identity);
        assert_eq!(admission.trust, CommitUnitTrust::Session);
        assert_eq!(
            admission.claims.get("\0claims:role"),
            Some(&CoreValue::String("reader".to_owned()))
        );
        assert_eq!(
            admission.claims.get("\0claims:teams"),
            Some(&CoreValue::Array(vec![
                CoreValue::String("eng".to_owned()),
                CoreValue::String("ops".to_owned()),
            ]))
        );
        assert_eq!(
            admission.claims.get("\0claims:beta"),
            Some(&CoreValue::Bool(true))
        );
        assert_eq!(
            admission.claims.get("\0claims:login_count"),
            Some(&CoreValue::U64(7))
        );
        assert_eq!(
            admission.claims.get("\0claims:sub"),
            Some(&CoreValue::String(user_id.clone()))
        );
        assert!(!admission.claims.contains_key("subject"));
        assert!(!admission.claims.contains_key("user_id"));
        // Auth metadata is derived from the admitted identity, not flattened
        // from caller claims. Arbitrary claims remain in their own namespace.
        assert_eq!(
            admission.claims.get("authMode"),
            Some(&CoreValue::String("external".to_owned()))
        );
        assert_eq!(
            admission.claims.get("user"),
            Some(&CoreValue::Uuid(
                RowAuthor::from_persisted_subject(identity)
                    .expect("admitted row author")
                    .account_id()
                    .0
            ))
        );
        assert!(!admission.claims.contains_key("\0claims:authMode"));
    }

    async fn start_ws_test_server(state: Arc<ServerState>) -> std::net::SocketAddr {
        let app = super::super::create_router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind websocket listener");
        let addr = listener.local_addr().expect("websocket listener addr");
        tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve websocket test app");
        });
        addr
    }

    /// Alice connects to a fresh Core with no published schemas and receives
    /// actionable deployment guidance while retaining the retryable wire error.
    #[tokio::test]
    async fn ws_blank_core_reports_schema_deployment_required() {
        assert_blank_runtime_diagnostic(
            "no schema has been published for this app; start the app's createJazz backend, which publishes its schema, before connecting",
        )
        .await;
    }

    /// Exercise the production WebSocket diagnostic for an unpublished catalogue.
    async fn assert_blank_runtime_diagnostic(expected: &str) {
        let builder = ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory);
        let server = builder.build().await.expect("build blank server");
        let state = server.state;
        let addr = start_ws_test_server(state.clone()).await;
        let (mut alice, _) = connect_async(ws_url(addr, state.app_id))
            .await
            .expect("connect Alice");
        alice
            .send(WsMessage::Binary(ws_prelude(AuthorSubject::SYSTEM).into()))
            .await
            .expect("send Alice prelude");
        alice
            .send(WsMessage::Binary(
                ws_client_hello_batch_with_features(0).into(),
            ))
            .await
            .expect("send Alice hello");
        let response = tokio::time::timeout(Duration::from_secs(5), alice.next())
            .await
            .expect("wait for readiness error")
            .expect("readiness frame")
            .expect("readiness response");
        let frames = decode_ws_message(&response);
        let [WireFrame::Error(error)] = frames.as_slice() else {
            panic!("expected readiness error, got {frames:?}");
        };
        assert_eq!(error.code, WireErrorCode::NotReady);
        assert_eq!(error.retry, WireRetry::Later);
        assert_eq!(error.message, expected);
    }

    fn ws_url(addr: std::net::SocketAddr, app_id: AppId) -> String {
        format!("ws://{addr}/apps/{app_id}/ws")
    }

    fn ws_prelude(identity: AuthorSubject) -> Vec<u8> {
        serde_json::json!({
            "peer_identity": identity.canonical(),
            "auth": {
                "admin_secret": "admin-secret",
            },
        })
        .to_string()
        .into_bytes()
    }

    fn ws_session_prelude(identity: AuthorSubject) -> Vec<u8> {
        let (issuer, user_id) = issuer_and_subject(identity);
        serde_json::json!({
            "peer_identity": identity.canonical().to_owned(),
            "auth": {
                "backend_secret": "backend-secret",
                "backend_session": {
                    "account_id": identity.account_id(),
                    "issuer": issuer,
                    "user_id": user_id,
                    "claims": {},
                    "authMode": "external",
                }
            }
        })
        .to_string()
        .into_bytes()
    }

    fn ws_anonymous_prelude(app_id: AppId, seed: [u8; 32]) -> (AuthorSubject, Vec<u8>) {
        let audience = app_id.to_string();
        let token = jazz::tools::identity::mint_jazz_self_signed_token(
            &seed,
            jazz::tools::identity::ANONYMOUS_ISSUER,
            &audience,
            3600,
        )
        .expect("mint anonymous test token");
        let verified = jazz::tools::identity::verify_jazz_self_signed_proof(&token, &audience)
            .expect("verify anonymous test token");
        let canonical = serde_json::to_string(&(verified.issuer, verified.user_id.as_str()))
            .expect("serialise anonymous author");
        let identity =
            AuthorSubject::from_canonical(&canonical).expect("parse anonymous author subject");
        let prelude = serde_json::json!({
            "peer_identity": identity.canonical(),
            "auth": {
                "jwt_token": token,
            }
        })
        .to_string()
        .into_bytes();
        (identity, prelude)
    }

    fn websocket_prelude_v1_fixture() -> serde_json::Value {
        serde_json::from_str(include_str!(
            "../../../../jazz/fixtures/websocket_prelude_v1.json",
        ))
        .expect("parse websocket prelude fixture")
    }

    fn padded_ws_prelude(identity: AuthorSubject, byte_len: usize) -> String {
        let prefix = format!(
            r##"{{"peer_identity":{},"auth":{{"admin_secret":"admin-secret"}},"future_top_level":""##,
            serde_json::to_string(identity.canonical()).expect("encode identity"),
        );
        let suffix = "\"}";
        assert!(byte_len >= prefix.len() + suffix.len());
        let prelude = format!(
            "{prefix}{}{suffix}",
            "x".repeat(byte_len - prefix.len() - suffix.len())
        );
        assert_eq!(
            prelude.len(),
            byte_len,
            "test prelude must hit the physical boundary"
        );
        prelude
    }

    async fn expect_ws_server_hello(
        ws: &mut tokio_tungstenite::WebSocketStream<impl TestWsIo>,
        features: u64,
    ) {
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(features).into(),
        ))
        .await
        .expect("send client wire hello");
        let response = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("wait for server hello")
            .expect("server response")
            .expect("server websocket result");
        let WsMessage::Binary(response) = response else {
            panic!("expected binary server hello, got {response:?}");
        };
        let frames: Vec<Vec<u8>> =
            postcard::from_bytes(&response).expect("decode server hello batch");
        assert_eq!(frames.len(), 1);
        let server_hello = match decode_frame(&frames[0]).expect("decode server hello") {
            WireFrame::Hello(hello) => hello,
            other => panic!("expected server WireFrame::Hello, got {other:?}"),
        };
        assert_eq!(
            server_hello.features, features,
            "server Hello must retain every negotiated client feature"
        );
    }

    async fn oversized_ws_prelude_never_reaches_admission(message: WsMessage, url: String) {
        let (mut ws, _) = connect_async(url).await.expect("connect websocket");
        // The server may enforce the cap before the oversized send finishes.
        if let Err(error) = ws.send(message).await {
            assert!(
                matches!(
                    &error,
                    tokio_tungstenite::tungstenite::Error::Io(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                        )
                ),
                "unexpected oversized-prelude send error: {error:?}"
            );
        }
        // If the physical cap is accidentally raised, this valid follow-up
        // reaches normal handshake admission and produces a server Hello.
        let _ = ws
            .send(WsMessage::Binary(
                ws_client_hello_batch_with_features(0).into(),
            ))
            .await;
        let response = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("oversized prelude must resolve by close or error");
        let admitted = matches!(
            response,
            Some(Ok(WsMessage::Binary(bytes)))
                if postcard::from_bytes::<Vec<Vec<u8>>>(&bytes)
                    .ok()
                    .and_then(|frames| frames.first().cloned())
                    .and_then(|frame| decode_frame(&frame).ok())
                    .is_some_and(|frame| matches!(frame, WireFrame::Hello(_)))
        );
        assert!(
            !admitted,
            "a prelude larger than the Axum message cap must not reach admission"
        );
    }

    /// #5927 R3b: a refusal whose reason the server knows (the auth check's
    /// typed code, a revoked identity) names it to a client whose `Hello`
    /// offered `FEATURE_TYPED_ERROR_REASON`. Any other client gets the bytes
    /// it always got, and reads the reason from the message as before.
    ///
    /// ```text
    /// auth check ──Expired──► AdmissionError ──► client offered bit:  Error + reason
    ///                                        └─► client did not:      Error (unchanged)
    /// ```
    #[test]
    fn a_refusal_names_its_reason_to_a_client_that_reads_one() {
        use super::super::accounts::AdmissionError;
        use jazz::tools::transport_error::{UnauthenticatedCode, UnauthenticatedResponse};
        use jazz::wire::{
            FEATURE_TYPED_ERROR_REASON, WireErrorReason, decode_frame_with_error_reason,
            encode_error_frame_for_client,
        };
        let unauthenticated = |code| UnauthenticatedResponse {
            error: "unauthenticated",
            code,
            message: "nope".into(),
        };
        let revoked = || AdmissionError::Refused {
            message: "account identity revoked".into(),
            reason: WireErrorReason::Revoked,
        };
        for (refusal, reason) in [
            (
                AdmissionError::from(unauthenticated(UnauthenticatedCode::Expired)),
                WireErrorReason::Expired,
            ),
            (
                AdmissionError::from(unauthenticated(UnauthenticatedCode::Missing)),
                WireErrorReason::Missing,
            ),
            (
                AdmissionError::from(unauthenticated(UnauthenticatedCode::Invalid)),
                WireErrorReason::Invalid,
            ),
            (
                AdmissionError::from(unauthenticated(UnauthenticatedCode::Disabled)),
                WireErrorReason::Disabled,
            ),
            (revoked(), WireErrorReason::Revoked),
        ] {
            let error = refusal.into_wire();
            assert_eq!(error.code, WireErrorCode::AuthFailed);
            assert_eq!(error.reason, Some(reason));
            let named = encode_error_frame_for_client(
                &error,
                current_wire_features() | FEATURE_TYPED_ERROR_REASON,
            )
            .unwrap();
            let WireFrame::Error(read) = decode_frame_with_error_reason(&named).unwrap() else {
                panic!("an error frame")
            };
            assert_eq!(read.reason, Some(reason));
            let unnamed = encode_error_frame_for_client(&error, current_wire_features()).unwrap();
            assert_eq!(
                unnamed,
                encode_frame(&WireFrame::Error(error.clone())).unwrap()
            );
            let WireFrame::Error(read) = decode_frame(&unnamed).unwrap() else {
                panic!("an error frame")
            };
            assert_eq!(read.reason, None);
            assert_eq!(read.message, error.message);
        }
        // The auth check being down is not a refusal and names nothing.
        let unavailable =
            AdmissionError::from(unauthenticated(UnauthenticatedCode::Unavailable)).into_wire();
        assert_eq!(unavailable.code, WireErrorCode::NotReady);
        assert_eq!(unavailable.reason, None);
    }

    fn ws_client_hello_batch_with_features(features: u64) -> Vec<u8> {
        let hello = WireFrame::Hello(WireHello::current(WirePeerRole::Client, features));
        let encoded = vec![encode_frame(&hello).expect("encode client hello")];
        postcard::to_allocvec(&encoded).expect("encode websocket hello batch")
    }

    // Prelude parsing is an internal protocol-boundary test: no Db exists
    // until after this first JSON message has been accepted. The shared corpus
    // also pins both native writers without introducing another serializer.
    #[test]
    fn websocket_prelude_v1_fixture_parses_with_documented_evolution_rules() {
        let fixture = websocket_prelude_v1_fixture();
        for entry in fixture["fixtures"].as_array().expect("fixture entries") {
            let parsed: WebSocketPrelude =
                serde_json::from_str(entry["json"].as_str().expect("fixture JSON"))
                    .expect("writer prelude accepted by server");
            assert_eq!(
                parsed.peer_identity,
                entry["peer_identity"]
                    .as_str()
                    .expect("fixture peer identity"),
            );
            assert_eq!(
                parsed.bootstrap_catalogue,
                entry["bootstrap_catalogue"]
                    .as_bool()
                    .expect("fixture bootstrap flag")
            );
            assert_eq!(
                parsed.requested_link,
                match entry["requested_link"]
                    .as_str()
                    .expect("fixture requested link")
                {
                    "ordinary_session" => RequestedWebSocketLink::OrdinarySession,
                    "scope_isolated_client_relay" => {
                        RequestedWebSocketLink::ScopeIsolatedClientRelay
                    }
                    other => panic!("unsupported fixture requested_link {other}"),
                }
            );
        }

        let peer_identity = serde_json::to_string(AuthorSubject::SYSTEM.canonical())
            .expect("encode fixture peer identity");
        let defaults: WebSocketPrelude = serde_json::from_str(
            &serde_json::json!({
                "peer_identity": AuthorSubject::SYSTEM.canonical(),
                "auth": {
                    "admin_secret": "admin-secret",
                    "future_auth_field": true,
                },
                "future_top_level_field": "ignored",
            })
            .to_string(),
        )
        .expect("unknown top-level and AuthConfig fields remain forward-compatible");
        assert!(!defaults.bootstrap_catalogue);
        assert_eq!(
            defaults.requested_link,
            RequestedWebSocketLink::OrdinarySession
        );
        assert_eq!(defaults.auth.admin_secret.as_deref(), Some("admin-secret"));

        for malformed in [
            "not-json".to_owned(),
            format!(r#"{{"peer_identity":{peer_identity}}}"#),
            format!(r#"{{"peer_identity":{peer_identity},"auth":{{}}}} trailing"#),
        ] {
            assert!(
                serde_json::from_str::<WebSocketPrelude>(&malformed).is_err(),
                "malformed prelude must reject: {malformed}"
            );
        }
        assert!(
            serde_json::from_str::<WebSocketPrelude>(&format!(
                r#"{{"peer_identity":{peer_identity},"auth":{{}},"requested_link":"future_link"}}"#,
            ))
            .is_err(),
            "unknown requested_link is an authority request, not an ignored extension"
        );
    }

    /// A backend that presents the admin secret as its credential and states
    /// backend access gets a backend session whatever its prelude's secret
    /// slot says.
    #[tokio::test]
    async fn websocket_backend_credential_grants_the_stated_access() {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let prelude = serde_json::json!({
            "peer_identity": AuthorSubject::SYSTEM.canonical(),
            "auth": { "backend_secret": "a stand-in" },
        })
        .to_string();
        let mut open = Vec::new();
        for _ in 0..3 {
            let mut request = ws_url(addr, state.app_id).into_client_request().unwrap();
            let headers = request.headers_mut();
            headers.insert("X-Jazz-Backend-Credential", "admin-secret".parse().unwrap());
            headers.insert("X-Jazz-Backend-Access", "backend".parse().unwrap());
            let (mut ws, _) = connect_async(request).await.expect("connect websocket");
            ws.send(WsMessage::Text(prelude.clone().into()))
                .await
                .expect("send prelude");
            expect_ws_server_hello(&mut ws, 0).await;
            open.push(ws);
        }
    }

    /// A socket whose credential states session access gets no secret, even
    /// when its prelude carries the real admin secret.
    #[tokio::test]
    async fn websocket_backend_credential_stating_session_ignores_prelude_secrets() {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let prelude = serde_json::json!({
            "peer_identity": AuthorSubject::SYSTEM.canonical(),
            "auth": { "admin_secret": "admin-secret", "backend_secret": "backend-secret" },
        })
        .to_string();
        let mut request = ws_url(addr, state.app_id).into_client_request().unwrap();
        request
            .headers_mut()
            .insert("X-Jazz-Backend-Credential", "admin-secret".parse().unwrap());
        let (mut ws, _) = connect_async(request).await.expect("connect websocket");
        ws.send(WsMessage::Text(prelude.into()))
            .await
            .expect("send prelude");
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(current_wire_features()).into(),
        ))
        .await
        .expect("send hello");
        let response = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("admission resolves")
            .expect("response")
            .expect("wire response");
        let WsMessage::Binary(bytes) = response else {
            panic!("expected an admission error, got {response:?}")
        };
        let frames: Vec<Vec<u8>> = postcard::from_bytes(&bytes).expect("frame batch");
        assert!(matches!(
            decode_frame(&frames[0]).expect("error frame"),
            WireFrame::Error(WireError {
                code: WireErrorCode::AuthFailed,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn websocket_prelude_v1_fixture_writers_reach_server_handshake() {
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        for entry in websocket_prelude_v1_fixture()["fixtures"]
            .as_array()
            .expect("fixture entries")
        {
            let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
                .await
                .expect("connect websocket");
            let mut json = entry["json"].as_str().expect("fixture JSON").to_owned();
            // The backend pins every session it states to its bundle.
            let mut parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
            if !parsed["auth"]["backend_session"].is_null() {
                parsed["bundle"] = serde_json::json!(current_bundle(addr, &state).await);
                json = parsed.to_string();
            }
            let message = if entry["writer"] == "typescript-native-runtime" {
                WsMessage::Text(json.into())
            } else {
                WsMessage::Binary(json.into_bytes().into())
            };
            ws.send(message).await.expect("send writer prelude");
            let features = if entry["requested_link"] == "scope_isolated_client_relay" {
                jazz::wire::FEATURE_SCOPE_ISOLATED_CLIENT_RELAY
            } else {
                0
            };
            expect_ws_server_hello(&mut ws, features).await;
        }
    }

    /// A browser cannot see WebSocket pings, so a client that asks for it
    /// gets a heartbeat it can see; its frame is the one byte the TypeScript
    /// carrier drops before the runtime (`WIRE_FRAME_HEARTBEAT`).
    #[test]
    fn keepalive_sends_a_heartbeat_only_to_a_client_that_asked() {
        let [Message::Ping(_)] = keepalive_beat(false).as_slice() else {
            panic!("a client without the feature gets only the ping");
        };
        let beat = keepalive_beat(true);
        let [Message::Ping(_), Message::Binary(batch)] = beat.as_slice() else {
            panic!("a heartbeat client gets the ping and one batch");
        };
        let frames = decode_ws_frame_batch(batch).expect("a frame batch");
        assert_eq!(frames, vec![WireFrame::Heartbeat]);
    }

    #[tokio::test]
    async fn websocket_negotiates_the_heartbeat_a_browser_asks_for() {
        assert_eq!(encode_frame(&WireFrame::Heartbeat).unwrap(), vec![7]);
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let entry = websocket_prelude_v1_fixture()["fixtures"]
            .as_array()
            .expect("fixture entries")
            .iter()
            .find(|entry| entry["name"] == "typescript_admin_default_link")
            .expect("the TypeScript default-link fixture")
            .clone();
        let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
            .await
            .expect("connect websocket");
        ws.send(WsMessage::Text(
            entry["json"].as_str().unwrap().to_owned().into(),
        ))
        .await
        .expect("send prelude");
        expect_ws_server_hello(&mut ws, jazz::wire::FEATURE_HEARTBEAT).await;
    }

    #[tokio::test]
    async fn websocket_scope_isolated_prelude_requires_negotiated_scope_feature() {
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let fixture = websocket_prelude_v1_fixture();
        let scope_fixture = fixture["fixtures"]
            .as_array()
            .expect("fixture entries")
            .iter()
            .find(|entry| entry["name"] == "typescript_scope_isolated_session")
            .expect("scope-isolated TypeScript fixture");
        let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
            .await
            .expect("connect websocket");
        ws.send(WsMessage::Text(
            scope_fixture["json"]
                .as_str()
                .expect("scope fixture JSON")
                .to_owned()
                .into(),
        ))
        .await
        .expect("send scope-isolated prelude");
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(0).into(),
        ))
        .await
        .expect("send client hello without scope feature");
        let response = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("server must reject unnegotiated scope request")
            .expect("server rejection frame")
            .expect("server websocket result");
        let WsMessage::Binary(response) = response else {
            panic!("expected structured wire error, got {response:?}");
        };
        let frames: Vec<Vec<u8>> = postcard::from_bytes(&response).expect("decode error batch");
        assert_eq!(frames.len(), 1);
        assert!(matches!(
            decode_frame(&frames[0]).expect("decode error frame"),
            WireFrame::Error(WireError {
                code: WireErrorCode::UnsupportedFeature,
                retry: WireRetry::Never,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn websocket_prelude_message_cap_admits_exact_and_rejects_oversize_text_and_binary() {
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let identity = AuthorSubject::SYSTEM;
        let exact = padded_ws_prelude(identity, WS_MAX_MESSAGE_BYTES);

        for message in [
            WsMessage::Text(exact.clone().into()),
            WsMessage::Binary(exact.clone().into_bytes().into()),
        ] {
            let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
                .await
                .expect("connect websocket");
            ws.send(message).await.expect("send exact-cap prelude");
            expect_ws_server_hello(&mut ws, 0).await;
        }

        let oversized = padded_ws_prelude(identity, WS_MAX_MESSAGE_BYTES + 1);
        oversized_ws_prelude_never_reaches_admission(
            WsMessage::Text(oversized.clone().into()),
            ws_url(addr, state.app_id),
        )
        .await;
        oversized_ws_prelude_never_reaches_admission(
            WsMessage::Binary(oversized.into_bytes().into()),
            ws_url(addr, state.app_id),
        )
        .await;
    }

    #[tokio::test]
    async fn websocket_accepts_batches_between_legacy_and_wire_caps() {
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let identity = AuthorSubject::for_test_bytes([0x7a; 16]);
        let features = 0;
        let mut ws = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            ws_prelude(identity),
            features,
        )
        .await;
        // Leading parts of one split sync message (part marker 0xFF): the
        // owner buffers them and waits for the rest, so the link stays open
        // whenever the owner gets to the batch. Each part is well under the
        // frame limit and all of them under the untrusted message ceiling;
        // only the batch as a whole is above the legacy 1 MiB cap.
        let part_len = 64 * 1024;
        let encoded = (0..24)
            .map(|_| {
                let mut frame = vec![0xFF_u8];
                frame.resize(part_len + 1, 0x42);
                frame
            })
            .collect::<Vec<_>>();
        let batch = postcard::to_allocvec(&encoded).expect("encode large websocket batch");
        assert!(batch.len() > 1 << 20);
        assert!(batch.len() <= MAX_WIRE_FRAME_BYTES);

        ws.send(WsMessage::Binary(batch.into()))
            .await
            .expect("send protocol-sized websocket batch");
        let ping = vec![0x51, 0x52, 0x53];
        ws.send(WsMessage::Ping(ping.clone().into()))
            .await
            .expect("ping after protocol-sized batch");
        let pong = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match ws.next().await {
                    Some(Ok(WsMessage::Pong(payload))) => break payload,
                    Some(Ok(WsMessage::Close(frame))) => {
                        panic!("websocket closed after protocol-sized batch: {frame:?}")
                    }
                    Some(Err(error)) => {
                        panic!("websocket failed after protocol-sized batch: {error}")
                    }
                    Some(Ok(_)) => {}
                    None => panic!("websocket ended after protocol-sized batch"),
                }
            }
        })
        .await
        .expect("wait for pong after protocol-sized batch");
        assert_eq!(pong.as_ref(), ping.as_slice());
    }

    #[tokio::test]
    async fn malformed_sync_frame_ends_the_link_without_asking_for_a_retry() {
        // Resending the same bytes after a reconnect fails the same way, so a
        // retryable error would turn one bad frame into a reconnect loop.
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let mut ws =
            open_negotiated_ws(addr, &state, AuthorSubject::for_test_bytes([0x7b; 16])).await;
        // 0x7f is no sync message's tag (0xff would begin a split
        // message's leading part, which waits for the rest).
        ws.send(WsMessage::Binary(ws_frame_batch(&[vec![0x7f; 8]]).into()))
            .await
            .expect("send malformed sync frame");
        let error = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let message = ws
                    .next()
                    .await
                    .expect("websocket ended before an error frame")
                    .expect("websocket result");
                for frame in decode_ws_message(&message) {
                    if let WireFrame::Error(error) = frame {
                        return error;
                    }
                }
            }
        })
        .await
        .expect("wait for the error frame");
        assert_eq!(error.code, WireErrorCode::MalformedFrame);
        assert_eq!(error.retry, WireRetry::Never);
        assert!(!error.asks_reconnect_later(), "{error:?}");
    }

    /// An untrusted peer's split message may grow only to its session
    /// budget (`MAX_UNTRUSTED_MESSAGE_BYTES`), end to end: the part that
    /// takes it past 8 MiB ends the link with a typed error that does not
    /// ask for a retry, before the peer has sent the rest.
    #[tokio::test]
    async fn an_untrusted_split_message_over_its_budget_ends_the_link() {
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        // A backend session: served under its identity's policies, so
        // untrusted (an admin link is served as the trusted system link).
        let mut ws =
            open_negotiated_ws_session(addr, &state, AuthorSubject::for_test_bytes([0x7c; 16]))
                .await;
        // Leading parts (0xff) of about 2 MiB each: the fifth takes the
        // joined bytes past 8 MiB, the last never goes.
        let part = {
            let mut part = vec![0x42; MAX_WIRE_FRAME_BYTES - 128];
            part[0] = 0xff;
            part
        };
        let parts = jazz::protocol_limits::MAX_UNTRUSTED_MESSAGE_BYTES / (part.len() - 1) + 1;
        assert_eq!(parts, 5);
        for _ in 0..parts {
            ws.send(WsMessage::Binary(
                ws_frame_batch(std::slice::from_ref(&part)).into(),
            ))
            .await
            .expect("send a leading part");
        }
        let error = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let message = ws
                    .next()
                    .await
                    .expect("websocket ended before an error frame")
                    .expect("websocket result");
                for frame in decode_ws_message(&message) {
                    if let WireFrame::Error(error) = frame {
                        return error;
                    }
                }
            }
        })
        .await
        .expect("wait for the error frame");
        assert_eq!(error.code, WireErrorCode::MalformedFrame, "{error:?}");
        assert_eq!(error.retry, WireRetry::Never);
        assert!(
            error.message.contains("beyond the message ceiling"),
            "{error:?}"
        );

        // A trusted link's split message may grow to the logical ceiling:
        // the same parts leave it waiting for the rest, still open.
        let mut trusted = open_negotiated_ws(addr, &state, AuthorSubject::SYSTEM).await;
        for _ in 0..parts {
            trusted
                .send(WsMessage::Binary(
                    ws_frame_batch(std::slice::from_ref(&part)).into(),
                ))
                .await
                .expect("send a leading part");
        }
        let ping = vec![0x61, 0x62];
        trusted
            .send(WsMessage::Ping(ping.clone().into()))
            .await
            .expect("ping after the parts");
        let pong = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match trusted.next().await {
                    Some(Ok(WsMessage::Pong(payload))) => break payload,
                    Some(Ok(message)) => {
                        for frame in decode_ws_message(&message) {
                            assert!(
                                !matches!(frame, WireFrame::Error(_)),
                                "the trusted link was refused: {frame:?}"
                            );
                        }
                    }
                    other => panic!("the trusted link ended: {other:?}"),
                }
            }
        })
        .await
        .expect("wait for pong");
        assert_eq!(pong.as_ref(), ping.as_slice());
    }

    #[test]
    fn websocket_frame_batches_split_near_cap_frames() {
        let frame = vec![0x42; MAX_WIRE_FRAME_BYTES - 32];
        let batches =
            encode_ws_frame_batches(&[frame.clone(), frame]).expect("encode bounded batches");

        assert_eq!(batches.len(), 2);
        for batch in batches {
            assert!(batch.len() <= MAX_WIRE_FRAME_BYTES);
            let decoded = decode_ws_encoded_frame_batch(&batch).expect("decode bounded batch");
            assert_eq!(decoded.len(), 1);
        }
    }

    #[test]
    fn websocket_frame_batches_split_at_protocol_frame_count_cap() {
        let frames = vec![vec![0x42]; MAX_WIRE_BATCH_FRAMES + 1];
        let batches = encode_ws_frame_batches(&frames).expect("split bounded frame count");

        assert_eq!(batches.len(), 2);
        assert_eq!(
            decode_ws_encoded_frame_batch(&batches[0])
                .expect("decode first bounded batch")
                .len(),
            MAX_WIRE_BATCH_FRAMES
        );
        assert_eq!(
            decode_ws_encoded_frame_batch(&batches[1])
                .expect("decode remaining bounded batch")
                .len(),
            1
        );
    }

    #[test]
    fn websocket_frame_batches_never_emit_a_carrier_over_the_physical_cap() {
        let largest_singleton = vec![0x42; MAX_WIRE_FRAME_BYTES - 4];
        let batches = encode_ws_frame_batches(std::slice::from_ref(&largest_singleton))
            .expect("largest singleton carrier fits exactly");
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].len(), MAX_WIRE_FRAME_BYTES);
        assert_eq!(
            decode_ws_encoded_frame_batch(&batches[0]).expect("decode exact carrier"),
            vec![largest_singleton],
        );

        let raw_limit = vec![0x42; MAX_WIRE_FRAME_BYTES];
        assert!(
            encode_ws_frame_batches(std::slice::from_ref(&raw_limit)).is_err(),
            "raw limit frame alone cannot fit its carrier prefixes"
        );
        assert!(
            encode_ws_frame_batches(&[vec![0x11], raw_limit]).is_err(),
            "flushing an earlier frame must still validate the oversized singleton"
        );
    }

    #[test]
    fn websocket_frame_batch_decoder_rejects_empty_and_count_floods() {
        let empty = postcard::to_allocvec(&Vec::<Vec<u8>>::new()).expect("encode empty batch");
        assert!(decode_ws_encoded_frame_batch(&empty).is_err());

        let flood = postcard::to_allocvec(&vec![Vec::<u8>::new(); MAX_WIRE_BATCH_FRAMES + 1])
            .expect("encode count flood below physical byte cap");
        assert!(flood.len() <= MAX_WIRE_FRAME_BYTES);
        assert!(decode_ws_encoded_frame_batch(&flood).is_err());
    }

    #[test]
    fn websocket_frame_batch_decoder_consumes_the_complete_carrier() {
        let valid = [0x01, 0x01, 0x42];
        assert_eq!(
            postcard::to_allocvec(&vec![vec![0x42_u8]]).expect("encode valid batch"),
            valid,
            "frozen WebSocket batch corpus must remain canonical"
        );
        assert_eq!(
            decode_ws_encoded_frame_batch(&valid).expect("decode complete valid batch"),
            vec![vec![0x42]]
        );

        let mut suffixed = valid.to_vec();
        suffixed.push(0x00);
        assert!(
            decode_ws_encoded_frame_batch(&suffixed).is_err(),
            "a valid batch plus a suffix must not acquire a second interpretation"
        );
    }

    #[test]
    fn websocket_frame_batches_reject_oversized_single_frame() {
        let error = encode_ws_frame_batches(&[vec![0; MAX_WIRE_FRAME_BYTES + 1]])
            .expect_err("oversized frame should not be batched");

        assert!(matches!(error, postcard::Error::SerializeBufferFull));
    }

    async fn open_negotiated_ws(
        addr: std::net::SocketAddr,
        state: &Arc<ServerState>,
        identity: AuthorSubject,
    ) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>
    {
        open_negotiated_ws_with_prelude(addr, state, ws_prelude(identity)).await
    }

    async fn open_negotiated_ws_session(
        addr: std::net::SocketAddr,
        state: &Arc<ServerState>,
        identity: AuthorSubject,
    ) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>
    {
        let bundle = current_bundle(addr, state).await;
        open_negotiated_ws_with_prelude(addr, state, ws_pinned_session_prelude(identity, &bundle))
            .await
    }

    /// Publish `source` with its own policies as a bundle, as createJazz
    /// does on boot (`/bundles`, activating nothing); its hex id.
    async fn publish_source_bundle(state: &Arc<ServerState>, source: &Schema) -> String {
        use crate::server::deployment::{DeployRequest, DeploySchema, deploy_body};
        let mut structural = source.clone();
        for table in structural.values_mut() {
            table.policies = TablePolicies::default();
        }
        let hash = jazz::tools::public_schema::SchemaHash::compute(&structural).to_string();
        let permissions = source
            .iter()
            .map(|(name, table)| (*name, table.policies.clone()))
            .collect();
        let response = deploy_body(
            state.clone(),
            DeployRequest {
                target_schema_hash: hash.clone(),
                schemas: vec![DeploySchema {
                    hash,
                    schema: structural,
                }],
                migrations: Vec::new(),
                permissions,
                allow_dropping_history: false,
            }
            .into(),
        )
        .await
        .unwrap_or_else(|error| panic!("publish bundle: {}", error.body));
        response.bundle
    }

    /// The bundle the store published last, which the backend pins its
    /// sessions to (an empty schema's, when none was): every policy
    /// session a core serves is pinned to one.
    async fn current_bundle(_addr: std::net::SocketAddr, state: &Arc<ServerState>) -> String {
        let latest = match state.runtime() {
            Some(runtime) => runtime
                .catalogue()
                .await
                .expect("catalogue rows")
                .bundles
                .into_iter()
                .max_by_key(|bundle| bundle.published_at)
                .map(|bundle| bundle.id.to_hex()),
            None => None,
        };
        if let Some(bundle) = latest {
            return bundle;
        }
        publish_source_bundle(state, &Schema::new()).await
    }

    /// A backend session prelude for `identity`, pinned to `bundle`.
    fn ws_pinned_session_prelude(identity: AuthorSubject, bundle: &str) -> Vec<u8> {
        let mut prelude: serde_json::Value =
            serde_json::from_slice(&ws_session_prelude(identity)).unwrap();
        prelude["bundle"] = serde_json::json!(bundle);
        prelude.to_string().into_bytes()
    }

    async fn open_negotiated_ws_with_prelude(
        addr: std::net::SocketAddr,
        state: &Arc<ServerState>,
        prelude: Vec<u8>,
    ) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>
    {
        open_negotiated_ws_with_prelude_and_features(addr, state, prelude, 0).await
    }

    async fn open_negotiated_ws_with_prelude_and_features(
        addr: std::net::SocketAddr,
        state: &Arc<ServerState>,
        prelude: Vec<u8>,
        features: u64,
    ) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>
    {
        let (ws, _) = connect_async(ws_url(addr, state.app_id))
            .await
            .expect("connect websocket");
        negotiate_ws(ws, prelude, features).await
    }

    /// Any IO a test client's WebSocket runs over: TCP, or an in-memory pipe.
    trait TestWsIo: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin {}
    impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin> TestWsIo for T {}

    /// Send the prelude and the client Hello, and take the server's Hello.
    async fn negotiate_ws<S: TestWsIo>(
        mut ws: tokio_tungstenite::WebSocketStream<S>,
        prelude: Vec<u8>,
        features: u64,
    ) -> tokio_tungstenite::WebSocketStream<S> {
        ws.send(WsMessage::Binary(prelude.into()))
            .await
            .expect("send websocket prelude");
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(features).into(),
        ))
        .await
        .expect("send websocket hello");

        let response = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("wait for server hello")
            .expect("websocket frame")
            .expect("websocket result");
        let WsMessage::Binary(response) = response else {
            panic!("expected server hello, got {response:?}");
        };
        let frames: Vec<Vec<u8>> =
            postcard::from_bytes(&response).expect("decode websocket response batch");
        assert_eq!(frames.len(), 1);
        let frame = decode_frame(&frames[0]).expect("decode server hello");
        let WireFrame::Hello(server_hello) = frame else {
            panic!("expected server hello, got {frame:?}");
        };
        assert_eq!(server_hello.role, WirePeerRole::Core);
        assert!(
            server_hello.authority.is_some(),
            "an admitted server must bind its own downstream authority endpoint"
        );
        ws
    }

    fn decode_ws_message(msg: &WsMessage) -> Vec<WireFrame> {
        let WsMessage::Binary(bytes) = msg else {
            return Vec::new();
        };
        let encoded: Vec<Vec<u8>> =
            postcard::from_bytes(bytes).expect("decode websocket frame batch");
        encoded
            .iter()
            .map(|frame| decode_frame(frame).expect("decode wire frame"))
            .collect()
    }

    #[derive(Clone, Default)]
    struct TestWireTransport {
        queues: Rc<RefCell<TestWireQueues>>,
    }

    #[derive(Default)]
    struct TestWireQueues {
        inbound: VecDeque<Vec<u8>>,
        outbound: VecDeque<Vec<u8>>,
    }

    impl TestWireTransport {
        fn push_inbound(&self, frames: impl IntoIterator<Item = Vec<u8>>) {
            self.queues.borrow_mut().inbound.extend(frames);
        }

        fn take_outbound(&self) -> Vec<Vec<u8>> {
            self.queues.borrow_mut().outbound.drain(..).collect()
        }
    }

    impl WireTransport for TestWireTransport {
        fn send_frame(&mut self, frame: Vec<u8>) -> Result<(), TransportError> {
            self.queues.borrow_mut().outbound.push_back(frame);
            Ok(())
        }

        fn try_recv_frame(&mut self) -> Option<Vec<u8>> {
            self.queues.borrow_mut().inbound.pop_front()
        }
    }

    // Observe semantic messages after the real wire adapter has decoded
    // them; never infer message boundaries from a WebSocket batch.
    struct ObservedTransport {
        adapter: WireTransportAdapter<TestWireTransport>,
        received: Rc<RefCell<Vec<SyncMessage>>>,
    }

    impl Transport for ObservedTransport {
        fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
            self.adapter.send(message)
        }
        fn try_recv(&mut self) -> Option<SyncMessage> {
            let message = self.adapter.try_recv()?;
            self.received.borrow_mut().push(message.clone());
            Some(message)
        }
        fn take_failure(&mut self) -> Option<TransportError> {
            self.adapter.take_failure()
        }
    }

    /// A remote subscription held open by a test; it is covered once the
    /// server has settled its opening.
    struct QueryAttachment {
        stream: RefCell<SubscriptionStream>,
        settled: std::cell::Cell<bool>,
    }

    struct TestClient {
        db: Db,
        transport: TestWireTransport,
        received: Rc<RefCell<Vec<SyncMessage>>>,
    }

    impl TestClient {
        async fn new(schema: JazzSchema, node_seed: u8, row_seed: u64) -> Self {
            Self::new_with_identity(
                schema,
                node_seed,
                row_seed,
                AuthorSubject::for_test_bytes([node_seed; 16]),
            )
            .await
        }

        async fn new_with_identity(
            schema: JazzSchema,
            node_seed: u8,
            row_seed: u64,
            author: AuthorSubject,
        ) -> Self {
            Self::open(
                DbConfig::new(
                    schema,
                    DbIdentity {
                        node: NodeUuid::from_bytes([node_seed; 16]),
                        author,
                    },
                )
                .with_id_source(SeededRowIdSource::new(row_seed)),
            )
            .await
        }

        async fn open(config: DbConfig) -> Self {
            let db = Db::open(config).await.expect("open client db");
            let transport = TestWireTransport::default();
            let received = Rc::new(RefCell::new(Vec::new()));
            db.connect_upstream(Box::new(ObservedTransport {
                received: Rc::clone(&received),
                adapter: WireTransportAdapter::current(transport.clone()),
            }))
            .await;
            Self {
                db,
                transport,
                received,
            }
        }

        fn write_todo(&self, title: &str) -> WriteHandle {
            jazz::db::block_on(self.db.insert(
                "todos",
                BTreeMap::from([
                    ("title".to_owned(), CoreValue::String(title.to_owned())),
                    ("done".to_owned(), CoreValue::Bool(false)),
                ]),
                Default::default(),
            ))
            .expect("insert client row")
        }

        fn insert_todo(&self, title: &str) -> jazz::ids::RowUuid {
            self.write_todo(title).row_uuid()
        }

        fn write_todo_tx_id(&self, title: &str) -> u64 {
            self.write_todo(title).mergeable_tx_id()
        }

        fn insert_private_doc(&self, title: &str, owner: AuthorSubject) -> jazz::ids::RowUuid {
            let (_, owner) = issuer_and_subject(owner);
            jazz::db::block_on(self.db.insert(
                "docs",
                BTreeMap::from([
                    ("title".to_owned(), CoreValue::String(title.to_owned())),
                    ("owner".to_owned(), CoreValue::String(owner)),
                ]),
                Default::default(),
            ))
            .expect("insert client doc")
            .row_uuid()
        }

        fn tick_take(&self) -> Vec<Vec<u8>> {
            jazz::db::block_on(self.db.tick()).expect("tick client db");
            self.transport.take_outbound()
        }

        fn receive_tick_take(&self, frames: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
            self.transport.push_inbound(frames);
            self.tick_take()
        }

        fn attach_todos_query(&self) -> (PreparedQuery, QueryAttachment) {
            self.attach_table_query("todos")
        }

        fn attach_table_query(&self, table: &str) -> (PreparedQuery, QueryAttachment) {
            let query = self
                .db
                .prepare_query(&self.db.table(table))
                .expect("prepare table query");
            let stream = jazz::db::block_on(
                self.db
                    .subscribe(&query, ReadOpts::for_read_tier(jazz::db::ReadTier::Remote)),
            )
            .expect("remote subscription should be supported");
            (
                query,
                QueryAttachment {
                    stream: RefCell::new(stream),
                    settled: std::cell::Cell::new(false),
                },
            )
        }

        fn remote_attachment_is_covered(&self, attachment: &QueryAttachment) -> bool {
            let mut stream = attachment.stream.borrow_mut();
            while let Some(event) = stream.try_next_event() {
                if let SubscriptionEvent::Delta { settled: true, .. } = event {
                    attachment.settled.set(true);
                }
            }
            attachment.settled.get()
        }

        fn detach_query(&self, attachment: QueryAttachment) {
            drop(attachment);
        }

        /// Whether the transaction has a final fate from the server yet.
        fn write_fate(&self, write: &WriteHandle) -> Option<Result<(), jazz::db::Error>> {
            let wait = self
                .db
                .wait_for_transaction(write.mergeable_tx_id(), DurabilityTier::Global);
            let mut wait = std::pin::pin!(wait);
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            match wait.as_mut().poll(&mut context) {
                std::task::Poll::Ready(result) => Some(result.map(|_| ())),
                std::task::Poll::Pending => None,
            }
        }

        async fn remote_todo_titles(&self, query: &PreparedQuery) -> Vec<String> {
            self.remote_titles(query).await
        }

        async fn remote_titles(&self, query: &PreparedQuery) -> Vec<String> {
            self.db
                .all(query, ReadOpts::default())
                .await
                .expect("read synced rows")
                .into_iter()
                .filter_map(|row| match row.cell("title") {
                    Some(CoreValue::String(title)) => Some(title),
                    _ => None,
                })
                .collect()
        }
    }

    fn ws_frame_batch(frames: &[Vec<u8>]) -> Vec<u8> {
        postcard::to_allocvec(frames).expect("encode websocket frame batch")
    }

    async fn try_receive_ws_encoded_frames(
        ws: &mut tokio_tungstenite::WebSocketStream<impl TestWsIo>,
    ) -> Vec<Vec<u8>> {
        let Ok(message) = tokio::time::timeout(Duration::from_millis(25), ws.next()).await else {
            return Vec::new();
        };
        let Some(Ok(WsMessage::Binary(bytes))) = message else {
            return Vec::new();
        };
        postcard::from_bytes(&bytes).unwrap_or_default()
    }

    /// Unlike the transport pump's optional poll, wait for a reply the server
    /// owes, using the route test's normal bounded-settlement deadline.
    async fn receive_required_ws_encoded_frames(
        ws: &mut tokio_tungstenite::WebSocketStream<impl TestWsIo>,
    ) -> Vec<Vec<u8>> {
        let message = tokio::time::timeout(WS_PUMP_DEADLINE, ws.next())
            .await
            .expect("server must answer initial websocket query setup before the deadline")
            .expect("server must keep the websocket open during initial query setup")
            .expect("server must send a valid initial websocket query setup response");
        let WsMessage::Binary(bytes) = message else {
            panic!("server must answer initial websocket query setup with binary wire frames");
        };
        postcard::from_bytes(&bytes).expect(
            "server must encode the initial websocket query setup response as a frame batch",
        )
    }

    async fn pump_core_websocket_transport_once(
        client: &TestClient,
        ws: &mut tokio_tungstenite::WebSocketStream<impl TestWsIo>,
    ) -> (usize, usize) {
        pump_core_websocket_transport_once_with_first_receive(client, ws, true).await
    }

    async fn pump_core_websocket_transport_once_with_first_receive(
        client: &TestClient,
        ws: &mut tokio_tungstenite::WebSocketStream<impl TestWsIo>,
        receive_after_client_send: bool,
    ) -> (usize, usize) {
        let mut outbound = client.tick_take();
        let mut sent = 0;
        let mut received = 0;
        let mut rounds = 0;
        while !outbound.is_empty() {
            rounds += 1;
            assert!(
                rounds <= 8,
                "client kept producing follow-up websocket frames"
            );
            ws.send(WsMessage::Binary(ws_frame_batch(&outbound).into()))
                .await
                .expect("send client frames");
            sent += outbound.len();
            let inbound = if receive_after_client_send {
                try_receive_ws_encoded_frames(ws).await
            } else {
                Vec::new()
            };
            if inbound.is_empty() {
                outbound = client.tick_take();
            } else {
                received += inbound.len();
                outbound = client.receive_tick_take(inbound);
            }
        }
        // A server response may miss the short receive window immediately
        // following the client frame. Keep an idle pump bidirectional: without
        // this read, later pump calls with no client work would never observe
        // that already-queued response.
        if sent == 0 {
            received += receive_core_websocket_transport_push_once(client, ws).await;
        }
        (sent, received)
    }

    async fn settle_ws_write(
        client: &TestClient,
        ws: &mut tokio_tungstenite::WebSocketStream<impl TestWsIo>,
        write: &WriteHandle,
    ) -> Option<Result<(), jazz::db::Error>> {
        let start = tokio::time::Instant::now();
        loop {
            let _ = pump_core_websocket_transport_once(client, ws).await;
            let fate = client.write_fate(write);
            if fate.is_some() || start.elapsed() >= WS_SETTLE_DEADLINE {
                return fate;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn receive_core_websocket_transport_push_once(
        client: &TestClient,
        ws: &mut tokio_tungstenite::WebSocketStream<impl TestWsIo>,
    ) -> usize {
        let inbound = try_receive_ws_encoded_frames(ws).await;
        if inbound.is_empty() {
            return 0;
        }
        let mut received = inbound.len();
        let mut outbound = client.receive_tick_take(inbound);
        let mut rounds = 0;
        while !outbound.is_empty() {
            rounds += 1;
            assert!(
                rounds <= 8,
                "client kept producing pushed follow-up websocket frames"
            );
            ws.send(WsMessage::Binary(ws_frame_batch(&outbound).into()))
                .await
                .expect("send client push follow-up frames");
            let inbound = try_receive_ws_encoded_frames(ws).await;
            if inbound.is_empty() {
                outbound = client.tick_take();
            } else {
                received += inbound.len();
                outbound = client.receive_tick_take(inbound);
            }
        }
        received
    }

    /// Complete the protocol's catalogue/session setup before a route test
    /// attributes a later response to its own operation. A newly admitted
    /// session may first receive the authority catalogue, so treating that
    /// setup traffic as an operation response makes ordering tests test the
    /// handshake race rather than the stated route boundary.
    async fn settle_ws_todos_query(
        client: &TestClient,
        ws: &mut tokio_tungstenite::WebSocketStream<impl TestWsIo>,
    ) -> (PreparedQuery, QueryAttachment) {
        let (query, attachment) = client.attach_todos_query();
        let initial_outbound = client.tick_take();
        assert!(
            !initial_outbound.is_empty(),
            "query setup must send its initial wire frames"
        );
        ws.send(WsMessage::Binary(ws_frame_batch(&initial_outbound).into()))
            .await
            .expect("send initial websocket query setup");
        let deadline = tokio::time::Instant::now() + WS_PUMP_DEADLINE;
        while !client.remote_attachment_is_covered(&attachment)
            && tokio::time::Instant::now() < deadline
        {
            let _ = pump_core_websocket_transport_once(client, ws).await;
            tokio::task::yield_now().await;
        }
        assert!(
            client.remote_attachment_is_covered(&attachment),
            "websocket setup must settle the initial query before testing a later operation"
        );
        (query, attachment)
    }

    // Internal route-boundary test: until websocket has a public
    // high-level client facade, this wires two real jazz::Db clients through
    // the real /apps/<APP_ID>/ws route and proves WireFrame batches
    // flow through the server after one client writes.
    #[tokio::test(flavor = "current_thread")]
    async fn ws_clients_exchange_server_mediated_wire_frames() {
        let state = make_ws_convergence_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let schema = ws_public_schema_convert();
        let client_a = TestClient::new(schema.clone(), 0xa1, 0xa100).await;
        let client_b = TestClient::new(schema, 0xb2, 0xb200).await;
        let mut ws_a =
            open_negotiated_ws(addr, &state, AuthorSubject::for_test_bytes([0xa1; 16])).await;
        let mut ws_b =
            open_negotiated_ws(addr, &state, AuthorSubject::for_test_bytes([0xb2; 16])).await;
        let (client_b_todos, client_b_todos_attachment) = client_b.attach_todos_query();
        let _inserted = client_a.insert_todo("route sync");

        let mut frames_sent_to_server = 0;
        let mut frames_received_from_server = 0;
        let expected_titles = vec!["route sync".to_owned()];
        let mut titles = Vec::new();
        let start = tokio::time::Instant::now();
        while start.elapsed() < WS_PUMP_DEADLINE {
            let (sent, received) = pump_core_websocket_transport_once(&client_a, &mut ws_a).await;
            frames_sent_to_server += sent;
            frames_received_from_server += received;
            let (sent, received) = pump_core_websocket_transport_once(&client_b, &mut ws_b).await;
            frames_sent_to_server += sent;
            frames_received_from_server += received;
            titles = client_b.remote_todo_titles(&client_b_todos).await;
            if client_b.remote_attachment_is_covered(&client_b_todos_attachment)
                && titles == expected_titles
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert!(
            frames_sent_to_server > 0,
            "the writing client must send WireFrame batches through the websocket route"
        );
        assert!(
            frames_received_from_server > 0,
            "the server must return WireFrame batches through the websocket route"
        );
        client_b.detach_query(client_b_todos_attachment);
        assert_eq!(
            titles, expected_titles,
            "the receiving client must materialize the row through the websocket route"
        );
    }
    // Admission precedes context creation, so this exercises the raw public wire.
    // A retired edge request must fail even with a valid admin credential.
    #[tokio::test]
    async fn retired_catalogue_bootstrap_is_rejected_before_server_hello() {
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        for identity in [
            AuthorSubject::SYSTEM,
            AuthorSubject::for_test_bytes([0x77; 16]),
        ] {
            let (mut ws, _) = connect_async(ws_url(addr, state.app_id)).await.unwrap();
            let prelude = serde_json::to_vec(&serde_json::json!({
                "peer_identity": identity.canonical(),
                "auth": { "admin_secret": "admin-secret" },
                "bootstrap_catalogue": true,
            }))
            .unwrap();
            ws.send(WsMessage::Binary(prelude.into())).await.unwrap();
            ws.send(WsMessage::Binary(
                ws_client_hello_batch_with_features(current_wire_features()).into(),
            ))
            .await
            .unwrap();
            let response = tokio::time::timeout(Duration::from_secs(5), ws.next())
                .await
                .expect("rejection deadline")
                .expect("response")
                .expect("wire response");
            let WsMessage::Binary(bytes) = response else {
                panic!("expected rejection");
            };
            let frames = decode_ws_frame_batch(&bytes).unwrap();
            assert_eq!(frames.len(), 1);
            assert!(matches!(&frames[0], WireFrame::Error(error)
            if error.code == WireErrorCode::UnsupportedFeature
                && error.retry == WireRetry::Never
                && error.message.contains("edge catalogue bootstrap is no longer supported")));
            let _ = ws.close(None).await;
        }
    }

    /// An alpha.59 client (wire v3, where `WireFrame::Error` was tag 2) sends
    /// its old JSON prelude, with a client JWT this server no longer admits,
    /// and its v3 `Hello`. It is refused before admission, in a frame it
    /// decodes, with an error that tells it to upgrade, instead of reading a
    /// v6 error as a "semantic frame before server hello".
    #[tokio::test]
    async fn alpha_59_client_is_told_to_upgrade_in_its_own_wire_layout() {
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let (mut ws, _) = connect_async(ws_url(addr, state.app_id)).await.unwrap();
        let prelude = serde_json::json!({
            "peer_identity": AuthorSubject::for_test_bytes([0x59; 16]).canonical(),
            "jwt_token": "alpha.59-client-jwt",
            "auth": { "jwt_token": "alpha.59-client-jwt", "sub": "alpha59" },
            "sub": "alpha59",
        })
        .to_string();
        ws.send(WsMessage::Text(prelude.into())).await.unwrap();
        // packages/jazz-tools alpha.59 `encodeWireClientHello`: tag 0, min 3,
        // max 3, features, role Client, no authority.
        let mut hello = postcard::to_allocvec(&(0u32, 3u16, 3u16, 0b1_0101u64, 0u32)).unwrap();
        hello.push(0); // Option::None
        let batch = postcard::to_allocvec(&vec![hello]).unwrap();
        ws.send(WsMessage::Binary(batch.into())).await.unwrap();

        let response = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("refusal deadline")
            .expect("response")
            .expect("wire response");
        let WsMessage::Binary(bytes) = response else {
            panic!("expected a refusal frame batch, got {response:?}");
        };
        let frames: Vec<Vec<u8>> = postcard::from_bytes(&bytes).expect("v3 frame batch");
        assert_eq!(frames.len(), 1);
        // What alpha.59's `isWireError`/`decodeWireError` read: tag 2, then
        // code, retry and message, and nothing after.
        let ((tag, error), rest): ((u32, WireError), _) =
            postcard::take_from_bytes(&frames[0]).expect("v3 error frame");
        assert!(rest.is_empty(), "trailing bytes after the v3 error frame");
        assert_eq!(tag, 2, "WireFrame::Error is tag 2 in wire v3");
        assert_eq!(error.code, WireErrorCode::UnsupportedProtocolVersion);
        assert_eq!(error.retry, WireRetry::Never);
        assert!(
            error.message.contains("upgrade the client")
                && error.message.contains("2.0.0-alpha.59"),
            "{}",
            error.message
        );
        let _ = ws.close(None).await;
    }

    #[tokio::test]
    async fn accountless_anonymous_proof_cannot_open_public_websocket() {
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let (_, prelude) = ws_anonymous_prelude(state.app_id, [0xb3; 32]);
        let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
            .await
            .expect("connect");
        ws.send(WsMessage::Binary(prelude.into()))
            .await
            .expect("send proof");
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(current_wire_features()).into(),
        ))
        .await
        .expect("send hello");
        let response = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("admission resolves")
            .expect("response")
            .expect("wire response");
        let WsMessage::Binary(bytes) = response else {
            panic!("expected admission error")
        };
        let frames: Vec<Vec<u8>> = postcard::from_bytes(&bytes).expect("frame batch");
        assert_eq!(frames.len(), 1);
        assert!(matches!(
            decode_frame(&frames[0]).expect("error frame"),
            WireFrame::Error(WireError {
                code: WireErrorCode::AuthFailed,
                ..
            })
        ));
    }

    /// #5927 R3b, over a real socket: the server reads the bit from the
    /// client's Hello (sent behind its prelude, before admission decides),
    /// and names why it refused to a client that offered it. Without the
    /// bit the client gets the plain `Error` bytes.
    ///
    /// ```text
    /// client ─prelude, Hello{+typed reasons}─► server ─Error + reason──► client
    /// client ─prelude, Hello──────────────────► server ─Error (unchanged)─► client
    /// ```
    #[tokio::test]
    async fn a_refusal_over_a_socket_names_its_reason_to_a_client_that_reads_one() {
        use jazz::wire::{FEATURE_TYPED_ERROR_REASON, decode_frame_with_error_reason};
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let refusal = |features: u64| {
            let state = state.clone();
            async move {
                let (_, prelude) = ws_anonymous_prelude(state.app_id, [0xb4; 32]);
                let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
                    .await
                    .expect("connect");
                ws.send(WsMessage::Binary(prelude.into()))
                    .await
                    .expect("send proof");
                ws.send(WsMessage::Binary(
                    ws_client_hello_batch_with_features(features).into(),
                ))
                .await
                .expect("send hello");
                let response = tokio::time::timeout(Duration::from_secs(5), ws.next())
                    .await
                    .expect("admission resolves")
                    .expect("response")
                    .expect("wire response");
                let WsMessage::Binary(bytes) = response else {
                    panic!("expected admission error")
                };
                let frames: Vec<Vec<u8>> = postcard::from_bytes(&bytes).expect("frame batch");
                assert_eq!(frames.len(), 1);
                frames.into_iter().next().unwrap()
            }
        };
        let named = refusal(current_wire_features() | FEATURE_TYPED_ERROR_REASON).await;
        let WireFrame::Error(error) = decode_frame_with_error_reason(&named).expect("error frame")
        else {
            panic!("an error frame")
        };
        assert_eq!(error.code, WireErrorCode::AuthFailed);
        // A token this core does not take (it admits only its backend):
        // `invalid`, as the message-read classification has always said.
        assert_eq!(error.reason, Some(WireErrorReason::Invalid), "{error:?}");

        let plain = refusal(current_wire_features()).await;
        let WireFrame::Error(error) = decode_frame(&plain).expect("plain error frame") else {
            panic!("an error frame")
        };
        assert_eq!(error.code, WireErrorCode::AuthFailed);
        assert_eq!(error.reason, None);
    }

    /// The app's backend's word on the account registry (its admin calls).
    #[cfg(feature = "embedded-server")]
    async fn admin_accounts(
        core: &crate::server::testing::JazzServer,
        operation: &str,
        body: serde_json::Value,
    ) -> reqwest::Response {
        crate::http_client()
            .post(format!(
                "{}/apps/{}/admin/accounts/{operation}",
                core.base_url(),
                core.app_id()
            ))
            .header("x-jazz-admin-secret", core.admin_secret())
            .json(&body)
            .send()
            .await
            .expect("admin account call")
    }

    /// Enroll an identity the backend authenticated, returning its account.
    #[cfg(feature = "embedded-server")]
    async fn enroll(
        core: &crate::server::testing::JazzServer,
        subject: &str,
    ) -> jazz::account_registry::AccountId {
        let response = admin_accounts(
            core,
            "login-or-register",
            serde_json::json!({ "identity": {
                "issuer": crate::server::testing::TEST_JWT_ISSUER,
                "subject": subject,
            } }),
        )
        .await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body: serde_json::Value = response.json().await.expect("account response");
        jazz::account_registry::AccountId(
            uuid::Uuid::parse_str(body["account"].as_str().expect("account")).expect("uuid"),
        )
    }

    /// Revoke an identity, as its own account approves.
    #[cfg(feature = "embedded-server")]
    async fn revoke(
        core: &crate::server::testing::JazzServer,
        issuer: &str,
        subject: &str,
    ) -> reqwest::Response {
        let identity = serde_json::json!({ "issuer": issuer, "subject": subject });
        admin_accounts(
            core,
            "revoke",
            serde_json::json!({ "approver": identity, "target": identity }),
        )
        .await
    }

    /// A device account of `core`: its proof, its founding author (with the
    /// account the core assigns it) and its subject. The only public session
    /// a core admits, relayed by the backend with its secret.
    #[cfg(feature = "embedded-server")]
    fn guest(
        core: &crate::server::testing::JazzServer,
        seed: [u8; 32],
    ) -> (String, AuthorSubject, String) {
        let token = jazz::tools::identity::mint_jazz_self_signed_token(
            &seed,
            jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
            &core.app_id().to_string(),
            3600,
        )
        .expect("mint guest proof");
        let subject = jazz::tools::identity::derive_user_id(&seed).to_string();
        let account = jazz::account_registry::device_account_id(*core.app_id().uuid(), &subject);
        let identity =
            AuthorSubject::reserved(jazz::tools::identity::DEVICE_ACCOUNT_ISSUER, &subject)
                .expect("device-account author")
                .with_account(account);
        (token, identity, subject)
    }

    /// A user session the app's backend states, for `subject` (enrolled
    /// first), authenticated at `authenticated_at_ms`: the socket, and the
    /// frames it got after its prelude and Hello.
    #[cfg(feature = "embedded-server")]
    async fn stated_session(
        core: &crate::server::testing::JazzServer,
        subject: &str,
        authenticated_at_ms: u64,
    ) -> (
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        Vec<WireFrame>,
    ) {
        use crate::server::testing::TEST_JWT_ISSUER;
        let account = enroll(core, subject).await;
        let identity = AuthorSubject::authenticated(TEST_JWT_ISSUER, subject)
            .expect("external author")
            .with_account(account);
        let session = serde_json::json!({
            "account_id": account,
            "issuer": TEST_JWT_ISSUER,
            "user_id": subject,
            "claims": {},
            "authMode": "external",
            "authenticatedAt": authenticated_at_ms,
        });
        state_session(core, &identity, session).await
    }

    /// Connects stating `session` for `identity`, with the backend's secret:
    /// the socket, and the frames it got after its prelude and Hello.
    #[cfg(feature = "embedded-server")]
    async fn state_session(
        core: &crate::server::testing::JazzServer,
        identity: &AuthorSubject,
        session: serde_json::Value,
    ) -> (
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        Vec<WireFrame>,
    ) {
        use crate::server::testing::JazzServer;
        let (mut ws, _) = connect_async(format!(
            "ws://127.0.0.1:{}/apps/{}/ws",
            core.port(),
            core.app_id()
        ))
        .await
        .expect("connect");
        let prelude = serde_json::json!({
            "peer_identity": identity.canonical(),
            "auth": {
                "backend_secret": JazzServer::BACKEND_SECRET,
                "backend_session": session,
            },
            "bundle": core.latest_bundle(),
        });
        ws.send(WsMessage::Binary(prelude.to_string().into_bytes().into()))
            .await
            .expect("send prelude");
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(current_wire_features()).into(),
        ))
        .await
        .expect("send hello");
        let mut frames = Vec::new();
        // The Hello, and an admission error right behind it if there is one.
        let until = tokio::time::Instant::now() + Duration::from_millis(500);
        while let Ok(Some(Ok(message))) = tokio::time::timeout_at(until, ws.next()).await {
            frames.extend(decode_ws_message(&message));
            if frames
                .iter()
                .any(|frame| matches!(frame, WireFrame::Error(_)))
            {
                break;
            }
        }
        (ws, frames)
    }

    #[cfg(feature = "embedded-server")]
    async fn revoke_sessions(
        core: &crate::server::testing::JazzServer,
        subject: &str,
        revoked_before: u64,
    ) -> u64 {
        let response = admin_accounts(
            core,
            "revoke-sessions",
            serde_json::json!({
                "identity": {
                    "issuer": crate::server::testing::TEST_JWT_ISSUER,
                    "subject": subject,
                },
                "revokedBefore": revoked_before,
            }),
        )
        .await;
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body: serde_json::Value = response.json().await.expect("revocation response");
        body["revokedBefore"].as_u64().expect("revokedBefore")
    }

    fn is_revoked(frame: &WireFrame) -> bool {
        matches!(
            frame,
            WireFrame::Error(WireError {
                code: WireErrorCode::AuthFailed,
                retry: WireRetry::AfterAuth,
                message,
                ..
            }) if message == super::super::accounts::SESSION_REVOKED
        )
    }

    /// `jazz.revokeUser` on one backend instance reaches the sessions any
    /// other instance holds: a revocation mark in the registry closes the
    /// user's live stated sessions at once (with no traffic on them), leaves
    /// other users alone, refuses sessions stated later on an older
    /// `authenticate`, and admits a fresh sign-in.
    #[cfg(feature = "embedded-server")]
    #[tokio::test]
    async fn revoking_a_users_sessions_ends_stated_sessions_from_any_backend() {
        use crate::server::testing::JazzServer;

        let schema = SchemaBuilder::new()
            .table(
                PublicTableSchema::builder("todos")
                    .column("title", ColumnType::Text)
                    .policies(public_table_policies()),
            )
            .build();
        let core = JazzServer::start_with_schema(schema)
            .await
            .expect("start test server");
        let now = unix_now_ms();

        let (mut alice, frames) = stated_session(&core, "alice", now - 1_000).await;
        assert!(
            matches!(frames.as_slice(), [WireFrame::Hello(_)]),
            "Alice is admitted: {frames:?}"
        );
        let (mut bob, frames) = stated_session(&core, "bob", now - 1_000).await;
        assert!(
            matches!(frames.as_slice(), [WireFrame::Hello(_)]),
            "{frames:?}"
        );

        assert_eq!(revoke_sessions(&core, "alice", now).await, now);
        let revoked = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(Ok(message)) = alice.next().await {
                if decode_ws_message(&message).iter().any(is_revoked) {
                    return true;
                }
            }
            false
        })
        .await
        .expect("Alice's idle socket ends promptly");
        assert!(revoked, "Alice's socket ends as revoked");

        // Bob's session is untouched.
        let quiet_until = tokio::time::Instant::now() + Duration::from_millis(300);
        while let Ok(message) = tokio::time::timeout_at(quiet_until, bob.next()).await {
            let message = message
                .expect("Bob stays open")
                .expect("Bob stays readable");
            assert!(
                !decode_ws_message(&message)
                    .iter()
                    .any(|frame| matches!(frame, WireFrame::Error(_))),
                "another user's revocation leaves Bob alone"
            );
        }

        // An earlier mark never moves the recorded one back.
        assert_eq!(revoke_sessions(&core, "alice", now - 5_000).await, now);

        // A session another instance admits on an `authenticate` answer from
        // before the revocation (a slow sign-in, a cached answer) is refused.
        let (_late, frames) = stated_session(&core, "alice", now - 1).await;
        assert!(
            frames.iter().any(is_revoked),
            "stale admission refused: {frames:?}"
        );

        // Signing in again afterwards works.
        let (_fresh, frames) = stated_session(&core, "alice", now + 1).await;
        assert!(
            matches!(frames.as_slice(), [WireFrame::Hello(_)]),
            "a fresh sign-in is admitted: {frames:?}"
        );
        let _ = bob.close(None).await;
    }

    /// A device account key the app retired (`guestKeyAfterLink: "revoke"`)
    /// opens nothing, whatever the backend states: its session, vouched for or
    /// not, ends when the key is retired, and is refused afterwards. Neither one
    /// the core never saw nor one in use is.
    #[cfg(feature = "embedded-server")]
    #[tokio::test]
    async fn a_retired_device_key_ends_and_refuses_the_sessions_stated_for_it() {
        use crate::server::testing::JazzServer;

        let core = JazzServer::start_with_schema(Schema::new())
            .await
            .expect("start test server");
        let (_, device, subject) = guest(&core, [0x5a; 32]);
        let connect = async |vouched: bool| {
            let mut session = serde_json::json!({
                "account_id": device.account_id(),
                "issuer": jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
                "user_id": subject,
                "claims": {},
                "authMode": "device-account",
            });
            if vouched {
                session["deviceAccountVouched"] = true.into();
            }
            state_session(&core, &device, session).await
        };
        let retired = |frame: &WireFrame| {
            matches!(
                frame,
                WireFrame::Error(WireError {
                    code: WireErrorCode::AuthFailed,
                    retry: WireRetry::Never,
                    message,
                    ..
                }) if message == "account identity revoked"
            )
        };

        // Not founded yet: under `accept`, that refuses nobody.
        let (_unfounded, frames) = connect(true).await;
        assert!(
            matches!(frames.as_slice(), [WireFrame::Hello(_)]),
            "{frames:?}"
        );

        let device_identity = serde_json::json!({
            "issuer": jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
            "subject": subject,
        });
        let alice = serde_json::json!({
            "issuer": crate::server::testing::TEST_JWT_ISSUER,
            "subject": "alice",
        });
        for (route, body) in [
            (
                "found-local-first",
                serde_json::json!({ "identity": device_identity }),
            ),
            (
                "link",
                serde_json::json!({ "from": device_identity, "to": alice }),
            ),
        ] {
            let response = admin_accounts(&core, route, body).await;
            assert!(
                response.status().is_success(),
                "{route}: {}",
                response.status()
            );
        }
        // Linking keeps the key.
        let mut open = Vec::new();
        for vouched in [true, false] {
            let (ws, frames) = connect(vouched).await;
            assert!(
                matches!(frames.as_slice(), [WireFrame::Hello(_)]),
                "vouched {vouched}: {frames:?}"
            );
            open.push((vouched, ws));
        }

        let response = admin_accounts(
            &core,
            "revoke",
            serde_json::json!({ "approver": alice, "target": device_identity }),
        )
        .await;
        assert!(response.status().is_success(), "{}", response.status());
        for (vouched, mut ws) in open {
            let ended = tokio::time::timeout(Duration::from_secs(5), async {
                while let Some(Ok(message)) = ws.next().await {
                    if decode_ws_message(&message).iter().any(retired) {
                        return true;
                    }
                }
                false
            })
            .await
            .expect("the idle socket ends promptly");
            assert!(ended, "vouched {vouched}: the open session ends as revoked");
        }

        for vouched in [true, false] {
            let (_, frames) = connect(vouched).await;
            assert!(frames.iter().any(retired), "vouched {vouched}: {frames:?}");
        }
    }

    /// Alice holds a live account websocket. An unrelated registry change
    /// (Bob enrolling) must not disconnect her, while revoking Alice's
    /// identity must still close her socket promptly with an auth failure.
    /// Guards #3387: the per-message registry lookup is skipped until the
    /// registry reports a change, so revocation must arrive via that change.
    #[cfg(feature = "embedded-server")]
    #[tokio::test]
    async fn revoking_an_account_closes_its_live_websocket_promptly() {
        use crate::server::testing::JazzServer;

        let schema = SchemaBuilder::new()
            .table(
                PublicTableSchema::builder("todos")
                    .column("title", ColumnType::Text)
                    .policies(public_table_policies()),
            )
            .build();
        let core = JazzServer::start_with_schema(schema)
            .await
            .expect("start test server");
        let (alice, identity, alice_subject) = guest(&core, [0xa1; 32]);

        let (mut ws, _) = connect_async(format!(
            "ws://127.0.0.1:{}/apps/{}/ws",
            core.port(),
            core.app_id()
        ))
        .await
        .expect("connect Alice");
        let prelude = serde_json::json!({
            "peer_identity": identity.canonical(),
            "auth": { "jwt_token": alice, "backend_secret": JazzServer::BACKEND_SECRET },
            "bundle": core.latest_bundle(),
        });
        ws.send(WsMessage::Binary(prelude.to_string().into_bytes().into()))
            .await
            .expect("send prelude");
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(current_wire_features()).into(),
        ))
        .await
        .expect("send hello");
        let first = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("server hello deadline")
            .expect("server hello")
            .expect("server hello message");
        assert!(
            matches!(
                decode_ws_message(&first).as_slice(),
                [WireFrame::Hello(_), ..]
            ),
            "Alice's account session must be admitted"
        );

        enroll(&core, "bob").await;
        let quiet_until = tokio::time::Instant::now() + Duration::from_millis(300);
        while let Ok(message) = tokio::time::timeout_at(quiet_until, ws.next()).await {
            let message = message
                .expect("Alice's socket stays open")
                .expect("Alice's socket stays readable");
            assert!(
                !decode_ws_message(&message)
                    .iter()
                    .any(|frame| matches!(frame, WireFrame::Error(_))),
                "an unrelated enrollment must not disconnect Alice"
            );
        }

        let revoked = revoke(
            &core,
            jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
            &alice_subject,
        )
        .await;
        assert_eq!(revoked.status(), axum::http::StatusCode::NO_CONTENT);
        // No client traffic is needed: the registry change alone must close
        // the socket. The per-message gate is pinned separately by
        // `per_message_account_gate_refuses_the_first_frame_after_revocation`.
        let rejected = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(Ok(message)) = ws.next().await {
                if decode_ws_message(&message).iter().any(|frame| {
                    matches!(
                        frame,
                        WireFrame::Error(WireError {
                            code: WireErrorCode::AuthFailed,
                            ..
                        })
                    )
                }) {
                    return true;
                }
            }
            false
        })
        .await
        .expect("revocation closes Alice's socket promptly");
        assert!(
            rejected,
            "Alice must receive an auth failure after revocation"
        );
        let closed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match ws.next().await {
                    None | Some(Err(_)) | Some(Ok(WsMessage::Close(_))) => return,
                    Some(Ok(_)) => {}
                }
            }
        })
        .await;
        assert!(closed.is_ok(), "the revoked socket must close");
        core.shutdown().await;
    }

    /// A browser without an app id signs its device-account proof for the
    /// endpoint it syncs with. Its backend verifies that audience and vouches
    /// for it with the backend secret; the core then admits the founder, with
    /// the account id namespaced by that audience. Without the backend secret
    /// the vouched audience is refused, and the bare proof fails the app-id
    /// audience check.
    #[cfg(feature = "embedded-server")]
    #[tokio::test]
    async fn a_backend_vouched_audience_admits_an_endpoint_scoped_local_first_founder() {
        use crate::server::testing::JazzServer;

        let schema = SchemaBuilder::new()
            .table(
                PublicTableSchema::builder("todos")
                    .column("title", ColumnType::Text)
                    .policies(public_table_policies()),
            )
            .build();
        let core = JazzServer::start_with_schema(schema)
            .await
            .expect("start test server");
        let endpoint = "https://app.example.com/jazz";
        let token = jazz::tools::identity::mint_jazz_self_signed_token(
            &[0x5a; 32],
            jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
            endpoint,
            3600,
        )
        .expect("mint endpoint-scoped proof");
        let verified = jazz::tools::identity::verify_jazz_self_signed_proof(&token, endpoint)
            .expect("verify endpoint-scoped proof");
        let account = jazz::account_registry::device_account_id(
            *crate::middleware::auth::device_account_founding_app(endpoint).uuid(),
            &verified.user_id,
        );
        let identity = AuthorSubject::reserved(verified.issuer, &verified.user_id)
            .expect("device-account author")
            .with_account(account);

        async fn first_frames(core: &JazzServer, prelude: serde_json::Value) -> Vec<WireFrame> {
            let (mut ws, _) = connect_async(format!(
                "ws://127.0.0.1:{}/apps/{}/ws",
                core.port(),
                core.app_id()
            ))
            .await
            .expect("connect");
            ws.send(WsMessage::Binary(prelude.to_string().into_bytes().into()))
                .await
                .expect("send prelude");
            ws.send(WsMessage::Binary(
                ws_client_hello_batch_with_features(current_wire_features()).into(),
            ))
            .await
            .expect("send hello");
            match tokio::time::timeout(Duration::from_secs(5), ws.next()).await {
                Ok(Some(Ok(message))) => decode_ws_message(&message),
                _ => Vec::new(),
            }
        }
        let admitted = |frames: &[WireFrame]| matches!(frames, [WireFrame::Hello(_), ..]);

        let unvouched = first_frames(
            &core,
            serde_json::json!({
                "peer_identity": identity.canonical(),
                "bundle": core.latest_bundle(),
                "auth": { "jwt_token": token },
            }),
        )
        .await;
        assert!(!admitted(&unvouched), "the app id is the default audience");

        let forged = first_frames(
            &core,
            serde_json::json!({
                "peer_identity": identity.canonical(),
                "bundle": core.latest_bundle(),
                "auth": { "jwt_token": token },
                "local_first_audience": endpoint,
            }),
        )
        .await;
        assert!(
            !admitted(&forged),
            "only the backend can name another audience"
        );

        let vouched = first_frames(
            &core,
            serde_json::json!({
                "peer_identity": identity.canonical(),
                "bundle": core.latest_bundle(),
                "auth": { "jwt_token": token, "backend_secret": JazzServer::BACKEND_SECRET },
                "local_first_audience": endpoint,
            }),
        )
        .await;
        assert!(admitted(&vouched), "{vouched:?}");

        let elsewhere = first_frames(
            &core,
            serde_json::json!({
                "peer_identity": identity.canonical(),
                "bundle": core.latest_bundle(),
                "auth": { "jwt_token": token, "backend_secret": JazzServer::BACKEND_SECRET },
                "local_first_audience": "https://other.example.com/jazz",
            }),
        )
        .await;
        assert!(
            !admitted(&elsewhere),
            "the proof is bound to its own endpoint"
        );
        core.shutdown().await;
    }

    /// The first frames a core answers a socket with `prelude` and a
    /// client hello: a `Hello` when it admits it, else its refusal.
    #[cfg(feature = "embedded-server")]
    async fn guest_first_frames(
        core: &crate::server::testing::JazzServer,
        prelude: serde_json::Value,
    ) -> Vec<WireFrame> {
        let (mut ws, _) = connect_async(format!(
            "ws://127.0.0.1:{}/apps/{}/ws",
            core.port(),
            core.app_id()
        ))
        .await
        .expect("connect");
        ws.send(WsMessage::Binary(prelude.to_string().into_bytes().into()))
            .await
            .expect("send prelude");
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(current_wire_features()).into(),
        ))
        .await
        .expect("send hello");
        loop {
            match tokio::time::timeout(Duration::from_secs(5), ws.next()).await {
                Ok(Some(Ok(message))) => {
                    let frames = decode_ws_message(&message);
                    if !frames.is_empty() {
                        return frames;
                    }
                }
                _ => return Vec::new(),
            }
        }
    }

    /// A device-account guest's socket prelude as its backend relays it:
    /// keys from `seed`, its proof signed for `audience`, the account its
    /// client names founded in `founded_in`, with the backend secret, the
    /// audience the backend vouches for and the founding it states.
    #[cfg(feature = "embedded-server")]
    fn relayed_guest_prelude(
        core: &crate::server::testing::JazzServer,
        seed: u8,
        audience: &str,
        founded_in: &str,
        vouched_audience: Option<&str>,
        stated_founding: Option<&str>,
    ) -> serde_json::Value {
        use crate::server::testing::JazzServer;
        let token = jazz::tools::identity::mint_jazz_self_signed_token(
            &[seed; 32],
            jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
            audience,
            3600,
        )
        .unwrap();
        let verified =
            jazz::tools::identity::verify_jazz_self_signed_proof(&token, audience).unwrap();
        let account = jazz::account_registry::device_account_id(
            *crate::middleware::auth::device_account_founding_app(founded_in).uuid(),
            &verified.user_id,
        );
        let identity = AuthorSubject::reserved(verified.issuer, &verified.user_id)
            .unwrap()
            .with_account(account);
        let mut prelude = serde_json::json!({
            "peer_identity": identity.canonical(),
            "bundle": core.latest_bundle(),
            "auth": { "jwt_token": token, "backend_secret": JazzServer::BACKEND_SECRET },
        });
        if let Some(audience) = vouched_audience {
            prelude["local_first_audience"] = audience.into();
        }
        if let Some(founding) = stated_founding {
            prelude["local_first_founding"] = founding.into();
        }
        prelude
    }

    /// The refusal message of a core's first frames, if it refused.
    fn refusal_of(frames: &[WireFrame]) -> Option<String> {
        frames.iter().find_map(|frame| match frame {
            WireFrame::Error(error) => Some(error.message.clone()),
            _ => None,
        })
    }

    /// A browser signs its device-account proof for its endpoint and founds
    /// its account under the app id its backend told it; the backend vouches
    /// for both (`local_first_audience`, `local_first_founding`). An
    /// encrypting app admits it, as it admits a Node client whose proof is
    /// signed for the app id. A founder with no stated founding (an older
    /// browser bundle) is founded under its endpoint, which an encrypting
    /// app still refuses; a founding naming another app, or only the
    /// client's own copy of it, never founds under the app id.
    #[cfg(feature = "embedded-server")]
    #[tokio::test]
    async fn an_encrypting_app_founds_a_browser_device_account_under_its_vouched_app_id() {
        use crate::server::testing::JazzServer;
        use jazz::tools::deployment::artifact;
        const APP: &str = r#"{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
    "tables": {
        "projects": { "columns": { "name": "string", "ownerId": "uuid" } },
        "tasks": {
            "columns": { "projectId": "uuid", "title": "bytes", "__e2ee_eq_title": "bytes" },
            "relations": { "project": { "rel": "projects", "column": "projectId" } },
            "encryption": { "space": "projectId", "scope": "projects",
                "columns": { "title": "string" }, "equality": ["title"] }
        }
    } }"#;
        const PERMISSIONS: &str = r#"{ "$schema": "https://jazz.tools/schemas/jazz.permissions.v1.json",
    "tables": {
        "projects": {
            "read": "exists __e2ee_members(scopeId = table_id('projects'), identifier = this.id, accountId = session.user)",
            "insert": "$createdBy.account = session.user",
            "update": "ownerId = session.user"
        },
        "tasks": { "read": "allowedTo.read(project)", "insert": "allowedTo.update(project)" }
    } }"#;
        let app = artifact::load(APP.as_bytes(), PERMISSIONS.as_bytes()).unwrap();
        let mut schema = app.current_schema().clone();
        for (table, policies) in app.permissions() {
            schema.get_mut(table).unwrap().policies = policies.clone();
        }
        let core = JazzServer::builder()
            .with_schema(schema)
            .with_encryption(app.encryption().clone())
            .start()
            .await
            .expect("start encrypting server");
        let endpoint = "https://app.example.com/jazz";
        let app_id = core.app_id().to_string();
        let admitted = |frames: &[WireFrame]| matches!(frames, [WireFrame::Hello(_), ..]);

        let browser = guest_first_frames(
            &core,
            relayed_guest_prelude(
                &core,
                0x61,
                endpoint,
                &app_id,
                Some(endpoint),
                Some(&app_id),
            ),
        )
        .await;
        assert!(admitted(&browser), "browser founder admitted: {browser:?}");
        // Its account is the one a Node client with the same key has: the
        // same id under the app's namespace, whatever its proof's audience.
        let same_key_on_node = guest_first_frames(
            &core,
            relayed_guest_prelude(&core, 0x61, &app_id, &app_id, None, None),
        )
        .await;
        assert!(admitted(&same_key_on_node), "{same_key_on_node:?}");

        let node = guest_first_frames(
            &core,
            relayed_guest_prelude(&core, 0x62, &app_id, &app_id, None, None),
        )
        .await;
        assert!(admitted(&node), "app-id founder admitted: {node:?}");

        // An older browser bundle states no founding: founded under its
        // endpoint, which an app that encrypts refuses, once and for good.
        let old_bundle = guest_first_frames(
            &core,
            relayed_guest_prelude(&core, 0x63, endpoint, endpoint, Some(endpoint), None),
        )
        .await;
        assert_eq!(
            refusal_of(&old_bundle).as_deref(),
            Some(
                "an app that encrypts columns serves device accounts founded for its own app id only"
            ),
            "{old_bundle:?}"
        );
        assert!(
            old_bundle.iter().any(|frame| matches!(
                frame,
                WireFrame::Error(error) if error.code == jazz::wire::WireErrorCode::AuthFailed
                    && error.retry == jazz::wire::WireRetry::Never
            )),
            "{old_bundle:?}"
        );

        // A founding naming another app founds nothing.
        let other_app = jazz::tools::AppId::from_name("another-app").to_string();
        let foreign = guest_first_frames(
            &core,
            relayed_guest_prelude(
                &core,
                0x64,
                endpoint,
                &other_app,
                Some(endpoint),
                Some(&other_app),
            ),
        )
        .await;
        assert!(!admitted(&foreign), "{foreign:?}");
        assert!(
            refusal_of(&foreign).is_some_and(
                |message| message.contains("local_first_founding must name this app's id")
            ),
            "{foreign:?}"
        );

        // The client's own copy in `auth` is not the backend's word.
        let mut client_copy =
            relayed_guest_prelude(&core, 0x65, endpoint, &app_id, Some(endpoint), None);
        client_copy["auth"]["local_first_founding"] = app_id.clone().into();
        let client_copy = guest_first_frames(&core, client_copy).await;
        assert!(!admitted(&client_copy), "{client_copy:?}");
        core.shutdown().await;
    }

    /// The native socket applies the stage to a relayed device-account
    /// guest's own proof. Under `accept` its Ed25519-only proof is admitted;
    /// after the stage is raised to `refuse` on the running core, the same
    /// guest is refused as `PostQuantumRequired` (tag 6), and its composite
    /// proof, checked against its published key, is admitted.
    #[cfg(feature = "embedded-server")]
    #[tokio::test]
    async fn a_native_socket_stages_a_device_account_guest() {
        use crate::server::testing::JazzServer;
        use jazz::tools::identity::{
            DEVICE_ACCOUNT_ISSUER, derive_user_id, mint_jazz_composite_token_at,
            mint_jazz_self_signed_token, sign_device_account_key_publish,
        };
        let schema = SchemaBuilder::new()
            .table(
                PublicTableSchema::builder("todos")
                    .column("title", ColumnType::Text)
                    .policies(public_table_policies()),
            )
            .build();
        let core = JazzServer::start_with_schema(schema)
            .await
            .expect("start test server");
        let seed = [0x6b; 32];
        let app = core.app_id().to_string();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let subject = derive_user_id(&seed).to_string();
        let identity = AuthorSubject::reserved(DEVICE_ACCOUNT_ISSUER, &subject)
            .unwrap()
            .with_account(jazz::account_registry::device_account_id(
                *core.app_id().uuid(),
                &subject,
            ));
        let client = crate::http_client();
        let admin = |operation: &str, body: serde_json::Value| {
            client
                .post(format!(
                    "{}/apps/{}/admin/accounts/{operation}",
                    core.base_url(),
                    core.app_id()
                ))
                .header("x-jazz-admin-secret", JazzServer::ADMIN_SECRET)
                .json(&body)
                .send()
        };
        let published = admin(
            "publish-device-account-key",
            serde_json::to_value(sign_device_account_key_publish(&seed, &app, now).unwrap())
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(published.status(), reqwest::StatusCode::OK);

        let first_frames = |auth: serde_json::Value| {
            let prelude = serde_json::json!({
                "peer_identity": identity.canonical(),
                "bundle": core.latest_bundle(),
                "auth": auth,
            });
            let url = format!("ws://127.0.0.1:{}/apps/{}/ws", core.port(), core.app_id());
            async move {
                let (mut ws, _) = connect_async(url).await.expect("connect");
                ws.send(WsMessage::Binary(prelude.to_string().into_bytes().into()))
                    .await
                    .expect("send prelude");
                ws.send(WsMessage::Binary(
                    ws_client_hello_batch_with_features(
                        current_wire_features() | jazz::wire::FEATURE_TYPED_ERROR_REASON,
                    )
                    .into(),
                ))
                .await
                .expect("send hello");
                match tokio::time::timeout(Duration::from_secs(5), ws.next()).await {
                    // As a client that offered typed reasons reads them.
                    Ok(Some(Ok(WsMessage::Binary(bytes)))) => {
                        postcard::from_bytes::<Vec<Vec<u8>>>(&bytes)
                            .expect("frame batch")
                            .iter()
                            .map(|frame| {
                                jazz::wire::decode_frame_with_error_reason(frame).expect("frame")
                            })
                            .collect()
                    }
                    _ => Vec::new(),
                }
            }
        };
        let admitted = |frames: &[WireFrame]| matches!(frames, [WireFrame::Hello(_), ..]);
        let relayed = |token: String| serde_json::json!({ "jwt_token": token, "backend_secret": JazzServer::BACKEND_SECRET });
        let ed25519 = || {
            relayed(mint_jazz_self_signed_token(&seed, DEVICE_ACCOUNT_ISSUER, &app, 3600).unwrap())
        };
        // A session the backend states for the device account: no proof of
        // its own, so the stage takes it as Ed25519.
        let stated = || {
            serde_json::json!({
                "backend_secret": JazzServer::BACKEND_SECRET,
                "backend_session": {
                    "account_id": identity.account_id(),
                    "issuer": DEVICE_ACCOUNT_ISSUER,
                    "user_id": subject,
                    "claims": {},
                    "authMode": "device-account",
                },
            })
        };
        let reason_of = |frames: &[WireFrame]| {
            frames.iter().find_map(|frame| match frame {
                WireFrame::Error(error) => Some(error.reason),
                _ => None,
            })
        };

        let before = first_frames(ed25519()).await;
        assert!(admitted(&before), "accept admits Ed25519: {before:?}");
        let stated_before = first_frames(stated()).await;
        assert!(
            admitted(&stated_before),
            "accept admits a stated session: {stated_before:?}"
        );

        let raised = admin(
            "device-account-settings",
            serde_json::json!({ "classicalKeys": "refuse" }),
        )
        .await
        .unwrap();
        assert_eq!(raised.status(), reqwest::StatusCode::OK);

        for (name, auth) in [
            ("relayed Ed25519 proof", ed25519()),
            ("stated session", stated()),
        ] {
            let refused = first_frames(auth).await;
            assert_eq!(
                reason_of(&refused),
                Some(Some(jazz::wire::WireErrorReason::PostQuantumRequired)),
                "{name}: {refused:?}"
            );
        }
        let composite = first_frames(relayed(
            mint_jazz_composite_token_at(&seed, &app, 3600, now).unwrap(),
        ))
        .await;
        assert!(
            admitted(&composite),
            "refuse admits the composite: {composite:?}"
        );
        core.shutdown().await;
    }

    /// A backend that vouches for the device account whose session it states
    /// (`deviceAccountVouched`) has it admitted at every stage, once the core
    /// knows the account. The statement
    /// counts only from a peer with the backend's secret, only as `true`, and
    /// never for a device's own proof.
    #[tokio::test]
    async fn ws_a_vouched_device_account_is_admitted_at_every_stage() {
        use crate::portable::device_account_keys::ClassicalKeys;
        use jazz::tools::identity::{
            DEVICE_ACCOUNT_ISSUER, derive_user_id, mint_jazz_self_signed_token,
        };
        use serde_json::json;
        for stage in [
            ClassicalKeys::Accept,
            ClassicalKeys::UnpublishedOnly,
            ClassicalKeys::Refuse,
        ] {
            let state = ServerBuilder::new(AppId::random())
                .with_auth_config(AuthConfig {
                    admin_secret: Some("admin-secret".to_owned()),
                    backend_secret: Some("backend-secret".to_owned()),
                    ..Default::default()
                })
                .with_storage(StorageBackend::InMemory)
                .with_schema(Schema::new())
                .with_classical_keys(stage)
                .build()
                .await
                .expect("build websocket test state")
                .state;
            let seed = [0x72; 32];
            let subject = derive_user_id(&seed).to_string();
            let device = AuthorSubject::reserved(DEVICE_ACCOUNT_ISSUER, &subject)
                .unwrap()
                .with_account(jazz::account_registry::device_account_id(
                    *state.app_id.uuid(),
                    &subject,
                ));
            let proof = mint_jazz_self_signed_token(
                &seed,
                DEVICE_ACCOUNT_ISSUER,
                &state.app_id.to_string(),
                3_600,
            )
            .unwrap();
            let stated = |vouched: serde_json::Value| {
                json!({
                    "account_id": device.account_id(),
                    "issuer": DEVICE_ACCOUNT_ISSUER,
                    "user_id": subject,
                    "claims": {},
                    "authMode": "device-account",
                    "deviceAccountVouched": vouched,
                })
            };
            let admit = |prelude: serde_json::Value| {
                let mut whole = json!({ "peer_identity": device.canonical() });
                whole
                    .as_object_mut()
                    .unwrap()
                    .extend(prelude.as_object().unwrap().clone());
                let prelude = serde_json::from_value(whole).expect("prelude");
                let state = &state;
                async move { ws_admission(prelude, &HeaderMap::new(), state).await }
            };

            let vouched = || {
                admit(json!({ "auth": {
                    "backend_secret": "backend-secret",
                    "backend_session": stated(json!(true)),
                } }))
            };
            // The core doesn't know the account yet: the stage judges it.
            match vouched().await {
                Err(error) if stage == ClassicalKeys::Refuse => assert!(
                    error.to_string().starts_with("post_quantum_required"),
                    "{error}"
                ),
                early => assert!(early.is_ok() && stage != ClassicalKeys::Refuse, "{stage:?}"),
            }
            state
                .accounts
                .as_ref()
                .expect("a registry")
                .execute(jazz::account_registry::AccountCommand::FoundDeviceAccount {
                    principal: jazz::account_registry::Principal {
                        issuer: DEVICE_ACCOUNT_ISSUER.to_owned(),
                        subject: subject.clone(),
                    },
                    app: *state.app_id.uuid(),
                })
                .await
                .expect("found the account");

            let admission = vouched()
                .await
                .unwrap_or_else(|error| panic!("{stage:?}: {error}"));
            // Served as that account, under its policies.
            assert_eq!(admission.identity, device);
            assert_eq!(admission.trust, CommitUnitTrust::Session);
            assert!(admission.revocation.is_some(), "checked for revocation");

            // No secret, or a wrong one.
            for (secret, expected) in [
                (json!(null), "admits only its app's backend"),
                (json!("not-the-secret"), "Invalid backend secret"),
            ] {
                let error = admit(json!({ "auth": {
                    "backend_secret": secret,
                    "backend_session": stated(json!(true)),
                } }))
                .await
                .expect_err("only the backend vouches");
                assert!(error.to_string().contains(expected), "{stage:?}: {error}");
            }

            if stage != ClassicalKeys::Refuse {
                continue;
            }
            let secret = "backend-secret";
            for (name, prelude) in [
                (
                    "a device's own Ed25519 proof",
                    json!({
                        "deviceAccountVouched": true,
                        "auth": {
                            "backend_secret": secret,
                            "jwt_token": proof,
                            "deviceAccountVouched": true,
                        },
                    }),
                ),
                (
                    "that proof beside a vouched session",
                    json!({ "auth": {
                        "backend_secret": secret,
                        "jwt_token": proof,
                        "backend_session": stated(json!(true)),
                    } }),
                ),
                (
                    "a session stated without the statement",
                    json!({ "auth": {
                        "backend_secret": secret,
                        "backend_session": stated(json!(null)),
                    } }),
                ),
                (
                    "a statement that isn't `true`",
                    json!({ "auth": {
                        "backend_secret": secret,
                        "backend_session": stated(json!("true")),
                    } }),
                ),
                (
                    "a statement beside the session",
                    json!({
                        "deviceAccountVouched": true,
                        "auth": {
                            "backend_secret": secret,
                            "backend_session": stated(json!(false)),
                        },
                    }),
                ),
            ] {
                let error = admit(prelude).await.expect_err(name);
                assert!(
                    error.to_string().starts_with("post_quantum_required"),
                    "{name}: {error}"
                );
            }
        }
    }

    /// A browser guest founded under its endpoint (any bundle before the
    /// app-id founding) keeps that account: its client keeps stating no
    /// founding, and is admitted as the same account every time. Stating the
    /// app id for that key afterwards is refused, never a second account.
    /// New guests of the same plain app found under the app id.
    #[cfg(feature = "embedded-server")]
    #[tokio::test]
    async fn a_returning_endpoint_founded_guest_keeps_its_account() {
        use crate::server::testing::JazzServer;
        let schema = SchemaBuilder::new()
            .table(
                PublicTableSchema::builder("todos")
                    .column("title", ColumnType::Text)
                    .policies(public_table_policies()),
            )
            .build();
        let core = JazzServer::start_with_schema(schema)
            .await
            .expect("start test server");
        let endpoint = "https://app.example.com/jazz";
        let app_id = core.app_id().to_string();
        let admitted = |frames: &[WireFrame]| matches!(frames, [WireFrame::Hello(_), ..]);
        let returning =
            || relayed_guest_prelude(&core, 0x71, endpoint, endpoint, Some(endpoint), None);

        let first = guest_first_frames(&core, returning()).await;
        assert!(admitted(&first), "{first:?}");
        let again = guest_first_frames(&core, returning()).await;
        assert!(admitted(&again), "the same account again: {again:?}");

        let rescoped = guest_first_frames(
            &core,
            relayed_guest_prelude(
                &core,
                0x71,
                endpoint,
                &app_id,
                Some(endpoint),
                Some(&app_id),
            ),
        )
        .await;
        assert!(!admitted(&rescoped), "{rescoped:?}");
        let after = guest_first_frames(&core, returning()).await;
        assert!(admitted(&after), "still its endpoint account: {after:?}");

        let new_guest = guest_first_frames(
            &core,
            relayed_guest_prelude(
                &core,
                0x72,
                endpoint,
                &app_id,
                Some(endpoint),
                Some(&app_id),
            ),
        )
        .await;
        assert!(admitted(&new_guest), "{new_guest:?}");
        core.shutdown().await;
    }

    /// A revoke whose write lands but whose durable flush fails returns an
    /// error; the committed revocation is what every later lookup reads. The per-message gate must fail closed, exactly like a
    /// fresh registry lookup, rather than keep trusting Alice's last
    /// successful check. Guards the #3387 gate: the owner announces every
    /// attempted mutation, not only successful ones.
    #[cfg(feature = "embedded-server")]
    #[tokio::test]
    async fn failed_revoke_flush_still_closes_the_per_message_account_gate() {
        use crate::server::testing::JazzServer;

        let schema = SchemaBuilder::new()
            .table(
                PublicTableSchema::builder("todos")
                    .column("title", ColumnType::Text)
                    .policies(public_table_policies()),
            )
            .build();
        let core = JazzServer::builder()
            .with_schema(schema)
            .with_persistent_storage()
            .start()
            .await
            .expect("start test server");
        let (alice, identity, alice_subject) = guest(&core, [0xa2; 32]);
        let (mut ws, _) = connect_async(format!(
            "ws://127.0.0.1:{}/apps/{}/ws",
            core.port(),
            core.app_id()
        ))
        .await
        .expect("connect Alice");
        let prelude = serde_json::json!({
            "peer_identity": identity.canonical(),
            "auth": { "jwt_token": alice, "backend_secret": JazzServer::BACKEND_SECRET },
            "bundle": core.latest_bundle(),
        });
        ws.send(WsMessage::Binary(prelude.to_string().into_bytes().into()))
            .await
            .expect("prelude");
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(current_wire_features()).into(),
        ))
        .await
        .expect("hello");
        let first = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("hello deadline")
            .expect("hello")
            .expect("hello msg");
        let frames = decode_ws_message(&first);
        assert!(
            matches!(frames.as_slice(), [WireFrame::Hello(_), ..]),
            "{frames:?}"
        );

        let state = core.server_state();
        let mut changes = AccountWatch::Registry(
            state
                .accounts
                .as_ref()
                .expect("account registry")
                .subscribe(),
        );
        let registry = state.accounts.as_ref().expect("account registry");
        registry.fail_next_write_for_test();
        let revoked = revoke(
            &core,
            jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
            &alice_subject,
        )
        .await;
        assert!(
            !revoked.status().is_success(),
            "the injected flush failure surfaces as a failed revoke"
        );
        assert!(
            !registry.write_failure_pending_for_test(),
            "the injected flush failure was consumed by the revoke"
        );

        // The revoke committed before its flush failed: a fresh lookup
        // reads it and refuses Alice.
        let lookup = super::super::accounts::resolve_assignment(
            &core.server_state(),
            jazz::account_registry::Principal {
                issuer: jazz::tools::identity::DEVICE_ACCOUNT_ISSUER.into(),
                subject: alice_subject.clone(),
            },
        )
        .await;
        assert!(lookup.is_err());

        // The per-message decision the reader/outgoing branches make, on a
        // receiver subscribed before the revoke (as the live socket's is).
        let per_message_new = account_admission_current(&state, Some(identity), &mut changes).await;
        let per_message_old = account_still_admitted(&state, Some(identity)).await;

        assert!(
            per_message_old.is_err(),
            "a fresh registry lookup fails closed"
        );
        assert!(
            per_message_new.is_err(),
            "after a revoke whose flush failed was announced, the per-message gate must not keep admitting Alice (fresh lookup: {per_message_old:?})"
        );
        core.shutdown().await;
    }

    /// Pins the per-message gate itself (#3387): the end-to-end revocation
    /// test would still pass if `account_admission_current` always admitted,
    /// because the watch-driven branch closes the socket anyway. An unrelated
    /// enrollment keeps Alice admitted; the first frame checked after her
    /// revocation completes is refused.
    #[cfg(feature = "embedded-server")]
    #[tokio::test]
    async fn per_message_account_gate_refuses_the_first_frame_after_revocation() {
        use crate::server::testing::{JazzServer, TEST_JWT_ISSUER};

        let core = JazzServer::start().await.expect("start test server");
        let account = enroll(&core, "alice").await;
        let identity = Some(
            AuthorSubject::authenticated(TEST_JWT_ISSUER, "alice")
                .expect("principal")
                .with_account(account),
        );
        let state = core.server_state();
        let mut changes = AccountWatch::Registry(
            state
                .accounts
                .as_ref()
                .expect("account registry")
                .subscribe(),
        );
        account_admission_current(&state, identity, &mut changes)
            .await
            .expect("admitted");

        enroll(&core, "bob").await;
        account_admission_current(&state, identity, &mut changes)
            .await
            .expect("an unrelated enrollment keeps Alice admitted");

        let revoked = revoke(&core, TEST_JWT_ISSUER, "alice").await;
        assert_eq!(revoked.status(), axum::http::StatusCode::NO_CONTENT);
        assert!(
            account_admission_current(&state, identity, &mut changes)
                .await
                .is_err(),
            "the first frame checked after revocation completes must be refused"
        );
        core.shutdown().await;
    }

    /// A socket that runs `before` in the very poll that hands over its last
    /// message: whatever it announces, the connection sees the message first.
    #[cfg(feature = "embedded-server")]
    struct ScriptedSocket {
        messages: std::collections::VecDeque<Message>,
        before_last: Option<Box<dyn FnOnce() + Send>>,
        sent: Arc<std::sync::Mutex<Vec<Message>>>,
    }

    #[cfg(feature = "embedded-server")]
    impl futures::Stream for ScriptedSocket {
        type Item = Result<Message, axum::Error>;
        fn poll_next(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            if self.messages.len() == 1
                && let Some(before) = self.before_last.take()
            {
                before();
            }
            match self.messages.pop_front() {
                Some(message) => std::task::Poll::Ready(Some(Ok(message))),
                None => std::task::Poll::Pending,
            }
        }
    }

    #[cfg(feature = "embedded-server")]
    impl futures::Sink<Message> for ScriptedSocket {
        type Error = axum::Error;
        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), axum::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn start_send(self: std::pin::Pin<&mut Self>, message: Message) -> Result<(), axum::Error> {
            self.sent.lock().unwrap().push(message);
            Ok(())
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), axum::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), axum::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// A message of a session the backend stated is refused once the user's
    /// sessions were revoked, or the device account's key retired, also when
    /// the connection takes the message before it hears of that.
    #[cfg(feature = "embedded-server")]
    #[tokio::test]
    async fn a_stated_sessions_message_after_its_revocation_is_refused() {
        use crate::server::testing::{JazzServer, TEST_JWT_ISSUER};
        use jazz::account_registry::{AccountCommand, Principal};
        use jazz::tools::identity::{DEVICE_ACCOUNT_ISSUER, derive_user_id};

        #[derive(Debug, PartialEq)]
        enum Before {
            Nothing,
            SessionsRevoked,
            KeyRetired,
        }
        let schema = SchemaBuilder::new()
            .table(
                PublicTableSchema::builder("todos")
                    .column("title", ColumnType::Text)
                    .policies(public_table_policies()),
            )
            .build();
        let core = JazzServer::start_with_schema(schema)
            .await
            .expect("start test server");
        let state = core.server_state();
        let account = enroll(&core, "alice").await;
        let device = derive_user_id(&[0x74; 32]).to_string();
        state
            .accounts
            .as_ref()
            .expect("account registry")
            .execute(AccountCommand::FoundDeviceAccount {
                principal: Principal {
                    issuer: DEVICE_ACCOUNT_ISSUER.to_owned(),
                    subject: device.clone(),
                },
                app: *state.app_id.uuid(),
            })
            .await
            .expect("found the account");
        let device_account =
            jazz::account_registry::device_account_id(*state.app_id.uuid(), &device);

        for (issuer, subject, account, auth_mode, before) in [
            (
                TEST_JWT_ISSUER,
                "alice",
                account,
                "external",
                Before::Nothing,
            ),
            (
                TEST_JWT_ISSUER,
                "alice",
                account,
                "external",
                Before::SessionsRevoked,
            ),
            (
                DEVICE_ACCOUNT_ISSUER,
                &device,
                device_account,
                "device-account",
                Before::KeyRetired,
            ),
        ] {
            let identity = if issuer == DEVICE_ACCOUNT_ISSUER {
                AuthorSubject::reserved(issuer, subject)
            } else {
                AuthorSubject::authenticated(issuer, subject)
            }
            .expect("principal")
            .with_account(account);
            let prelude = serde_json::json!({
                "peer_identity": identity.canonical(),
                "bundle": core.latest_bundle(),
                "auth": {
                    "backend_secret": JazzServer::BACKEND_SECRET,
                    "backend_session": {
                        "account_id": account,
                        "issuer": issuer,
                        "user_id": subject,
                        "claims": {},
                        "authMode": auth_mode,
                        "authenticatedAt": 1_000,
                    },
                },
            });
            let principal = Principal {
                issuer: issuer.to_owned(),
                subject: subject.to_owned(),
            };
            let expected = match before {
                // The message, which is no frame batch, is read.
                Before::Nothing => (WireErrorCode::MalformedFrame, "decode"),
                _ => (WireErrorCode::AuthFailed, "revoked"),
            };
            let name = format!("{before:?}");
            let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
            let registry_state = Arc::clone(&state);
            let socket = ScriptedSocket {
                messages: [
                    prelude.to_string().into_bytes(),
                    ws_client_hello_batch_with_features(current_wire_features()),
                    vec![0xff; 3],
                ]
                .map(|bytes| Message::Binary(bytes.into()))
                .into(),
                // The registry answers from its own thread, once announced.
                before_last: Some(Box::new(move || {
                    let registry = registry_state.accounts.as_ref().expect("account registry");
                    match before {
                        Before::Nothing => {}
                        Before::SessionsRevoked => {
                            futures::executor::block_on(registry.revoke_sessions(principal, 2_000))
                                .expect("revoked");
                        }
                        Before::KeyRetired => {
                            futures::executor::block_on(registry.execute(AccountCommand::Revoke {
                                approver: principal.clone(),
                                target: principal,
                            }))
                            .expect("retired");
                        }
                    }
                })),
                sent: Arc::clone(&sent),
            };
            let guard = state.shutdown.try_enter_websocket().expect("a slot");
            tokio::time::timeout(
                Duration::from_secs(30),
                handle_ws_connection(
                    socket,
                    Arc::clone(&state),
                    HeaderMap::new(),
                    guard,
                    Handshake::Network,
                    None,
                ),
            )
            .await
            .expect("the connection ends");
            let frames: Vec<WireFrame> = sent
                .lock()
                .unwrap()
                .iter()
                .filter_map(|message| match message {
                    Message::Binary(bytes) => Some(WsMessage::Binary(bytes.to_vec().into())),
                    _ => None,
                })
                .flat_map(|message| decode_ws_message(&message))
                .collect();
            assert!(
                frames.iter().any(|f| matches!(f, WireFrame::Hello(_))),
                "{name}: admitted first: {frames:?}"
            );
            let Some(WireFrame::Error(error)) = frames.last() else {
                panic!("{name}: {frames:?}");
            };
            assert_eq!(error.code, expected.0, "{name}: {error:?}");
            assert!(error.message.contains(expected.1), "{name}: {error:?}");
        }
        core.shutdown().await;
    }

    /// Nothing goes out to a connection once a revocation that concerns it
    /// completed: a session's of a user the backend stated, a device
    /// account's key, or the connection's own account. (The connection may
    /// have the message in hand before it hears of the revocation, so this
    /// calls the step that sends it.)
    #[cfg(feature = "embedded-server")]
    #[tokio::test]
    async fn nothing_goes_out_after_a_revocation() {
        use crate::server::testing::{JazzServer, TEST_JWT_ISSUER};
        use jazz::account_registry::{AccountCommand, Principal, device_account_id};
        use jazz::tools::identity::{DEVICE_ACCOUNT_ISSUER, derive_user_id};

        let core = JazzServer::start().await.expect("start test server");
        let state = core.server_state();
        let registry = state.accounts.as_ref().expect("account registry");
        let alice = AuthorSubject::authenticated(TEST_JWT_ISSUER, "alice")
            .expect("principal")
            .with_account(enroll(&core, "alice").await);
        let principal = |issuer: &str, subject: &str| Principal {
            issuer: issuer.to_owned(),
            subject: subject.to_owned(),
        };
        let devices = [0x75, 0x76].map(|seed| derive_user_id(&[seed; 32]).to_string());
        for device in &devices {
            registry
                .execute(AccountCommand::FoundDeviceAccount {
                    principal: principal(DEVICE_ACCOUNT_ISSUER, device),
                    app: *state.app_id.uuid(),
                })
                .await
                .expect("found the account");
        }
        let guest = AuthorSubject::reserved(DEVICE_ACCOUNT_ISSUER, &devices[1])
            .expect("principal")
            .with_account(device_account_id(*state.app_id.uuid(), &devices[1]));
        let stated = |principal: Principal| {
            let session = SessionRevocation {
                principal,
                authenticated_at_ms: 1_000,
            };
            ConnectionWatches::subscribe(None, Some(session), &state)
        };
        let mut user = stated(principal(TEST_JWT_ISSUER, "alice"));
        let mut device = stated(principal(DEVICE_ACCOUNT_ISSUER, &devices[0]));
        let mut guest = ConnectionWatches::subscribe(Some(guest), None, &state);
        let mut other = ConnectionWatches::subscribe(Some(alice), None, &state);
        let frames = [vec![1, 2, 3]];
        for watches in [&mut user, &mut device, &mut guest, &mut other] {
            assert_eq!(
                watches.outgoing(&state, &frames).await.expect("admitted"),
                encode_ws_frame_batches(&frames).unwrap()
            );
        }

        registry
            .revoke_sessions(principal(TEST_JWT_ISSUER, "alice"), 2_000)
            .await
            .expect("revoked");
        for device in &devices {
            let device = principal(DEVICE_ACCOUNT_ISSUER, device);
            registry
                .execute(AccountCommand::Revoke {
                    approver: device.clone(),
                    target: device,
                })
                .await
                .expect("revoked");
        }
        for (name, watches) in [
            ("a user's sessions", &mut user),
            ("a stated device account's key", &mut device),
            ("a connection's own account", &mut guest),
        ] {
            let error = watches.outgoing(&state, &frames).await.expect_err(name);
            assert_eq!(error.code, WireErrorCode::AuthFailed, "{name}: {error:?}");
        }
        other
            .outgoing(&state, &frames)
            .await
            .expect("an account nobody revoked goes on");
        core.shutdown().await;
    }

    /// Timing receipt for #3387: the per-message admission cost of a live
    /// account socket, before (a registry-thread lookup per message) and
    /// after (a watch-version check). Run manually with `--ignored --nocapture`.
    #[cfg(feature = "embedded-server")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[ignore = "#3387: timing probe, run manually with --ignored"]
    async fn probe_3387_per_message_admission_cost() {
        use crate::server::testing::{JazzServer, TEST_JWT_ISSUER};

        const CHECKS_PER_SOCKET: usize = 2_000;
        let core = JazzServer::builder()
            .with_persistent_storage()
            .start()
            .await
            .expect("start test server");
        let account = enroll(&core, "alice").await;
        let identity = Some(
            AuthorSubject::authenticated(TEST_JWT_ISSUER, "alice")
                .expect("Alice's principal")
                .with_account(account),
        );
        let state = core.server_state();
        for sockets in [1usize, 16, 64] {
            for gated in [false, true] {
                let started = std::time::Instant::now();
                let mut tasks = Vec::new();
                for _ in 0..sockets {
                    let state = state.clone();
                    tasks.push(tokio::spawn(async move {
                        let mut changes = AccountWatch::Registry(
                            state
                                .accounts
                                .as_ref()
                                .expect("account registry")
                                .subscribe(),
                        );
                        for _ in 0..CHECKS_PER_SOCKET {
                            let result = if gated {
                                account_admission_current(&state, identity, &mut changes).await
                            } else {
                                account_still_admitted(&state, identity).await
                            };
                            result.expect("Alice stays admitted");
                        }
                    }));
                }
                for task in tasks {
                    task.await.expect("probe task");
                }
                let elapsed = started.elapsed();
                let checks = (sockets * CHECKS_PER_SOCKET) as f64;
                println!(
                    "probe_3387 sockets={sockets} path={} checks={checks} wall_ms={:.1} ns_per_check={:.0} checks_per_s={:.0}",
                    if gated {
                        "watch_gated"
                    } else {
                        "registry_lookup"
                    },
                    elapsed.as_secs_f64() * 1e3,
                    elapsed.as_nanos() as f64 / checks,
                    checks / elapsed.as_secs_f64(),
                );
            }
        }
        core.shutdown().await;
    }

    // Admission precedes context creation, so a forged authority claim is
    // observable as an authentication error on the raw public wire.
    #[tokio::test]
    async fn system_claim_without_valid_admin_cannot_open_public_websocket() {
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        for (case, auth) in [
            ("no credential", serde_json::json!({})),
            (
                "wrong admin secret",
                serde_json::json!({ "admin_secret": "wrong-admin-secret" }),
            ),
        ] {
            let prelude = serde_json::json!({
                "peer_identity": AuthorSubject::SYSTEM.canonical(),
                "auth": auth,
            })
            .to_string()
            .into_bytes();
            let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
                .await
                .expect("connect");
            ws.send(WsMessage::Binary(prelude.into()))
                .await
                .expect("send forged SYSTEM claim");
            ws.send(WsMessage::Binary(
                ws_client_hello_batch_with_features(current_wire_features()).into(),
            ))
            .await
            .expect("send hello");
            let response = tokio::time::timeout(Duration::from_secs(5), ws.next())
                .await
                .expect("admission resolves")
                .expect("response")
                .expect("wire response");
            let WsMessage::Binary(bytes) = response else {
                panic!("expected admission error for {case}")
            };
            let frames: Vec<Vec<u8>> = postcard::from_bytes(&bytes).expect("frame batch");
            assert_eq!(frames.len(), 1, "{case}");
            assert!(
                matches!(
                    decode_frame(&frames[0]).expect("error frame"),
                    WireFrame::Error(WireError {
                        code: WireErrorCode::AuthFailed,
                        ..
                    })
                ),
                "asserting SYSTEM with {case} must fail authentication"
            );
        }
    }

    /// How long host-table work (account logins, catalogue writes) on a
    /// durable store waits while sessions upload as fast as the server
    /// ingests. Host work shares the store's thread with the runtime, so it
    /// must not queue behind more than one tick of it.
    ///
    /// Counted, not timed: each host job records how many sessions the
    /// runtime's ticks served between its enqueue and its run. The store's
    /// slice clock is held and serving a session is taken to cost a whole
    /// slice, so a sized tick serves one session whatever the machine's
    /// speed or load; unsized ticks serve every session with input.
    #[test]
    fn host_work_waits_at_most_one_tick_under_write_load() {
        const WRITERS: u8 = 6;
        const ROWS_PER_ROUND: usize = 64;
        const PROBES: usize = 40;
        let server = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let data_dir = tempfile::tempdir().unwrap();
        let state = server.block_on(async {
            ServerBuilder::new(AppId::random())
                .with_auth_config(AuthConfig {
                    admin_secret: Some("admin-secret".to_owned()),
                    backend_secret: Some("backend-secret".to_owned()),
                    ..Default::default()
                })
                .with_storage(StorageBackend::Persistent {
                    path: data_dir.path().to_path_buf(),
                })
                .with_schema(Schema::new())
                .with_core_server_shell_schema(ws_public_schema_convert())
                .build()
                .await
                .expect("build durable load test state")
                .state
        });
        let addr = server.block_on(start_ws_test_server(state.clone()));
        let accounts = state.accounts.as_ref().unwrap();
        let store = state.store.as_ref().unwrap();
        let probe = store.kv(jazz::host::HostTable::new("load_probe")).unwrap();
        let principal = jazz::account_registry::Principal {
            issuer: "https://issuer.example".into(),
            subject: "load-probe".into(),
        };
        server
            .block_on(accounts.login_or_register(principal.clone()))
            .unwrap();
        let waits = store.host_waits();
        waits.hold_slices();
        server.block_on(
            state
                .runtime()
                .expect("runtime")
                .fix_tick_cost_for_test(crate::runtime::TICK_SLICE),
        );
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let written = Arc::new(AtomicU64::new(0));
        let writers: Vec<_> = (0..WRITERS)
            .map(|n| {
                let (state, stop, written) = (state.clone(), stop.clone(), written.clone());
                std::thread::spawn(move || {
                    let client_runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    client_runtime.block_on(async move {
                        let seed = 0xd0 + n;
                        let client =
                            TestClient::new(ws_public_schema_convert(), seed, u64::from(seed) << 8)
                                .await;
                        let mut ws = open_negotiated_ws(
                            addr,
                            &state,
                            AuthorSubject::for_test_bytes([seed; 16]),
                        )
                        .await;
                        let mut round = 0;
                        while !stop.load(Ordering::Acquire) {
                            for row in 0..ROWS_PER_ROUND {
                                client.write_todo(&format!("load {n}/{round}/{row}"));
                            }
                            round += 1;
                            pump_core_websocket_transport_once(&client, &mut ws).await;
                            written.fetch_add(ROWS_PER_ROUND as u64, Ordering::Relaxed);
                        }
                    });
                })
            })
            .collect();

        // Measure while the runtime is serving the writers: after a round
        // of ticks, and each probe queued while a tick is in progress, with
        // a session served and 0 to 2 more ticks between probes.
        // Each wait fails after a bounded number of store rounds without
        // progress, or once the store thread stops.
        let served_more = |sessions: u64| {
            let served = waits.sessions_served();
            waits.wait_until("sessions served under load", || {
                waits.sessions_served() >= served + sessions
            });
        };
        served_more(u64::from(WRITERS));
        waits.take();
        let mut login_jobs = Vec::new();
        let mut writes = Vec::new();
        for n in 0..PROBES {
            served_more(1);
            // Queued at every phase of the store's ticks, so host work
            // skipped on some ticks and not others is seen.
            let ticks = waits.ticks() + (n % 3) as u64;
            waits.wait_until("ticks under load", || waits.ticks() >= ticks);
            server.block_on(accounts.login(principal.clone())).unwrap();
            login_jobs.push(waits.take().len());
            waits.wait_for_tick();
            probe
                .write_many(&[(b"probe".to_vec(), n.to_le_bytes().to_vec())])
                .unwrap();
            writes.extend(waits.take());
        }
        stop.store(true, Ordering::Release);
        for writer in writers {
            writer.join().unwrap();
        }
        let rows = written.load(Ordering::Relaxed);
        eprintln!("rows uploaded under load: {rows}");
        eprintln!("ticks and sessions ahead of each catalogue write: {writes:?}");
        assert!(rows > 0, "the writers must load the server");
        server.block_on(async {
            state.shutdown.request_shutdown();
            state.run_shutdown_finalization().await;
        });
        // Measured as time before (6 writers, durable store, one fsync per
        // commit, release build): login p50 ~0.25ms, catalogue write p50
        // ~8ms, at most one tick slice (one session's commits) ahead of it;
        // unsized ticks put every session's commits ahead of it.
        assert!(
            login_jobs.iter().all(|&jobs| jobs == 0),
            "a login queued behind the runtime: host jobs per login {login_jobs:?}"
        );
        assert_eq!(writes.len(), PROBES, "one host job per catalogue write");
        // A tick that served no session still counts: host work runs before
        // every tick, so it waits for at most the one in progress.
        let ticks: Vec<_> = writes.iter().map(|ahead| ahead.ticks).collect();
        assert!(
            ticks.iter().all(|&ahead| ahead <= 1),
            "a catalogue write waited for more than one tick: ticks finished ahead of each {ticks:?}"
        );
        let sessions: Vec<_> = writes.iter().map(|ahead| ahead.sessions).collect();
        assert!(
            sessions.iter().all(|&ahead| ahead <= 1),
            "a catalogue write waited behind more than one tick: sessions served ahead of each {sessions:?}"
        );
    }

    /// A core whose store thread is busy (a cold query stuck on storage IO)
    /// still answers a WebSocket upgrade and `/health` at once, also while a
    /// deployment waits on that thread, on a core with one request thread
    /// (a one-vCPU Sandbox). Only the server's hello waits for the store.
    ///
    /// White-box, since only the server's own state can hold its store
    /// thread: it stands in for the slow query.
    ///
    /// ```text
    /// store thread ──held──────────────────────────────► released
    /// deploy ───────── waits for the store ───────────────► applied
    /// alice ──upgrade──► 101 (at once)
    /// probe ──/health──► 200 (at once)
    /// bob ──prelude+hello──── waits ───────────────────────► server hello
    /// ```
    #[test]
    fn a_busy_store_thread_holds_back_no_upgrade_or_health_check() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        const PROMPT: Duration = Duration::from_secs(2);
        let server = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let data_dir = tempfile::tempdir().unwrap();
        let state = server.block_on(async {
            ServerBuilder::new(AppId::random())
                .with_auth_config(AuthConfig {
                    admin_secret: Some("admin-secret".to_owned()),
                    backend_secret: Some("backend-secret".to_owned()),
                    ..Default::default()
                })
                .with_storage(StorageBackend::Persistent {
                    path: data_dir.path().to_path_buf(),
                })
                .with_schema(Schema::new())
                .with_core_server_shell_schema(ws_public_schema_convert())
                .build()
                .await
                .expect("build durable state")
                .state
        });
        let addr = server.block_on(start_ws_test_server(state.clone()));
        // The clients run on a runtime of their own: only the server's
        // request thread is under test.
        let client = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let release = state.runtime().expect("runtime").hold_owner_for_test();
        // A deployment arriving now (a createJazz cold start publishing its
        // bundle) reads its kept declarations on the held store thread.
        let queued_rx = state.deploy_hooks.signal_kept_read_queued();
        let deploy = server.spawn(crate::server::deployment::deploy_body(
            state.clone(),
            crate::server::deployment::DeployRequest {
                target_schema_hash: String::new(),
                schemas: Vec::new(),
                migrations: Vec::new(),
                permissions: Default::default(),
                allow_dropping_history: false,
            }
            .into(),
        ));
        client
            .block_on(queued_rx)
            .expect("the deploy queues its read");
        // Bob's handshake waits for his session, which the store opens.
        let bob = {
            let state = state.clone();
            std::thread::spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(open_negotiated_ws(
                        addr,
                        &state,
                        AuthorSubject::for_test_bytes([0xb0; 16]),
                    ))
            })
        };

        let alice = client.block_on(async {
            tokio::time::timeout(PROMPT, connect_async(ws_url(addr, state.app_id))).await
        });
        assert!(
            matches!(alice, Ok(Ok(_))),
            "Alice's upgrade is answered while the store thread is busy"
        );
        let health = client.block_on(async {
            tokio::time::timeout(PROMPT, async {
                let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
                tcp.write_all(b"GET /health HTTP/1.1\r\nhost: core\r\nconnection: close\r\n\r\n")
                    .await
                    .unwrap();
                let mut status = [0u8; 12];
                tcp.read_exact(&mut status).await.unwrap();
                status
            })
            .await
        });
        assert_eq!(
            health.as_ref().map(|status| &status[..]),
            Ok(&b"HTTP/1.1 200"[..]),
            "/health answers while the store thread is busy"
        );
        assert!(!bob.is_finished(), "Bob's hello waits for the store");

        release.send(()).unwrap();
        bob.join().expect("Bob negotiates once the store is free");
        let _ = server.block_on(deploy).expect("deploy task");
        server.block_on(async {
            state.shutdown.request_shutdown();
            state.run_shutdown_finalization().await;
        });
    }

    /// `wire-early-accept-v1`: a client that offered `FEATURE_EARLY_ACCEPT`
    /// hears `Accepted` at once while the store thread is held, then
    /// `Progress` that turns to `CoreBusy`, and finally the server hello. A
    /// client that did not offer it hears nothing until the hello, as from
    /// a core that predates the feature.
    #[test]
    fn a_core_with_a_busy_store_says_so_to_a_client_that_asked() {
        let server = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let data_dir = tempfile::tempdir().unwrap();
        let state = server.block_on(async {
            ServerBuilder::new(AppId::random())
                .with_auth_config(AuthConfig {
                    admin_secret: Some("admin-secret".to_owned()),
                    ..Default::default()
                })
                .with_storage(StorageBackend::Persistent {
                    path: data_dir.path().to_path_buf(),
                })
                .with_schema(Schema::new())
                .with_core_server_shell_schema(ws_public_schema_convert())
                .build()
                .await
                .expect("build durable state")
                .state
        });
        let addr = server.block_on(start_ws_test_server(state.clone()));
        let release = state.runtime().expect("runtime").hold_owner_for_test();
        let identity = AuthorSubject::for_test_bytes([0xc0; 16]);
        let client = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        client.block_on(async {
            type Ws = tokio_tungstenite::WebSocketStream<
                tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
            >;
            async fn next_frame(ws: &mut Ws, wait: Duration) -> Option<WireFrame> {
                let message = tokio::time::timeout(wait, ws.next()).await.ok()?;
                let WsMessage::Binary(batch) = message?.expect("websocket result") else {
                    panic!("expected a binary frame batch");
                };
                let frames: Vec<Vec<u8>> = postcard::from_bytes(&batch).unwrap();
                assert_eq!(frames.len(), 1);
                Some(decode_frame(&frames[0]).expect("a wire frame"))
            }
            async fn send_hello(ws: &mut Ws, prelude: Vec<u8>, features: u64) {
                ws.send(WsMessage::Binary(prelude.into())).await.unwrap();
                ws.send(WsMessage::Binary(
                    ws_client_hello_batch_with_features(features).into(),
                ))
                .await
                .unwrap();
            }
            let (mut early, _) = connect_async(ws_url(addr, state.app_id)).await.unwrap();
            send_hello(
                &mut early,
                ws_prelude(identity),
                jazz::wire::FEATURE_EARLY_ACCEPT,
            )
            .await;
            let (mut legacy, _) = connect_async(ws_url(addr, state.app_id)).await.unwrap();
            send_hello(&mut legacy, ws_prelude(identity), 0).await;

            assert_eq!(
                next_frame(&mut early, Duration::from_secs(2)).await,
                Some(WireFrame::Accepted),
                "the core accepts at once, before the store is free"
            );
            let mut stages = Vec::new();
            while stages.last() != Some(&jazz::wire::WireProgressStage::CoreBusy) {
                match next_frame(&mut early, Duration::from_secs(5)).await {
                    Some(WireFrame::Progress(progress)) => stages.push(progress.stage),
                    other => panic!("expected progress while the store is held, got {other:?}"),
                }
            }
            assert_eq!(stages[0], jazz::wire::WireProgressStage::OpeningSession);
            assert!(
                next_frame(&mut legacy, Duration::from_millis(300))
                    .await
                    .is_none(),
                "a client that did not ask hears nothing before the hello"
            );

            release.send(()).unwrap();
            loop {
                match next_frame(&mut early, Duration::from_secs(10)).await {
                    Some(WireFrame::Progress(_)) => continue,
                    Some(WireFrame::Hello(hello)) => {
                        assert_eq!(hello.features & jazz::wire::FEATURE_EARLY_ACCEPT, 0);
                        break;
                    }
                    other => panic!("expected the server hello, got {other:?}"),
                }
            }
            assert!(matches!(
                next_frame(&mut legacy, Duration::from_secs(10)).await,
                Some(WireFrame::Hello(_))
            ));
        });
        server.block_on(async {
            state.shutdown.request_shutdown();
            state.run_shutdown_finalization().await;
        });
    }

    // Internal route-boundary guard: WebSocket message boundaries are not
    // observable through the public JazzClient facade. Two real Db clients and
    // the public websocket route are therefore required to prove that a fate
    // already made Global is emitted before a later input frame is ingested.
    #[tokio::test(flavor = "current_thread")]
    async fn ws_flushes_early_global_fate_before_later_batch_frames() {
        let state = make_ws_convergence_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let client = TestClient::new(ws_public_schema_convert(), 0xa1, 0xa100).await;
        let mut ws =
            open_negotiated_ws(addr, &state, AuthorSubject::for_test_bytes([0xa1; 16])).await;

        let (_, setup_attachment) = settle_ws_todos_query(&client, &mut ws).await;
        client.detach_query(setup_attachment);

        let early_tx = client.write_todo_tx_id("early fate");
        let mut final_tx = early_tx;
        for index in 0..32 {
            final_tx = client.write_todo_tx_id(&format!("later fate {index}"));
        }
        let outbound = client.tick_take();
        assert!(outbound.len() > 1, "import must contain later input frames");
        ws.send(WsMessage::Binary(ws_frame_batch(&outbound).into()))
            .await
            .expect("send one batched import message");

        client.received.borrow_mut().clear();
        tokio::time::timeout(WS_PUMP_DEADLINE, async {
            let mut saw_early = false;
            loop {
                let frames = receive_required_ws_encoded_frames(&mut ws).await;
                let outgoing = client.receive_tick_take(frames);
                let fates = client
                    .received
                    .borrow_mut()
                    .drain(..)
                    .filter_map(|message| {
                        if let SyncMessage::Fate { id, .. } = message {
                            Some(id.time.0)
                        } else {
                            None
                        }
                    })
                    .collect::<Vec<_>>();
                if !fates.is_empty() && !saw_early {
                    assert!(
                        fates.contains(&early_tx),
                        "first semantic fate response must contain the early transaction"
                    );
                    assert!(
                        !fates.contains(&final_tx),
                        "final transaction must not be ingested before early fate is flushed"
                    );
                    saw_early = true;
                }
                if !outgoing.is_empty() {
                    ws.send(WsMessage::Binary(ws_frame_batch(&outgoing).into()))
                        .await
                        .expect("return transport credits");
                }
                if fates.contains(&final_tx) {
                    assert!(saw_early);
                    break;
                }
            }
        })
        .await
        .expect("server continues ingesting the batch through final fate");
    }

    // Internal route-boundary test: this exercises the public websocket
    // route with two real jazz::Db clients. The reader registers a query and
    // receives empty coverage before the writer uploads a later row; convergence
    // must arrive through the maintained subscription path without the reader
    // re-propagating its query.
    #[tokio::test(flavor = "current_thread")]
    async fn ws_empty_covered_reader_receives_later_writer_row_without_repropagating() {
        let state = make_ws_convergence_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let schema = ws_public_schema_convert();
        let client_b = TestClient::new(schema.clone(), 0xb2, 0xb200).await;
        let mut ws_b =
            open_negotiated_ws(addr, &state, AuthorSubject::for_test_bytes([0xb2; 16])).await;
        let (client_b_todos, client_b_todos_attachment) = client_b.attach_todos_query();

        let start = tokio::time::Instant::now();
        while !client_b.remote_attachment_is_covered(&client_b_todos_attachment)
            && start.elapsed() < WS_PUMP_DEADLINE
        {
            let _ = pump_core_websocket_transport_once(&client_b, &mut ws_b).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            client_b.remote_attachment_is_covered(&client_b_todos_attachment),
            "reader query must be covered by the initial empty server response"
        );
        assert!(
            client_b
                .remote_todo_titles(&client_b_todos)
                .await
                .is_empty(),
            "reader should settle the initial covered result as empty"
        );
        let client_a = TestClient::new(schema, 0xa1, 0xa100).await;
        let mut ws_a =
            open_negotiated_ws(addr, &state, AuthorSubject::for_test_bytes([0xa1; 16])).await;
        let _inserted = client_a.insert_todo("after empty coverage");

        let start = tokio::time::Instant::now();
        let mut writer_sent = 0;
        let mut reader_received_push = 0;
        while client_b
            .remote_todo_titles(&client_b_todos)
            .await
            .is_empty()
            && start.elapsed() < WS_PUMP_DEADLINE
        {
            let (sent, _) = pump_core_websocket_transport_once(&client_a, &mut ws_a).await;
            writer_sent += sent;
            reader_received_push +=
                receive_core_websocket_transport_push_once(&client_b, &mut ws_b).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert!(
            writer_sent > 0,
            "writer must upload the later row through the websocket route"
        );
        assert!(
            reader_received_push > 0,
            "reader must receive an unsolicited server push without re-propagating the query"
        );
        assert_eq!(
            client_b.remote_todo_titles(&client_b_todos).await,
            vec!["after empty coverage".to_owned()]
        );
        client_b.detach_query(client_b_todos_attachment);
    }

    // Internal route-boundary guard: public client APIs do not expose a way to
    // deliberately skip one websocket read. This forces that scheduling edge
    // and proves an idle transport pump still consumes the queued response.
    #[tokio::test(flavor = "current_thread")]
    async fn ws_idle_pump_drains_response_after_missed_first_receive() {
        let state = make_ws_convergence_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let client = TestClient::new(ws_public_schema_convert(), 0xb2, 0xb200).await;
        let mut ws =
            open_negotiated_ws(addr, &state, AuthorSubject::for_test_bytes([0xb2; 16])).await;

        let (_, setup_attachment) = settle_ws_todos_query(&client, &mut ws).await;
        client.detach_query(setup_attachment);
        let (_todos, attachment) = client.attach_todos_query();

        let (sent, received) =
            pump_core_websocket_transport_once_with_first_receive(&client, &mut ws, false).await;
        assert!(
            sent > 0,
            "the query registration must reach the websocket route"
        );
        assert_eq!(
            received, 0,
            "the first pump deliberately skips its response"
        );
        assert!(
            !client.remote_attachment_is_covered(&attachment),
            "the queued response must not be applied before the idle pump reads it"
        );

        // Server scheduling is independent of this client. Retry the idle
        // receive window until coverage arrives, but never permit new client
        // work to make the response observable accidentally.
        let start = tokio::time::Instant::now();
        let mut received = 0;
        while !client.remote_attachment_is_covered(&attachment)
            && start.elapsed() < WS_PUMP_DEADLINE
        {
            let (sent, newly_received) = pump_core_websocket_transport_once(&client, &mut ws).await;
            assert_eq!(sent, 0, "idle pumps must have no new client work");
            received += newly_received;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            received > 0,
            "the idle pump must consume the queued response"
        );
        assert!(
            client.remote_attachment_is_covered(&attachment),
            "the drained server response must cover the registered query"
        );
        client.detach_query(attachment);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn permissions_publication_reconciles_durable_lineage_after_runtime_bridge_failure() {
        use jazz::tools::public_schema::SchemaHash;
        use jazz::tools::schema_lens::{Lens, LensOp, LensTransform};

        let v1 = SchemaBuilder::new()
            .table(
                PublicTableSchema::builder("todos")
                    .column("old_title", ColumnType::Text)
                    .column("done", ColumnType::Boolean),
            )
            .build();
        let v2 = SchemaBuilder::new()
            .table(
                PublicTableSchema::builder("todos")
                    .column("title", ColumnType::Text)
                    .column("done", ColumnType::Boolean),
            )
            .build();
        let v1_hash = SchemaHash::compute(&v1);
        let v2_hash = SchemaHash::compute(&v2);
        let (v1_source, v2_source) = (v1.clone(), v2.clone());
        let state = ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .with_schema(v1)
            .build()
            .await
            .expect("build lineage retry server")
            .state;

        // Internal fault setup is necessary because the public admin routes
        // persist and bridge together: they cannot deterministically stop
        // between those operations. Simulate that failed bridge here, but
        // observe recovery only through HTTP and real websocket Db clients.
        state
            .catalogue
            .publish_schema(&state.catalogue_store, v2)
            .expect("persist target schema");
        let mut transform = LensTransform::new();
        transform.push(
            LensOp::RenameColumn {
                table: "todos".to_owned(),
                old_name: "old_title".to_owned(),
                new_name: "title".to_owned(),
            },
            false,
        );
        let lens = Lens::new(v1_hash, v2_hash, transform);
        state
            .catalogue
            .publish_lens(&state.catalogue_store, &lens)
            .expect("persist target lineage");
        // Clients ship the app's versions and lenses (SPEC 10.7), so they
        // store `title` where the authority does.
        let bundled = |node: u8, row: u64| {
            DbConfig::new(
                ws_public_schema_convert(),
                DbIdentity {
                    node: NodeUuid::from_bytes([node; 16]),
                    author: AuthorSubject::for_test_bytes([node; 16]),
                },
            )
            .with_id_source(SeededRowIdSource::new(row))
            .with_migrations(
                vec![JazzSchema::new(&v1_source).expect("v1 compiles")],
                vec![
                    jazz::tools::schema_lens::runtime::compile_lens(&lens, &v1_source, &v2_source)
                        .expect("lens compiles"),
                ],
            )
        };

        let addr = start_ws_test_server(state.clone()).await;
        let policies = public_table_policies().with_select(PolicyExpr::eq_session(
            "title",
            vec!["identity".to_owned(), "subject".to_owned()],
        ));
        let response = crate::http_client()
            .post(format!("http://{addr}/apps/{}/admin/bundles", state.app_id))
            .header("X-Jazz-Admin-Secret", "admin-secret")
            .header("Content-Type", "application/json")
            .body(
                serde_json::json!({
                    "targetSchemaHash": v2_hash.to_string(),
                    "schemas": [], "migrations": [],
                    "permissions": { "todos": policies },
                })
                .to_string(),
            )
            .send()
            .await
            .expect("publish permissions through admin route");
        let status = response.status();
        let body = response.text().await.expect("permissions response body");
        assert_eq!(status, reqwest::StatusCode::OK, "{body}");

        let reader_identity = AuthorSubject::for_test_bytes([0xb2; 16]);
        let (_, visible_title) = issuer_and_subject(reader_identity);
        let writer = TestClient::open(bundled(0xa1, 0xa100)).await;
        let mut writer_ws =
            open_negotiated_ws(addr, &state, AuthorSubject::for_test_bytes([0xa1; 16])).await;
        let (_, writer_attachment) = settle_ws_todos_query(&writer, &mut writer_ws).await;
        for title in [visible_title.as_str(), "hidden"] {
            let write = writer.write_todo(title);
            assert!(
                matches!(
                    settle_ws_write(&writer, &mut writer_ws, &write).await,
                    Some(Ok(()))
                ),
                "the authority must accept the fixture row before the reader queries"
            );
        }
        writer.detach_query(writer_attachment);

        let reader = TestClient::open(bundled(0xb2, 0xb200)).await;
        let mut reader_ws = open_negotiated_ws_session(addr, &state, reader_identity).await;
        let (query, attachment) = settle_ws_todos_query(&reader, &mut reader_ws).await;
        assert_eq!(
            reader.remote_todo_titles(&query).await,
            vec![visible_title],
            "the recovered permissions must expose the allowed row and hide the other row"
        );
        reader.detach_query(attachment);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ws_reader_query_covered_empty_when_existing_row_hidden_by_read_policy() {
        let schema = ws_private_docs_schema_convert();
        let state = ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .build()
            .await
            .expect("build websocket private docs test state")
            .state;
        publish_source_bundle(&state, &schema.public_schema().clone()).await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let bob = AuthorSubject::for_test_bytes([0xb2; 16]);
        let client_a = TestClient::new(schema.clone(), 0xa1, 0xa100).await;
        let mut ws_a = open_negotiated_ws_session(addr, &state, alice).await;
        let _inserted = client_a.insert_private_doc("alice private", alice);

        let start = tokio::time::Instant::now();
        let mut writer_sent = 0;
        while writer_sent == 0 && start.elapsed() < WS_PUMP_DEADLINE {
            let (sent, _) = pump_core_websocket_transport_once(&client_a, &mut ws_a).await;
            writer_sent += sent;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            writer_sent > 0,
            "Alice must upload the private row through the websocket route"
        );

        let client_b = TestClient::new(schema, 0xb2, 0xb200).await;
        let mut ws_b = open_negotiated_ws_session(addr, &state, bob).await;
        let (client_b_docs, client_b_docs_attachment) = client_b.attach_table_query("docs");

        let start = tokio::time::Instant::now();
        while !client_b.remote_attachment_is_covered(&client_b_docs_attachment)
            && start.elapsed() < WS_PUMP_DEADLINE
        {
            let _ = pump_core_websocket_transport_once(&client_b, &mut ws_b).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert!(
            client_b.remote_attachment_is_covered(&client_b_docs_attachment),
            "Bob's docs query must be covered by the websocket route"
        );
        assert!(
            client_b.remote_titles(&client_b_docs).await.is_empty(),
            "Bob must receive empty remote rows for Alice's private row"
        );
    }

    async fn wait_for_ws_live_admissions(
        state: &ServerState,
        key: WebSocketAdmissionKey,
        predicate: impl Fn(usize) -> bool,
    ) -> usize {
        let start = tokio::time::Instant::now();
        let mut live = ws_live_admissions_for(state, key);
        while !predicate(live) && start.elapsed() < WS_SETTLE_DEADLINE {
            tokio::time::sleep(Duration::from_millis(25)).await;
            live = ws_live_admissions_for(state, key);
        }
        live
    }

    async fn make_ws_capped_test_state(per_user_cap: usize) -> Arc<ServerState> {
        let source = ws_public_schema_convert().public_schema().clone();
        let state = ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .with_max_websocket_connections_per_user(per_user_cap)
            .build()
            .await
            .expect("build capped websocket test state")
            .state;
        publish_source_bundle(&state, &source).await;
        state
    }

    enum WsOpen {
        Admitted(Box<TestWs>),
        Refused(WireError),
    }

    /// Open a public session for `identity` and report whether the server
    /// answered with its Hello or refused the session with a WireError.
    async fn open_ws_session_outcome(
        addr: std::net::SocketAddr,
        state: &Arc<ServerState>,
        identity: AuthorSubject,
    ) -> WsOpen {
        let bundle = current_bundle(addr, state).await;
        let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
            .await
            .expect("connect websocket");
        ws.send(WsMessage::Binary(
            ws_pinned_session_prelude(identity, &bundle).into(),
        ))
        .await
        .expect("send websocket prelude");
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(0).into(),
        ))
        .await
        .expect("send websocket hello");
        let response = tokio::time::timeout(WS_SETTLE_DEADLINE, ws.next())
            .await
            .expect("wait for the server's answer")
            .expect("websocket frame")
            .expect("websocket result");
        let frames = decode_ws_message(&response);
        match frames.as_slice() {
            [WireFrame::Hello(_)] => WsOpen::Admitted(Box::new(ws)),
            [WireFrame::Error(error)] => WsOpen::Refused(error.clone()),
            other => panic!("expected a server hello or error, got {other:?}"),
        }
    }

    fn admitted(outcome: WsOpen, label: &str) -> TestWs {
        match outcome {
            WsOpen::Admitted(ws) => *ws,
            WsOpen::Refused(error) => panic!("{label}: refused: {error:?}"),
        }
    }

    fn assert_cap_refusal(outcome: WsOpen, cap: usize, label: &str) {
        let WsOpen::Refused(error) = outcome else {
            panic!("{label}: a connection past the per-user cap must be refused");
        };
        assert_eq!(error.code, WireErrorCode::Backpressure, "{label}");
        assert_eq!(
            error.retry,
            WireRetry::Later,
            "{label}: a cap refusal must be retryable, so the client backs off"
        );
        assert!(
            error.message.contains("connection cap per user")
                && error.message.contains(&cap.to_string()),
            "{label}: the refusal must name the cap: {}",
            error.message
        );
    }

    /// Ping `ws` and wait for its pong, failing if the server closed or
    /// evicted it instead. The server reads the ping, so this also counts as
    /// hearing from this peer.
    async fn assert_ws_answers_ping(ws: &mut TestWs, label: &str) {
        let payload = label.as_bytes().to_vec();
        ws.send(WsMessage::Ping(payload.clone().into()))
            .await
            .unwrap_or_else(|error| panic!("{label}: send ping: {error}"));
        tokio::time::timeout(WS_SETTLE_DEADLINE, async {
            loop {
                match ws.next().await {
                    Some(Ok(WsMessage::Pong(got))) if got.as_ref() == payload.as_slice() => {
                        return;
                    }
                    Some(Ok(WsMessage::Binary(bytes))) => {
                        for frame in decode_ws_message(&WsMessage::Binary(bytes)) {
                            if let WireFrame::Error(error) = frame {
                                panic!("{label}: server sent {error:?}");
                            }
                        }
                    }
                    Some(Ok(WsMessage::Close(frame))) => panic!("{label}: closed: {frame:?}"),
                    Some(Ok(_)) => {}
                    Some(Err(error)) => panic!("{label}: socket failed: {error}"),
                    None => panic!("{label}: socket ended"),
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{label}: no pong"));
    }

    /// An admission owner whose clock has already run for an hour, so a test
    /// can date a link's `last_heard` as far back as it needs.
    fn aged_admission_owner(per_identity_cap: usize) -> Arc<WebSocketAdmissionState> {
        let owner = WebSocketAdmissionState::new(per_identity_cap);
        Arc::new(WebSocketAdmissionState {
            clock_origin: std::time::Instant::now()
                .checked_sub(Duration::from_secs(3600))
                .expect("an hour-old instant"),
            ..owner
        })
    }

    fn admission_test_key(byte: u8) -> WebSocketAdmissionKey {
        WebSocketAdmissionKey {
            app_id: AppId::random(),
            identity: AuthorSubject::for_test_bytes([byte; 16]),
        }
    }

    fn registry_len(owner: &WebSocketAdmissionState, key: WebSocketAdmissionKey) -> usize {
        owner
            .registry
            .lock()
            .unwrap()
            .by_key
            .get(&key)
            .map_or(0, VecDeque::len)
    }

    // Live links are never evicted: at the cap, with every link heard from
    // within a keepalive, the newcomer is refused retryably and nothing is
    // evicted.
    #[test]
    fn per_identity_cap_refuses_the_newcomer_when_every_link_is_live() {
        let owner = aged_admission_owner(4);
        let key = admission_test_key(0x51);
        let mut links: Vec<_> = (0..4)
            .map(|_| ws_register_admission(Arc::clone(&owner), key, true).expect("under the cap"))
            .collect();
        for link in &links {
            link.heard();
        }

        let refused = ws_register_admission(Arc::clone(&owner), key, true)
            .err()
            .expect("the fifth link of an identity at cap 4 is refused");
        assert_eq!(refused, WebSocketAdmissionRefused { cap: 4 });
        assert_eq!(refused.into_wire().retry, WireRetry::Later);
        for link in &mut links {
            assert!(
                link.evict_rx.try_recv().is_err(),
                "a live link is never evicted"
            );
        }
        assert_eq!(registry_len(&owner, key), 4);
    }

    // Past the cap, a link silent for longer than a keepalive (a zombie) makes
    // room, the quietest first; live links stay.
    #[test]
    fn per_identity_cap_evicts_only_a_zombie_and_the_quietest_first() {
        let owner = aged_admission_owner(4);
        let key = admission_test_key(0x52);
        let mut links: Vec<_> = (0..4)
            .map(|_| ws_register_admission(Arc::clone(&owner), key, true).expect("under the cap"))
            .collect();
        let now = owner.now_ms();
        let silence = u64::try_from(WS_ZOMBIE_SILENCE.as_millis()).unwrap();
        for link in &links {
            link.heard();
        }
        // Two zombies; link 2 has been silent the longest.
        links[1]
            .last_heard
            .store(now - silence - 1_000, Ordering::Relaxed);
        links[2]
            .last_heard
            .store(now - silence - 5_000, Ordering::Relaxed);
        // Quiet, but within the keepalive grace: still live.
        links[3]
            .last_heard
            .store(now - silence + 2_000, Ordering::Relaxed);

        let _fifth =
            ws_register_admission(Arc::clone(&owner), key, true).expect("a zombie makes room");
        assert!(
            links[2].evict_rx.try_recv().is_ok(),
            "the quietest zombie is evicted"
        );
        for index in [0, 1, 3] {
            assert!(
                links[index].evict_rx.try_recv().is_err(),
                "link {index} must stay: one zombie makes room for one link"
            );
        }

        let _sixth = ws_register_admission(Arc::clone(&owner), key, true)
            .expect("the next zombie makes room");
        assert!(links[1].evict_rx.try_recv().is_ok());

        assert_eq!(
            ws_register_admission(Arc::clone(&owner), key, true).err(),
            Some(WebSocketAdmissionRefused { cap: 4 }),
            "with no zombie left the newcomer is refused"
        );
        assert!(links[0].evict_rx.try_recv().is_err());
        assert!(links[3].evict_rx.try_recv().is_err());
        assert_eq!(registry_len(&owner, key), 4);
    }

    // A connection still in its handshake has not been heard from yet but is
    // never a zombie, so a burst never evicts a socket on its first connect.
    #[test]
    fn per_identity_cap_never_evicts_a_connection_still_handshaking() {
        let owner = aged_admission_owner(2);
        let key = admission_test_key(0x53);
        let mut links: Vec<_> = (0..2)
            .map(|_| ws_register_admission(Arc::clone(&owner), key, true).expect("under the cap"))
            .collect();

        assert_eq!(
            ws_register_admission(Arc::clone(&owner), key, true).err(),
            Some(WebSocketAdmissionRefused { cap: 2 })
        );
        for link in &mut links {
            assert!(link.evict_rx.try_recv().is_err());
        }
    }

    // A closed link frees its slot at once.
    #[test]
    fn per_identity_cap_frees_a_slot_when_a_link_closes() {
        let owner = aged_admission_owner(2);
        let key = admission_test_key(0x54);
        let first = ws_register_admission(Arc::clone(&owner), key, true).expect("under the cap");
        let _second = ws_register_admission(Arc::clone(&owner), key, true).expect("under the cap");
        assert!(ws_register_admission(Arc::clone(&owner), key, true).is_err());
        drop(first);
        assert!(ws_register_admission(Arc::clone(&owner), key, true).is_ok());
    }

    // R42 (adopter repro c04): a cold start of six tabs of one signed-in user,
    // all connecting at once. Thin-client tabs hold one socket each, and so
    // does every browser profile or device running the local-first client.
    // Under the default cap, every tab is admitted and stays live.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cold_start_of_six_tabs_for_one_identity_keeps_every_tab() {
        const TABS: usize = 6;
        let state = make_ws_convergence_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let identity = AuthorSubject::for_test_bytes([0x42; 16]);
        let key = WebSocketAdmissionKey {
            app_id: state.app_id,
            identity,
        };

        let mut pending = FuturesUnordered::new();
        for _ in 0..TABS {
            pending.push(open_negotiated_ws_session(addr, &state, identity));
        }
        let mut tabs = Vec::with_capacity(TABS);
        while let Some(ws) = pending.next().await {
            tabs.push(ws);
        }

        assert_eq!(
            wait_for_ws_live_admissions(&state, key, |count| count == TABS).await,
            TABS,
            "every tab of the cold start must stay admitted"
        );
        for (index, tab) in tabs.iter_mut().enumerate() {
            assert_ws_answers_ping(tab, &format!("tab {index}")).await;
        }
        assert_eq!(ws_live_admissions_for(&state, key), TABS);
    }

    // R42 on rc.1: with tabs past the cap, the old newest-wins eviction made
    // tabs evict each other in a loop (hundreds of reconnects a minute). Now
    // the tab past the cap is refused with a retryable error naming the cap,
    // and every admitted tab stays live.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn tabs_past_the_per_user_cap_are_refused_retryably_and_admitted_tabs_stay() {
        const CAP: usize = 4;
        let state = make_ws_capped_test_state(CAP).await;
        let addr = start_ws_test_server(state.clone()).await;
        let identity = AuthorSubject::for_test_bytes([0x45; 16]);
        let key = WebSocketAdmissionKey {
            app_id: state.app_id,
            identity,
        };

        let mut tabs = Vec::with_capacity(CAP);
        for index in 0..CAP {
            tabs.push(admitted(
                open_ws_session_outcome(addr, &state, identity).await,
                &format!("tab {index}"),
            ));
        }
        for attempt in 0..3 {
            assert_cap_refusal(
                open_ws_session_outcome(addr, &state, identity).await,
                CAP,
                &format!("extra tab, attempt {attempt}"),
            );
        }
        for (index, tab) in tabs.iter_mut().enumerate() {
            assert_ws_answers_ping(tab, &format!("tab {index}")).await;
        }
        assert_eq!(ws_live_admissions_for(&state, key), CAP);

        // A tab that closes frees its slot for the one waiting.
        drop(tabs.pop());
        wait_for_ws_live_admissions(&state, key, |count| count < CAP).await;
        let _waiting = admitted(
            open_ws_session_outcome(addr, &state, identity).await,
            "the waiting tab, once a slot is free",
        );
    }

    // The session loop's answer to a zombie eviction: a retryable error and a
    // close, so a peer that was alive after all comes back like after any drop.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_evicted_zombie_is_told_to_retry_later() {
        let state = make_ws_capped_test_state(4).await;
        let addr = start_ws_test_server(state.clone()).await;
        let identity = AuthorSubject::for_test_bytes([0x46; 16]);
        let key = WebSocketAdmissionKey {
            app_id: state.app_id,
            identity,
        };
        let mut ws = admitted(
            open_ws_session_outcome(addr, &state, identity).await,
            "link",
        );
        {
            let registry = state.websocket_admissions.registry.lock().unwrap();
            let entry = &registry.by_key[&key][0];
            entry.evict_tx.send(WebSocketEviction).unwrap();
        }

        let mut saw_error = None;
        tokio::time::timeout(WS_SETTLE_DEADLINE, async {
            while let Some(msg) = ws.next().await {
                let msg = msg.expect("evicted ws message");
                for frame in decode_ws_message(&msg) {
                    if let WireFrame::Error(error) = frame {
                        saw_error = Some(error);
                    }
                }
                if matches!(msg, WsMessage::Close(_)) {
                    return;
                }
            }
        })
        .await
        .expect("the evicted link must be closed");
        let error = saw_error.expect("eviction carries a WireError");
        assert_eq!(error.code, WireErrorCode::Backpressure);
        assert_eq!(error.retry, WireRetry::Later);
        assert_eq!(
            wait_for_ws_live_admissions(&state, key, |count| count == 0).await,
            0
        );
    }

    // A storm of one identity's connections is bounded by refusing the excess,
    // not by evicting the links already admitted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn peer_identity_storm_is_bounded_by_refusing_the_excess() {
        const CAP: usize = 4;
        let state = make_ws_capped_test_state(CAP).await;
        let addr = start_ws_test_server(state.clone()).await;
        let identity = AuthorSubject::for_test_bytes([0x24; 16]);
        let key = WebSocketAdmissionKey {
            app_id: state.app_id,
            identity,
        };

        let mut pending = FuturesUnordered::new();
        for _ in 0..WS_STORM_SIZE {
            pending.push(open_ws_session_outcome(addr, &state, identity));
        }
        let mut admitted_links = Vec::new();
        let mut refused = 0;
        while let Some(outcome) = pending.next().await {
            match outcome {
                WsOpen::Admitted(ws) => admitted_links.push(*ws),
                outcome @ WsOpen::Refused(_) => {
                    assert_cap_refusal(outcome, CAP, "storm connection");
                    refused += 1;
                }
            }
        }
        assert_eq!(admitted_links.len(), CAP);
        assert_eq!(refused, WS_STORM_SIZE - CAP);
        for (index, ws) in admitted_links.iter_mut().enumerate() {
            assert_ws_answers_ping(ws, &format!("admitted link {index}")).await;
        }
        assert_eq!(ws_live_admissions_for(&state, key), CAP);
    }

    // One identity's storm never touches another identity's links.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn peer_identity_storm_does_not_affect_other_identities() {
        const CAP: usize = 4;
        let state = make_ws_capped_test_state(CAP).await;
        let addr = start_ws_test_server(state.clone()).await;
        let noisy_identity = AuthorSubject::for_test_bytes([0x31; 16]);
        let quiet_identity = AuthorSubject::for_test_bytes([0x32; 16]);
        let quiet_key = WebSocketAdmissionKey {
            app_id: state.app_id,
            identity: quiet_identity,
        };

        let mut quiet = Vec::with_capacity(CAP);
        for index in 0..CAP {
            quiet.push(admitted(
                open_ws_session_outcome(addr, &state, quiet_identity).await,
                &format!("quiet link {index}"),
            ));
        }
        let mut pending = FuturesUnordered::new();
        for _ in 0..WS_STORM_SIZE {
            pending.push(open_ws_session_outcome(addr, &state, noisy_identity));
        }
        let mut noisy = Vec::new();
        while let Some(outcome) = pending.next().await {
            noisy.push(outcome);
        }

        assert_eq!(ws_live_admissions_for(&state, quiet_key), CAP);
        for (index, ws) in quiet.iter_mut().enumerate() {
            assert_ws_answers_ping(ws, &format!("quiet link {index}")).await;
        }
    }

    // The admission cap belongs to each independently built ServerState, even
    // when states serve the same app and authenticated identity.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn websocket_admission_cap_is_scoped_to_server_state() {
        let app_id = AppId::random();
        let mut states = Vec::new();
        for _ in 0..2 {
            let state = ServerBuilder::new(app_id)
                .with_auth_config(AuthConfig {
                    admin_secret: Some("admin-secret".to_owned()),
                    backend_secret: Some("backend-secret".to_owned()),
                    ..Default::default()
                })
                .with_storage(StorageBackend::InMemory)
                .with_max_websocket_connections_per_user(2)
                .build()
                .await
                .expect("build websocket server state")
                .state;
            publish_source_bundle(&state, &ws_public_schema_convert().public_schema().clone())
                .await;
            states.push(state);
        }
        let addr_a = start_ws_test_server(states[0].clone()).await;
        let addr_b = start_ws_test_server(states[1].clone()).await;
        let identity = AuthorSubject::for_test_bytes([0x4a; 16]);

        let mut on_a = Vec::new();
        for index in 0..2 {
            on_a.push(admitted(
                open_ws_session_outcome(addr_a, &states[0], identity).await,
                &format!("link {index} on the first server"),
            ));
        }
        assert_cap_refusal(
            open_ws_session_outcome(addr_a, &states[0], identity).await,
            2,
            "third link on the first server",
        );
        let _on_b = admitted(
            open_ws_session_outcome(addr_b, &states[1], identity).await,
            "the same identity on the second server",
        );
        for (index, ws) in on_a.iter_mut().enumerate() {
            assert_ws_answers_ping(ws, &format!("link {index} on the first server")).await;
        }
    }

    // Route-boundary test: the process connection cap refuses the upgrade
    // itself with a retryable HTTP status, and a closed socket frees its slot.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn websocket_upgrades_beyond_the_connection_cap_get_503() {
        let state = ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .with_max_websocket_connections(2)
            .build()
            .await
            .expect("build capped websocket server state")
            .state;
        publish_source_bundle(&state, &ws_public_schema_convert().public_schema().clone()).await;
        let addr = start_ws_test_server(state.clone()).await;

        let first =
            open_negotiated_ws_session(addr, &state, AuthorSubject::for_test_bytes([1; 16])).await;
        let _second =
            open_negotiated_ws_session(addr, &state, AuthorSubject::for_test_bytes([2; 16])).await;

        match connect_async(ws_url(addr, state.app_id)).await {
            Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
                assert_eq!(
                    response.status(),
                    axum::http::StatusCode::SERVICE_UNAVAILABLE
                );
                assert!(
                    response
                        .headers()
                        .contains_key(axum::http::header::RETRY_AFTER),
                    "a refused upgrade must tell the client when to retry"
                );
            }
            Err(other) => panic!("expected an HTTP 503 refusal, got {other}"),
            Ok(_) => panic!("an upgrade beyond the connection cap must be refused"),
        }

        drop(first);
        tokio::time::timeout(WS_SETTLE_DEADLINE, async {
            while state.shutdown.active_websockets() >= 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("closing a socket frees its connection slot");
        let _third =
            open_negotiated_ws_session(addr, &state, AuthorSubject::for_test_bytes([3; 16])).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn trusted_links_do_not_consume_the_public_session_connection_cap() {
        const CAP: usize = 2;
        let state = make_ws_capped_test_state(CAP).await;
        let addr = start_ws_test_server(state.clone()).await;
        let identity = AuthorSubject::SYSTEM;
        let key = WebSocketAdmissionKey {
            app_id: state.app_id,
            identity,
        };

        let mut links = Vec::new();
        for _ in 0..=CAP {
            links.push(open_negotiated_ws(addr, &state, identity).await);
        }

        assert_eq!(
            ws_live_admissions_for(&state, key),
            0,
            "verified trusted links must not consume the untrusted per-session cap"
        );
        assert_eq!(links.len(), CAP + 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn idle_ws_upgrade_is_not_held_open_indefinitely() {
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
            .await
            .expect("connect idle websocket");

        tokio::time::sleep(WS_HANDSHAKE_READ_TIMEOUT + Duration::from_millis(500)).await;
        let outcome = tokio::time::timeout(Duration::from_secs(2), ws.next()).await;
        assert!(
            matches!(
                outcome,
                Ok(Some(Ok(WsMessage::Close(_)))) | Ok(Some(Err(_))) | Ok(None)
            ),
            "idle websocket upgrade must close after handshake timeout; observed {outcome:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn idle_ws_upgrade_during_shutdown_closes_cleanly() {
        let state = make_ws_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
            .await
            .expect("connect idle websocket");

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(state.shutdown.request_shutdown());

        let outcome = tokio::time::timeout(Duration::from_secs(3), ws.next()).await;
        assert!(
            matches!(
                outcome,
                Ok(Some(Ok(WsMessage::Close(_)))) | Ok(Some(Err(_))) | Ok(None)
            ),
            "idle websocket upgrade must close cleanly under shutdown; observed {outcome:?}"
        );
    }

    // ---- thin clients (SPEC 8.14) ----------------------------------------

    type TestWs = tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >;

    fn private_docs_public_schema() -> Schema {
        SchemaBuilder::new()
            .table(
                PublicTableSchema::builder("docs")
                    .column("title", ColumnType::Text)
                    .column("owner", ColumnType::Text)
                    .policies(public_table_policies().with_select(PolicyExpr::eq_session(
                        "owner",
                        vec!["identity".to_owned(), "subject".to_owned()],
                    ))),
            )
            .build()
    }

    async fn private_docs_state() -> (Arc<ServerState>, Schema) {
        let source = private_docs_public_schema();
        let schema = jazz::schema::JazzSchema::new(&source).expect("thin docs schema compiles");
        let state = ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .build()
            .await
            .expect("build thin test state")
            .state;
        // A createJazz app's store: its backend publishes the deployment
        // as a bundle and pins its sessions to it.
        drop(schema);
        publish_source_bundle(&state, &source).await;
        (state, source)
    }

    async fn open_thin_ws(
        addr: std::net::SocketAddr,
        state: &Arc<ServerState>,
        identity: AuthorSubject,
    ) -> TestWs {
        let bundle = current_bundle(addr, state).await;
        open_negotiated_ws_with_prelude_and_features(
            addr,
            state,
            ws_pinned_session_prelude(identity, &bundle),
            jazz::wire::FEATURE_THIN_RESULTS,
        )
        .await
    }

    async fn send_thin<IO: TestWsIo>(
        ws: &mut tokio_tungstenite::WebSocketStream<IO>,
        id: u64,
        op: jazz::thin::ThinOp,
    ) {
        let frame = encode_frame(&WireFrame::ThinRequest(jazz::thin::ThinRequest { id, op }))
            .expect("encode thin request");
        // A request over one frame goes in parts, a message each.
        for frame in jazz::thin::thin_wire_frames(frame).expect("a thin request in bounds") {
            let batch = postcard::to_allocvec(&vec![frame]).expect("encode thin batch");
            ws.send(WsMessage::Binary(batch.into()))
                .await
                .expect("send thin request");
        }
    }

    /// Thin responses until `done` holds for the ones so far.
    async fn thin_responses_until<IO: TestWsIo>(
        ws: &mut tokio_tungstenite::WebSocketStream<IO>,
        done: impl Fn(&[jazz::thin::ThinResponse]) -> bool,
    ) -> Vec<jazz::thin::ThinResponse> {
        let mut responses = Vec::new();
        let mut parts = jazz::thin::ThinAssembler::default();
        let start = tokio::time::Instant::now();
        // Values of many MiB take seconds to write and read in a debug build.
        let deadline = WS_PUMP_DEADLINE * 6;
        while !done(&responses) || parts.is_joining() {
            let remaining = deadline.saturating_sub(start.elapsed());
            let message = tokio::time::timeout(remaining, ws.next())
                .await
                .unwrap_or_else(|_| {
                    let ids: Vec<u64> = responses.iter().map(|r| r.id).collect();
                    panic!("thin responses so far: {ids:?}")
                })
                .expect("websocket open")
                .expect("websocket message");
            for frame in decode_ws_message(&message) {
                let frame = match frame {
                    WireFrame::ThinPart(part) => match parts.push(part).expect("in bounds") {
                        Some(joined) => jazz::wire::decode_postcard_frame(&joined).unwrap(),
                        None => continue,
                    },
                    frame => frame,
                };
                match frame {
                    WireFrame::ThinResponse(response) => responses.push(response),
                    other => panic!("a thin connection received {other:?}"),
                }
            }
        }
        responses
    }

    async fn thin_answer<IO: TestWsIo>(
        ws: &mut tokio_tungstenite::WebSocketStream<IO>,
        id: u64,
    ) -> jazz::thin::ThinBody {
        let responses =
            thin_responses_until(ws, |responses| responses.iter().any(|r| r.id == id)).await;
        responses
            .into_iter()
            .find(|response| response.id == id)
            .expect("answer")
            .body
    }

    fn doc_cells(title: &str, owner: AuthorSubject) -> Vec<u8> {
        let (_, owner) = issuer_and_subject(owner);
        let descriptor = jazz::records::RecordDescriptor::new([
            ("title", jazz::records::ValueType::String),
            ("owner", jazz::records::ValueType::String),
        ]);
        let record = jazz::records::OwnedRecord::new(
            descriptor
                .create(&[
                    CoreValue::String(title.to_owned()),
                    CoreValue::String(owner),
                ])
                .expect("doc record"),
            descriptor,
        );
        jazz::binding_codec::encode_named_cells(&record).expect("encode doc cells")
    }

    fn docs_query() -> Vec<u8> {
        postcard::to_allocvec(&jazz::query::Query::from("docs")).expect("encode docs query")
    }

    fn remote_read() -> Vec<u8> {
        br#"{"tier":"remote"}"#.to_vec()
    }

    async fn thin_titles(ws: &mut TestWs, id: u64, transaction: Option<&str>) -> Vec<String> {
        send_thin(
            ws,
            id,
            jazz::thin::ThinOp::Query {
                query: docs_query(),
                options: remote_read(),
                transaction: transaction.map(str::to_owned),
            },
        )
        .await;
        let jazz::thin::ThinBody::Rows { rows, .. } = thin_answer(ws, id).await else {
            panic!("the query must answer rows");
        };
        titles_of(jazz::binding_codec::decode_rows(&rows).unwrap())
    }

    fn titles_of(batches: Vec<jazz::binding_codec::DecodedRowBatch>) -> Vec<String> {
        let mut titles: Vec<String> = batches
            .into_iter()
            .flat_map(|batch| batch.rows)
            .filter_map(|row| match row.cells.get("title") {
                Some(CoreValue::String(title)) => Some(title.clone()),
                _ => None,
            })
            .collect();
        titles.sort();
        titles
    }

    async fn bind_thin_schema<IO: TestWsIo>(
        ws: &mut tokio_tungstenite::WebSocketStream<IO>,
        schema: &Schema,
    ) {
        send_thin(
            ws,
            0,
            jazz::thin::ThinOp::Schema {
                schema: serde_json::to_vec(schema).expect("encode public schema"),
            },
        )
        .await;
        assert_eq!(thin_answer(ws, 0).await, jazz::thin::ThinBody::Ok);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_client_reads_results_under_its_own_policies() {
        use jazz::thin::{ThinBody, ThinOp};
        let (state, schema) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let bob = AuthorSubject::for_test_bytes([0xb2; 16]);

        let mut alice_ws = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut alice_ws, &schema).await;
        send_thin(
            &mut alice_ws,
            1,
            ThinOp::Insert {
                table: "docs".to_owned(),
                cells: doc_cells("alice private", alice),
                options: Vec::new(),
                transaction: None,
            },
        )
        .await;
        let ThinBody::Written { seq, .. } = thin_answer(&mut alice_ws, 1).await else {
            panic!("alice's insert must commit");
        };
        assert!(seq > 0);

        send_thin(
            &mut alice_ws,
            2,
            ThinOp::Query {
                query: docs_query(),
                options: remote_read(),
                transaction: None,
            },
        )
        .await;
        let ThinBody::Rows { rows, relation } = thin_answer(&mut alice_ws, 2).await else {
            panic!("alice's query must answer rows");
        };
        assert!(!relation);
        assert_eq!(
            titles_of(jazz::binding_codec::decode_rows(&rows).unwrap()),
            vec!["alice private".to_owned()]
        );

        let mut bob_ws = open_thin_ws(addr, &state, bob).await;
        bind_thin_schema(&mut bob_ws, &schema).await;
        send_thin(
            &mut bob_ws,
            1,
            ThinOp::Query {
                query: docs_query(),
                options: remote_read(),
                transaction: None,
            },
        )
        .await;
        let ThinBody::Rows { rows, .. } = thin_answer(&mut bob_ws, 1).await else {
            panic!("bob's query must answer rows");
        };
        assert!(
            titles_of(jazz::binding_codec::decode_rows(&rows).unwrap()).is_empty(),
            "bob must not see alice's private doc"
        );
    }

    /// A thin client's query as of a past time is answered by the server
    /// as of then, and names the position it was read at; a time later
    /// than the server has settled reads its latest state.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_client_reads_the_past() {
        use jazz::thin::{ThinBody, ThinOp};
        let (state, schema) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let mut ws = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut ws, &schema).await;
        let insert = |title: &str| ThinOp::Insert {
            table: "docs".to_owned(),
            cells: doc_cells(title, alice),
            options: Vec::new(),
            transaction: None,
        };
        send_thin(&mut ws, 1, insert("first")).await;
        assert!(matches!(
            thin_answer(&mut ws, 1).await,
            ThinBody::Written { .. }
        ));
        tokio::time::sleep(Duration::from_millis(5)).await;
        let then = jazz::db::shard::wall_clock_ms();
        tokio::time::sleep(Duration::from_millis(5)).await;
        send_thin(&mut ws, 2, insert("second")).await;
        assert!(matches!(
            thin_answer(&mut ws, 2).await,
            ThinBody::Written { .. }
        ));
        let as_of = |ms: u64| format!(r#"{{"tier":"remote","as_of_ms":{ms}}}"#).into_bytes();
        for (id, ms, expected) in [
            (3, then, vec!["first".to_owned()]),
            (
                4,
                then + 3_600_000,
                vec!["first".to_owned(), "second".to_owned()],
            ),
        ] {
            send_thin(
                &mut ws,
                id,
                ThinOp::Query {
                    query: docs_query(),
                    options: as_of(ms),
                    transaction: None,
                },
            )
            .await;
            let ThinBody::PastRows {
                rows, answered_at, ..
            } = thin_answer(&mut ws, id).await
            else {
                panic!("a read of the past answers past rows");
            };
            assert_eq!(
                titles_of(jazz::binding_codec::decode_rows(&rows).unwrap()),
                expected
            );
            let answered = jazz::db::shard::hlc_ms(answered_at);
            if id == 3 {
                assert_eq!(answered, then);
            } else {
                assert!(answered < then + 3_600_000 && answered > then, "{answered}");
            }
        }
    }

    /// A connection's prelude, `Hello` and `frames` sent back to back,
    /// without waiting for the server's `Hello`, as a pipelining thin client
    /// sends them (SPEC §8.1.2).
    async fn send_ahead_of_hello(
        addr: std::net::SocketAddr,
        state: &Arc<ServerState>,
        prelude: Vec<u8>,
        requests: Vec<jazz::thin::ThinRequest>,
    ) -> TestWs {
        let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
            .await
            .expect("connect websocket");
        ws.send(WsMessage::Binary(prelude.into())).await.unwrap();
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(jazz::wire::FEATURE_THIN_RESULTS).into(),
        ))
        .await
        .unwrap();
        for request in requests {
            let frame = encode_frame(&WireFrame::ThinRequest(request)).unwrap();
            let batch = postcard::to_allocvec(&vec![frame]).unwrap();
            ws.send(WsMessage::Binary(batch.into())).await.unwrap();
        }
        ws
    }

    fn insert_doc(id: u64, title: &str, owner: AuthorSubject) -> jazz::thin::ThinRequest {
        jazz::thin::ThinRequest {
            id,
            op: jazz::thin::ThinOp::Insert {
                table: "docs".to_owned(),
                cells: doc_cells(title, owner),
                options: Vec::new(),
                transaction: None,
            },
        }
    }

    // Pipelining (SPEC §8.1.2, §8.14): a thin client sends its schema and
    // first requests right behind its `Hello`. The server reads none of them
    // before it admitted the connection and said hello, then serves them in
    // order, each against the schema declared before it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_requests_sent_before_the_servers_hello_are_served_in_order() {
        use jazz::thin::{ThinBody, ThinOp, ThinRequest};
        let (state, schema) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let bundle = current_bundle(addr, &state).await;
        let mut ws = send_ahead_of_hello(
            addr,
            &state,
            ws_pinned_session_prelude(alice, &bundle),
            vec![
                ThinRequest {
                    id: 0,
                    op: ThinOp::Schema {
                        schema: serde_json::to_vec(&schema).unwrap(),
                    },
                },
                insert_doc(1, "first", alice),
                insert_doc(2, "second", alice),
                ThinRequest {
                    id: 3,
                    op: ThinOp::Query {
                        query: docs_query(),
                        options: remote_read(),
                        transaction: None,
                    },
                },
            ],
        )
        .await;

        let hello = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("an answer")
            .expect("a frame")
            .expect("a message");
        assert!(
            matches!(decode_ws_message(&hello).as_slice(), [WireFrame::Hello(_)]),
            "the server says hello before it answers anything sent ahead"
        );
        let responses = thin_responses_until(&mut ws, |responses| responses.len() >= 4).await;
        assert_eq!(
            responses
                .iter()
                .map(|response| response.id)
                .collect::<Vec<_>>(),
            vec![0, 1, 2, 3],
            "answered in the order sent"
        );
        assert_eq!(responses[0].body, ThinBody::Ok);
        let (ThinBody::Written { seq: first, .. }, ThinBody::Written { seq: second, .. }) =
            (&responses[1].body, &responses[2].body)
        else {
            panic!("both inserts commit: {responses:?}");
        };
        assert!(first < second, "committed in the order sent");
        let ThinBody::Rows { rows, .. } = &responses[3].body else {
            panic!("the query answers rows: {:?}", responses[3]);
        };
        assert_eq!(
            titles_of(jazz::binding_codec::decode_rows(rows).unwrap()),
            vec!["first".to_owned(), "second".to_owned()],
            "the query, sent after both inserts, sees them"
        );
    }

    // A connection refused before its `Hello` never reads what was sent
    // behind the client's: nothing sent ahead takes effect.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_connection_takes_nothing_sent_ahead_of_the_servers_hello() {
        use jazz::thin::{ThinOp, ThinRequest};
        let (state, schema) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let schema_request = || ThinRequest {
            id: 0,
            op: ThinOp::Schema {
                schema: serde_json::to_vec(&schema).unwrap(),
            },
        };
        // Refused at admission: a user session not pinned to the app's
        // bundle, and a prelude that is not JSON.
        for prelude in [ws_session_prelude(alice), b"not json".to_vec()] {
            let mut ws = send_ahead_of_hello(
                addr,
                &state,
                prelude,
                vec![schema_request(), insert_doc(1, "refused", alice)],
            )
            .await;
            let mut frames = Vec::new();
            while let Ok(Some(Ok(message))) =
                tokio::time::timeout(Duration::from_secs(5), ws.next()).await
            {
                frames.extend(decode_ws_message(&message));
            }
            assert!(
                matches!(frames.as_slice(), [WireFrame::Error(_)]),
                "refused with one error, then closed, answering nothing sent ahead: {frames:?}"
            );
        }

        let mut ws = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut ws, &schema).await;
        assert!(
            thin_titles(&mut ws, 1, None).await.is_empty(),
            "no insert sent ahead of a refusal was written"
        );
    }

    /// Publish the docs schema with `select` as its read policy, as a
    /// backend publishes its bundle on boot: the answer's status and body.
    async fn post_docs_bundle(
        addr: std::net::SocketAddr,
        state: &Arc<ServerState>,
        schema: &Schema,
        select: PolicyExpr,
    ) -> (reqwest::StatusCode, serde_json::Value) {
        let hash = jazz::tools::public_schema::SchemaHash::compute(schema).to_string();
        let response = crate::http_client()
            .post(format!("http://{addr}/apps/{}/admin/bundles", state.app_id))
            .header("X-Jazz-Admin-Secret", "admin-secret")
            .header("Content-Type", "application/json")
            .body(
                serde_json::json!({
                    "targetSchemaHash": hash,
                    "schemas": [{ "hash": hash, "schema": schema }],
                    "migrations": [],
                    "permissions": { "docs": public_table_policies().with_select(select) },
                })
                .to_string(),
            )
            .send()
            .await
            .expect("publish bundle");
        let status = response.status();
        let body: serde_json::Value = response.json().await.expect("bundle response");
        (status, body)
    }

    /// Publish the docs schema as a bundle whose docs read by `select`
    /// (createJazz's `/bundles`); its hex id.
    async fn publish_docs_bundle(
        addr: std::net::SocketAddr,
        state: &Arc<ServerState>,
        schema: &Schema,
        select: PolicyExpr,
    ) -> String {
        let (status, body) = post_docs_bundle(addr, state, schema, select).await;
        assert_eq!(status, reqwest::StatusCode::OK, "{body}");
        body["bundle"].as_str().expect("bundle id").to_owned()
    }

    fn pinned_thin_prelude(identity: AuthorSubject, bundle: Option<&str>) -> Vec<u8> {
        let mut prelude: serde_json::Value =
            serde_json::from_slice(&ws_session_prelude(identity)).unwrap();
        if let Some(bundle) = bundle {
            prelude["bundle"] = serde_json::json!(bundle);
        }
        prelude.to_string().into_bytes()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_sessions_pinned_to_a_bundle_are_governed_by_its_policies() {
        // A createJazz app's store: its backend publishes every deployment
        // as a bundle, starting from no schema.
        let schema = private_docs_public_schema();
        let state = ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .build()
            .await
            .expect("build bundle test state")
            .state;
        let addr = start_ws_test_server(state.clone()).await;
        // Two deployments publish their own policies: one reads every doc,
        // one none.
        let open = publish_docs_bundle(addr, &state, &schema, PolicyExpr::True).await;
        let closed = publish_docs_bundle(addr, &state, &schema, PolicyExpr::False).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let bob = AuthorSubject::for_test_bytes([0xb2; 16]);
        let features = jazz::wire::FEATURE_THIN_RESULTS;

        let mut alice_ws = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            pinned_thin_prelude(alice, Some(&closed)),
            features,
        )
        .await;
        bind_thin_schema(&mut alice_ws, &schema).await;
        send_thin(
            &mut alice_ws,
            1,
            jazz::thin::ThinOp::Insert {
                table: "docs".to_owned(),
                cells: doc_cells("alice's", alice),
                options: Vec::new(),
                transaction: None,
            },
        )
        .await;
        assert!(matches!(
            thin_answer(&mut alice_ws, 1).await,
            jazz::thin::ThinBody::Written { .. }
        ));
        assert!(
            thin_titles(&mut alice_ws, 2, None).await.is_empty(),
            "the closed bundle reads nothing, not even alice's own doc"
        );

        let mut bob_ws = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            pinned_thin_prelude(bob, Some(&open)),
            features,
        )
        .await;
        bind_thin_schema(&mut bob_ws, &schema).await;
        assert_eq!(
            thin_titles(&mut bob_ws, 1, None).await,
            vec!["alice's".to_owned()],
            "the open bundle reads alice's doc"
        );

        // Once bundles are published, an unpinned user session is refused,
        // as a sync session is, and so is a pin to a bundle never published.
        // Both are refused for good, so the client reports them.
        let thin = jazz::wire::FEATURE_THIN_RESULTS;
        let refused = thin_refusal(addr, &state, pinned_thin_prelude(bob, None), thin).await;
        assert!(
            refused.message.contains("served through createJazz"),
            "{refused:?}"
        );
        assert_eq!(
            (refused.code, refused.retry),
            (WireErrorCode::AuthFailed, WireRetry::Never)
        );
        let unknown = "cd".repeat(32);
        let unknown_pin = || pinned_thin_prelude(bob, Some(&unknown));
        // A sync session pinned to it is refused the same way.
        for features in [thin, 0] {
            let refused = thin_refusal(addr, &state, unknown_pin(), features).await;
            assert!(
                refused.message.contains("is not published on this store"),
                "{refused:?}"
            );
            assert_eq!(
                (refused.code, refused.retry),
                (WireErrorCode::AuthFailed, WireRetry::Never),
                "a pin to an unknown bundle is refused for good (features {features})"
            );
        }
    }

    /// A bundle test's store: no schema until its backend publishes one.
    async fn bundle_test_state() -> Arc<ServerState> {
        ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .build()
            .await
            .expect("build bundle test state")
            .state
    }

    /// The next error frame `ws` receives, skipping anything else (a sync
    /// session's catalogue, a thin session's answers), or `None` when
    /// none comes within `wait`.
    async fn next_wire_error(ws: &mut TestWs, wait: Duration) -> Option<WireError> {
        tokio::time::timeout(wait, async {
            loop {
                let message = ws.next().await?.ok()?;
                let WsMessage::Binary(bytes) = &message else {
                    continue;
                };
                let Ok(encoded) = postcard::from_bytes::<Vec<Vec<u8>>>(bytes) else {
                    continue;
                };
                for frame in encoded {
                    if let Ok(WireFrame::Error(error)) = decode_frame(&frame) {
                        return Some(error);
                    }
                }
            }
        })
        .await
        .ok()
        .flatten()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_new_bundle_ends_the_sessions_pinned_to_other_bundles() {
        let schema = private_docs_public_schema();
        let state = bundle_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let first = publish_docs_bundle(addr, &state, &schema, PolicyExpr::True).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let bob = AuthorSubject::for_test_bytes([0xb2; 16]);
        let mut sync_ws = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            pinned_thin_prelude(alice, Some(&first)),
            0,
        )
        .await;
        let mut thin_ws = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            pinned_thin_prelude(bob, Some(&first)),
            jazz::wire::FEATURE_THIN_RESULTS,
        )
        .await;
        bind_thin_schema(&mut thin_ws, &schema).await;
        // An unpinned SYSTEM link (an admin's, the system's own) is pinned
        // to no bundle, so no permissions change ends it.
        let system_ws = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            ws_prelude(AuthorSubject::SYSTEM),
            0,
        )
        .await;

        // A publish ends sessions in the job that commits it, before it
        // answers, so the runtime's session count right after a publish is
        // exact: no close can still be on its way.
        let runtime = state.runtime().expect("runtime");
        let open = runtime.open_sessions_for_test().await;
        assert_eq!(open, 3, "the sync, thin and system sessions");

        // Publishing it again (a cold start, a deployment running beside
        // one that published the same permissions) ends no one.
        assert_eq!(
            publish_docs_bundle(addr, &state, &schema, PolicyExpr::True).await,
            first
        );
        assert_eq!(
            runtime.open_sessions_for_test().await,
            open,
            "republishing the same bundle leaves its sessions alone"
        );

        // New permissions: both sessions are asked to reconnect, so their
        // backend pins them again.
        let second = publish_docs_bundle(addr, &state, &schema, PolicyExpr::False).await;
        assert_ne!(second, first);
        assert_eq!(
            runtime.open_sessions_for_test().await,
            open - 2,
            "exactly the two pinned sessions end; the unpinned SYSTEM link stays"
        );
        // The first error each one receives names the new bundle, so the
        // republish above sent none.
        for (ws, kind) in [(&mut sync_ws, "sync"), (&mut thin_ws, "thin")] {
            let error = next_wire_error(ws, Duration::from_secs(5))
                .await
                .unwrap_or_else(|| panic!("the {kind} session pinned to the old bundle ends"));
            assert!(error.asks_reconnect_later(), "{kind}: {error:?}");
            assert!(error.message.contains(&second), "{kind}: {error:?}");
        }

        // A session pinned to the old bundle may open again: a deployment
        // still serving it pins its own sessions as before.
        let mut again = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            pinned_thin_prelude(bob, Some(&first)),
            jazz::wire::FEATURE_THIN_RESULTS,
        )
        .await;
        bind_thin_schema(&mut again, &schema).await;
        assert!(thin_titles(&mut again, 1, None).await.is_empty());

        // Rolling back to a bundle this store already has ends no one, on
        // either bundle: sessions on the newer one end only when the
        // deployments serving it are deleted.
        let mut on_second = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            pinned_thin_prelude(alice, Some(&second)),
            jazz::wire::FEATURE_THIN_RESULTS,
        )
        .await;
        bind_thin_schema(&mut on_second, &schema).await;
        let open = runtime.open_sessions_for_test().await;
        assert_eq!(open, 3, "the system link and two thin sessions");
        assert_eq!(
            publish_docs_bundle(addr, &state, &schema, PolicyExpr::True).await,
            first
        );
        assert_eq!(
            runtime.open_sessions_for_test().await,
            open,
            "a rollback ends no session on either bundle, nor the system link"
        );
        // Both thin sessions still answer.
        assert!(thin_titles(&mut again, 2, None).await.is_empty());
        assert!(thin_titles(&mut on_second, 1, None).await.is_empty());
        drop(system_ws);
    }

    /// A publish whose commit succeeds but whose next step fails (here the
    /// catalogue reload) still ended the sessions on other bundles, and a
    /// retry, which finds nothing to change, leaves them ended.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_new_bundle_that_fails_after_its_commit_still_ends_other_sessions() {
        let schema = private_docs_public_schema();
        let state = bundle_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let first = publish_docs_bundle(addr, &state, &schema, PolicyExpr::True).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let mut ws = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            pinned_thin_prelude(alice, Some(&first)),
            jazz::wire::FEATURE_THIN_RESULTS,
        )
        .await;
        bind_thin_schema(&mut ws, &schema).await;
        let runtime = state.runtime().expect("runtime");
        assert_eq!(runtime.open_sessions_for_test().await, 1);

        runtime.fail_next_catalogue_reload_for_test().await;
        let (status, body) = post_docs_bundle(addr, &state, &schema, PolicyExpr::False).await;
        assert_eq!(
            status,
            reqwest::StatusCode::INTERNAL_SERVER_ERROR,
            "the injected failure fails the deploy: {body}"
        );
        assert_eq!(
            runtime.open_sessions_for_test().await,
            0,
            "the commit ended the session on the other bundle anyway"
        );
        let error = next_wire_error(&mut ws, Duration::from_secs(5))
            .await
            .expect("the session was told to reconnect");
        assert!(error.asks_reconnect_later(), "{error:?}");

        // The retry finds the bundle published and changes nothing.
        let version = jazz::schema::JazzSchema::new(&schema)
            .expect("docs schema")
            .version_id();
        assert!(
            !runtime
                .runtime_catalogue_contains_schema(version)
                .await
                .unwrap(),
            "the failed reload left the runtime's catalogue behind"
        );
        let (status, body) = post_docs_bundle(addr, &state, &schema, PolicyExpr::False).await;
        assert_eq!(status, reqwest::StatusCode::OK, "{body}");
        assert_eq!(body["changed"], false, "{body}");
        let second = body["bundle"].as_str().expect("bundle id").to_owned();
        assert_ne!(second, first);
        assert_eq!(runtime.open_sessions_for_test().await, 0);
        // The retry brought the runtime's catalogue up to date, and the new
        // bundle serves.
        assert!(
            runtime
                .runtime_catalogue_contains_schema(version)
                .await
                .unwrap(),
            "the retry reloads the runtime's catalogue"
        );
        let mut on_second = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            pinned_thin_prelude(alice, Some(&second)),
            jazz::wire::FEATURE_THIN_RESULTS,
        )
        .await;
        bind_thin_schema(&mut on_second, &schema).await;
        assert!(thin_titles(&mut on_second, 1, None).await.is_empty());
    }

    /// The error a connection opening with `prelude` and negotiating
    /// `features` (thin or sync) is refused with.
    async fn thin_refusal(
        addr: std::net::SocketAddr,
        state: &Arc<ServerState>,
        prelude: Vec<u8>,
        features: u64,
    ) -> WireError {
        let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
            .await
            .expect("connect websocket");
        ws.send(WsMessage::Binary(prelude.into())).await.unwrap();
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(features).into(),
        ))
        .await
        .unwrap();
        let message = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("an answer")
            .expect("a frame")
            .expect("a message");
        match decode_ws_message(&message).as_slice() {
            [WireFrame::Error(error)] => error.clone(),
            frames => panic!("expected a refusal, got {frames:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_user_sessions_need_a_pin_while_trusted_links_are_served() {
        use crate::runtime::{ServerRuntimeHandle, StorageConfig};
        use jazz::thin::{ThinBody, ThinOp, ThinRequest};
        // A trusted link is served as SYSTEM, which no permissions govern.
        let source = private_docs_public_schema();
        let runtime = ServerRuntimeHandle::start_with_storage(
            JazzSchema::new(&source).unwrap(),
            StorageConfig::in_memory(),
        )
        .unwrap();
        let schema = || ThinRequest {
            id: 0,
            op: ThinOp::Schema {
                schema: serde_json::to_vec(&source).unwrap(),
            },
        };
        let answer = |trust| {
            let runtime = runtime.clone();
            async move {
                let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
                let session = runtime
                    .open_thin_session(alice, BTreeMap::new(), None, trust)
                    .await
                    .unwrap();
                let mut stream = runtime.open_wire_stream(session).unwrap();
                let room = runtime
                    .admit_thin_request(session, 16, false)
                    .await
                    .unwrap();
                runtime
                    .receive_thin_request(session, schema(), room)
                    .unwrap();
                runtime.request_wire_tick(session).unwrap();
                let frames = tokio::time::timeout(Duration::from_secs(5), stream.recv())
                    .await
                    .expect("an answer")
                    .expect("open")
                    .expect("frames");
                match decode_frame(&frames[0]).unwrap() {
                    WireFrame::ThinResponse(response) => response.body,
                    other => panic!("expected a thin response, got {other:?}"),
                }
            }
        };
        // A user's session is never governed by the store's own
        // permissions: unpinned, it is refused outright.
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let refused = runtime
            .open_thin_session(alice, BTreeMap::new(), None, CommitUnitTrust::Session)
            .await
            .expect_err("an unpinned user session is refused");
        assert!(refused.contains("served through createJazz"), "{refused}");
        let wire = session_open_wire_error(&refused);
        assert_eq!(
            (wire.code, wire.retry),
            (WireErrorCode::AuthFailed, WireRetry::Never),
            "an unpinned user session is refused for good"
        );
        assert_eq!(answer(CommitUnitTrust::TrustedBackend).await, ThinBody::Ok);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_output_held_at_the_egress_budget_drains_as_the_client_reads() {
        // Answers and live-query events pile up while the session's egress
        // budget is spent, then the client reads it back to `room` short of
        // the budget. Everything held must then reach the client by its
        // reading alone, before the idle tick, whatever the room is
        // relative to the frames' sizes.
        for room in [
            1, 8, 16, 24, 32, 48, 64, 80, 96, 128, 160, 192, 256, 512, 4096,
        ] {
            drain_with_room(room).await;
        }
    }

    async fn drain_with_room(room: usize) {
        use crate::runtime::{IDLE_TICK, SESSION_QUEUE_BUDGET, ServerRuntimeHandle, StorageConfig};
        use jazz::thin::{ThinBody, ThinOp, ThinRequest};
        let source = private_docs_public_schema();
        let runtime = ServerRuntimeHandle::start_with_storage(
            JazzSchema::new(&source).unwrap(),
            StorageConfig::in_memory(),
        )
        .unwrap();
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let session = runtime
            .open_thin_session(
                alice,
                BTreeMap::new(),
                None,
                CommitUnitTrust::TrustedBackend,
            )
            .await
            .unwrap();
        let mut stream = runtime.open_wire_stream(session).unwrap();
        runtime.hold_egress_for_test(session, SESSION_QUEUE_BUDGET);
        let mut requests = vec![
            ThinOp::Schema {
                schema: serde_json::to_vec(&source).unwrap(),
            },
            ThinOp::Subscribe {
                query: docs_query(),
                options: br#"{"tier":"local-first"}"#.to_vec(),
            },
        ];
        for title in ["one", "two", "three"] {
            requests.push(ThinOp::Insert {
                table: "docs".to_owned(),
                cells: doc_cells(title, alice),
                options: Vec::new(),
                transaction: None,
            });
        }
        for (id, op) in requests.into_iter().enumerate() {
            let room = runtime
                .admit_thin_request(session, 16, false)
                .await
                .unwrap();
            runtime
                .receive_thin_request(session, ThinRequest { id: id as u64, op }, room)
                .unwrap();
            runtime.request_wire_tick(session).unwrap();
            runtime.settle_for_test().await;
        }
        runtime.release_egress_for_test(session, room);
        // Well before the idle tick, which would move a stalled session on
        // regardless of the client's reading.
        let deadline = tokio::time::Instant::now() + IDLE_TICK / 2;

        let (mut answered, mut seen) = (Vec::new(), 0usize);
        while answered.len() < 4 || seen < 3 {
            let frames = tokio::time::timeout_at(deadline, stream.recv())
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "output stalled with {room} bytes of room: answered {answered:?}, saw {seen} rows"
                    )
                })
                .expect("open")
                .expect("frames");
            for frame in frames {
                let WireFrame::ThinResponse(response) = decode_frame(&frame).unwrap() else {
                    panic!("expected a thin response");
                };
                match response.body {
                    ThinBody::Event { delta, .. } => {
                        let (added, _) =
                            jazz::binding_codec::decode_subscription_delta_rows(&delta).unwrap();
                        seen += titles_of(added).len();
                    }
                    ThinBody::Ok | ThinBody::Written { .. } => answered.push(response.id),
                    other => panic!("unexpected answer to {}: {other:?}", response.id),
                }
            }
        }
        answered.sort();
        assert_eq!(answered, [0, 2, 3, 4], "with {room} bytes of room");
    }

    /// A thin client that stops reading while others keep writing holds no
    /// more than its subscription's backlog limit on the server (#5607):
    /// once its undelivered events pass the limit, they coalesce into one
    /// reset of the current result. When it reads again it gets that
    /// reset, holding every row, instead of one event per write.
    ///
    /// ```text
    /// alice (thin, egress full) ◄─✗─ server ◄──insert×40── alice's writes
    ///                                   │
    ///                         backlog > 5 rows ──► one reset of all 40
    /// ```
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_thin_subscription_coalesces_instead_of_growing() {
        use crate::runtime::{SESSION_QUEUE_BUDGET, ServerRuntimeHandle, StorageConfig};
        use jazz::thin::{ThinBody, ThinOp, ThinRequest};
        let source = private_docs_public_schema();
        let runtime = ServerRuntimeHandle::start_with_storage(
            JazzSchema::new(&source).unwrap(),
            StorageConfig::in_memory(),
        )
        .unwrap();
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let session = runtime
            .open_thin_session(
                alice,
                BTreeMap::new(),
                None,
                CommitUnitTrust::TrustedBackend,
            )
            .await
            .unwrap();
        let mut stream = runtime.open_wire_stream(session).unwrap();
        let send = |id: u64, op: ThinOp| {
            let runtime = runtime.clone();
            async move {
                let room = runtime
                    .admit_thin_request(session, 16, false)
                    .await
                    .unwrap();
                runtime
                    .receive_thin_request(session, ThinRequest { id, op }, room)
                    .unwrap();
                runtime.request_wire_tick(session).unwrap();
                runtime.settle_for_test().await;
            }
        };
        send(
            0,
            ThinOp::Schema {
                schema: serde_json::to_vec(&source).unwrap(),
            },
        )
        .await;
        send(
            1,
            ThinOp::Subscribe {
                query: docs_query(),
                options: br#"{"tier":"local-first","backlog_rows":5}"#.to_vec(),
            },
        )
        .await;
        // Take the answers and the empty opening, then stop reading.
        let mut opened = false;
        while !opened {
            for frame in stream.recv().await.expect("open").expect("frames") {
                if let WireFrame::ThinResponse(response) = decode_frame(&frame).unwrap() {
                    opened |= matches!(response.body, ThinBody::Event { .. });
                }
            }
        }
        runtime.hold_egress_for_test(session, SESSION_QUEUE_BUDGET);
        for n in 0..40u64 {
            send(
                10 + n,
                ThinOp::Insert {
                    table: "docs".to_owned(),
                    cells: doc_cells(&format!("doc {n:02}"), alice),
                    options: Vec::new(),
                    transaction: None,
                },
            )
            .await;
        }
        runtime.release_egress_for_test(session, SESSION_QUEUE_BUDGET);

        let (mut events, mut titles, mut answered) = (Vec::new(), Vec::new(), 0);
        while answered < 40 || titles.len() < 40 {
            let frames = tokio::time::timeout(std::time::Duration::from_secs(10), stream.recv())
                .await
                .expect("the held output drains")
                .expect("open")
                .expect("frames");
            for frame in frames {
                let WireFrame::ThinResponse(response) = decode_frame(&frame).unwrap() else {
                    panic!("expected a thin response");
                };
                match response.body {
                    ThinBody::Event { delta, reset, .. } => {
                        let (added, _) =
                            jazz::binding_codec::decode_subscription_delta_rows(&delta).unwrap();
                        if reset {
                            titles.clear();
                        }
                        titles.extend(titles_of(added));
                        events.push(reset);
                    }
                    ThinBody::Written { .. } => answered += 1,
                    other => panic!("unexpected answer to {}: {other:?}", response.id),
                }
            }
        }
        titles.sort();
        let expected: Vec<String> = (0..40).map(|n| format!("doc {n:02}")).collect();
        assert_eq!(titles, expected, "the reader converges to every row");
        assert_eq!(
            events.first(),
            Some(&true),
            "the backlog reads as one reset first: {events:?}"
        );
        assert!(
            events.len() <= 6,
            "{} events reached the client: the backlog was not bounded",
            events.len()
        );
    }

    /// Opens a thin session for `alice` with its output stream.
    async fn thin_session_for_test(
        runtime: &crate::runtime::ServerRuntimeHandle,
        alice: AuthorSubject,
    ) -> (
        crate::runtime::ServerSession,
        crate::runtime::ServerRuntimeFrameStream,
    ) {
        let session = runtime
            .open_thin_session(
                alice,
                BTreeMap::new(),
                None,
                CommitUnitTrust::TrustedBackend,
            )
            .await
            .unwrap();
        let stream = runtime.open_wire_stream(session).unwrap();
        (session, stream)
    }

    /// The next frames or close on `stream`, within a few seconds.
    async fn next_output(
        stream: &mut crate::runtime::ServerRuntimeFrameStream,
    ) -> Option<Result<usize, jazz::wire::WireError>> {
        tokio::time::timeout(std::time::Duration::from_secs(10), stream.recv())
            .await
            .expect("output or a close")
            .map(|frames| frames.map(|frames| frames.len()))
    }

    /// A runtime with `limits`, for egress tests.
    async fn egress_runtime(
        limits: crate::runtime::EgressLimits,
    ) -> crate::runtime::ServerRuntimeHandle {
        use crate::runtime::{ServerRuntimeHandle, StorageConfig};
        let runtime = ServerRuntimeHandle::start_with_storage(
            JazzSchema::new(&private_docs_public_schema()).unwrap(),
            StorageConfig::in_memory(),
        )
        .unwrap();
        runtime.set_egress_limits_for_test(limits).await;
        runtime
    }

    async fn tick(
        runtime: &crate::runtime::ServerRuntimeHandle,
        session: crate::runtime::ServerSession,
    ) {
        runtime.request_wire_tick(session).unwrap();
        runtime.settle_for_test().await;
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    /// A client that keeps reading is never a slow reader, however far its
    /// output runs past the budget: only one that reads nothing for longer
    /// than the timeout is closed, with a retryable `Backpressure` error.
    ///
    /// ```text
    /// alice: budget + 64 KiB unread, reads 1 KiB a tick ──► stays open
    ///        stops reading ── timeout ──────────────────► Backpressure, Later
    /// bob:   idle ──────────────────────────────────────► stays open
    /// ```
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_a_reader_that_stops_reading_is_closed_by_the_slow_reader_timeout() {
        use crate::runtime::{EgressLimits, SESSION_QUEUE_BUDGET};
        let runtime = egress_runtime(EgressLimits {
            slow_reader_timeout: std::time::Duration::from_millis(300),
            ..EgressLimits::default()
        })
        .await;
        let (alice, mut alice_out) =
            thin_session_for_test(&runtime, AuthorSubject::for_test_bytes([0xa1; 16])).await;
        let (bob, _bob_out) =
            thin_session_for_test(&runtime, AuthorSubject::for_test_bytes([0xb0; 16])).await;
        runtime.hold_egress_for_test(alice, SESSION_QUEUE_BUDGET + 64 * 1024);
        tick(&runtime, alice).await;
        // A slow, steady reader with more to read than the budget, for
        // well past the timeout.
        for _ in 0..60 {
            runtime.release_egress_for_test(alice, 1024);
            tick(&runtime, alice).await;
            assert!(
                runtime.is_thin_session_for_test(alice).await,
                "a reader that reads stays open"
            );
        }
        // It stops reading: the first tick starts its clock, one past the
        // timeout closes it.
        tick(&runtime, alice).await;
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        tick(&runtime, alice).await;
        let error = next_output(&mut alice_out)
            .await
            .expect("a close frame")
            .expect_err("alice is closed");
        assert_eq!(
            (error.code, error.retry),
            (WireErrorCode::Backpressure, WireRetry::Later),
            "{error:?}"
        );
        assert!(
            runtime.is_thin_session_for_test(bob).await,
            "bob stays open"
        );
        assert_eq!(runtime.egress_sheds().await.unwrap().slow_reader, 1);
    }

    /// A thin client WebSocket served exactly as `ws_handler` serves an
    /// upgraded one, over a link that passes the server's bytes on at `rate`
    /// bytes a second while `flowing` and none while not: a slow mobile link,
    /// then one that went dead. The client's bytes pass freely. Each side's
    /// pipe holds 64 KiB, so the server sees the link's pace, not a buffer.
    async fn open_thin_ws_over_link(
        state: &Arc<ServerState>,
        identity: AuthorSubject,
        rate: usize,
        flowing: Arc<std::sync::atomic::AtomicBool>,
    ) -> tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (server_io, link_server) = tokio::io::duplex(64 * 1024);
        let (link_client, client_io) = tokio::io::duplex(64 * 1024);
        let (mut from_server, mut to_server) = tokio::io::split(link_server);
        let (mut from_client, mut to_client) = tokio::io::split(link_client);
        tokio::spawn(async move {
            let _ = tokio::io::copy(&mut from_client, &mut to_server).await;
        });
        tokio::spawn(async move {
            let tick = std::time::Duration::from_millis(20);
            let mut buf = vec![0; rate / 50];
            loop {
                if flowing.load(Ordering::Acquire) {
                    let read = match from_server.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(read) => read,
                    };
                    if to_client.write_all(&buf[..read]).await.is_err() {
                        break;
                    }
                }
                tokio::time::sleep(tick).await;
            }
        });
        let guard = state
            .shutdown
            .try_enter_websocket_within(state.max_websocket_connections)
            .expect("a websocket slot");
        tokio::spawn(serve_upgraded_ws(
            server_io,
            Arc::clone(state),
            HeaderMap::new(),
            guard,
        ));
        let ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
            client_io,
            tungstenite::protocol::Role::Client,
            None,
        )
        .await;
        let bundle = current_bundle(([127, 0, 0, 1], 0).into(), state).await;
        negotiate_ws(
            ws,
            ws_pinned_session_prelude(identity, &bundle),
            jazz::wire::FEATURE_THIN_RESULTS,
        )
        .await
    }

    /// Through the real WebSocket route and writer: a client on a 50 KiB/s
    /// link, with tens of MiB to read, keeps its session past several
    /// slow-reader timeouts. Each row is 1 MiB, so each message takes about
    /// 20 s on that link: what shows it reading is the raw bytes its socket
    /// writes as the link makes room, not whole messages. Once the link goes
    /// dead it is closed for reading slower than the minimum rate.
    ///
    /// ```text
    /// writer (alice, 2nd connection) ──insert×40 (1 MiB)──► server
    /// server ──events──► alice's socket ──50 KiB/s link──► alice
    ///   8 s reading (timeout 3 s) ───────── stays open
    ///   link dead ── > 3 s ──────────────── closed, slow_reader = 1
    /// ```
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_client_on_a_slow_link_is_seen_reading_by_its_socket_writes() {
        use crate::runtime::EgressLimits;
        let (state, schema) = private_docs_state().await;
        let runtime = state.runtime().expect("a runtime");
        runtime
            .set_egress_limits_for_test(EgressLimits {
                slow_reader_timeout: std::time::Duration::from_secs(3),
                ..EgressLimits::default()
            })
            .await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let flowing = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut ws = open_thin_ws_over_link(&state, alice, 50 * 1024, Arc::clone(&flowing)).await;
        bind_thin_schema(&mut ws, &schema).await;
        send_thin(
            &mut ws,
            1,
            jazz::thin::ThinOp::Subscribe {
                query: docs_query(),
                options: br#"{"tier":"local-first"}"#.to_vec(),
            },
        )
        .await;
        // Alice reads everything that comes over her link.
        let reader = tokio::spawn(async move { while let Some(Ok(_)) = ws.next().await {} });
        let mut writer = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut writer, &schema).await;
        let body = "x".repeat(1024 * 1024);
        for n in 0..40u64 {
            send_thin(
                &mut writer,
                10 + n,
                jazz::thin::ThinOp::Insert {
                    table: "docs".to_owned(),
                    cells: doc_cells(&format!("{n:05}{body}"), alice),
                    options: Vec::new(),
                    transaction: None,
                },
            )
            .await;
        }
        tokio::time::sleep(std::time::Duration::from_secs(8)).await;
        assert_eq!(
            runtime.egress_sheds().await.unwrap().slow_reader,
            0,
            "a client whose link moves is not closed"
        );
        // The link goes dead; its output waits at the budget (tens of MiB
        // are still to go).
        flowing.store(false, Ordering::Release);
        tokio::time::sleep(std::time::Duration::from_secs(6)).await;
        assert_eq!(
            runtime.egress_sheds().await.unwrap().slow_reader,
            1,
            "the client whose link went dead is closed"
        );
        reader.abort();
    }

    /// Over the server's egress budget, the stalled session holding the
    /// most is closed first. Sessions that read, however much they hold,
    /// stay open.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn past_the_egress_budget_the_biggest_stalled_backlog_is_closed() {
        use crate::runtime::{EgressLimits, SESSION_QUEUE_BUDGET};
        let runtime = egress_runtime(EgressLimits {
            egress_budget_bytes: SESSION_QUEUE_BUDGET + 6 * 1024 * 1024,
            stall_grace: crate::runtime::IDLE_TICK,
            ..EgressLimits::default()
        })
        .await;
        let (alice, mut alice_out) =
            thin_session_for_test(&runtime, AuthorSubject::for_test_bytes([0xa1; 16])).await;
        let (bob, _bob_out) =
            thin_session_for_test(&runtime, AuthorSubject::for_test_bytes([0xb0; 16])).await;
        let (carol, _carol_out) =
            thin_session_for_test(&runtime, AuthorSubject::for_test_bytes([0xc0; 16])).await;
        // Bob reads steadily through more than alice holds. With carol,
        // that fits the budget; alice, stalled at hers, takes it past.
        runtime.hold_egress_for_test(bob, SESSION_QUEUE_BUDGET + 4 * 1024 * 1024);
        runtime.hold_egress_for_test(carol, 1024 * 1024);
        tick(&runtime, bob).await;
        runtime.hold_egress_for_test(alice, SESSION_QUEUE_BUDGET);
        runtime.release_egress_for_test(bob, 1024);
        tick(&runtime, alice).await;
        // Just stalled: within the grace a fresh result gets to be read.
        assert!(
            runtime.is_thin_session_for_test(alice).await,
            "not closed before it had a chance to read"
        );
        // Past the grace, bob reading all along.
        for _ in 0..24 {
            runtime.release_egress_for_test(bob, 1024);
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        runtime.release_egress_for_test(bob, 1024);
        tick(&runtime, alice).await;
        let error = next_output(&mut alice_out)
            .await
            .expect("a close frame")
            .expect_err("alice is stalled and holds the most of the stalled");
        assert_eq!(
            (error.code, error.retry),
            (WireErrorCode::Backpressure, WireRetry::Later)
        );
        assert!(
            runtime.is_thin_session_for_test(bob).await,
            "bob is reading"
        );
        assert!(runtime.is_thin_session_for_test(carol).await);
        assert_eq!(runtime.egress_sheds().await.unwrap().egress_budget, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn trusted_backend_thin_connection_reads_as_system() {
        let (state, schema) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let mut alice_ws = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut alice_ws, &schema).await;
        send_thin(
            &mut alice_ws,
            1,
            jazz::thin::ThinOp::Insert {
                table: "docs".to_owned(),
                cells: doc_cells("alice private", alice),
                options: Vec::new(),
                transaction: None,
            },
        )
        .await;
        assert!(matches!(
            thin_answer(&mut alice_ws, 1).await,
            jazz::thin::ThinBody::Written { .. }
        ));

        // The backend's own link, with no user session, is served as SYSTEM.
        let backend_prelude = serde_json::json!({
            "peer_identity": AuthorSubject::SYSTEM.canonical(),
            "auth": { "backend_secret": "backend-secret" },
        })
        .to_string()
        .into_bytes();
        let mut backend = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            backend_prelude,
            jazz::wire::FEATURE_THIN_RESULTS,
        )
        .await;
        bind_thin_schema(&mut backend, &schema).await;
        assert_eq!(
            thin_titles(&mut backend, 1, None).await,
            vec!["alice private".to_owned()]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_values_over_a_wire_frame_travel_in_parts() {
        use jazz::thin::{ThinBody, ThinOp};
        let (state, schema) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let mut ws = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut ws, &schema).await;
        send_thin(
            &mut ws,
            2,
            ThinOp::Subscribe {
                query: docs_query(),
                options: br#"{"tier":"local-first"}"#.to_vec(),
            },
        )
        .await;
        // A 3 MB title: written in parts, read back and delivered in parts.
        let long = "t".repeat(3 * 1024 * 1024);
        send_thin(
            &mut ws,
            1,
            ThinOp::Insert {
                table: "docs".to_owned(),
                cells: doc_cells(&long, alice),
                options: Vec::new(),
                transaction: None,
            },
        )
        .await;
        let responses = thin_responses_until(&mut ws, |responses| {
            responses.iter().any(|r| r.id == 1)
                && responses.iter().any(|r| match &r.body {
                    ThinBody::Event { delta, .. } if r.id == 2 => {
                        let (added, _) =
                            jazz::binding_codec::decode_subscription_delta_rows(delta).unwrap();
                        titles_of(added) == [long.clone()]
                    }
                    _ => false,
                })
        })
        .await;
        assert!(
            responses
                .iter()
                .any(|r| r.id == 1 && matches!(r.body, ThinBody::Written { .. }))
        );
        assert_eq!(thin_titles(&mut ws, 3, None).await, vec![long.clone()]);

        // A result past the most one answer takes is refused for that
        // query alone; the session goes on.
        let huge = "h".repeat(17 * 1024 * 1024);
        for id in [4, 5] {
            send_thin(
                &mut ws,
                id,
                ThinOp::Insert {
                    table: "docs".to_owned(),
                    cells: doc_cells(&huge, alice),
                    options: Vec::new(),
                    transaction: None,
                },
            )
            .await;
            assert!(matches!(
                thin_answer(&mut ws, id).await,
                ThinBody::Written { .. }
            ));
        }
        send_thin(
            &mut ws,
            6,
            ThinOp::Query {
                query: docs_query(),
                options: remote_read(),
                transaction: None,
            },
        )
        .await;
        match thin_answer(&mut ws, 6).await {
            ThinBody::Error { code, message } => {
                assert_eq!(code, "TooLarge");
                assert!(message.contains("not supported yet"), "{message}");
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
        send_thin(&mut ws, 7, ThinOp::CaptureSnapshot).await;
        assert!(matches!(
            thin_answer(&mut ws, 7).await,
            ThinBody::Snapshot { .. }
        ));
    }

    /// A text-merge column, written by a thin client as editors do: an
    /// `editedFrom` text edit and a splice, both lowered on the server
    /// against the row as the session may read it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_text_edits_and_splices_apply_on_the_server() {
        use jazz::thin::{ThinBody, ThinOp};
        use jazz::tools::{ColumnDescriptor, ColumnMergeStrategy, RowDescriptor, TableName};
        let source = Schema::from([(
            TableName::new("notes"),
            PublicTableSchema {
                columns: RowDescriptor::new(vec![
                    ColumnDescriptor::new("body", ColumnType::Text)
                        .merge_strategy(ColumnMergeStrategy::Markdown),
                ]),
                indexed_columns: None,
                composite_indexes: Vec::new(),
                policies: public_table_policies(),
                sharding: None,
                branch_by: Vec::new(),
                history: Default::default(),
            },
        )]);
        let state = ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .build()
            .await
            .expect("build thin test state")
            .state;
        publish_source_bundle(&state, &source).await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let mut ws = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut ws, &source).await;
        let cells = |columns: &[(&str, &str)]| {
            let descriptor = jazz::records::RecordDescriptor::new(
                columns
                    .iter()
                    .map(|(name, _)| (*name, jazz::records::ValueType::String)),
            );
            let values: Vec<CoreValue> = columns
                .iter()
                .map(|(_, value)| CoreValue::String((*value).to_owned()))
                .collect();
            let record = jazz::records::OwnedRecord::new(
                descriptor.create(&values).expect("note record"),
                descriptor,
            );
            jazz::binding_codec::encode_named_cells(&record).expect("encode note cells")
        };
        send_thin(
            &mut ws,
            1,
            ThinOp::Insert {
                table: "notes".to_owned(),
                cells: cells(&[("body", "Hello")]),
                options: Vec::new(),
                transaction: None,
            },
        )
        .await;
        let ThinBody::Written { row, .. } = thin_answer(&mut ws, 1).await else {
            panic!("the insert must commit");
        };
        const TX: &str = "0190f3e4000070008000000000000009";
        let edit = |id: u64, mutations: serde_json::Value| ThinOp::UpdateLargeValues {
            table: "notes".to_owned(),
            row,
            patch: cells(&[]),
            mutations: serde_json::to_vec(&mutations).unwrap(),
            updated_at_ms: None,
            transaction: (id == 5).then(|| TX.to_owned()),
        };
        send_thin(
            &mut ws,
            2,
            edit(
                2,
                serde_json::json!([{
                    "kind": "text_edit",
                    "column": "body",
                    "text": "Hello world",
                    "edited_from": "Hello",
                }]),
            ),
        )
        .await;
        match thin_answer(&mut ws, 2).await {
            ThinBody::Written { .. } => {}
            other => panic!("the text edit must commit, got {other:?}"),
        }
        send_thin(
            &mut ws,
            3,
            edit(
                3,
                serde_json::json!([{
                    "kind": "splice",
                    "column": "body",
                    "within": { "kind": "text_utf16", "from": 11, "to": 11 },
                    "splices": [{ "at": 0, "delete": 0, "insert": [33] }],
                }]),
            ),
        )
        .await;
        match thin_answer(&mut ws, 3).await {
            ThinBody::Written { .. } => {}
            other => panic!("the splice must commit, got {other:?}"),
        }
        // Inside a transaction, too.
        send_thin(
            &mut ws,
            4,
            ThinOp::Begin {
                transaction: TX.to_owned(),
                kind: "mergeable".to_owned(),
            },
        )
        .await;
        assert_eq!(thin_answer(&mut ws, 4).await, ThinBody::Ok);
        send_thin(
            &mut ws,
            5,
            edit(
                5,
                serde_json::json!([{
                    "kind": "text_edit",
                    "column": "body",
                    "text": "Hey world!",
                    "edited_from": "Hello world!",
                }]),
            ),
        )
        .await;
        match thin_answer(&mut ws, 5).await {
            ThinBody::Staged { .. } => {}
            other => panic!("the transaction's text edit must stage, got {other:?}"),
        }
        send_thin(
            &mut ws,
            6,
            ThinOp::Commit {
                transaction: TX.to_owned(),
            },
        )
        .await;
        match thin_answer(&mut ws, 6).await {
            ThinBody::Written { .. } => {}
            other => panic!("the transaction must commit, got {other:?}"),
        }
        send_thin(
            &mut ws,
            7,
            ThinOp::Query {
                query: postcard::to_allocvec(&jazz::query::Query::from("notes")).unwrap(),
                options: remote_read(),
                transaction: None,
            },
        )
        .await;
        let ThinBody::Rows { rows, .. } = thin_answer(&mut ws, 7).await else {
            panic!("the query must answer rows");
        };
        let bodies: Vec<CoreValue> = jazz::binding_codec::decode_rows(&rows)
            .unwrap()
            .into_iter()
            .flat_map(|batch| batch.rows)
            .filter_map(|row| row.cells.get("body").cloned())
            .collect();
        assert_eq!(bodies, vec![CoreValue::String("Hey world!".to_owned())]);
    }

    /// A thin client edits, through a branch view, a document its draft
    /// inherits from main: `updateLargeValuesWithOptions` (SPEC 8.14) applies
    /// the edit to main's value and copies the row into the draft, standalone
    /// and inside a transaction, and main keeps its value.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_partial_value_updates_apply_through_a_branch_view() {
        use jazz::protocol::{BranchSelector, BranchViewBase, ReadViewSourceSpec, ReadViewSpec};
        use jazz::thin::{ThinBody, ThinOp};
        use jazz::tools::{ColumnDescriptor, ColumnMergeStrategy, RowDescriptor, TableName};
        let source = Schema::from([(
            TableName::new("notes"),
            PublicTableSchema {
                columns: RowDescriptor::new(vec![
                    ColumnDescriptor::new("branch_id", ColumnType::Uuid),
                    ColumnDescriptor::new("body", ColumnType::Text)
                        .merge_strategy(ColumnMergeStrategy::Markdown),
                ]),
                indexed_columns: None,
                composite_indexes: Vec::new(),
                policies: public_table_policies(),
                sharding: None,
                branch_by: vec!["branch_id".into()],
                history: Default::default(),
            },
        )]);
        let state = ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .build()
            .await
            .expect("build thin test state")
            .state;
        publish_source_bundle(&state, &source).await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let mut ws = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut ws, &source).await;
        let branch = |byte: u8| {
            BranchSelector::new([(
                "branch_id",
                CoreValue::Uuid(uuid::Uuid::from_bytes([byte; 16])),
            )])
        };
        let (main, draft) = (branch(0x10), branch(0x20));
        let json = |value: serde_json::Value| serde_json::to_vec(&value).unwrap();
        let body = |text: &str| {
            let descriptor =
                jazz::records::RecordDescriptor::new([("body", jazz::records::ValueType::String)]);
            let record = jazz::records::OwnedRecord::new(
                descriptor
                    .create(&[CoreValue::String(text.to_owned())])
                    .expect("note record"),
                descriptor,
            );
            jazz::binding_codec::encode_named_cells(&record).expect("encode note cells")
        };
        send_thin(
            &mut ws,
            1,
            ThinOp::Insert {
                table: "notes".to_owned(),
                cells: body("Hello"),
                options: json(serde_json::json!({ "branch": main })),
                transaction: None,
            },
        )
        .await;
        let ThinBody::Written { row, .. } = thin_answer(&mut ws, 1).await else {
            panic!("the insert must commit");
        };
        const TX: &str = "0190f3e4000070008000000000000011";
        let view =
            serde_json::json!({ "head": draft, "base": BranchViewBase::Current(main.clone()) });
        let edit = |transaction: Option<&str>, mutations: serde_json::Value| {
            ThinOp::UpdateLargeValuesWithOptions {
                table: "notes".to_owned(),
                row,
                patch: body_patch(),
                mutations: json(mutations),
                options: json(view.clone()),
                transaction: transaction.map(str::to_owned),
            }
        };
        fn body_patch() -> Vec<u8> {
            let descriptor = jazz::records::RecordDescriptor::new(Vec::<(
                &str,
                jazz::records::ValueType,
            )>::new());
            let record = jazz::records::OwnedRecord::new(
                descriptor.create(&[]).expect("empty patch"),
                descriptor,
            );
            jazz::binding_codec::encode_named_cells(&record).expect("encode empty patch")
        }
        send_thin(
            &mut ws,
            2,
            edit(
                None,
                serde_json::json!([{
                    "kind": "text_edit",
                    "column": "body",
                    "text": "Hello world",
                    "edited_from": "Hello",
                }]),
            ),
        )
        .await;
        match thin_answer(&mut ws, 2).await {
            ThinBody::Written { .. } => {}
            other => panic!("the view's text edit must commit, got {other:?}"),
        }
        send_thin(
            &mut ws,
            3,
            ThinOp::Begin {
                transaction: TX.to_owned(),
                kind: "mergeable".to_owned(),
            },
        )
        .await;
        assert_eq!(thin_answer(&mut ws, 3).await, ThinBody::Ok);
        send_thin(
            &mut ws,
            4,
            edit(
                Some(TX),
                serde_json::json!([{
                    "kind": "splice",
                    "column": "body",
                    "within": { "kind": "text_utf16", "from": 11, "to": 11 },
                    "splices": [{ "at": 0, "delete": 0, "insert": [33] }],
                }]),
            ),
        )
        .await;
        match thin_answer(&mut ws, 4).await {
            ThinBody::Staged { .. } => {}
            other => panic!("the transaction's splice must stage, got {other:?}"),
        }
        send_thin(
            &mut ws,
            5,
            ThinOp::Commit {
                transaction: TX.to_owned(),
            },
        )
        .await;
        match thin_answer(&mut ws, 5).await {
            ThinBody::Written { .. } => {}
            other => panic!("the transaction must commit, got {other:?}"),
        }
        let read = |head: &BranchSelector, base: Option<BranchViewBase>| {
            json(serde_json::json!({
                "tier": "remote",
                "read_view": ReadViewSpec {
                    source: ReadViewSourceSpec::BranchView {
                        head: head.clone(),
                        base,
                    },
                    include_deleted: false,
                },
            }))
        };
        let mut bodies = Vec::new();
        for (id, options) in [
            (6, read(&draft, Some(BranchViewBase::Current(main.clone())))),
            (7, read(&main, None)),
        ] {
            send_thin(
                &mut ws,
                id,
                ThinOp::Query {
                    query: postcard::to_allocvec(&jazz::query::Query::from("notes")).unwrap(),
                    options,
                    transaction: None,
                },
            )
            .await;
            let ThinBody::Rows { rows, .. } = thin_answer(&mut ws, id).await else {
                panic!("the query must answer rows");
            };
            bodies.push(
                jazz::binding_codec::decode_rows(&rows)
                    .unwrap()
                    .into_iter()
                    .flat_map(|batch| batch.rows)
                    .filter_map(|row| row.cells.get("body").cloned())
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(
            bodies,
            vec![
                vec![CoreValue::String("Hello world!".to_owned())],
                vec![CoreValue::String("Hello".to_owned())],
            ],
            "the draft has both edits; main keeps its value"
        );
    }

    /// Large writes sent together, and small requests sent while they are
    /// queued, all get answered on the one connection: past the session's
    /// room a request waits, it does not end the session.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_large_thin_writes_share_one_session() {
        use jazz::thin::{ThinBody, ThinOp};
        let (state, schema) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let mut ws = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut ws, &schema).await;
        let photo = |n: usize| ThinOp::Insert {
            table: "docs".to_owned(),
            cells: doc_cells(&format!("{n}").repeat(12 * 1024 * 1024), alice),
            options: Vec::new(),
            transaction: None,
        };
        // Three 12 MB writes and a 5 MB one, over a session's room (the
        // most one request takes) together: later ones wait for room, and
        // each is followed at once by a small request.
        let big = ThinOp::Insert {
            table: "docs".to_owned(),
            cells: doc_cells(&"b".repeat(5 * 1024 * 1024), alice),
            options: Vec::new(),
            transaction: None,
        };
        send_thin(&mut ws, 10, big).await;
        send_thin(&mut ws, 11, ThinOp::CaptureSnapshot).await;
        for n in 1..=3 {
            send_thin(&mut ws, 10 + 2 * n as u64, photo(n)).await;
            send_thin(&mut ws, 11 + 2 * n as u64, ThinOp::CaptureSnapshot).await;
        }
        let responses = thin_responses_until(&mut ws, |responses| {
            (10..=17).all(|id| responses.iter().any(|r| r.id == id))
        })
        .await;
        for response in &responses {
            match (response.id % 2, &response.body) {
                (0, ThinBody::Written { .. }) | (1, ThinBody::Snapshot { .. }) => {}
                (_, body) => panic!("request {} got {body:?}", response.id),
            }
        }
    }

    /// A split request that stops part way ends its own connection once
    /// its next part is overdue; other connections are answered meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_split_thin_request_ends_only_its_connection() {
        use jazz::thin::{ThinBody, ThinOp};
        let (state, schema) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let mut stalled = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut stalled, &schema).await;
        let mut other = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut other, &schema).await;
        let frame = encode_frame(&WireFrame::ThinRequest(jazz::thin::ThinRequest {
            id: 9,
            op: ThinOp::Insert {
                table: "docs".to_owned(),
                cells: doc_cells(&"s".repeat(30 * 1024 * 1024), alice),
                options: Vec::new(),
                transaction: None,
            },
        }))
        .unwrap();
        let first = jazz::thin::thin_wire_frames(frame).unwrap().remove(0);
        let batch = postcard::to_allocvec(&vec![first]).unwrap();
        stalled.send(WsMessage::Binary(batch.into())).await.unwrap();
        let started = tokio::time::Instant::now();
        send_thin(&mut other, 1, ThinOp::CaptureSnapshot).await;
        assert!(matches!(
            thin_answer(&mut other, 1).await,
            ThinBody::Snapshot { .. }
        ));
        assert!(started.elapsed() < THIN_PART_TIMEOUT);
        // The stalled connection is told why, and closed.
        let error = tokio::time::timeout(THIN_PART_TIMEOUT * 5, async {
            loop {
                match stalled.next().await {
                    Some(Ok(message)) => {
                        for frame in decode_ws_message(&message) {
                            if let WireFrame::Error(error) = frame {
                                return Some(error);
                            }
                        }
                    }
                    _ => return None,
                }
            }
        })
        .await
        .expect("the stalled split ends");
        let error = error.expect("an error frame before the close");
        assert!(error.message.contains("stalled"), "{error:?}");
        assert!(started.elapsed() >= THIN_PART_TIMEOUT);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_requests_past_the_ingress_budget_wait_for_room() {
        let (state, _) = private_docs_state().await;
        let runtime = state.runtime_for_client().expect("runtime");
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let bundle = jazz::catalogue::BundleId::from_hex(
            &current_bundle(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), &state).await,
        )
        .expect("bundle id");
        let open = || {
            runtime.open_thin_session(
                alice,
                BTreeMap::new(),
                Some(bundle),
                CommitUnitTrust::Session,
            )
        };
        let (session, other) = (open().await.unwrap(), open().await.unwrap());
        let most = jazz::thin::MAX_THIN_MESSAGE_BYTES;
        let soon = Duration::from_millis(200);
        // One request may take a session's whole budget; the next waits
        // until it has run, and another session is not held up by it.
        let held = runtime
            .admit_thin_request(session, most, true)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(soon, runtime.admit_thin_request(session, 16, false))
                .await
                .is_err()
        );
        let elsewhere = runtime.admit_thin_request(other, 16, true).await.unwrap();
        let waiting = tokio::spawn({
            let runtime = runtime.clone();
            async move {
                runtime
                    .admit_thin_request(session, 16, false)
                    .await
                    .map(drop)
            }
        });
        runtime
            .receive_thin_request(
                session,
                jazz::thin::ThinRequest {
                    id: 1,
                    op: jazz::thin::ThinOp::CaptureSnapshot,
                },
                held,
            )
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .expect("room once the request ran")
            .unwrap()
            .unwrap();
        drop(elsewhere);
        // Past the most one request takes, refused outright.
        assert!(
            runtime
                .admit_thin_request(session, most + 1, true)
                .await
                .is_err()
        );
        // The server's budget bounds every session together.
        let budget = crate::runtime::THIN_INGRESS_SERVER_BUDGET;
        let mut sessions = Vec::new();
        let mut rooms = Vec::new();
        for _ in 0..budget / most {
            let session = open().await.unwrap();
            rooms.push(
                runtime
                    .admit_thin_request(session, most, true)
                    .await
                    .unwrap(),
            );
            sessions.push(session);
        }
        assert!(
            tokio::time::timeout(soon, runtime.admit_thin_request(other, 16, true))
                .await
                .is_err()
        );
        // A request that fits one frame needs only its session's room.
        tokio::time::timeout(soon, runtime.admit_thin_request(other, 16, false))
            .await
            .expect("whole requests do not queue behind splits")
            .unwrap();
        rooms.pop();
        tokio::time::timeout(soon, runtime.admit_thin_request(other, 16, true))
            .await
            .expect("room once another request is done")
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_subscription_receives_results_for_writes_from_other_sessions() {
        use jazz::thin::{ThinBody, ThinOp};
        let (state, schema) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);

        let mut reader = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut reader, &schema).await;
        send_thin(
            &mut reader,
            7,
            ThinOp::Subscribe {
                query: docs_query(),
                options: br#"{"tier":"local-first"}"#.to_vec(),
            },
        )
        .await;
        let opening = thin_responses_until(&mut reader, |responses| {
            responses
                .iter()
                .any(|r| r.id == 7 && matches!(r.body, ThinBody::Event { settled: true, .. }))
        })
        .await;
        for response in &opening {
            let ThinBody::Event { delta, .. } = &response.body else {
                panic!("unexpected opening answer {response:?}");
            };
            let (added, _) = jazz::binding_codec::decode_subscription_delta_rows(delta).unwrap();
            assert!(titles_of(added).is_empty());
        }

        // A second connection for the same user writes; the first one's
        // live query hears of it.
        let mut writer = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut writer, &schema).await;
        send_thin(
            &mut writer,
            1,
            ThinOp::Insert {
                table: "docs".to_owned(),
                cells: doc_cells("from elsewhere", alice),
                options: serde_json::to_vec(&serde_json::json!({ "rowId": vec![0x42_u8; 16] }))
                    .unwrap(),
                transaction: None,
            },
        )
        .await;
        assert!(matches!(
            thin_answer(&mut writer, 1).await,
            ThinBody::Written { row, .. } if row == [0x42; 16]
        ));

        let update = thin_responses_until(&mut reader, |responses| {
            responses.iter().any(|r| match &r.body {
                ThinBody::Event { delta, .. } => {
                    let (added, _) =
                        jazz::binding_codec::decode_subscription_delta_rows(delta).unwrap();
                    titles_of(added) == vec!["from elsewhere".to_owned()]
                }
                _ => false,
            })
        })
        .await;
        assert!(update.iter().all(|r| r.id == 7));

        send_thin(&mut reader, 8, ThinOp::Unsubscribe { subscription: 7 }).await;
        let closed =
            thin_responses_until(&mut reader, |responses| responses.iter().any(|r| r.id == 8))
                .await;
        assert!(
            closed
                .iter()
                .any(|r| r.id == 7 && r.body == ThinBody::Closed)
        );
        assert!(closed.iter().any(|r| r.id == 8 && r.body == ThinBody::Ok));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_client_must_declare_a_deployed_schema_first() {
        use jazz::thin::{ThinBody, ThinOp};
        let (state, _) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let mut ws = open_thin_ws(addr, &state, alice).await;

        send_thin(
            &mut ws,
            1,
            ThinOp::Query {
                query: docs_query(),
                options: remote_read(),
                transaction: None,
            },
        )
        .await;
        assert!(matches!(
            thin_answer(&mut ws, 1).await,
            ThinBody::Error { code, .. } if code == "Argument"
        ));

        send_thin(
            &mut ws,
            2,
            // A schema this server never admitted.
            ThinOp::Schema {
                schema: serde_json::to_vec(
                    &SchemaBuilder::new()
                        .table(
                            PublicTableSchema::builder("notes")
                                .column("body", ColumnType::Text)
                                .policies(public_table_policies()),
                        )
                        .build(),
                )
                .expect("encode public schema"),
            },
        )
        .await;
        assert!(matches!(
            thin_answer(&mut ws, 2).await,
            ThinBody::Error { code, .. } if code == "SchemaNotDeployed"
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_transactions_commit_or_roll_back_as_one() {
        use jazz::thin::{ThinBody, ThinOp};
        let (state, schema) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let mut ws = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut ws, &schema).await;

        for (kind, tx, title) in [
            ("serializable", "0190f3e4000070008000000000000001", "kept"),
            ("mergeable", "0190f3e4000070008000000000000002", "dropped"),
        ] {
            send_thin(
                &mut ws,
                1,
                ThinOp::Begin {
                    transaction: tx.to_owned(),
                    kind: kind.to_owned(),
                },
            )
            .await;
            assert_eq!(thin_answer(&mut ws, 1).await, ThinBody::Ok);
            send_thin(
                &mut ws,
                2,
                ThinOp::Insert {
                    table: "docs".to_owned(),
                    cells: doc_cells(title, alice),
                    options: Vec::new(),
                    transaction: Some(tx.to_owned()),
                },
            )
            .await;
            assert!(matches!(
                thin_answer(&mut ws, 2).await,
                ThinBody::Staged { .. }
            ));
            // The transaction reads its own write; nobody else sees it yet.
            assert!(
                thin_titles(&mut ws, 3, Some(tx))
                    .await
                    .contains(&title.to_owned())
            );
            assert!(
                !thin_titles(&mut ws, 4, None)
                    .await
                    .contains(&title.to_owned())
            );
            if kind == "serializable" {
                send_thin(
                    &mut ws,
                    5,
                    ThinOp::Commit {
                        transaction: tx.to_owned(),
                    },
                )
                .await;
                assert!(matches!(
                    thin_answer(&mut ws, 5).await,
                    ThinBody::Written { .. }
                ));
            } else {
                send_thin(
                    &mut ws,
                    5,
                    ThinOp::Rollback {
                        transaction: tx.to_owned(),
                    },
                )
                .await;
                assert_eq!(thin_answer(&mut ws, 5).await, ThinBody::Ok);
            }
        }
        assert_eq!(thin_titles(&mut ws, 6, None).await, vec!["kept".to_owned()]);

        // Another session cannot use a transaction it did not begin.
        let mut other = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut other, &schema).await;
        send_thin(
            &mut ws,
            7,
            ThinOp::Begin {
                transaction: "0190f3e4000070008000000000000003".to_owned(),
                kind: "mergeable".to_owned(),
            },
        )
        .await;
        assert_eq!(thin_answer(&mut ws, 7).await, ThinBody::Ok);
        send_thin(
            &mut other,
            1,
            ThinOp::Commit {
                transaction: "0190f3e4000070008000000000000003".to_owned(),
            },
        )
        .await;
        assert!(matches!(
            thin_answer(&mut other, 1).await,
            ThinBody::Error { code, .. } if code == "Argument"
        ));
    }

    /// A backend-stated session still speaks for Alice. Only the authority's
    /// trusted peer may request exact snapshots on her behalf. Exercise the wire
    /// directly because ordinary clients never offer this extension.
    #[tokio::test]
    async fn exact_snapshots_require_a_trusted_peer() {
        use jazz::wire::{FEATURE_EXACT_SNAPSHOTS as EXACT, FEATURE_THIN_RESULTS as THIN};
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;

        let (state, schema) = private_docs_state().await;
        let bundle = publish_source_bundle(&state, &schema).await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        for (secret, offered, expected) in [
            (None, EXACT, 0),
            (Some("wrong"), THIN | EXACT, THIN),
            (Some("admin-secret"), THIN, THIN),
            (Some("admin-secret"), THIN | EXACT, THIN | EXACT),
            (Some("admin-secret"), EXACT, EXACT),
        ] {
            let mut request = ws_url(addr, state.app_id).into_client_request().unwrap();
            if let Some(secret) = secret {
                request
                    .headers_mut()
                    .insert("x-jazz-admin-secret", secret.parse().unwrap());
            }
            let (mut ws, _) = connect_async(request).await.unwrap();
            ws.send(WsMessage::Binary(
                ws_pinned_session_prelude(alice, &bundle).into(),
            ))
            .await
            .unwrap();
            ws.send(WsMessage::Binary(
                ws_client_hello_batch_with_features(offered).into(),
            ))
            .await
            .unwrap();
            let response = receive_required_ws_encoded_frames(&mut ws).await;
            let WireFrame::Hello(hello) = decode_frame(&response[0]).unwrap() else {
                panic!("expected server hello");
            };
            assert_eq!(hello.features, expected);
            if expected == (THIN | EXACT) {
                bind_thin_schema(&mut ws, &schema).await;
                send_thin(
                    &mut ws,
                    1,
                    jazz::thin::ThinOp::CloseSnapshot {
                        at: 1,
                        transaction: Some("0190f3e4000070008000000000000077".into()),
                    },
                )
                .await;
                assert_eq!(thin_answer(&mut ws, 1).await, jazz::thin::ThinBody::Ok);
            }
            if expected == THIN {
                send_thin(
                    &mut ws,
                    1,
                    jazz::thin::ThinOp::CloseSnapshot {
                        at: 1,
                        transaction: None,
                    },
                )
                .await;
                let response = receive_required_ws_encoded_frames(&mut ws).await;
                assert!(
                    matches!(decode_frame(&response[0]).unwrap(), WireFrame::Error(error) if error.code == WireErrorCode::MalformedFrame)
                );
            }
        }
    }

    /// Alice's two connections have different grants. Opening the second
    /// must neither revoke nor confer a grant on the first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_writes_use_the_requesting_sessions_claims() {
        use jazz::thin::{ThinBody, ThinOp};
        let (state, mut schema) = private_docs_state().await;
        schema.get_mut(&"docs".into()).unwrap().policies = public_table_policies().with_insert(
            PolicyExpr::eq_session("title", vec!["claims".into(), "allowed_title".into()]),
        );
        let bundle = publish_source_bundle(&state, &schema).await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let open = async |title: &str| {
            let mut prelude: serde_json::Value =
                serde_json::from_slice(&ws_pinned_session_prelude(alice, &bundle)).unwrap();
            prelude["auth"]["backend_session"]["claims"] =
                serde_json::json!({"allowed_title": title});
            let mut ws = open_negotiated_ws_with_prelude_and_features(
                addr,
                &state,
                prelude.to_string().into_bytes(),
                jazz::wire::FEATURE_THIN_RESULTS,
            )
            .await;
            bind_thin_schema(&mut ws, &schema).await;
            ws
        };
        let mut first = open("first").await;
        let mut second = open("second").await;
        let insert = |title| ThinOp::Insert {
            table: "docs".into(),
            cells: doc_cells(title, alice),
            options: Vec::new(),
            transaction: None,
        };
        send_thin(&mut first, 1, insert("second")).await;
        assert!(matches!(
            thin_answer(&mut first, 1).await,
            ThinBody::Error { .. }
        ));
        send_thin(&mut first, 2, insert("first")).await;
        assert!(matches!(
            thin_answer(&mut first, 2).await,
            ThinBody::Written { .. }
        ));
        send_thin(&mut second, 1, insert("second")).await;
        assert!(matches!(
            thin_answer(&mut second, 1).await,
            ThinBody::Written { .. }
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_writes_cannot_choose_their_author() {
        use jazz::thin::{ThinBody, ThinOp};
        let (state, schema) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let bob = AuthorSubject::for_test_bytes([0xb2; 16]);
        let mut ws = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut ws, &schema).await;
        send_thin(
            &mut ws,
            1,
            ThinOp::Insert {
                table: "docs".to_owned(),
                cells: doc_cells("as bob", bob),
                options: serde_json::to_vec(&serde_json::json!({
                    "author": bob.canonical().as_bytes(),
                }))
                .unwrap(),
                transaction: None,
            },
        )
        .await;
        assert!(matches!(
            thin_answer(&mut ws, 1).await,
            ThinBody::Error { code, .. } if code == "Argument"
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_client_captures_snapshots() {
        use jazz::thin::{ThinBody, ThinOp};
        let (state, schema) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let mut ws = open_thin_ws(addr, &state, alice).await;
        bind_thin_schema(&mut ws, &schema).await;
        send_thin(&mut ws, 1, ThinOp::CaptureSnapshot).await;
        let ThinBody::Snapshot { snapshot } = thin_answer(&mut ws, 1).await else {
            panic!("a snapshot must be captured");
        };
        assert!(!snapshot.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn thin_connection_refuses_sync_frames() {
        let (state, _) = private_docs_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
        let mut ws = open_thin_ws(addr, &state, alice).await;
        let hello = encode_frame(&WireFrame::Hello(WireHello::current(
            WirePeerRole::Client,
            0,
        )))
        .expect("encode hello");
        let batch = postcard::to_allocvec(&vec![hello]).expect("encode batch");
        ws.send(WsMessage::Binary(batch.into()))
            .await
            .expect("send");
        let message = tokio::time::timeout(WS_PUMP_DEADLINE, ws.next())
            .await
            .expect("an answer")
            .expect("open")
            .expect("message");
        assert!(matches!(
            decode_ws_message(&message).as_slice(),
            [WireFrame::Error(WireError {
                code: WireErrorCode::MalformedFrame,
                ..
            })]
        ));
    }

    /// A client WebSocket served exactly as `ws_handler` serves an upgraded
    /// one, over an in-memory pipe instead of TCP, so a paused clock can run
    /// minutes of a slow link in no time.
    async fn open_negotiated_duplex_ws(
        state: &Arc<ServerState>,
        identity: AuthorSubject,
    ) -> tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream> {
        let (client_io, server_io) = tokio::io::duplex(8 * 1024 * 1024);
        let guard = state
            .shutdown
            .try_enter_websocket_within(state.max_websocket_connections)
            .expect("a websocket slot");
        tokio::spawn(serve_upgraded_ws(
            server_io,
            Arc::clone(state),
            HeaderMap::new(),
            guard,
        ));
        let ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
            client_io,
            tungstenite::protocol::Role::Client,
            None,
        )
        .await;
        negotiate_ws(ws, ws_prelude(identity), 0).await
    }

    /// One binary WebSocket message as the raw bytes a client puts on the
    /// wire (a single masked frame), so a test can send it a slice at a time.
    fn client_binary_frame(payload: &[u8]) -> Vec<u8> {
        let mut frame = vec![0x82];
        match payload.len() {
            len @ 0..126 => frame.push(0x80 | len as u8),
            len @ 126..=0xffff => {
                frame.push(0x80 | 126);
                frame.extend_from_slice(&(len as u16).to_be_bytes());
            }
            len => {
                frame.push(0x80 | 127);
                frame.extend_from_slice(&(len as u64).to_be_bytes());
            }
        }
        let mask = [0x37, 0xfa, 0x21, 0x3d];
        frame.extend_from_slice(&mask);
        frame.extend(
            payload
                .iter()
                .enumerate()
                .map(|(index, byte)| byte ^ mask[index % 4]),
        );
        frame
    }

    /// Steps a trickled message is sent in, one per [`TRICKLE_STEP`].
    const TRICKLE_STEPS: usize = 100;
    /// Far below the idle timeout: bytes arrive the whole time.
    const TRICKLE_STEP: Duration = Duration::from_secs(1);

    /// Write `bytes` onto the client's socket in [`TRICKLE_STEPS`] slices, one
    /// per [`TRICKLE_STEP`], without reading (so without answering pings).
    async fn trickle(
        ws: &mut tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream>,
        bytes: &[u8],
    ) {
        use tokio::io::AsyncWriteExt as _;
        for slice in bytes.chunks(bytes.len().div_ceil(TRICKLE_STEPS)) {
            ws.get_mut().write_all(slice).await.expect("trickle bytes");
            tokio::time::sleep(TRICKLE_STEP).await;
        }
    }

    /// Rounds in a row that may send and receive nothing before a slow
    /// upload counts as stuck.
    const SLOW_UPLOAD_IDLE_ROUNDS: usize = 10;

    /// Every batch the server has queued for the client, read on the paused
    /// clock: the wait for the next one ends once nothing in this runtime
    /// is left to run, not after real time. Server pings are answered as
    /// they are read, so the link stays live.
    async fn drain_ws_encoded_frames(
        ws: &mut tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream>,
    ) -> Vec<Vec<u8>> {
        tokio::time::pause();
        let mut frames = Vec::new();
        while let Ok(Some(message)) = tokio::time::timeout(Duration::from_secs(1), ws.next()).await
        {
            if let Ok(WsMessage::Binary(bytes)) = message {
                frames.extend(postcard::from_bytes::<Vec<Vec<u8>>>(&bytes).unwrap_or_default());
            }
        }
        tokio::time::resume();
        frames
    }

    /// The reason of the server's Close, read off the raw socket once the
    /// server has ended it. (Read through tungstenite, the client would
    /// answer the queued pings into a socket already gone.)
    async fn server_close_reason(
        ws: &mut tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream>,
    ) -> String {
        use tokio::io::AsyncReadExt as _;
        let mut bytes = Vec::new();
        tokio::time::timeout(WS_IDLE_TIMEOUT, ws.get_mut().read_to_end(&mut bytes))
            .await
            .expect("the server must end the socket")
            .expect("read the server's frames");
        let mut rest = bytes.as_slice();
        while let [first, second, tail @ ..] = rest {
            assert_eq!(second & 0x80, 0, "server frames are unmasked");
            let (len, tail) = match second & 0x7f {
                126 => (
                    usize::from(u16::from_be_bytes([tail[0], tail[1]])),
                    &tail[2..],
                ),
                127 => (
                    usize::try_from(u64::from_be_bytes(tail[..8].try_into().unwrap())).unwrap(),
                    &tail[8..],
                ),
                len => (usize::from(len), tail),
            };
            let (payload, tail) = tail.split_at(len);
            if first & 0x0f == 0x8 {
                return String::from_utf8(payload[2..].to_vec()).expect("a UTF-8 close reason");
            }
            rest = tail;
        }
        panic!("the server ended the socket without a Close");
    }

    // Internal route-boundary test: the idle timeout is only observable over
    // minutes of a slow link, which a paused clock over an in-memory pipe
    // runs in no time. The upgraded-socket assembly is the one `ws_handler`
    // uses.
    #[tokio::test(flavor = "current_thread")]
    async fn ws_a_slow_upload_keeps_its_link_while_bytes_arrive() {
        let state = make_ws_convergence_test_state().await;
        let client = TestClient::new(ws_public_schema_convert(), 0xa1, 0xa100).await;
        let mut ws =
            open_negotiated_duplex_ws(&state, AuthorSubject::for_test_bytes([0xa1; 16])).await;
        let (_, setup_attachment) = settle_ws_todos_query(&client, &mut ws).await;
        client.detach_query(setup_attachment);

        // Several MB in rows, each message taking longer to arrive than the
        // idle timeout and a keepalive tick allow for a whole message.
        assert!(TRICKLE_STEP * TRICKLE_STEPS as u32 > WS_IDLE_TIMEOUT + WS_KEEPALIVE_PING_INTERVAL);
        let title = "x".repeat(64 * 1024);
        let writes = (0..48)
            .map(|index| client.write_todo(&format!("{index} {title}")))
            .collect::<Vec<_>>();

        let runtime = state.runtime().expect("runtime");
        let mut largest = 0;
        let mut trickled = 0;
        let mut outbound = client.tick_take();
        // No real-time deadline: each round trickles what the client has to
        // send on the paused clock, runs a server tick to completion (an
        // explicit barrier, so what arrived has been taken), then reads
        // every answer the server queued. An upload that does not land
        // leaves rounds that send and receive nothing.
        let mut idle_rounds = 0;
        while writes
            .iter()
            .any(|write| client.write_fate(write).is_none())
        {
            assert!(
                idle_rounds < SLOW_UPLOAD_IDLE_ROUNDS,
                "the upload must land"
            );
            let mut sent = false;
            for message in encode_ws_frame_batches(&outbound).expect("encode client frames") {
                sent = true;
                largest = largest.max(message.len());
                trickled += message.len();
                tokio::time::pause();
                trickle(&mut ws, &client_binary_frame(&message)).await;
                tokio::time::resume();
                assert_eq!(
                    state.shutdown.active_websockets(),
                    1,
                    "a link whose message is still arriving must stay open"
                );
            }
            runtime.tick_for_test().await;
            let inbound = drain_ws_encoded_frames(&mut ws).await;
            idle_rounds = if sent || !inbound.is_empty() {
                0
            } else {
                idle_rounds + 1
            };
            outbound = if inbound.is_empty() {
                client.tick_take()
            } else {
                client.receive_tick_take(inbound)
            };
        }
        assert!(
            largest > 1024 * 1024,
            "one message must be over 1 MiB, the largest was {largest} bytes"
        );
        assert!(trickled > 2 * 1024 * 1024, "only {trickled} bytes trickled");
        for write in &writes {
            assert!(
                matches!(client.write_fate(write), Some(Ok(()))),
                "every trickled row must land"
            );
        }
    }

    // Internal route-boundary test: whether the store ticks because input
    // arrived, or only on its idle tick, is not observable through the
    // public client. Idle ticks are held off, so only input can tick it, and
    // each round waits until the store has taken what arrived and has
    // nothing left to do: no real-time deadline.
    #[tokio::test(flavor = "current_thread")]
    async fn ws_slow_input_is_answered_without_an_explicit_tick() {
        let state = make_ws_convergence_test_state().await;
        let client = TestClient::new(ws_public_schema_convert(), 0xa4, 0xa400).await;
        let mut ws =
            open_negotiated_duplex_ws(&state, AuthorSubject::for_test_bytes([0xa4; 16])).await;
        let (_, setup_attachment) = settle_ws_todos_query(&client, &mut ws).await;
        client.detach_query(setup_attachment);
        let waits = state.store.as_ref().expect("store").host_waits();
        waits.hold_idle_ticks();

        let writes = (0..3)
            .map(|index| client.write_todo(&format!("slow {index}")))
            .collect::<Vec<_>>();
        let mut outbound = client.tick_take();
        let mut idle_rounds = 0;
        while writes
            .iter()
            .any(|write| client.write_fate(write).is_none())
        {
            assert!(
                idle_rounds < SLOW_UPLOAD_IDLE_ROUNDS,
                "the server must answer slow input on its own"
            );
            let mut receives = waits.receives();
            let mut sent = false;
            for message in encode_ws_frame_batches(&outbound).expect("encode client frames") {
                sent = true;
                receives += 1;
                // Each message takes longer to arrive than the idle timeout.
                tokio::time::pause();
                trickle(&mut ws, &client_binary_frame(&message)).await;
                tokio::time::resume();
            }
            waits
                .idle_after_receives("the store taking the slow input", receives)
                .await;
            let inbound = drain_ws_encoded_frames(&mut ws).await;
            idle_rounds = if sent || !inbound.is_empty() {
                0
            } else {
                idle_rounds + 1
            };
            outbound = if inbound.is_empty() {
                client.tick_take()
            } else {
                client.receive_tick_take(inbound)
            };
        }
        for write in &writes {
            assert!(
                matches!(client.write_fate(write), Some(Ok(()))),
                "every slow row must land"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ws_a_silent_peer_is_still_closed_as_idle() {
        let state = make_ws_test_state().await;
        let mut ws =
            open_negotiated_duplex_ws(&state, AuthorSubject::for_test_bytes([0xa2; 16])).await;

        tokio::time::pause();
        // Not read, so the server's pings go unanswered.
        tokio::time::sleep(WS_IDLE_TIMEOUT + WS_KEEPALIVE_PING_INTERVAL * 2).await;
        assert_eq!(server_close_reason(&mut ws).await, "websocket idle timeout");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ws_a_peer_that_stalls_mid_message_is_closed_as_idle() {
        let state = make_ws_test_state().await;
        let mut ws =
            open_negotiated_duplex_ws(&state, AuthorSubject::for_test_bytes([0xa3; 16])).await;

        tokio::time::pause();
        let message = client_binary_frame(&vec![0; 1024 * 1024]);
        trickle(&mut ws, &message[..message.len() / 2]).await;
        assert_eq!(
            state.shutdown.active_websockets(),
            1,
            "the first half arrived at a steady pace"
        );
        tokio::time::sleep(WS_IDLE_TIMEOUT + WS_KEEPALIVE_PING_INTERVAL * 2).await;
        assert_eq!(server_close_reason(&mut ws).await, "websocket idle timeout");
    }

    /// Set `encryption.classicalKeys` through the admin route to exactly
    /// `stage`, lowering it if need be (as `jazz.encryption.setClassicalKeys`
    /// does).
    async fn set_classical_keys(addr: std::net::SocketAddr, state: &Arc<ServerState>, stage: &str) {
        let answer = crate::http_client()
            .post(format!(
                "http://{addr}/apps/{}/admin/accounts/encryption-settings",
                state.app_id
            ))
            .header("x-jazz-admin-secret", "admin-secret")
            .json(&serde_json::json!({ "classicalKeys": stage, "allowLowering": true }))
            .send()
            .await
            .expect("encryption-settings");
        assert_eq!(answer.status(), axum::http::StatusCode::OK);
    }

    /// Accept a todo on the core itself; its accepted position after.
    async fn accept_a_todo(state: &Arc<ServerState>) -> u64 {
        state
            .runtime()
            .expect("runtime")
            .with_db_for_test(|db| {
                jazz::db::block_on(db.insert(
                    "todos",
                    BTreeMap::from([
                        ("title".to_owned(), CoreValue::String("cut".to_owned())),
                        ("done".to_owned(), CoreValue::Bool(false)),
                    ]),
                    Default::default(),
                ))
                .map_err(|error| error.to_string())?;
                Ok(db.accepted_through())
            })
            .await
            .expect("accept a todo")
    }

    /// Pump `client` until its encryption stage is `expected`.
    async fn pump_until_stage(
        client: &TestClient,
        ws: &mut tokio_tungstenite::WebSocketStream<impl TestWsIo>,
        expected: jazz::protocol::EncryptionStage,
    ) {
        let start = tokio::time::Instant::now();
        while client.db.encryption_stage() != Some(expected) {
            assert!(
                start.elapsed() < WS_PUMP_DEADLINE,
                "the client never got {expected:?}; it holds {:?}",
                client.db.encryption_stage()
            );
            let _ = pump_core_websocket_transport_once(client, ws).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Alice's link negotiated the encryption stage. She is told the
    /// core's stage once admitted, and each stage the app's backend sets
    /// after: a stricter stage carries the core's accepted position when it
    /// was set as its cut, setting the stage in force again keeps its cuts,
    /// and a looser one drops the stricter cuts.
    ///
    /// ```text
    /// backend ──encryption-settings──► core ──Welcome, EncryptionStage──► alice
    /// ```
    #[tokio::test(flavor = "current_thread")]
    async fn ws_the_encryption_stage_reaches_a_negotiated_client_and_records_its_cuts() {
        use jazz::protocol::EncryptionStage;
        let state = make_ws_convergence_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let schema = ws_public_schema_convert();
        let alice = TestClient::new(schema, 0xa1, 0xa100).await;
        let mut ws_alice = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            ws_prelude(AuthorSubject::for_test_bytes([0xa1; 16])),
            jazz::wire::FEATURE_ENCRYPTION_STAGE,
        )
        .await;

        pump_until_stage(&alice, &mut ws_alice, EncryptionStage::Accept).await;

        let unpublished_from = accept_a_todo(&state).await;
        assert!(unpublished_from > 0);
        set_classical_keys(addr, &state, "unpublished-only").await;
        let unpublished = EncryptionStage::UnpublishedOnly {
            from: unpublished_from,
        };
        pump_until_stage(&alice, &mut ws_alice, unpublished).await;

        let refuse_from = accept_a_todo(&state).await;
        assert!(refuse_from > unpublished_from);
        set_classical_keys(addr, &state, "refuse").await;
        let refused = EncryptionStage::Refuse {
            unpublished_from,
            from: refuse_from,
        };
        pump_until_stage(&alice, &mut ws_alice, refused).await;

        accept_a_todo(&state).await;
        set_classical_keys(addr, &state, "refuse").await;
        let held = state
            .runtime()
            .expect("runtime")
            .with_db_for_test(|db| Ok(db.encryption_stage()))
            .await
            .unwrap();
        assert_eq!(held, Some(refused), "the same stage again keeps its cuts");
        set_classical_keys(addr, &state, "unpublished-only").await;
        pump_until_stage(&alice, &mut ws_alice, unpublished).await;
        set_classical_keys(addr, &state, "accept").await;
        pump_until_stage(&alice, &mut ws_alice, EncryptionStage::Accept).await;

        let again = accept_a_todo(&state).await;
        set_classical_keys(addr, &state, "refuse").await;
        pump_until_stage(
            &alice,
            &mut ws_alice,
            EncryptionStage::Refuse {
                unpublished_from: again,
                from: again,
            },
        )
        .await;
    }

    /// The first frame a client offering `features` gets after its prelude
    /// and Hello, read with its reason.
    async fn ws_first_frame(
        addr: std::net::SocketAddr,
        state: &Arc<ServerState>,
        identity: AuthorSubject,
        features: u64,
    ) -> WireFrame {
        let (mut ws, _) = connect_async(ws_url(addr, state.app_id))
            .await
            .expect("connect");
        ws.send(WsMessage::Binary(ws_prelude(identity).into()))
            .await
            .expect("send prelude");
        ws.send(WsMessage::Binary(
            ws_client_hello_batch_with_features(features).into(),
        ))
        .await
        .expect("send hello");
        let response = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("an answer")
            .expect("a frame")
            .expect("a websocket result");
        let WsMessage::Binary(bytes) = response else {
            panic!("expected a frame batch, got {response:?}")
        };
        let frames: Vec<Vec<u8>> = postcard::from_bytes(&bytes).expect("frame batch");
        jazz::wire::decode_frame_with_error_reason(&frames[0]).expect("a frame")
    }

    /// Asserts `frame` is the refusal of a client too old for the app's
    /// encryption stage: `post_quantum_required`, never retried.
    fn assert_update_required(frame: &WireFrame) {
        let WireFrame::Error(error) = frame else {
            panic!("expected the update refusal, got {frame:?}")
        };
        assert_eq!(error.code, WireErrorCode::AuthFailed);
        assert_eq!(error.retry, WireRetry::Never);
        assert_eq!(
            error.reason,
            Some(jazz::wire::WireErrorReason::PostQuantumRequired)
        );
        assert!(
            error.message.starts_with("post_quantum_required"),
            "{error:?}"
        );
    }

    /// Alice gets a permanent refusal before Hello on older Jazz, even
    /// when connecting as a thin client. Updated Jazz can use the same app.
    #[tokio::test]
    async fn ws_require_refuses_older_jazz_before_hello() {
        use jazz::protocol::{LensOp, MigrationLens, TableLens};
        use jazz::wire::{FEATURE_NULL_DEFAULTS, FEATURE_THIN_RESULTS};
        let schema = |optional| {
            let table = PublicTableSchema::builder("tasks");
            let table = if optional {
                table.nullable_column("priority", ColumnType::Integer)
            } else {
                table.column("priority", ColumnType::Integer)
            };
            SchemaBuilder::new()
                .table(table.policies(public_table_policies()))
                .build()
        };
        let state = ServerBuilder::new(AppId::random())
            .with_auth_config(AuthConfig {
                admin_secret: Some("admin-secret".to_owned()),
                backend_secret: Some("backend-secret".to_owned()),
                ..Default::default()
            })
            .with_storage(StorageBackend::InMemory)
            .with_schema(schema(true))
            .build()
            .await
            .unwrap()
            .state;
        let addr = start_ws_test_server(state.clone()).await;
        let alice = AuthorSubject::for_test_bytes([0xc3; 16]);
        let old = current_wire_features() & !FEATURE_NULL_DEFAULTS;
        assert!(matches!(
            ws_first_frame(addr, &state, alice, old).await,
            WireFrame::Hello(_)
        ));
        let from = JazzSchema::new(&schema(true)).unwrap();
        let to = JazzSchema::new(&schema(false)).unwrap();
        let lens = MigrationLens::new(
            from.version_id(),
            to.version_id(),
            vec![TableLens {
                source_table: "tasks".into(),
                target_table: "tasks".into(),
                ops: vec![LensOp::RequireColumn {
                    column: "priority".into(),
                    default: jazz::records::Value::I32(0),
                }],
            }],
        )
        .unwrap();
        state
            .runtime_for_client()
            .unwrap()
            .publish_schema_with_lens(to, lens)
            .await
            .unwrap();
        for features in [old, FEATURE_THIN_RESULTS] {
            let response = ws_first_frame(addr, &state, alice, features).await;
            let WireFrame::Error(error) = response else {
                panic!("expected refusal, got {response:?}")
            };
            assert_eq!(error.code, WireErrorCode::UnsupportedFeature);
            assert_eq!(error.retry, WireRetry::Never);
            assert!(error.message.starts_with("update_required:"));
            let current =
                ws_first_frame(addr, &state, alice, features | FEATURE_NULL_DEFAULTS).await;
            assert!(matches!(current, WireFrame::Hello(_)), "{current:?}");
        }
    }

    /// A client whose link does not read the encryption stage (one from
    /// before post-quantum keys) syncs under `accept`, and is refused under
    /// `unpublished-only` and `refuse` with the update refusal; a current
    /// client is admitted under every stage.
    ///
    /// ```text
    /// accept:           older ──Hello──► core ──Hello──► older
    /// unpublished-only: older ──Hello──► core ──Error(post_quantum_required)──► older
    /// refuse:           older ──Hello──► core ──Error(post_quantum_required)──► older
    /// ```
    #[tokio::test(flavor = "current_thread")]
    async fn ws_a_client_without_the_encryption_stage_is_refused_under_the_stricter_stages() {
        use jazz::wire::{FEATURE_ENCRYPTION_STAGE, FEATURE_TYPED_ERROR_REASON};
        let state = make_ws_convergence_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let identity = AuthorSubject::for_test_bytes([0xc3; 16]);
        let older =
            (current_wire_features() & !FEATURE_ENCRYPTION_STAGE) | FEATURE_TYPED_ERROR_REASON;
        let current = current_wire_features() | FEATURE_TYPED_ERROR_REASON;

        set_classical_keys(addr, &state, "accept").await;
        for features in [older, current] {
            let frame = ws_first_frame(addr, &state, identity, features).await;
            assert!(matches!(frame, WireFrame::Hello(_)), "{frame:?}");
        }
        for stage in ["unpublished-only", "refuse"] {
            accept_a_todo(&state).await;
            set_classical_keys(addr, &state, stage).await;
            assert_update_required(&ws_first_frame(addr, &state, identity, older).await);
            let frame = ws_first_frame(addr, &state, identity, current).await;
            assert!(matches!(frame, WireFrame::Hello(_)), "{stage}: {frame:?}");
        }
    }

    /// Once a stricter stage was stored, loosening to `accept` keeps older
    /// clients refused: accounts may hold records they cannot follow. A
    /// current client is admitted.
    ///
    /// ```text
    /// backend ──unpublished-only, then accept──► core
    /// older ──Hello──► core ──Error(post_quantum_required)──► older
    /// ```
    #[tokio::test(flavor = "current_thread")]
    async fn ws_loosening_to_accept_keeps_older_clients_refused() {
        use jazz::wire::{FEATURE_ENCRYPTION_STAGE, FEATURE_TYPED_ERROR_REASON};
        let state = make_ws_convergence_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let identity = AuthorSubject::for_test_bytes([0xc4; 16]);
        let older =
            (current_wire_features() & !FEATURE_ENCRYPTION_STAGE) | FEATURE_TYPED_ERROR_REASON;
        accept_a_todo(&state).await;
        set_classical_keys(addr, &state, "unpublished-only").await;
        set_classical_keys(addr, &state, "accept").await;
        assert_update_required(&ws_first_frame(addr, &state, identity, older).await);
        let frame = ws_first_frame(
            addr,
            &state,
            identity,
            current_wire_features() | FEATURE_TYPED_ERROR_REASON,
        )
        .await;
        assert!(matches!(frame, WireFrame::Hello(_)), "{frame:?}");
    }

    /// A client without the encryption stage that synced under `accept` is
    /// ended with the update refusal once the stage becomes stricter.
    ///
    /// ```text
    /// accept: older ◄──Welcome── core
    /// backend ──unpublished-only──► core ──Error(post_quantum_required)──► older
    /// ```
    #[tokio::test(flavor = "current_thread")]
    async fn ws_a_stricter_stage_ends_a_synced_client_without_the_encryption_stage() {
        let state = make_ws_convergence_test_state().await;
        let addr = start_ws_test_server(state.clone()).await;
        let older = TestClient::new(ws_public_schema_convert(), 0xb2, 0xb200).await;
        let mut ws = open_negotiated_ws_with_prelude_and_features(
            addr,
            &state,
            ws_prelude(AuthorSubject::for_test_bytes([0xb2; 16])),
            jazz::wire::FEATURE_TYPED_ERROR_REASON,
        )
        .await;
        let start = tokio::time::Instant::now();
        while !older
            .received
            .borrow()
            .iter()
            .any(|message| matches!(message, SyncMessage::Welcome { .. }))
        {
            assert!(start.elapsed() < WS_PUMP_DEADLINE, "never welcomed");
            let _ = pump_core_websocket_transport_once(&older, &mut ws).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        accept_a_todo(&state).await;
        set_classical_keys(addr, &state, "unpublished-only").await;
        let error = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let message = ws
                    .next()
                    .await
                    .expect("websocket ended before an error frame")
                    .expect("websocket result");
                let WsMessage::Binary(bytes) = message else {
                    continue;
                };
                let frames: Vec<Vec<u8>> = postcard::from_bytes(&bytes).expect("frame batch");
                for frame in frames {
                    let frame = jazz::wire::decode_frame_with_error_reason(&frame).expect("frame");
                    if matches!(frame, WireFrame::Error(_)) {
                        return frame;
                    }
                }
            }
        })
        .await
        .expect("the update refusal");
        assert_update_required(&error);
    }
}
