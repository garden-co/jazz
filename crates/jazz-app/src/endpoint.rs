//! **Unstable** (feature `unstable-endpoint`, off by default, not part of a
//! release yet): run an app's main backend with TS `createJazz`.
//!
//! The app's Jazz endpoint, served by its backend: what `createJazz`'s
//! handler at `/jazz` does for the app's users (`packages/jazz-tools/src/
//! backend/create-jazz.ts`), so a Rust backend fronts its users' browser and
//! native clients the same way.
//!
//! Cores admit only their app's backend. An end user's client talks to the
//! backend's endpoint, never to the core:
//! - `POST <base>/apps/<id>/accounts/backend-sign-in` and `backend-user`:
//!   the app's own sign-in ([`Authenticate`]) names the user, and the core
//!   resolves (or creates) their account;
//! - `<base>/apps/<id>/ws`: the user's sync socket, whose prelude the
//!   backend admits on its own word and relays to the core, pinned to the
//!   permissions bundle it published ([`Endpoint::serve_socket`]). A thin
//!   client's transactions are served here, by an in-memory client linked
//!   to the core as the same session (SPEC 8.14): the core only accepts
//!   them finished.
//! - `POST <base>/apps/<id>/accounts/backend-link[/challenge]`: a device
//!   account links to the user who signs up, proving its key on a
//!   challenge issued for them.
//! - `GET <base>/apps/<id>/accounts/founding`: the app id a browser founds
//!   its device account under (`{ "appId" }`), when the core founds device
//!   accounts under it on the backend's word; `{}` when it doesn't (the
//!   browser founds under its endpoint URL), and 503 while the core can't
//!   be asked.
//!
//! The endpoint is framework-neutral: the host's HTTP server passes requests
//! to [`Endpoint::handle`], and the sockets it upgrades to
//! [`Endpoint::serve_socket`]. With the `axum` feature, `Endpoint::router`
//! does both.
//!
//! Not supported yet, as explicit answers: trusted backend clients (`backendClients`,
//! 501), the HTTP-stream fallback for hosts without WebSockets (501),
//! and renewing a cookie session in place (sessions reconnect at their
//! expiry instead).
//!
//! A browser's device-account proof is signed for the endpoint's URL, not
//! the app id: the endpoint takes the URLs set with
//! [`Endpoint::public_url`], or else the one the request's `Host` (and a
//! same-host `Origin`) names, as `createJazz`'s `publicUrl` does.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use futures_util::{Sink, SinkExt as _, Stream, StreamExt as _};
use jazz::account_registry::AccountId;
use jazz::tools::Session;
use jazz::wire::{
    WireError, WireErrorCode, WireErrorReason, WireFrame, WireRetry, encode_websocket_frame_batch,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::error::{Error, Result};
use crate::handle::{BackendLink, Jazz};

#[cfg(feature = "axum")]
mod axum;
mod thin;

/// The issuer `createJazz` names the app's users by.
const BACKEND_ISSUER: &str = "jazz:backend";
/// The issuer of a device account's self-signed token.
const DEVICE_ACCOUNT_ISSUER: &str = "urn:jazz:local-first";
/// The prefix of the error that asks a client to connect again.
const REAUTHENTICATE_PREFIX: &str = "reauthenticate:";
const DEFAULT_BASE_PATH: &str = "/jazz";
const DEFAULT_SESSION_TTL: Duration = Duration::from_secs(3600);
/// How long a socket may take to send its prelude.
const PRELUDE_DEADLINE: Duration = Duration::from_secs(30);
/// How long before a session's expiry its client is asked to reconnect.
const REAUTHENTICATE_LEAD: Duration = Duration::from_secs(30);
/// The least a session runs before it is asked to reconnect.
const MIN_SESSION: Duration = Duration::from_secs(5);
const ACCOUNT_CACHE_LIMIT: usize = 10_000;
const CORE_TIMEOUT: Duration = Duration::from_secs(30);
/// The close code of a socket ended for its credentials (policy violation).
const CLOSE_POLICY: u16 = 1008;
/// How long a link challenge holds.
const LINK_CHALLENGE_TTL: Duration = Duration::from_secs(120);
/// The core's refusal of every device-account identity, when it admits none.
const DEVICE_ACCOUNTS_DISABLED: &str = "local_first_auth_disabled";
/// The largest prelude a socket may open with.
const MAX_PRELUDE_BYTES: usize = 64 * 1024;
/// The largest message a client may send: the core's own cap on a
/// WebSocket message (one wire frame).
const MAX_CLIENT_MESSAGE_BYTES: usize = jazz::protocol_limits::MAX_WIRE_FRAME_BYTES;
/// The largest request body the account routes read.
const MAX_BODY_BYTES: usize = 64 * 1024;
/// How long connecting to the core may take.
const CORE_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How many sockets an endpoint serves at once, by default.
const DEFAULT_MAX_SOCKETS: usize = 10_000;
/// Thin sessions with transactions served at once, each by a client (and a
/// thread) of its own.
const DEFAULT_MAX_TRANSACTION_CLIENTS: usize = 256;
/// How long a core's "no" to founding under the app id is believed: it may
/// be upgraded. A "yes" holds for good.
const FOUNDING_NO_TTL: Duration = Duration::from_secs(5 * 60);
/// The longest Ed25519 proof the founding route reads from its body (as TS).
const MAX_FOUNDING_PROOF_BYTES: usize = 4096;
/// The longest composite proof it reads (one is about 4.8 KB).
const MAX_COMPOSITE_FOUNDING_PROOF_BYTES: usize = 12 * 1024;
/// Published device-account keys kept (they never change once written).
const PUBLISHED_KEY_CACHE_LIMIT: usize = 10_000;
/// The fields of a key publish the core reads (as TS `PUBLISH_FIELDS`).
const PUBLISH_FIELDS: [&str; 6] = [
    "mechanism",
    "version",
    "publicKey",
    "audience",
    "issuedAt",
    "signature",
];

/// An HTTP request as the host's server received it: what
/// [`Authenticate`] reads (cookies, `Authorization`), and what
/// [`Endpoint::handle`] answers. Header names compare case-insensitively.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub method: String,
    /// The request's path, with its query string if any
    /// (`/jazz/apps/<id>/accounts/backend-sign-in`).
    pub path: String,
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub body: Vec<u8>,
}

impl Request {
    pub fn new(method: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            method: method.into(),
            path: path.into(),
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// The first value of header `name`.
    pub fn header_value(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// The `Authorization: Bearer` token.
    pub fn bearer(&self) -> Option<&str> {
        let header = self.header_value("authorization")?;
        let (scheme, token) = header.split_once(' ')?;
        scheme
            .eq_ignore_ascii_case("bearer")
            .then(|| token.trim())
            .filter(|token| !token.is_empty())
    }

    /// The cookie `name`.
    pub fn cookie(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case("cookie"))
            .flat_map(|(_, value)| value.split(';'))
            .find_map(|pair| {
                let (key, value) = pair.trim().split_once('=')?;
                (key == name).then_some(value)
            })
    }

    /// This request without the credentials a browser sends with it (its
    /// cookies, its `Authorization` header), as `createJazz` asks
    /// `authenticate` about a device account's socket.
    fn without_credentials(&self) -> Self {
        Self {
            method: self.method.clone(),
            path: self.path.clone(),
            headers: self
                .headers
                .iter()
                .filter(|(key, _)| {
                    !key.eq_ignore_ascii_case("cookie")
                        && !key.eq_ignore_ascii_case("authorization")
                })
                .cloned()
                .collect(),
            body: Vec::new(),
        }
    }

    fn path_only(&self) -> &str {
        self.path.split(['?', '#']).next().unwrap_or_default()
    }
}

/// What [`Endpoint::handle`] answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Response {
    fn text(status: u16, body: &str) -> Self {
        Self {
            status,
            headers: vec![("content-type".into(), "text/plain; charset=utf-8".into())],
            body: body.as_bytes().to_vec(),
        }
    }

    fn json(value: &Value) -> Self {
        Self::json_status(200, value)
    }

    fn json_status(status: u16, value: &Value) -> Self {
        Self {
            status,
            headers: vec![
                ("content-type".into(), "application/json".into()),
                ("cache-control".into(), "no-store".into()),
            ],
            body: serde_json::to_vec(value).unwrap_or_default(),
        }
    }

    /// The body as text, for tests and logs.
    pub fn text_body(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

/// A user the app's own auth signed in, as `authenticate` names them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthUser {
    /// Stable user id in the app's auth. Becomes the identity's subject.
    pub user_id: String,
    /// Extra claims the permissions read through `session.claims`.
    #[serde(default)]
    pub claims: Map<String, Value>,
    /// When this answer stops holding, as Unix time in seconds: the app
    /// session's expiry, or its token's `exp`. A sync session is asked to
    /// reconnect shortly before, and `authenticate` decides again.
    pub expires_at: u64,
}

impl AuthUser {
    pub fn new(user_id: impl Into<String>, expires_at: u64) -> Self {
        Self {
            user_id: user_id.into(),
            claims: Map::new(),
            expires_at,
        }
    }

    pub fn claims(mut self, claims: Map<String, Value>) -> Self {
        self.claims = claims;
        self
    }
}

/// `authenticate`'s answer for a request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Answer {
    /// This user is signed in.
    User(AuthUser),
    /// Let a device account (a guest whose key lives on the
    /// user's device) through, when the request comes from one: TS
    /// `acceptDeviceAccounts`. For any other request it means no one is
    /// signed in. Device accounts are refused unless `authenticate` answers
    /// this for them, since only the permissions stand between them and the
    /// app's data.
    DeviceAccount,
}

/// What becomes of a device key once it linked to a user, as TS
/// `guestKeyAfterLink`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum GuestKeyAfterLink {
    /// The key stays a credential of the account (TS's default): the
    /// device syncs on as before. A key that linked can link again, and
    /// a second user it links to joins the same account and reads its
    /// data, so only keep keys when a device is its user's alone.
    #[default]
    Keep,
    /// The key is revoked once it linked: the device signs in as the user
    /// from then on, a leaked key opens nothing, and it cannot link a
    /// second user.
    Revoke,
}

/// What [`Authenticate::authenticate`] returns.
pub type AuthFuture = Pin<Box<dyn Future<Output = Result<Option<Answer>>> + Send>>;

/// The app's sign-in: who a request's user is, from its cookies or bearer.
/// `None` means no one is signed in. An error answers the request with a
/// server error (`authenticate_failed`) and refuses the socket.
///
/// Closures implement it:
///
/// ```no_run
/// use jazz_app_support::endpoint::{Answer, AuthUser, Request};
/// let authenticate = |request: Request| async move {
///     Ok(request.bearer().map(|token| Answer::User(AuthUser::new(token, u64::MAX))))
/// };
/// # let _: &dyn jazz_app_support::endpoint::Authenticate = &authenticate;
/// ```
pub trait Authenticate: Send + Sync + 'static {
    fn authenticate(&self, request: Request) -> AuthFuture;
}

impl<F, Fut> Authenticate for F
where
    F: Fn(Request) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Option<Answer>>> + Send + 'static,
{
    fn authenticate(&self, request: Request) -> AuthFuture {
        Box::pin(self(request))
    }
}

/// How a socket [`Endpoint::serve_socket`] served ended: the host closes
/// its WebSocket with this code and reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Closed {
    pub code: u16,
    pub reason: String,
}

impl Closed {
    fn normal() -> Self {
        Self {
            code: 1000,
            reason: String::new(),
        }
    }

    fn policy(reason: &str) -> Self {
        Self {
            code: CLOSE_POLICY,
            reason: reason.into(),
        }
    }
}

/// The app's Jazz endpoint, served by its backend. `Clone + Send + Sync`:
/// every clone serves the same endpoint.
///
/// - **Linking device accounts** (`backend-link`): by default a device key
///   that linked to a user stays a credential of their account
///   ([`GuestKeyAfterLink::Keep`], TS's default). A key that linked can
///   link again, and a second user it links to joins the same account. Use
///   [`Endpoint::guest_key_after_link`] with [`GuestKeyAfterLink::Revoke`]
///   unless a device is its user's alone.
/// - **The admin secret must be random** (at least 32 bytes): link
///   challenges, which every signed-in user receives, are MACs under a key
///   derived from it, so a guessable secret could be found offline.
///
/// ```no_run
/// # async fn serve(jazz: jazz_app_support::Jazz) -> jazz_app_support::Result<()> {
/// use jazz_app_support::endpoint::{Answer, AuthUser, Endpoint, Request};
/// let endpoint = Endpoint::new(&jazz, |request: Request| async move {
///     // The app's own sign-in, e.g. its session cookie.
///     Ok(request.cookie("session").map(|id| Answer::User(AuthUser::new(id, u64::MAX))))
/// })?;
/// let response = endpoint
///     .handle(Request::new("POST", "/jazz/apps/<id>/accounts/backend-sign-in"))
///     .await;
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Endpoint {
    inner: Arc<Inner>,
}

struct Inner {
    jazz: Jazz,
    /// The client the endpoint acts for users with, opened on first use:
    /// trusted by the core to act for the sessions its calls name.
    users: Arc<tokio::sync::OnceCell<Jazz>>,
    core: BackendLink,
    bundle: String,
    authenticate: Arc<dyn Authenticate>,
    base_path: String,
    session_ttl: Duration,
    guest_key_after_link: GuestKeyAfterLink,
    max_sockets: usize,
    /// Sockets open now.
    sockets: Arc<std::sync::atomic::AtomicUsize>,
    max_transaction_clients: usize,
    /// How long a thin socket's requests may wait on an answer.
    answer_deadline: Duration,
    /// Thin sessions' transaction clients running now.
    transaction_clients: Arc<std::sync::atomic::AtomicUsize>,
    http: reqwest::Client,
    /// What link challenges are signed with: derived from the admin secret,
    /// so every instance of the app's backend reads the others'.
    challenge_key: Vec<u8>,
    /// Users' accounts, which never change once assigned, kept for a
    /// while so the core isn't asked on every request.
    accounts: Mutex<HashMap<String, (AccountId, Instant)>>,
    /// Device-account identities' published composite keys, by subject: a key
    /// never changes once the core stored it.
    published_keys: Mutex<HashMap<String, Vec<u8>>>,
    /// The endpoint URLs browsers name this backend by ([`Endpoint::public_url`]).
    /// Empty: the request's own `Host` (and a same-host `Origin`) names it.
    public_urls: Vec<String>,
    /// The core's last answer on founding device accounts under the app id,
    /// and when it came. Held while the core is asked, so one ask runs at
    /// a time.
    founding: Arc<tokio::sync::Mutex<Option<(bool, Instant)>>>,
}

impl std::fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Endpoint")
            .field("app_id", &self.inner.core.app_id)
            .field("base_path", &self.inner.base_path)
            .finish_non_exhaustive()
    }
}

/// Who an admitted socket is for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Admitted {
    /// A signed-in user, by the id `authenticate` gave.
    User(String),
    /// A device account, on its own proof.
    DeviceAccount,
}

enum Admission {
    Admitted {
        prelude: Vec<u8>,
        who: Admitted,
        /// Who the socket's session is, for the client that serves a thin
        /// session's transactions.
        auth: thin::SessionAuth,
        /// When the client is asked to reconnect.
        until: Instant,
    },
    /// The client sent a credential this backend did not accept.
    Unverified,
    /// The client sent no credential that names anyone.
    Missing,
    Expired,
    /// The backend can't decide yet (the core can't be asked whether it
    /// founds device accounts under the app id): the client connects again.
    Unavailable,
}

impl Endpoint {
    /// The endpoint of `jazz`, a backend ([`crate::Config::backend`]), with
    /// the app's sign-in. It serves under `/jazz`.
    pub fn new(jazz: &Jazz, authenticate: impl Authenticate) -> Result<Self> {
        let (Some(core), Some(bundle)) = (jazz.info.backend.clone(), jazz.bundle()) else {
            return Err(Error::Config(
                "an endpoint is served by the app's backend: open it with Config::backend".into(),
            ));
        };
        if jazz.acts_for_user() {
            return Err(Error::Config(
                "an endpoint is served by the backend's own handle, not one acting for a user"
                    .into(),
            ));
        }
        let challenge_key = {
            use hmac::Mac as _;
            let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(core.admin_secret.as_bytes())
                .expect("HMAC takes a key of any length");
            mac.update(format!("jazz-link-challenge-v1\0{}", core.app_id).as_bytes());
            mac.finalize().into_bytes().to_vec()
        };
        let http = jazz_native_transport::http_client_builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(CORE_TIMEOUT)
            .build()
            .map_err(|error| Error::Server(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(Inner {
                jazz: jazz.clone(),
                users: Arc::default(),
                core,
                bundle: bundle.to_owned(),
                authenticate: Arc::new(authenticate),
                base_path: DEFAULT_BASE_PATH.into(),
                session_ttl: DEFAULT_SESSION_TTL,
                guest_key_after_link: GuestKeyAfterLink::Keep,
                max_sockets: DEFAULT_MAX_SOCKETS,
                sockets: Arc::default(),
                max_transaction_clients: DEFAULT_MAX_TRANSACTION_CLIENTS,
                answer_deadline: thin::ANSWER_DEADLINE,
                transaction_clients: Arc::default(),
                http,
                challenge_key,
                accounts: Mutex::new(HashMap::new()),
                published_keys: Mutex::new(HashMap::new()),
                public_urls: Vec::new(),
                founding: Arc::default(),
            }),
        })
    }

    /// Serve under `base_path` instead of `/jazz` (`""` for the root).
    pub fn base_path(self, base_path: impl Into<String>) -> Self {
        let base_path = base_path.into().trim_end_matches('/').to_owned();
        self.reconfigure(|inner| inner.base_path = base_path)
    }

    /// A URL browsers reach this endpoint at (TS `publicUrl`), such as
    /// `https://app.example.com/jazz`: a browser's device account signs its
    /// proof for it. Call it once per URL. Without one, the endpoint takes
    /// the URL the request's `Host` names (and its page's `Origin`, when that
    /// is the same host), which a caller reaching the backend directly can
    /// forge: set it in production. A value that isn't an absolute
    /// `http(s)://` or `ws(s)://` URL is a [`Error::Config`].
    pub fn public_url(self, url: impl AsRef<str>) -> Result<Self> {
        let url = url.as_ref();
        let scope = endpoint_scope(url).ok_or_else(|| {
            Error::Config(format!(
                "public_url {url:?} is not an absolute URL like \"https://app.example.com/jazz\""
            ))
        })?;
        Ok(self.reconfigure(|inner| {
            if !inner.public_urls.contains(&scope) {
                inner.public_urls.push(scope);
            }
        }))
    }

    /// What becomes of a device key once it linked to a user
    /// (`backend-link`; TS `guestKeyAfterLink`). See [`GuestKeyAfterLink`].
    pub fn guest_key_after_link(self, after: GuestKeyAfterLink) -> Self {
        self.reconfigure(|inner| inner.guest_key_after_link = after)
    }

    /// The longest a sync session runs before its client is asked to
    /// reconnect (TS `sessionTtlSeconds`, default an hour), and how long a
    /// user's account is cached.
    pub fn session_ttl(self, ttl: Duration) -> Self {
        self.reconfigure(|inner| inner.session_ttl = ttl)
    }

    /// How many sockets this endpoint serves at once (default 10 000): one
    /// more is closed with 1013, try again later.
    pub fn max_sockets(self, max: usize) -> Self {
        self.reconfigure(|inner| inner.max_sockets = max)
    }

    /// How many thin sessions this endpoint serves transactions for at once
    /// (default 256), each with an in-memory client and a thread of its
    /// own, from its first transaction request to the end of its socket.
    /// One more session's transaction requests are refused with
    /// `backpressure`, to try again later.
    pub fn max_transaction_clients(self, max: usize) -> Self {
        self.reconfigure(|inner| inner.max_transaction_clients = max)
    }

    /// How long a thin socket's requests may wait on an answer, from the
    /// core or the session's client, since the last one came (default 60
    /// s): past it the socket is closed with 1011, and the client
    /// reconnects.
    #[doc(hidden)]
    pub fn answer_deadline(self, deadline: Duration) -> Self {
        self.reconfigure(|inner| inner.answer_deadline = deadline)
    }

    /// How many thin sessions' transaction clients run now.
    #[doc(hidden)]
    pub fn transaction_clients(&self) -> usize {
        self.inner
            .transaction_clients
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn reconfigure(self, change: impl FnOnce(&mut Inner)) -> Self {
        let mut inner = match Arc::try_unwrap(self.inner) {
            Ok(inner) => inner,
            Err(shared) => Inner {
                jazz: shared.jazz.clone(),
                users: shared.users.clone(),
                core: shared.core.clone(),
                bundle: shared.bundle.clone(),
                authenticate: shared.authenticate.clone(),
                base_path: shared.base_path.clone(),
                session_ttl: shared.session_ttl,
                guest_key_after_link: shared.guest_key_after_link,
                max_sockets: shared.max_sockets,
                sockets: shared.sockets.clone(),
                max_transaction_clients: shared.max_transaction_clients,
                answer_deadline: shared.answer_deadline,
                transaction_clients: shared.transaction_clients.clone(),
                http: shared.http.clone(),
                challenge_key: shared.challenge_key.clone(),
                accounts: Mutex::new(HashMap::new()),
                published_keys: Mutex::new(HashMap::new()),
                public_urls: shared.public_urls.clone(),
                founding: shared.founding.clone(),
            },
        };
        change(&mut inner);
        Self {
            inner: Arc::new(inner),
        }
    }

    /// The path this endpoint serves under (`/jazz`).
    pub fn path(&self) -> &str {
        &self.inner.base_path
    }

    /// Whether `path` is this endpoint's sync socket (`<base>/apps/<id>/ws`):
    /// a host upgrades such a request and passes the socket to
    /// [`Endpoint::serve_socket`].
    pub fn is_socket(&self, path: &str) -> bool {
        let request = Request::new("GET", path);
        matches!(self.route(&request), Some(Route::Socket))
    }

    /// Answers an HTTP request to the endpoint: the account routes, and 404
    /// for any path it does not serve. A socket's path answers 426: the host
    /// upgrades it and calls [`Endpoint::serve_socket`].
    pub async fn handle(&self, request: Request) -> Response {
        let Some(route) = self.route(&request) else {
            return Response::text(404, "Not found");
        };
        // Answered to any origin, before anything else (TS serves it ahead of
        // its origin check); a body too long to be a proof proves nothing.
        if matches!(route, Route::Founding) {
            return self.founding_route(&request).await;
        }
        if request.body.len() > MAX_BODY_BYTES {
            return Response::text(413, "request body too large");
        }
        let result = match route {
            Route::SignIn => self.post(&request, Self::backend_sign_in).await,
            Route::User => self.post(&request, Self::backend_user).await,
            Route::LinkChallenge => self.post(&request, Self::backend_link_challenge).await,
            Route::Link => self.post(&request, Self::backend_link).await,
            Route::PublishKey => self.post(&request, Self::publish_device_account_key).await,
            Route::Founding => return self.founding_route(&request).await,
            Route::Socket => return Response::text(426, "upgrade to a WebSocket"),
            Route::Public(path) => return self.public(&request, &path).await,
            Route::NotYet(what) => {
                return Response::text(501, &format!("not supported yet: {what}"));
            }
        };
        result.unwrap_or_else(|error| match error {
            Error::Config(_) => Response::text(500, "authenticate_failed"),
            _ => Response::text(503, "account_registry_unavailable"),
        })
    }

    async fn post<'a, F, Fut>(&'a self, request: &'a Request, route: F) -> Result<Response>
    where
        F: FnOnce(&'a Self, &'a Request) -> Fut,
        Fut: Future<Output = Result<Response>> + 'a,
    {
        if request.method != "POST" {
            return Ok(Response::text(405, "method not allowed"));
        }
        route(self, request).await
    }

    fn route(&self, request: &Request) -> Option<Route> {
        let path = request.path_only();
        let inner = path.strip_prefix(self.inner.base_path.as_str())?;
        let rest = inner.strip_prefix("/apps/")?;
        // Whatever app id the client names (a TS client derives one from
        // its endpoint URL), the endpoint serves its own, as `createJazz`
        // does: every route acts on the backend's app.
        let (app, rest) = rest.split_once('/')?;
        if app.is_empty() {
            return None;
        }
        Some(match rest {
            "accounts/backend-sign-in" => Route::SignIn,
            "accounts/backend-user" => Route::User,
            "ws" => Route::Socket,
            "schemas" => Route::Public(rest.to_owned()),
            _ if rest.starts_with("schema/") && !rest["schema/".len()..].contains('/') => {
                Route::Public(rest.to_owned())
            }
            "accounts/backend-link" => Route::Link,
            "accounts/backend-link/challenge" => Route::LinkChallenge,
            "accounts/founding" => Route::Founding,
            "accounts/device-account-key" => Route::PublishKey,
            "backend/admit" | "backend/user-session" => {
                Route::NotYet("trusted backend clients (backendClients)")
            }
            _ if rest == "stream" || rest.starts_with("stream/") => {
                Route::NotYet("the HTTP-stream transport; connect over the WebSocket")
            }
            _ => return None,
        })
    }

    /// The user `request` is for, as the app's `authenticate` says. A
    /// device-account answer names no user.
    ///
    /// An answer whose `expires_at` has passed names no one, here and on
    /// every route: the user is signed out.
    pub async fn authenticate(&self, request: &Request) -> Result<Option<AuthUser>> {
        match self.ask(request.clone()).await? {
            Some(Answer::User(user)) if user.expires_at > unix_now() => Ok(Some(user)),
            Some(Answer::User(_) | Answer::DeviceAccount) | None => Ok(None),
        }
    }

    async fn ask(&self, request: Request) -> Result<Option<Answer>> {
        let answer = self
            .inner
            .authenticate
            .authenticate(request)
            .await
            .map_err(|error| Error::Config(format!("authenticate failed: {error}")))?;
        if let Some(Answer::User(user)) = &answer
            && user.user_id.is_empty()
        {
            return Err(Error::Config(
                "authenticate named a user with an empty user_id".into(),
            ));
        }
        Ok(answer)
    }

    /// Whether the app lets a device account make `request`: its
    /// `authenticate` answers [`Answer::DeviceAccount`] for it, asked
    /// without the request's cookies and `Authorization`.
    async fn accepts_device_account(&self, request: &Request) -> Result<bool> {
        Ok(matches!(
            self.ask(request.without_credentials()).await?,
            Some(Answer::DeviceAccount)
        ))
    }

    /// The account sign-in a client makes with only the app's own session:
    /// `authenticate` names the user, and the core resolves (or creates)
    /// their account.
    async fn backend_sign_in(&self, request: &Request) -> Result<Response> {
        let Some(user) = self.authenticate(request).await? else {
            return Ok(Response::text(401, "signed_out"));
        };
        let account = self.account_of(&user.user_id).await?;
        Ok(Response::json(&json!({
            "account": account.0.to_string(),
            "identity": identity(&user.user_id),
            "claims": user.claims,
            "expiresAt": unix_now() + self.inner.session_ttl.as_secs(),
        })))
    }

    /// Who the request's user is, without changing anything. No one signed
    /// in is `{ "user": null }`, not a 401.
    async fn backend_user(&self, request: &Request) -> Result<Response> {
        let Some(user) = self.authenticate(request).await? else {
            return Ok(Response::json(&json!({ "user": null })));
        };
        let account = match self.existing_account_of(&user.user_id).await {
            Ok(account) => account,
            Err(Refused::Status(403)) => {
                return Ok(Response::text(403, "identity_not_authorized"));
            }
            Err(error) => return Err(error.into()),
        };
        Ok(Response::json(&json!({
            "account": account.map(|account| account.0.to_string()),
            "identity": identity(&user.user_id),
            "claims": user.claims,
        })))
    }

    /// A challenge for a device account to sign before it links to the
    /// signed-in user (TS `backendLinkChallenge`).
    async fn backend_link_challenge(&self, request: &Request) -> Result<Response> {
        let Some(user) = self.authenticate(request).await? else {
            return Ok(Response::text(401, "signed_out"));
        };
        let expires_at = unix_now() + LINK_CHALLENGE_TTL.as_secs();
        let nonce = jazz::tools::ObjectId::new().to_string();
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(
            &json!({ "v": 1, "sub": user.user_id, "nonce": nonce, "exp": expires_at }),
        )?);
        let mac = self.challenge_mac(&payload);
        Ok(Response::json(&json!({
            "challenge": format!("{payload}.{mac}"),
            "expiresAt": expires_at,
        })))
    }

    fn challenge_mac(&self, payload: &str) -> String {
        use hmac::Mac as _;
        let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(&self.inner.challenge_key)
            .expect("HMAC takes a key of any length");
        mac.update(payload.as_bytes());
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    }

    /// The nonce of a challenge this endpoint issued for `user_id`, still
    /// fresh.
    fn read_link_challenge(&self, challenge: &str, user_id: &str) -> Option<String> {
        use hmac::Mac as _;
        if challenge.len() > 1024 {
            return None;
        }
        let (payload, mac) = challenge.split_once('.')?;
        if mac.contains('.') {
            return None;
        }
        let given = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(mac)
            .ok()?;
        let mut expected = hmac::Hmac::<sha2::Sha256>::new_from_slice(&self.inner.challenge_key)
            .expect("HMAC takes a key of any length");
        expected.update(payload.as_bytes());
        expected.verify_slice(&given).ok()?;
        let claims: Value = serde_json::from_slice(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(payload)
                .ok()?,
        )
        .ok()?;
        (claims["v"] == json!(1)
            && claims["sub"].as_str() == Some(user_id)
            && claims["exp"].as_u64().is_some_and(|exp| exp > unix_now()))
        .then(|| claims["nonce"].as_str().map(str::to_owned))
        .flatten()
    }

    /// Links a device account to the user `authenticate` now names, so the
    /// account and its data carry over to them (TS `backendLink`). The
    /// device proves its key by signing a challenge issued for this user,
    /// never with its sync token, so a proof links once and only to them.
    async fn backend_link(&self, request: &Request) -> Result<Response> {
        let Some(user) = self.authenticate(request).await? else {
            return Ok(Response::text(401, "signed_out"));
        };
        let Ok(body) = serde_json::from_slice::<Value>(&request.body) else {
            return Ok(Response::text(400, "local_first_proof_required"));
        };
        let Some(challenge) = body["challenge"].as_str() else {
            return Ok(Response::text(400, "invalid_link_challenge"));
        };
        let Some(nonce) = self.read_link_challenge(challenge, &user.user_id) else {
            return Ok(Response::text(400, "invalid_link_challenge"));
        };
        let proof = body["proof"].as_str().unwrap_or_default();
        let Ok(verified) =
            jazz::tools::identity::verify_device_account_challenge_any(proof, challenge)
        else {
            return Ok(Response::text(401, "invalid_local_first_proof"));
        };
        // A composite proof counts only with the key its identity published.
        // A core that can't say is an outage (503), never a bad proof.
        if let Some(key) = &verified.composite_public_key {
            match self.published_key(&verified.user_id.to_string()).await {
                Ok(published) if published.as_ref() == Some(key) => {}
                Ok(_) => return Ok(Response::text(401, "invalid_local_first_proof")),
                Err(()) => return Ok(Response::text(503, "account_registry_unavailable")),
            }
        }
        let subject = verified.user_id;
        // The core applies the app's stage to what proved the key. Named only
        // for a composite proof: an older core refuses a field it does not
        // know, and an absent one is Ed25519.
        let proof_mechanism = verified
            .composite_public_key
            .as_ref()
            .map(|_| Value::String(jazz::tools::identity::SignInMechanism::COMPOSITE.to_owned()));
        // The device's account follows from its key and the namespace it
        // was founded in: this app's id, or one of this endpoint's URLs (a
        // browser's account from before it learned the app id). Any other
        // namespace is another app's guest.
        let app = self.inner.core.app_id;
        let endpoint = match &body["audience"] {
            Value::Null => None,
            Value::String(audience) if *audience == app.to_string() => None,
            Value::String(audience) => {
                match self
                    .endpoint_audiences(request)
                    .into_iter()
                    .find(|endpoint| {
                        endpoint == audience
                            || jazz::tools::AppId::from_text(endpoint).to_string() == *audience
                    }) {
                    Some(endpoint) => Some(endpoint),
                    None => return Ok(Response::text(401, "invalid_local_first_proof")),
                }
            }
            _ => return Ok(Response::text(401, "invalid_local_first_proof")),
        };
        let subject = subject.to_string();
        let namespace = match &endpoint {
            Some(endpoint) => jazz::tools::AppId::from_text(endpoint),
            None => app,
        };
        let account = jazz::account_registry::device_account_id(*namespace.uuid(), &subject);
        let guest = json!({ "issuer": DEVICE_ACCOUNT_ISSUER, "subject": subject });
        let mut founding = json!({ "identity": guest });
        if let Some(endpoint) = &endpoint {
            founding["audience"] = Value::String(endpoint.clone());
        }
        let mut link = json!({ "from": guest, "to": identity(&user.user_id), "nonce": nonce });
        if let Some(mechanism) = proof_mechanism {
            founding["proofMechanism"] = mechanism.clone();
            link["proofMechanism"] = mechanism;
        }
        let user_is = async |expected: AccountId| matches!(self.accounts("resolve", &user.user_id).await, Ok(found) if found == expected);
        let linked = async {
            match self.admin("found-local-first", founding).await {
                Ok(_) => {}
                // A device key an earlier link retired: only that link's own
                // user gets an answer (the retry of a link whose response
                // was lost).
                Err(Refused::Coded(403, code))
                    if code != DEVICE_ACCOUNTS_DISABLED && user_is(account).await =>
                {
                    return Ok(true);
                }
                Err(error) => return Err(error),
            }
            match self.admin("link", link).await {
                Ok(_) => Ok(false),
                // Linking is idempotent for this device and this user: a
                // 403 means the link that won already retired the key.
                Err(Refused::Coded(status @ (409 | 403), _)) if user_is(account).await => {
                    Ok(status == 403)
                }
                Err(error) => Err(error),
            }
        };
        let revoked = match linked.await {
            Ok(revoked) => revoked,
            Err(Refused::Coded(_, code)) if code == DEVICE_ACCOUNTS_DISABLED => {
                return Ok(Response::text(503, DEVICE_ACCOUNTS_DISABLED));
            }
            Err(Refused::Coded(426, code)) => {
                return Ok(Response::json_status(426, &json!({ "error": code })));
            }
            // The core's own refusals refuse the link for good.
            Err(Refused::Coded(400 | 403 | 404 | 409, _)) => {
                return Ok(Response::text(409, "link_refused"));
            }
            Err(_) => return Ok(Response::text(503, "account_registry_unavailable")),
        };
        if self.inner.guest_key_after_link == GuestKeyAfterLink::Revoke && !revoked {
            // The link already stands. If the revoke fails, the key stays
            // usable until the device retries the link (idempotent, and it
            // revokes then): a server error, not a silent success.
            let revoke = self
                .admin(
                    "revoke",
                    json!({ "approver": identity(&user.user_id), "target": guest }),
                )
                .await;
            if revoke.is_err() {
                return Ok(Response::text(500, "guest_key_revoke_failed"));
            }
        }
        self.remember(&user.user_id, account);
        Ok(Response::json(&json!({
            "account": account.0.to_string(),
            "identity": identity(&user.user_id),
            "claims": user.claims,
            "expiresAt": unix_now() + self.inner.session_ttl.as_secs(),
        })))
    }

    /// Whether the core founds a device account under this app's id when
    /// this backend vouches for that namespace (`local_first_founding`), from
    /// `GET /apps/<id>/backend/features`: `Some(true)`, `Some(false)` (a core
    /// that says no, or one from before the route, which answers 404 and
    /// founds a browser's device accounts under its endpoint only), or `None`
    /// while the core can't be asked (unreachable, a 5xx, still starting).
    /// Only answers are kept, as `createJazz` keeps them: a yes for good, a
    /// no for a few minutes (the core may be upgraded); an unknown is asked
    /// again next time, never taken for a no.
    async fn core_founds_under_app_id(&self) -> Option<bool> {
        let mut known = self.inner.founding.lock().await;
        if let Some(supported) = still_known(*known, Instant::now()) {
            return Some(supported);
        }
        let core = &self.inner.core;
        let response = self
            .inner
            .http
            .get(format!(
                "{}/apps/{}/backend/features",
                core.server.trim_end_matches('/'),
                core.app_id
            ))
            .header("x-jazz-backend-secret", &core.backend_secret)
            .send()
            .await
            .ok()?;
        let status = response.status().as_u16();
        let body = response.bytes().await.ok()?;
        let supported = founds_under_app_id(status, &body)?;
        *known = Some((supported, Instant::now()));
        Some(supported)
    }

    /// What a browser asks before it founds a device account
    /// (`GET <base>/apps/<id>/accounts/founding`, TS `localFirstFounding`):
    /// the app id to found it under, when the core founds device accounts
    /// under it on this backend's word, else `{}`, and the browser founds
    /// under its endpoint as before. 503 while that isn't known, so the
    /// browser asks again rather than found its first account under the
    /// endpoint for good. The app id isn't secret: it names the app.
    ///
    /// POSTed a device key's proof as its plain-text body (signed by that
    /// key for this app or one of this endpoint's URLs), also where that
    /// key's account was founded, so a browser restoring the key (a backup,
    /// another browser) opens that account: `founded` is `"app"`,
    /// `"endpoint"` (one of this endpoint's own URLs), or `null` for a key
    /// the core doesn't know. Only to the key's holder: a GET, a POST
    /// without a valid proof, or an account founded anywhere else gets just
    /// `{ "appId" }`.
    ///
    /// GET and a plain-text POST are requests a page on another origin
    /// makes with no preflight, and every answer here is readable by any
    /// origin (`Access-Control-Allow-Origin: *`): it carries no cookie, and
    /// says nothing that isn't public but to the holder of the key a proof
    /// names. As TS `withFoundingCors(localFirstFounding(..))`, which it
    /// serves before any origin check.
    async fn founding_route(&self, request: &Request) -> Response {
        let mut response = self.founding_answer(request).await;
        response
            .headers
            .push(("access-control-allow-origin".into(), "*".into()));
        response
    }

    async fn founding_answer(&self, request: &Request) -> Response {
        if !matches!(request.method.as_str(), "GET" | "HEAD" | "POST") {
            return Response::text(405, "method not allowed");
        }
        match self.core_founds_under_app_id().await {
            None => {
                let mut unavailable = Response::text(503, "core unavailable");
                unavailable.headers.extend([
                    ("cache-control".into(), "no-store".into()),
                    ("retry-after".into(), "5".into()),
                ]);
                unavailable
            }
            Some(true) => {
                let mut answer = json!({ "appId": self.inner.core.app_id.to_string() });
                if let Some(founded) = self.restored_founding(request).await {
                    answer["founded"] = founded;
                }
                Response::json(&answer)
            }
            Some(false) => Response::json(&json!({})),
        }
    }

    /// Where the account of the key whose proof `request` POSTs as its body
    /// was founded (TS `localFirstFounding`'s restore lookup): `"app"`,
    /// `"endpoint"`, `null` for no account, or `None` (nothing said) for no
    /// valid proof, an account founded elsewhere, or a core that can't say.
    async fn restored_founding(&self, request: &Request) -> Option<Value> {
        if request.method != "POST" {
            return None;
        }
        // A proof is a few hundred bytes: a body that says it's longer isn't
        // read (as TS).
        let declared = request
            .header_value("content-length")
            .and_then(|length| length.trim().parse::<u64>().ok());
        if declared.is_some_and(|length| length > MAX_COMPOSITE_FOUNDING_PROOF_BYTES as u64) {
            return None;
        }
        let token = std::str::from_utf8(&request.body).ok()?.trim();
        let cap = match jazz::tools::identity::self_signed_token_mechanism(token) {
            jazz::tools::identity::SignInMechanism::Composite => MAX_COMPOSITE_FOUNDING_PROOF_BYTES,
            jazz::tools::identity::SignInMechanism::Ed25519 => MAX_FOUNDING_PROOF_BYTES,
        };
        if declared.is_some_and(|length| length > cap as u64)
            || token.is_empty()
            || token.len() > cap
        {
            return None;
        }
        let claims = token_claims(token)?;
        if claims.get("iss") != Some(&json!(DEVICE_ACCOUNT_ISSUER)) {
            return None;
        }
        // Its signature, issuer and expiry, for this app or this endpoint.
        let app = self.inner.core.app_id;
        let endpoints = self.endpoint_audiences(request);
        // A composite proof is checked against the key its subject published.
        let published_key = match claims.get("sub").and_then(Value::as_str) {
            Some(subject)
                if jazz::tools::identity::self_signed_token_mechanism(token)
                    == jazz::tools::identity::SignInMechanism::Composite =>
            {
                // A core that can't say leaves the founding unsaid.
                Some(self.published_key(subject).await.ok()??)
            }
            _ => None,
        };
        let now = unix_now();
        let subject = std::iter::once(app.to_string())
            .chain(endpoints.iter().cloned())
            .find_map(|audience| {
                jazz::tools::identity::verify_self_signed_proof_with_key_at(
                    token,
                    &jazz::tools::identity::SelfSignedCheck::at(&audience, now)
                        .with_key(published_key.as_deref()),
                )
                .ok()
                .filter(|verified| verified.issuer == DEVICE_ACCOUNT_ISSUER)
            })?
            .user_id;
        let mut resolve =
            json!({ "identity": { "issuer": DEVICE_ACCOUNT_ISSUER, "subject": subject } });
        // The core applies the app's stage to what proved the key; named only
        // for a composite proof (an absent one is Ed25519).
        if published_key.is_some() {
            resolve["proofMechanism"] = json!(jazz::tools::identity::SignInMechanism::COMPOSITE);
        }
        let body = match self.admin("resolve", resolve).await {
            Ok(body) => body,
            Err(Refused::Coded(404, code)) if code == "identity_not_assigned" => {
                return Some(Value::Null);
            }
            Err(_) => return None,
        };
        let account: AccountId = serde_json::from_str::<Value>(&body)
            .ok()?
            .get("account")
            .and_then(|account| serde_json::from_value(account.clone()).ok())?;
        let under = |namespace: jazz::tools::AppId| {
            jazz::account_registry::device_account_id(*namespace.uuid(), &subject) == account
        };
        if under(app) {
            Some(json!("app"))
        } else if endpoints
            .iter()
            .any(|endpoint| under(jazz::tools::AppId::from_text(endpoint)))
        {
            Some(json!("endpoint"))
        } else {
            // Any other account (another endpoint's): said as nothing.
            None
        }
    }

    /// The endpoint URLs a browser may have named this backend by, as its
    /// client scope (TS `endpointAudiences`): the [`Endpoint::public_url`]s,
    /// or else the request's `Host` with the base path, and its `Origin` when
    /// that is the same host (a page served from this backend). A browser
    /// can't forge `Host`, but a caller reaching the backend directly can:
    /// production backends set `public_url`. `X-Forwarded-Host` is never
    /// read.
    fn endpoint_audiences(&self, request: &Request) -> Vec<String> {
        if !self.inner.public_urls.is_empty() {
            return self.inner.public_urls.clone();
        }
        let base = &self.inner.base_path;
        let mut audiences = Vec::new();
        let Some(host) = request
            .header_value("host")
            .map(str::trim)
            .filter(|host| !host.is_empty())
        else {
            return audiences;
        };
        let scheme = match request
            .header_value("x-forwarded-proto")
            .and_then(|proto| proto.split(',').next())
            .map(|proto| proto.trim().to_ascii_lowercase())
        {
            Some(proto) if proto == "https" => "https",
            _ => "http",
        };
        let from_host = reqwest::Url::parse(&format!("{scheme}://{host}"))
            .ok()
            .filter(|url| url.path() == "/" && url.query().is_none());
        if let (Some(origin), Some(from_host)) = (request.header_value("origin"), &from_host)
            && let Ok(origin) = reqwest::Url::parse(origin.trim())
            && matches!(origin.scheme(), "http" | "https")
            && origin.host_str() == from_host.host_str()
            && origin.port() == from_host.port()
        {
            audiences.push(format!("{}{base}", origin.origin().ascii_serialization()));
        }
        if let Some(from_host) = from_host {
            let audience = format!("{}{base}", from_host.origin().ascii_serialization());
            if !audiences.contains(&audience) {
                audiences.push(audience);
            }
        }
        audiences
    }

    /// What a device account's proof is for, from its `aud`: this app
    /// (`Some(None)`), one of this endpoint's URLs (`Some(Some(url))`), or
    /// neither (`None`). The core verifies the token itself, against the
    /// audience the backend vouches for.
    fn guest_audience(
        &self,
        request: &Request,
        claims: &Map<String, Value>,
    ) -> Option<Option<String>> {
        // A proof names its audience as given or as its app id (a UUID
        // derived from a URL), as `mint_jazz_self_signed_token` signs it.
        let names = |expected: &str| {
            let derived = jazz::tools::AppId::from_text(expected).to_string();
            let is = |aud: &str| aud == expected || aud == derived;
            match claims.get("aud") {
                Some(Value::String(aud)) => is(aud),
                Some(Value::Array(auds)) => auds.iter().filter_map(Value::as_str).any(is),
                _ => false,
            }
        };
        if names(&self.inner.core.app_id.to_string()) {
            return Some(None);
        }
        self.endpoint_audiences(request)
            .into_iter()
            .find(|endpoint| names(endpoint))
            .map(Some)
    }

    /// The core's public schema routes, which clients read unauthenticated.
    async fn public(&self, request: &Request, path: &str) -> Response {
        if request.method != "GET" && request.method != "HEAD" {
            return Response::text(405, "method not allowed");
        }
        let url = format!(
            "{}/apps/{}/{path}",
            self.inner.core.server.trim_end_matches('/'),
            self.inner.core.app_id
        );
        let mut forwarded = self.inner.http.get(url);
        for name in ["accept", "if-none-match"] {
            if let Some(value) = request.header_value(name) {
                forwarded = forwarded.header(name, value);
            }
        }
        let Ok(response) = forwarded.send().await else {
            return Response::text(502, "the sync server is unreachable");
        };
        let status = response.status().as_u16();
        let headers = ["content-type", "etag", "cache-control"]
            .into_iter()
            .filter_map(|name| {
                let value = response.headers().get(name)?.to_str().ok()?;
                Some((name.to_owned(), value.to_owned()))
            })
            .collect();
        let body = response
            .bytes()
            .await
            .map(|b| b.to_vec())
            .unwrap_or_default();
        Response {
            status,
            headers,
            body,
        }
    }

    /// The Jazz account of the request's signed-in user, or `None` when
    /// `authenticate` names no one or the user has no account yet. It never
    /// creates one (see [`Endpoint::create_account_for`]).
    pub async fn account_for(&self, request: &Request) -> Result<Option<AccountId>> {
        let Some(user) = self.authenticate(request).await? else {
            return Ok(None);
        };
        Ok(self.existing_account_of(&user.user_id).await?)
    }

    /// The Jazz account of `user_id` (the id `authenticate` gives them),
    /// created if they have none: for a user who never opens a client.
    pub async fn create_account_for(&self, user_id: &str) -> Result<AccountId> {
        if user_id.is_empty() {
            return Err(Error::Config(
                "create_account_for: pass the user's id, as authenticate names them".into(),
            ));
        }
        self.account_of(user_id).await
    }

    /// The backend's handle acting as the request's user (TS
    /// `client.forUser(await jazz.sessionFor(request))`):
    /// its reads and writes run as them, under their permissions.
    /// [`Error::SignedOut`] when `authenticate` names no one, and
    /// [`Error::NoAccount`] when the user has no account yet.
    pub async fn for_user(&self, request: &Request) -> Result<Jazz> {
        let user = self.authenticate(request).await?.ok_or(Error::SignedOut)?;
        self.for_auth_user(&user).await
    }

    /// The backend's handle acting as `user` (TS `forSession`), on the
    /// account they already have.
    ///
    /// Users' handles share one client of the endpoint's, opened on first
    /// use beside the backend's own: its link to the core is trusted to act
    /// for the sessions its calls name, as `createJazz`'s backend session
    /// is, and it keeps its data in memory. Byte-range reads, streaming
    /// inserts and permission advice are not supported on a user's handle
    /// yet (`jazz` refuses them for an explicit session).
    pub async fn for_auth_user(&self, user: &AuthUser) -> Result<Jazz> {
        let session = self.session_for(user).await?;
        let users = self
            .inner
            .users
            .get_or_try_init(|| self.inner.jazz.open_for_users())
            .await?;
        users.scoped(session).warmed().await
    }

    /// Stops the client users' handles share, if it was opened; the
    /// backend's own handle runs on. Users' handles fail with
    /// [`Error::Stopped`] afterwards.
    pub async fn shutdown(&self) -> Result<()> {
        match self.inner.users.get() {
            Some(users) => users.shutdown().await,
            None => Ok(()),
        }
    }

    async fn session_for(&self, user: &AuthUser) -> Result<Session> {
        let account = self
            .existing_account_of(&user.user_id)
            .await?
            .ok_or_else(|| Error::NoAccount(user.user_id.clone()))?;
        let mut session = Session::new(BACKEND_ISSUER, user.user_id.clone())
            .with_claims(Value::Object(user.claims.clone()));
        session.account_id = Some(account);
        Ok(session)
    }

    fn cached_account(&self, user_id: &str) -> Option<AccountId> {
        let accounts = self
            .inner
            .accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        accounts
            .get(user_id)
            .filter(|(_, until)| *until > Instant::now())
            .map(|(account, _)| *account)
    }

    fn remember(&self, user_id: &str, account: AccountId) -> AccountId {
        let mut accounts = self
            .inner
            .accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if accounts.len() >= ACCOUNT_CACHE_LIMIT {
            accounts.retain(|_, (_, until)| *until > Instant::now());
            if accounts.len() >= ACCOUNT_CACHE_LIMIT {
                accounts.clear();
            }
        }
        accounts.insert(
            user_id.to_owned(),
            (account, Instant::now() + self.inner.session_ttl),
        );
        account
    }

    /// The user's account, or `None` while they have none.
    async fn existing_account_of(
        &self,
        user_id: &str,
    ) -> std::result::Result<Option<AccountId>, Refused> {
        if let Some(account) = self.cached_account(user_id) {
            return Ok(Some(account));
        }
        match self.accounts("resolve", user_id).await {
            Ok(account) => Ok(Some(self.remember(user_id, account))),
            Err(Refused::NotAssigned) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The user's account, created if they have none.
    async fn account_of(&self, user_id: &str) -> Result<AccountId> {
        if let Some(account) = self.cached_account(user_id) {
            return Ok(account);
        }
        let account = self.accounts("login-or-register", user_id).await?;
        Ok(self.remember(user_id, account))
    }

    /// One admin account request to the core: the backend vouches for the
    /// user's identity.
    async fn accounts(
        &self,
        operation: &str,
        user_id: &str,
    ) -> std::result::Result<AccountId, Refused> {
        let body = match self
            .admin(operation, json!({ "identity": identity(user_id) }))
            .await
        {
            Ok(body) => body,
            Err(Refused::Coded(404, code)) if code == "identity_not_assigned" => {
                return Err(Refused::NotAssigned);
            }
            Err(Refused::Coded(status, _)) => return Err(Refused::Status(status)),
            Err(error) => return Err(error),
        };
        #[derive(Deserialize)]
        struct Assigned {
            account: AccountId,
        }
        let assigned: Assigned =
            serde_json::from_str(&body).map_err(|error| Refused::Unreachable(error.to_string()))?;
        if assigned.account.is_system() {
            return Err(Refused::Unreachable(
                "the core assigned the system account".into(),
            ));
        }
        Ok(assigned.account)
    }

    /// The composite key `subject` published, asked of the core once and kept:
    /// it never changes once written. `Ok(None)` for none (a 404, which an
    /// older core answers too; never kept), `Err` for a core that can't say.
    async fn published_key(&self, subject: &str) -> std::result::Result<Option<Vec<u8>>, ()> {
        if let Some(key) = self
            .inner
            .published_keys
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(subject)
        {
            return Ok(Some(key.clone()));
        }
        // Only a 404 means "no key"; anything else is a core that can't say.
        let body = match self
            .admin("device-account-key", json!({ "subject": subject }))
            .await
        {
            Ok(body) => body,
            Err(Refused::Coded(404, _) | Refused::Status(404)) => return Ok(None),
            Err(_) => return Err(()),
        };
        let answer: Value = serde_json::from_str(&body).map_err(|_| ())?;
        if answer["mechanism"] != jazz::tools::identity::DEVICE_ACCOUNT_KEY_MECHANISM
            || answer["version"] != jazz::tools::identity::DEVICE_ACCOUNT_KEY_VERSION
        {
            return Ok(None);
        }
        let key = base64::Engine::decode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            answer["publicKey"].as_str().ok_or(())?,
        )
        .map_err(|_| ())?;
        let mut keys = self
            .inner
            .published_keys
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if keys.len() >= PUBLISHED_KEY_CACHE_LIMIT {
            keys.clear();
        }
        keys.insert(subject.to_owned(), key.clone());
        Ok(Some(key))
    }

    /// A device account publishes its composite key
    /// (`POST <base>/apps/<id>/accounts/device-account-key`, TS
    /// `publishDeviceAccountKey`): forwarded to the core, which checks the proof,
    /// applies the stage and stores the first key. Its answer goes back as it
    /// is: 200 (also for the same key again), 409 for another key, 426 when
    /// Ed25519 attestations are refused, 400 for a bad proof, 404 from an
    /// older core.
    async fn publish_device_account_key(&self, request: &Request) -> Result<Response> {
        let Ok(Value::Object(body)) = serde_json::from_slice::<Value>(&request.body) else {
            return Ok(Response::json_status(
                400,
                &json!({ "error": "invalid_publish" }),
            ));
        };
        let forwarded: serde_json::Map<String, Value> = body
            .into_iter()
            .filter(|(name, _)| PUBLISH_FIELDS.contains(&name.as_str()))
            .collect();
        match self
            .admin_answer("publish-device-account-key", Value::Object(forwarded))
            .await
        {
            Ok((status @ (200 | 400 | 404 | 409 | 426), body)) => Ok(Response {
                body: body.into_bytes(),
                ..Response::json_status(status, &Value::Null)
            }),
            _ => Ok(Response::text(503, "account_registry_unavailable")),
        }
    }

    /// One admin account request to the core (`/admin/accounts/<operation>`),
    /// vouched for with the admin secret: its body, or the core's status and
    /// refusal code.
    async fn admin(&self, operation: &str, body: Value) -> std::result::Result<String, Refused> {
        let (status, body) = self.admin_answer(operation, body).await?;
        if status / 100 != 2 {
            return Err(Refused::Coded(status, refusal_code(&body)));
        }
        Ok(body)
    }

    /// [`Self::admin`]'s status and body, whatever the status.
    async fn admin_answer(
        &self,
        operation: &str,
        body: Value,
    ) -> std::result::Result<(u16, String), Refused> {
        let core = &self.inner.core;
        let response = self
            .inner
            .http
            .post(format!(
                "{}/apps/{}/admin/accounts/{operation}",
                core.server.trim_end_matches('/'),
                core.app_id
            ))
            .header("X-Jazz-Admin-Secret", &core.admin_secret)
            .json(&body)
            .send()
            .await
            .map_err(|error| Refused::Unreachable(error.to_string()))?;
        let status = response.status().as_u16();
        Ok((status, response.text().await.unwrap_or_default()))
    }

    /// Serves an upgraded sync socket (`<base>/apps/<id>/ws`): `request` is
    /// the upgrade request (its cookies or `Authorization` are what
    /// `authenticate` reads), `incoming` the client's messages, binary and
    /// text alike, as bytes (TS clients send their prelude as text; it
    /// ends when the client goes away), `outgoing` where the client's
    /// messages go. Returns how the socket ended, for the host to close it
    /// with.
    ///
    /// The client's first message, its prelude, is admitted as TS
    /// `admitPrelude` does: a device account's own proof, if `authenticate`
    /// lets device accounts in; or the session of the user `authenticate`
    /// names, which the client must have stated. It is rewritten to the
    /// backend's word (its secret, the user's account and claims) and pinned
    /// to the bundle the backend published, then the socket is relayed to
    /// the core. Shortly before the session's expiry the client is asked to
    /// reconnect, and `authenticate` decides again.
    pub async fn serve_socket<I, O>(&self, request: Request, incoming: I, outgoing: O) -> Closed
    where
        I: Stream<Item = Vec<u8>> + Unpin + Send,
        O: Sink<Vec<u8>> + Unpin + Send,
    {
        let mut incoming = incoming;
        let mut outgoing = outgoing;
        let closed = self
            .serve_socket_inner(&request, &mut incoming, &mut outgoing)
            .await;
        let _ = outgoing.close().await;
        closed
    }

    async fn serve_socket_inner<I, O>(
        &self,
        request: &Request,
        incoming: &mut I,
        outgoing: &mut O,
    ) -> Closed
    where
        I: Stream<Item = Vec<u8>> + Unpin + Send,
        O: Sink<Vec<u8>> + Unpin + Send,
    {
        if !matches!(self.route(request), Some(Route::Socket)) {
            return Closed::policy("not this endpoint's socket");
        }
        let _slot = match SocketSlot::take(&self.inner.sockets, self.inner.max_sockets) {
            Some(slot) => slot,
            None => {
                return Closed {
                    code: 1013,
                    reason: "too many sockets; try again later".into(),
                };
            }
        };
        let prelude = match tokio::time::timeout(PRELUDE_DEADLINE, incoming.next()).await {
            Ok(Some(prelude)) => prelude,
            Ok(None) => return Closed::normal(),
            Err(_) => return Closed::policy("no prelude"),
        };
        let admission = match self.admit(request, &prelude).await {
            Ok(admission) => admission,
            Err(_) => {
                let _ = outgoing
                    .send(error_batch(
                        WireRetry::Never,
                        "session unavailable: the backend could not admit it".to_owned(),
                        None,
                        0,
                    ))
                    .await;
                return Closed {
                    code: 1011,
                    reason: "could not admit".into(),
                };
            }
        };
        let (prelude, until, auth) = match admission {
            Admission::Admitted {
                prelude,
                until,
                auth,
                ..
            } => (prelude, until, auth),
            Admission::Unverified => {
                let features = refused_client_features(incoming).await;
                let _ = outgoing
                    .send(auth_failed(
                        "session invalid: this backend did not accept the credential the client sent",
                        WireErrorReason::Invalid,
                        features,
                    ))
                    .await;
                return Closed::policy("session invalid");
            }
            Admission::Missing => {
                let features = refused_client_features(incoming).await;
                let _ = outgoing
                    .send(auth_failed(
                        "session missing: not signed in",
                        WireErrorReason::Missing,
                        features,
                    ))
                    .await;
                return Closed::policy("session missing");
            }
            // A dropped link the client retries, not a refusal (TS throws
            // here, which drops the socket).
            Admission::Unavailable => {
                return Closed {
                    code: 1013,
                    reason: "the core is unavailable; try again later".into(),
                };
            }
            Admission::Expired => {
                let features = refused_client_features(incoming).await;
                let _ = outgoing
                    .send(auth_failed(
                        "session expired: authenticate returned an expiresAt in the past",
                        WireErrorReason::Expired,
                        features,
                    ))
                    .await;
                return Closed::policy("session expired");
            }
        };
        let core = &self.inner.core;
        let url = format!(
            "{}/apps/{}/ws",
            core.server.trim_end_matches('/').replacen("http", "ws", 1),
            core.app_id
        );
        let Ok(Ok((socket, _))) =
            tokio::time::timeout(CORE_CONNECT_TIMEOUT, tokio_tungstenite::connect_async(url)).await
        else {
            return Closed {
                code: 1011,
                reason: "the sync server is unreachable".into(),
            };
        };
        use tokio_tungstenite::tungstenite::Message;
        let (mut to_core, mut from_core) = socket.split();
        if to_core.send(Message::Binary(prelude.into())).await.is_err() {
            return Closed {
                code: 1011,
                reason: "the sync server is unreachable".into(),
            };
        }
        let expiry = tokio::time::sleep_until(until.into());
        tokio::pin!(expiry);
        let target = thin::SessionTarget {
            server: core.server.clone(),
            app_id: core.app_id,
            backend_secret: core.backend_secret.clone(),
            bundle: self.inner.bundle.clone(),
            auth,
            declarations: self.inner.jazz.info.declarations.clone(),
        };
        // A thin client (its Hello asks for thin results) has its
        // transaction requests served here, not by the core (SPEC 8.14).
        let mut hello_seen = false;
        // What the client's Hello offered: a refusal names its reason to a
        // client that reads one (`FEATURE_TYPED_ERROR_REASON`).
        let mut client_features = 0;
        let mut thin: Option<ThinSocket> = None;
        let (answers, mut answered) = tokio::sync::mpsc::unbounded_channel();
        // Since when the thin socket's requests wait on an answer: one that
        // never comes (the core dropped it) must not hold them forever.
        let mut waiting_since: Option<tokio::time::Instant> = None;
        let clients = (
            &self.inner.transaction_clients,
            self.inner.max_transaction_clients,
        );
        let closed = loop {
            // (At the top: arms that `continue` pass through here too.)
            waiting_since = match &thin {
                Some(thin) if thin.router.is_waiting() => {
                    Some(waiting_since.unwrap_or_else(tokio::time::Instant::now))
                }
                _ => None,
            };
            let waited_out = waiting_since.map(|since| since + self.inner.answer_deadline);
            tokio::select! {
                () = async {
                    match waited_out {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => {
                    break Closed { code: 1011, reason: "an answer never came".into() };
                },
                message = incoming.next() => match message {
                    // More than the core takes in one message: it would
                    // close the link, so the endpoint does, for this socket.
                    Some(message) if message.len() > MAX_CLIENT_MESSAGE_BYTES => {
                        break Closed { code: 1009, reason: "message too big".into() };
                    }
                    Some(message) => {
                        if !hello_seen {
                            hello_seen = true;
                            client_features = hello_features(&message);
                            if asks_thin_results(&message) {
                                thin = Some(ThinSocket::default());
                            }
                        } else if let Some(thin) = &mut thin {
                            if !thin.take_client_message(&message) {
                                break Closed::policy("undecodable thin frame");
                            }
                            if !send_all(&mut to_core, thin.release(&target, clients, &answers)).await {
                                break Closed { code: 1011, reason: "the sync server went away".into() };
                            }
                            continue;
                        }
                        if to_core.send(Message::Binary(message.into())).await.is_err() {
                            break Closed { code: 1011, reason: "the sync server went away".into() };
                        }
                    }
                    None => break Closed::normal(),
                },
                Some(answer) = answered.recv() => {
                    if let Some(thin) = &mut thin {
                        thin.router.answered(&answer);
                        waiting_since = None;
                    }
                    let mut sent = true;
                    for frame in thin::answer_frames(answer) {
                        let Ok(message) = encode_websocket_frame_batch(&[frame]) else {
                            continue;
                        };
                        if outgoing.send(message).await.is_err() {
                            sent = false;
                            break;
                        }
                    }
                    if !sent {
                        break Closed::normal();
                    }
                    // The backend's answer may free frames waiting on it.
                    if let Some(thin) = &mut thin
                        && !send_all(&mut to_core, thin.release(&target, clients, &answers)).await
                    {
                        break Closed { code: 1011, reason: "the sync server went away".into() };
                    }
                },
                message = from_core.next() => match message {
                    Some(Ok(Message::Binary(data))) => {
                        if let Some(thin) = &mut thin
                            && thin.note_core_message(&data)
                        {
                            // An answer: the wait goes on from here.
                            waiting_since = None;
                        }
                        if outgoing.send(data.to_vec()).await.is_err() {
                            break Closed::normal();
                        }
                        // The core's answers may free requests waiting on them.
                        if let Some(thin) = &mut thin
                            && !send_all(&mut to_core, thin.release(&target, clients, &answers)).await
                        {
                            break Closed { code: 1011, reason: "the sync server went away".into() };
                        }
                    }
                    Some(Ok(Message::Close(frame))) => {
                        break frame.map_or_else(Closed::normal, |frame| Closed {
                            code: frame.code.into(),
                            reason: frame.reason.to_string(),
                        });
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => {
                        break Closed { code: 1011, reason: "the sync server went away".into() };
                    }
                },
                () = &mut expiry => {
                    // A planned reconnect: the client connects again, and
                    // `authenticate` decides on its new request.
                    let _ = outgoing.send(reauthenticate(client_features)).await;
                    break Closed::policy("reauthenticate");
                }
            }
        };
        let _ = to_core.close().await;
        closed
    }

    /// `admitPrelude`: a device account's own proof, or the session of the
    /// user `authenticate` names, rewritten to the backend's word and pinned
    /// to its bundle.
    ///
    /// What reaches the core is built here, never copied from the client:
    /// `peer_identity` and `requested_link` from the prelude, the pinned
    /// `bundle`, and an `auth` holding the backend secret and exactly one
    /// identity (the device's token, or the vouched session). Credentials
    /// are read from `auth` only: one stated beside it that differs (TS
    /// clients repeat theirs there), a secret, or a request only a backend
    /// makes (`bootstrap_catalogue`, `local_first_audience`) refuses the
    /// socket. Every other field is dropped.
    ///
    /// A browser's device account signs its proof for the endpoint's URL
    /// ([`Endpoint::endpoint_audiences`]): the backend vouches for that
    /// audience to the core (`local_first_audience`). One founded under the
    /// app id states it beside its token (`auth.local_first_founding`): it
    /// must be this app's id, and the core must found under it on the
    /// backend's word ([`Endpoint::core_founds_under_app_id`]); then the
    /// backend states it as the prelude's `local_first_founding`. A
    /// top-level copy is the backend's word, which a client never states:
    /// dropped.
    async fn admit(&self, request: &Request, prelude: &[u8]) -> Result<Admission> {
        if prelude.len() > MAX_PRELUDE_BYTES {
            return Ok(Admission::Unverified);
        }
        let Ok(Value::Object(parsed)) = serde_json::from_slice::<Value>(prelude) else {
            return Ok(Admission::Missing);
        };
        let Some(Value::Object(auth)) = parsed.get("auth") else {
            return Ok(Admission::Missing);
        };
        let mut forwarded = Map::new();
        for (key, value) in &parsed {
            match key.as_str() {
                // The core checks it against the session it admits.
                "peer_identity" | "requested_link" if value.is_string() => {
                    forwarded.insert(key.clone(), value.clone());
                }
                "peer_identity" | "requested_link" => return Ok(Admission::Unverified),
                // A TS client repeats its credentials beside `auth`: they
                // must be the same (or null), and only `auth`'s are read.
                "jwt_token" | "backend_secret" | "admin_secret" | "backend_session"
                    if !value.is_null() && auth.get(key) != Some(value) =>
                {
                    return Ok(Admission::Unverified);
                }
                // Requests only a backend makes.
                "bootstrap_catalogue" if value != &json!(false) => {
                    return Ok(Admission::Unverified);
                }
                "local_first_audience" if !value.is_null() => return Ok(Admission::Unverified),
                // `local_first_founding` beside `auth` is dropped: only
                // `auth`'s is read, and the backend states its own.
                // Anything else (the client's `bundle`, `sub`, the renewal
                // field) never reaches the core.
                _ => {}
            }
        }
        let stated = |key: &str| auth.get(key).is_some_and(|value| !value.is_null());
        if stated("backend_secret") || stated("admin_secret") {
            return Ok(Admission::Unverified);
        }
        let secret = Value::String(self.inner.core.backend_secret.clone());
        let now = Instant::now();
        if stated("jwt_token") {
            if stated("backend_session") {
                return Ok(Admission::Unverified);
            }
            let Some(token) = auth.get("jwt_token").and_then(Value::as_str) else {
                return Ok(Admission::Unverified);
            };
            let Some(claims) = token_claims(token)
                .filter(|claims| claims.get("iss") == Some(&json!(DEVICE_ACCOUNT_ISSUER)))
            else {
                return Ok(Admission::Unverified);
            };
            // The core verifies the token itself; the backend checks it is
            // for this app or this endpoint, and vouches for the endpoint.
            let Some(endpoint) = self.guest_audience(request, &claims) else {
                return Ok(Admission::Unverified);
            };
            if !self.accepts_device_account(request).await? {
                return Ok(Admission::Unverified);
            }
            // A founding other than this app's id, or one a core that founds
            // only under the endpoint would ignore (and then refuse the
            // account for): refused here, by a reason the client can read.
            let founding = match auth.get("local_first_founding") {
                None | Some(Value::Null) => None,
                Some(Value::String(founding))
                    if *founding == self.inner.core.app_id.to_string() =>
                {
                    match self.core_founds_under_app_id().await {
                        Some(true) => Some(founding.clone()),
                        Some(false) => return Ok(Admission::Unverified),
                        None => return Ok(Admission::Unavailable),
                    }
                }
                Some(_) => return Ok(Admission::Unverified),
            };
            // The account the key opens where it was founded: under the app
            // id, or (an older browser's) under its endpoint.
            let namespace = match (&endpoint, &founding) {
                (Some(endpoint), None) => jazz::tools::AppId::from_text(endpoint),
                _ => self.inner.core.app_id,
            };
            let account = jazz::account_registry::device_account_id(
                *namespace.uuid(),
                claims
                    .get("sub")
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
            );
            // A proof for the app id needs neither: the core founds it there.
            let (audience, founding) = match endpoint {
                Some(endpoint) => (Some(endpoint), founding),
                None => (None, None),
            };
            if let Some(audience) = &audience {
                forwarded.insert(
                    "local_first_audience".into(),
                    Value::String(audience.clone()),
                );
            }
            if let Some(founding) = &founding {
                forwarded.insert(
                    "local_first_founding".into(),
                    Value::String(founding.clone()),
                );
            }
            forwarded.insert(
                "auth".into(),
                json!({ "jwt_token": token, "backend_secret": secret }),
            );
            return Ok(Admission::Admitted {
                prelude: self.pinned(forwarded),
                who: Admitted::DeviceAccount,
                auth: thin::SessionAuth::DeviceAccount(thin::RelayedDevice {
                    token: token.to_owned(),
                    account,
                    audience,
                    founding,
                }),
                until: now + self.inner.session_ttl,
            });
        }
        let Some(Value::Object(stated_session)) = auth.get("backend_session") else {
            return Ok(Admission::Missing);
        };
        let Some(user) = self.authenticate(request).await? else {
            return Ok(Admission::Missing);
        };
        if stated_session.get("user_id").and_then(Value::as_str) != Some(user.user_id.as_str()) {
            return Ok(Admission::Missing);
        }
        // A client states a user's session only once its sign-in gave them
        // an account: this never makes one.
        let session = match self.session_for(&user).await {
            Ok(session) => session,
            Err(Error::NoAccount(_)) => return Ok(Admission::Missing),
            Err(error) => return Err(error),
        };
        let Some(until) = reauthenticate_at(now, user.expires_at, self.inner.session_ttl) else {
            return Ok(Admission::Expired);
        };
        let auth = thin::SessionAuth::User(session.clone());
        // As TS `sessionFor` states it to the core.
        let session = json!({
            "account_id": session.account_id.map(|account| account.0.to_string()),
            "issuer": session.issuer,
            "user_id": session.user_id,
            "claims": session.claims,
            "authMode": "external",
        });
        forwarded.insert(
            "auth".into(),
            json!({ "backend_secret": secret, "backend_session": session }),
        );
        Ok(Admission::Admitted {
            prelude: self.pinned(forwarded),
            who: Admitted::User(user.user_id),
            auth,
            until,
        })
    }

    /// `pinnedSocket`: the prelude with the bundle this backend published.
    /// The core honours the pin only on the backend's word, so whatever
    /// bundle the client stated is replaced.
    fn pinned(&self, mut prelude: Map<String, Value>) -> Vec<u8> {
        prelude.insert("bundle".into(), Value::String(self.inner.bundle.clone()));
        serde_json::to_vec(&prelude).unwrap_or_default()
    }

    /// The prelude the core would get for this socket, if admitted: for
    /// tests.
    #[doc(hidden)]
    pub async fn forwarded_prelude(
        &self,
        request: &Request,
        prelude: &[u8],
    ) -> Result<Option<Value>> {
        Ok(match self.admit(request, prelude).await? {
            Admission::Admitted { prelude, .. } => serde_json::from_slice(&prelude).ok(),
            _ => None,
        })
    }

    /// Who a socket would be admitted as, without opening it: for tests and
    /// the host's logs.
    #[doc(hidden)]
    pub async fn admits(&self, request: &Request, prelude: &[u8]) -> Result<Option<Admitted>> {
        Ok(match self.admit(request, prelude).await? {
            Admission::Admitted { who, .. } => Some(who),
            _ => None,
        })
    }
}

/// One of an endpoint's socket slots, given back when dropped.
struct SocketSlot(Arc<std::sync::atomic::AtomicUsize>);

impl SocketSlot {
    fn take(open: &Arc<std::sync::atomic::AtomicUsize>, max: usize) -> Option<Self> {
        use std::sync::atomic::Ordering;
        open.try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
            (n < max).then_some(n + 1)
        })
        .ok()
        .map(|_| Self(open.clone()))
    }
}

impl Drop for SocketSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

enum Route {
    PublishKey,
    SignIn,
    User,
    LinkChallenge,
    Link,
    Founding,
    Socket,
    Public(String),
    NotYet(&'static str),
}

/// A refused admin account request.
#[derive(Debug)]
enum Refused {
    NotAssigned,
    Status(u16),
    /// The core's status and refusal code.
    Coded(u16, String),
    Unreachable(String),
}

impl From<Refused> for Error {
    fn from(refused: Refused) -> Self {
        match refused {
            Refused::NotAssigned => Error::Server("the user has no account".into()),
            Refused::Status(status) | Refused::Coded(status, _) => {
                Error::Server(format!("the account registry refused ({status})"))
            }
            Refused::Unreachable(error) => {
                Error::Server(format!("the account registry is unavailable: {error}"))
            }
        }
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Error::Server(error.to_string())
    }
}

/// The code of a core's refusal: its body, or the `error`/`code` of a JSON
/// body.
fn refusal_code(body: &str) -> String {
    match serde_json::from_str::<Value>(body) {
        Ok(Value::Object(body)) => ["code", "error"]
            .iter()
            .find_map(|key| body.get(*key).and_then(Value::as_str))
            .unwrap_or_default()
            .to_owned(),
        _ => body.trim().to_owned(),
    }
}

/// A core's earlier answer on founding under the app id, if it still holds
/// at `now`: a yes for good, a no for [`FOUNDING_NO_TTL`].
fn still_known(known: Option<(bool, Instant)>, now: Instant) -> Option<bool> {
    let (supported, at) = known?;
    (supported || now.saturating_duration_since(at) < FOUNDING_NO_TTL).then_some(supported)
}

/// A core's answer to `GET /apps/<id>/backend/features`, on founding device
/// accounts under the app id: a 200 names it (`localFirstFounding: true`)
/// or not, a 404 is a core from before the route (no); anything else, or
/// a body that isn't JSON, is no answer.
fn founds_under_app_id(status: u16, body: &[u8]) -> Option<bool> {
    match status {
        404 => Some(false),
        200 => {
            let features: Value = serde_json::from_slice(body).ok()?;
            Some(features.get("localFirstFounding") == Some(&Value::Bool(true)))
        }
        _ => None,
    }
}

/// The form a browser scopes itself by for an endpoint URL (TS
/// `endpointScope`): its origin and path, without a trailing `/`, with
/// `ws(s)` read as `http(s)`. `None` for anything but an absolute
/// `http(s)`/`ws(s)` URL.
fn endpoint_scope(url: &str) -> Option<String> {
    let url = url.trim();
    let (scheme, rest) = url.split_once("://")?;
    let scheme = match scheme.to_ascii_lowercase().as_str() {
        "http" | "ws" => "http",
        "https" | "wss" => "https",
        _ => return None,
    };
    let parsed = reqwest::Url::parse(&format!("{scheme}://{rest}")).ok()?;
    parsed.host_str()?;
    Some(format!(
        "{}{}",
        parsed.origin().ascii_serialization(),
        parsed.path().trim_end_matches('/')
    ))
}

fn identity(user_id: &str) -> Value {
    json!({ "issuer": BACKEND_ISSUER, "subject": user_id })
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// A JWT's claims, unverified: the core verifies it.
fn token_claims(token: &str) -> Option<Map<String, Value>> {
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// When a session admitted `now`, good until `expires_at` (Unix seconds)
/// and at most `ttl`, is asked to reconnect; `None` when it has expired
/// already. As TS `reauthenticateAt(sessionDeadline(…))`.
fn reauthenticate_at(now: Instant, expires_at: u64, ttl: Duration) -> Option<Instant> {
    let left = Duration::from_secs(expires_at.saturating_sub(unix_now()));
    let remaining = left.min(ttl);
    if remaining.is_zero() {
        return None;
    }
    let lead = REAUTHENTICATE_LEAD.min(remaining / 2);
    Some(now + (remaining - lead).max(MIN_SESSION.min(remaining)))
}

/// An `auth_failed` error, naming `reason` to a client whose Hello offered
/// `client_features` with `FEATURE_TYPED_ERROR_REASON`
/// (`wire-error-reason-v1`); the plain `Error` every client reads otherwise.
fn error_batch(
    retry: WireRetry,
    message: String,
    reason: Option<WireErrorReason>,
    client_features: u64,
) -> Vec<u8> {
    let mut error = WireError::new(WireErrorCode::AuthFailed, retry, message);
    error.reason = reason;
    let frame =
        jazz::wire::encode_error_frame_for_client(&error, client_features).unwrap_or_default();
    encode_websocket_frame_batch(&[frame]).unwrap_or_default()
}

/// An auth failure the client does not retry: it asks its backend who is
/// signed in.
fn auth_failed(message: &str, reason: WireErrorReason, client_features: u64) -> Vec<u8> {
    error_batch(
        WireRetry::Never,
        message.to_owned(),
        Some(reason),
        client_features,
    )
}

/// Asks the client to connect again, at its session's expiry.
fn reauthenticate(client_features: u64) -> Vec<u8> {
    error_batch(
        WireRetry::AfterResume,
        format!("{REAUTHENTICATE_PREFIX} the session reached the expiry authenticate gave it"),
        Some(WireErrorReason::Reauthenticate),
        client_features,
    )
}

/// What a client's Hello (its first message after the prelude) offered; 0
/// for anything else.
fn hello_features(message: &[u8]) -> u64 {
    jazz::wire::decode_websocket_frame_batch(message)
        .ok()
        .and_then(
            |frames| match frames.first().map(|frame| jazz::wire::decode_frame(frame)) {
                Some(Ok(WireFrame::Hello(hello))) => Some(hello.features),
                _ => None,
            },
        )
        .unwrap_or(0)
}

/// How long a refusal before the client's Hello waits for it: a client sends
/// it right behind its prelude.
const HELLO_WAIT: Duration = Duration::from_secs(1);

/// The features of the Hello a refused client sends behind its prelude, read
/// before refusing it so the refusal names its reason to a client that reads
/// one. 0 when none comes in time.
async fn refused_client_features<I>(incoming: &mut I) -> u64
where
    I: Stream<Item = Vec<u8>> + Unpin + Send,
{
    match tokio::time::timeout(HELLO_WAIT, incoming.next()).await {
        Ok(Some(message)) => hello_features(&message),
        _ => 0,
    }
}

/// Send `messages` to the core, in order. False once it went away.
async fn send_all<S>(to_core: &mut S, messages: Vec<Vec<u8>>) -> bool
where
    S: Sink<tokio_tungstenite::tungstenite::Message> + Unpin,
{
    for message in messages {
        if to_core
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                message.into(),
            ))
            .await
            .is_err()
        {
            return false;
        }
    }
    true
}

/// Whether a client's Hello (its first message after the prelude) asks
/// for thin results: a thin client, whose transactions the backend serves.
fn asks_thin_results(message: &[u8]) -> bool {
    let Ok(frames) = jazz::wire::decode_websocket_frame_batch(message) else {
        return false;
    };
    frames.first().is_some_and(|frame| {
        matches!(
            jazz::wire::decode_frame(frame),
            Ok(WireFrame::Hello(hello)) if hello.features & jazz::wire::FEATURE_THIN_RESULTS != 0
        )
    })
}

/// A thin client's socket, past its Hello: its frames split between the
/// core and the session's client, in the client's order.
#[derive(Default)]
struct ThinSocket {
    router: thin::ThinRouter,
    /// Started on the session's first transaction request.
    client: Option<thin::SessionClient>,
}

impl ThinSocket {
    /// Take one client message. False when it does not decode.
    fn take_client_message(&mut self, message: &[u8]) -> bool {
        jazz::wire::decode_websocket_frame_batch(message)
            .ok()
            .is_some_and(|frames| self.router.from_client(frames).is_ok())
    }

    /// Note one message the core sent the client: whether it answered a
    /// request the core was sent.
    fn note_core_message(&mut self, message: &[u8]) -> bool {
        jazz::wire::decode_websocket_frame_batch(message)
            .is_ok_and(|frames| self.router.from_core(&frames))
    }

    /// Release what may go now: backend requests to the session's client,
    /// and the messages for the core, returned (a frame each).
    fn release(
        &mut self,
        target: &thin::SessionTarget,
        clients: (&Arc<std::sync::atomic::AtomicUsize>, usize),
        answers: &tokio::sync::mpsc::UnboundedSender<jazz::thin::ThinResponse>,
    ) -> Vec<Vec<u8>> {
        let mut to_core = Vec::new();
        for step in self.router.ready() {
            match step {
                jazz::thin_transactions::Step::ToCore(frames) => {
                    to_core.extend(frames.iter().filter_map(|frame| {
                        encode_websocket_frame_batch(std::slice::from_ref(frame)).ok()
                    }))
                }
                jazz::thin_transactions::Step::ToBackend(request) => {
                    let client = match &self.client {
                        Some(client) => client,
                        None => {
                            let Some(schema) = self.router.schema() else {
                                let _ = answers.send(jazz::thin::ThinResponse {
                                    id: request.id,
                                    body: jazz::thin::ThinBody::Error {
                                        code: "Argument".to_owned(),
                                        message: "bind the connection to a schema first".to_owned(),
                                    },
                                });
                                continue;
                            };
                            let Some(slot) = SocketSlot::take(clients.0, clients.1) else {
                                let _ = answers.send(jazz::thin::ThinResponse {
                                    id: request.id,
                                    body: jazz::thin::ThinBody::Error {
                                        code: "backpressure".to_owned(),
                                        message: "the backend serves as many sessions' transactions as it may; try again later"
                                            .to_owned(),
                                    },
                                });
                                continue;
                            };
                            self.client.insert(thin::SessionClient::start(
                                target.clone(),
                                schema.to_vec(),
                                answers.clone(),
                                Box::new(slot),
                            ))
                        }
                    };
                    client.send(request);
                }
            }
        }
        to_core
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reauthenticates_before_the_expiry_and_never_after_the_ttl() {
        let now = Instant::now();
        let hour = Duration::from_secs(3600);
        let at = reauthenticate_at(now, unix_now() + 7200, hour).unwrap();
        assert_eq!(at - now, hour - REAUTHENTICATE_LEAD);
        let at = reauthenticate_at(now, unix_now() + 20, hour).unwrap();
        assert_eq!(at - now, Duration::from_secs(10));
        assert!(reauthenticate_at(now, unix_now().saturating_sub(1), hour).is_none());
    }

    #[test]
    fn reads_bearers_and_cookies() {
        let request = Request::new("GET", "/")
            .header("Authorization", "Bearer abc")
            .header("Cookie", "a=1; session=xyz");
        assert_eq!(request.bearer(), Some("abc"));
        assert_eq!(request.cookie("session"), Some("xyz"));
        let bare = request.without_credentials();
        assert_eq!(bare.bearer(), None);
        assert_eq!(bare.cookie("session"), None);
    }

    /// The core's answer on founding under the app id is kept as
    /// `createJazz` keeps it: a yes for good, a no for five minutes, and
    /// no answer (a 5xx, an unreadable body) never.
    #[test]
    fn keeps_only_real_answers_on_founding_under_the_app_id() {
        assert_eq!(
            founds_under_app_id(200, br#"{"localFirstFounding":true}"#),
            Some(true)
        );
        assert_eq!(
            founds_under_app_id(200, br#"{"localFirstFounding":false}"#),
            Some(false)
        );
        assert_eq!(founds_under_app_id(200, b"{}"), Some(false));
        assert_eq!(founds_under_app_id(404, b"Not found"), Some(false));
        for unknown in [500, 502, 503, 401] {
            assert_eq!(founds_under_app_id(unknown, b"{}"), None, "{unknown}");
        }
        assert_eq!(founds_under_app_id(200, b"<html>"), None);

        let at = Instant::now();
        assert_eq!(still_known(None, at), None);
        let years = Duration::from_secs(10 * 365 * 24 * 3600);
        assert_eq!(still_known(Some((true, at)), at + years), Some(true));
        assert_eq!(
            still_known(
                Some((false, at)),
                at + FOUNDING_NO_TTL - Duration::from_secs(1)
            ),
            Some(false)
        );
        assert_eq!(still_known(Some((false, at)), at + FOUNDING_NO_TTL), None);
    }

    /// A browser scopes itself by its endpoint's origin and path, without a
    /// trailing slash, `ws(s)` read as `http(s)` (TS `endpointScope`).
    #[test]
    fn scopes_endpoint_urls_as_a_browser_does() {
        for (url, scope) in [
            (
                "https://App.Example.com/jazz/",
                "https://app.example.com/jazz",
            ),
            (
                "https://app.example.com:443/jazz",
                "https://app.example.com/jazz",
            ),
            ("http://localhost:3000/jazz", "http://localhost:3000/jazz"),
            ("wss://app.example.com/jazz", "https://app.example.com/jazz"),
            ("ws://127.0.0.1:4000", "http://127.0.0.1:4000"),
        ] {
            assert_eq!(endpoint_scope(url).as_deref(), Some(scope), "{url}");
        }
        for bad in ["/jazz", "app.example.com/jazz", "ftp://app.example.com", ""] {
            assert_eq!(endpoint_scope(bad), None, "{bad}");
        }
    }
}
