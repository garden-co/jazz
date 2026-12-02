//! Forward mode: a core on a Drive whose store was handed over to another
//! Sandbox (a `vercel()` handover; see jazz-tools' vercel-handover.ts)
//! serves no store. It passes every request and WebSocket on to the core
//! that serves the store now, so deployments of jazz-tools versions that
//! know the core only by its first Sandbox's name keep reaching it.
//!
//! Such a deployment's start script runs the newest core on the Drive,
//! which the handover installed: that core starts here instead of opening
//! the stale store, which it never touches.
//!
//! Where the store lives now, and waking it: the first Sandbox's `jazz-live`
//! tag names the Sandbox that serves the core. The forwarder reads it, and
//! resumes that Sandbox, starts its core and keeps its session alive, through
//! Vercel's Sandbox API, with the Vercel OIDC token each backend request
//! carries (the same credential the backend's own Sandbox SDK uses). Only a
//! token of the workload this core trusts is used at all; the live core
//! checks it again, as it checks every request.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::Body;
use axum::extract::ws::{Message as ClientMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use tokio_tungstenite::tungstenite::Message as UpstreamMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tracing::{info, warn};

/// The forward format this build serves (`/data/moved`'s `format`), as
/// jazz-napi's `forwardSupported()` reports it.
pub const FORWARD_FORMAT: u32 = 1;

/// The header a backend presents its credential in (jazz-tools' `CREDENTIAL_HEADER`).
pub const CREDENTIAL_HEADER: &str = "x-jazz-backend-credential";
/// A forwarder's `/health` carries it: older backends take the 200, newer
/// ones look the live core up (jazz-tools' `healthy()`).
pub const FORWARDING_HEADER: &str = "x-jazz-forwarding";
/// Vercel's router sets it on an answer it gave itself: the request never reached the core.
const ROUTER_ERROR_HEADER: &str = "x-vercel-error";
/// The base Sandbox's tag naming the Sandbox that serves the core.
const LIVE_TAG: &str = "jazz-live";
/// The core's port in every Sandbox.
const CORE_PORT: u64 = 1625;
/// How long a resolved target is trusted before it is looked up again.
const TARGET_FRESH: Duration = Duration::from_secs(10);
/// How long a waking core may take to answer.
const WAKE_DEADLINE: Duration = Duration::from_secs(60);
/// The live session is kept at least this far from its end while traffic flows.
const KEEP_AWAKE: Duration = Duration::from_secs(4 * 60);
/// What an extension adds.
const EXTEND_BY_MS: u64 = 5 * 60 * 1000;
/// The largest request body forwarded (and kept to send again after a wake).
const MAX_BODY: usize = 64 * 1024 * 1024;
/// Starts the live Sandbox's core with the start script its last start left
/// on its Drive (a start script deletes itself, so a copy runs).
const START_COMMAND: &str = "s=/tmp/jazz-start-forwarded-$$.sh; cp /data/start.sh \"$s\" && exec bash \"$s\" >>/data/server.log 2>&1";

/// `/data/moved`, format 1 (jazz-tools' `movedFile`).
#[derive(Debug, Clone, serde::Deserialize)]
pub struct Moved {
    pub format: u32,
    /// The Sandbox the store moved to (at that handover; later ones move it on).
    pub successor: String,
    /// The core's first Sandbox, whose `jazz-live` tag names the live one.
    pub base: Option<String>,
}

/// The moved file of the data dir `data_dir` (`/data/store`: `/data/moved`).
pub fn moved_path(data_dir: &Path) -> Option<PathBuf> {
    data_dir.parent().map(|parent| parent.join("moved"))
}

/// The handover's moved file, if this data dir's store moved away.
pub fn read_moved(data_dir: &Path) -> Result<Option<Moved>, String> {
    let Some(path) = moved_path(data_dir) else {
        return Ok(None);
    };
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("{}: {error}", path.display())),
    };
    if text.trim().is_empty() {
        // Fail closed: a moved file that says nothing is no license to open
        // the store it was written to keep closed.
        return Err(format!(
            "{} is empty; not opening the store (a handover moved it)",
            path.display()
        ));
    }
    let moved: Moved = serde_json::from_str(text.trim()).map_err(|error| {
        format!(
            "{} is not a moved file this version reads ({error}); not opening the store",
            path.display()
        )
    })?;
    if moved.format != FORWARD_FORMAT {
        return Err(format!(
            "{} has format {}, which this version doesn't read; not opening the store",
            path.display(),
            moved.format
        ));
    }
    Ok(Some(moved))
}

/// What a forwarder needs.
#[derive(Debug, Clone)]
pub struct ForwardConfig {
    /// The core's first Sandbox (its tags name the live one).
    pub base: String,
    /// The workload this core trusts: a request's token is verified against
    /// its issuer (signature, issuer, audience, subject, expiry) before any
    /// of it reaches Vercel's API. Without one, every request is refused.
    pub trusted: Option<crate::middleware::workload::TrustedWorkload>,
    /// Vercel's API (overridable for tests).
    pub api: String,
}

impl ForwardConfig {
    pub fn new(
        moved: &Moved,
        trusted: Option<crate::middleware::workload::TrustedWorkload>,
    ) -> Result<Self, String> {
        let base = moved
            .base
            .clone()
            .ok_or("the moved file names no base Sandbox; not forwarding")?;
        Ok(Self {
            base,
            trusted,
            api: std::env::var("JAZZ_FORWARD_VERCEL_API")
                .unwrap_or_else(|_| "https://api.vercel.com".to_owned()),
        })
    }
}

/// The core the store lives in now, as last looked up.
#[derive(Debug, Clone)]
struct Target {
    name: String,
    url: String,
    session: String,
    /// When its session ends (ms since the epoch), if known.
    ends_at: Option<u64>,
    checked: Instant,
    /// When a wake last made sure its core answers.
    woken: Option<Instant>,
}

struct Forwarder {
    config: ForwardConfig,
    verifier: Option<crate::middleware::workload::WorkloadVerifier>,
    http: reqwest::Client,
    target: tokio::sync::Mutex<Option<Target>>,
    /// One lookup or wake at a time: concurrent requests wait for it.
    waking: tokio::sync::Mutex<()>,
    /// The freshest verified token, for keeping the live session awake
    /// while a long-lived socket outlives the token it opened with.
    latest: tokio::sync::Mutex<Option<(String, Claims, u64)>>,
}

/// The claims of a verified Vercel OIDC token the forwarder needs.
#[derive(Clone)]
struct Claims {
    team: String,
    project: String,
}

/// A token's expiry (`exp`, seconds), read after it was verified.
fn expiry(token: &str) -> u64 {
    token
        .split('.')
        .nth(1)
        .and_then(|payload| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(payload.trim_end_matches('='))
                .ok()
        })
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .and_then(|value| value.get("exp").and_then(|exp| exp.as_u64()))
        .unwrap_or(0)
}

/// Whether `name` can be a Sandbox name (it goes into an API path).
fn sandbox_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// What a forwarder answers when the live core can't be reached; the cause
/// goes to its log, not to the caller.
fn unreachable_live() -> Response {
    (
        StatusCode::BAD_GATEWAY,
        "this core moved, and the Sandbox that serves it now can't be reached",
    )
        .into_response()
}

fn claims(token: &str) -> Option<Claims> {
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()?;
    let value: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    Some(Claims {
        team: value.get("owner_id")?.as_str()?.to_owned(),
        project: value.get("project_id")?.as_str()?.to_owned(),
    })
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Headers a proxy never passes on.
fn hop_by_hop(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "host"
            | "connection"
            | "keep-alive"
            | "proxy-connection"
            | "transfer-encoding"
            | "te"
            | "trailer"
            | "upgrade"
            | "content-length"
    )
}

impl Forwarder {
    /// The token a request carries, verified as the trusted workload's
    /// (signature, issuer, audience, subject, expiry) before anything else
    /// uses it.
    async fn authorize(&self, headers: &HeaderMap) -> Result<(String, Claims), Box<Response>> {
        let refuse = |why: &'static str| Box::new((StatusCode::UNAUTHORIZED, why).into_response());
        let token = headers
            .get(CREDENTIAL_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .ok_or_else(|| refuse("this core moved; requests need a backend credential"))?;
        let Some(verifier) = &self.verifier else {
            return Err(refuse("this core trusts no workload"));
        };
        let now = now_ms() / 1000;
        if let Err(error) = verifier.verify(&token, now).await {
            info!("forwarding: refused a request: {error}");
            return Err(refuse("not this core's workload"));
        }
        let claims = claims(&token)
            .ok_or_else(|| refuse("the backend credential names no Vercel project"))?;
        let exp = expiry(&token);
        let mut latest = self.latest.lock().await;
        if latest.as_ref().is_none_or(|(_, _, held)| exp > *held) {
            *latest = Some((token.clone(), claims.clone(), exp));
        }
        Ok((token, claims))
    }

    async fn api(
        &self,
        method: reqwest::Method,
        path: &str,
        claims: &Claims,
        token: &str,
        query: &[(&str, &str)],
        body: Option<serde_json::Value>,
    ) -> Result<serde_json::Value, String> {
        let mut request = self
            .http
            .request(method, format!("{}{path}", self.config.api))
            .bearer_auth(token)
            .query(&[
                ("teamId", claims.team.as_str()),
                ("projectId", claims.project.as_str()),
            ])
            .query(query)
            .timeout(Duration::from_secs(30));
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.map_err(|e| format!("{path}: {e}"))?;
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(format!(
                "{path}: HTTP {status}: {}",
                text.chars().take(300).collect::<String>()
            ));
        }
        serde_json::from_str(&text).map_err(|e| format!("{path}: {e}"))
    }

    /// Whether the core at `url` answers.
    async fn healthy(&self, url: &str) -> bool {
        match self
            .http
            .get(format!("{url}/health"))
            .timeout(Duration::from_secs(3))
            .send()
            .await
        {
            Ok(response) => {
                response.status().is_success()
                    && !response.headers().contains_key(ROUTER_ERROR_HEADER)
            }
            Err(_) => false,
        }
    }

    /// The Sandbox the base's `jazz-live` tag names now.
    async fn live_name(&self, token: &str, claims: &Claims) -> Result<String, String> {
        let base = self
            .api(
                reqwest::Method::GET,
                &format!("/v2/sandboxes/{}", self.config.base),
                claims,
                token,
                &[],
                None,
            )
            .await?;
        let live = base
            .pointer(&format!("/sandbox/tags/{LIVE_TAG}"))
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                format!(
                    "the base Sandbox {} names no live Sandbox",
                    self.config.base
                )
            })?
            .to_owned();
        if live == self.config.base {
            return Err(
                "the base Sandbox names itself as live; not forwarding to itself".to_owned(),
            );
        }
        if !sandbox_name(&live) {
            return Err(format!(
                "the base Sandbox's {LIVE_TAG} tag is not a Sandbox name"
            ));
        }
        Ok(live)
    }

    /// The live core, looked up again if `wake` or stale; `wake` also
    /// resumes its Sandbox and starts its core when it doesn't answer.
    async fn target(&self, token: &str, claims: &Claims, wake: bool) -> Result<Target, String> {
        if !wake
            && let Some(target) = self.target.lock().await.clone()
            && target.checked.elapsed() < TARGET_FRESH
        {
            return Ok(target);
        }
        let asked = Instant::now();
        let _one = self.waking.lock().await;
        // Another request may have looked it up (or woken it, if this one
        // wakes) while this one waited.
        if let Some(target) = self.target.lock().await.clone()
            && (if wake {
                target.woken.is_some_and(|woken| woken > asked)
            } else {
                target.checked > asked
            })
        {
            return Ok(target);
        }
        let deadline = Instant::now() + WAKE_DEADLINE;
        // The live Sandbox can change while this waits (a handover commits):
        // the base's tag is read again on every poll, and a wake follows it.
        let (live, url, session, ends_at) = 'follow: loop {
            let live = self.live_name(token, claims).await?;
            let resume: &[(&str, &str)] = if wake { &[("resume", "true")] } else { &[] };
            let found = self
                .api(
                    reqwest::Method::GET,
                    &format!("/v2/sandboxes/{live}"),
                    claims,
                    token,
                    resume,
                    None,
                )
                .await?;
            let url = found
                .get("routes")
                .and_then(|r| r.as_array())
                .and_then(|routes| {
                    routes
                        .iter()
                        .find(|r| r.get("port").and_then(|p| p.as_u64()) == Some(CORE_PORT))
                })
                .and_then(|r| r.get("url").and_then(|u| u.as_str()))
                .map(|u| {
                    if u.starts_with("http") {
                        u.to_owned()
                    } else {
                        format!("https://{u}")
                    }
                })
                .ok_or_else(|| format!("Sandbox {live} publishes no port {CORE_PORT}"))?;
            let session = found
                .pointer("/session/id")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_owned();
            let ends_at = match (
                found.pointer("/session/startedAt").and_then(|v| v.as_u64()),
                found.pointer("/session/timeout").and_then(|v| v.as_u64()),
            ) {
                (Some(started), Some(timeout)) => Some(started + timeout),
                _ => None,
            };
            if wake && !self.healthy(&url).await {
                info!("forwarding: starting the core in {live}");
                self.api(
                    reqwest::Method::POST,
                    &format!("/v2/sandboxes/sessions/{session}/cmd"),
                    claims,
                    token,
                    &[],
                    Some(
                        serde_json::json!({ "command": "bash", "args": ["-c", START_COMMAND], "env": {} }),
                    ),
                )
                .await?;
                while !self.healthy(&url).await {
                    if Instant::now() > deadline {
                        return Err(format!(
                            "the core in {live} did not answer in {}s",
                            WAKE_DEADLINE.as_secs()
                        ));
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    // A handover may have moved the core meanwhile (this
                    // one's core may be a fenced source that never starts).
                    if self.live_name(token, claims).await? != live {
                        info!("forwarding: {live} handed the core over; following");
                        continue 'follow;
                    }
                }
            }
            break 'follow (live, url, session, ends_at);
        };
        let now = Instant::now();
        let target = Target {
            name: live,
            url,
            session,
            ends_at,
            checked: now,
            woken: wake.then_some(now),
        };
        *self.target.lock().await = Some(target.clone());
        Ok(target)
    }

    /// Keep the live session from ending while traffic flows, with the
    /// freshest verified token any request brought.
    async fn keep_awake(&self) {
        let Some((token, claims, _)) = self.latest.lock().await.clone() else {
            return;
        };
        let (token, claims) = (&token, &claims);
        let Some(target) = self.target.lock().await.clone() else {
            return;
        };
        let Some(ends_at) = target.ends_at else {
            return;
        };
        if ends_at.saturating_sub(now_ms()) > KEEP_AWAKE.as_millis() as u64
            || target.session.is_empty()
        {
            return;
        }
        match self
            .api(
                reqwest::Method::POST,
                &format!("/v2/sandboxes/sessions/{}/extend-timeout", target.session),
                claims,
                token,
                &[],
                Some(serde_json::json!({ "duration": EXTEND_BY_MS })),
            )
            .await
        {
            Ok(_) => {
                if let Some(t) = self.target.lock().await.as_mut() {
                    t.ends_at = Some(ends_at + EXTEND_BY_MS);
                }
            }
            Err(error) => warn!(
                "forwarding: could not extend {}'s session: {error}",
                target.name
            ),
        }
    }
}

async fn forward_http(forwarder: &Forwarder, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let path = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/")
        .to_owned();
    if path == "/health" {
        // The forwarder answers (requests wake the live core), and says it
        // forwards: older backends take the 200, newer ones look the live
        // core up instead of going through here.
        return (StatusCode::OK, [(FORWARDING_HEADER, "1")], "forwarding").into_response();
    }
    let (token, claims) = match forwarder.authorize(&parts.headers).await {
        Ok(found) => found,
        Err(response) => return *response,
    };
    let body = match axum::body::to_bytes(body, MAX_BODY).await {
        Ok(body) => body,
        Err(_) => {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                "request too large to forward",
            )
                .into_response();
        }
    };
    for attempt in 0..2 {
        let target = match forwarder.target(&token, &claims, attempt > 0).await {
            Ok(target) => target,
            Err(error) => {
                warn!("forwarding: {error}");
                return unreachable_live();
            }
        };
        let mut upstream = forwarder
            .http
            .request(parts.method.clone(), format!("{}{path}", target.url))
            .body(body.clone());
        for (name, value) in parts.headers.iter() {
            if !hop_by_hop(name) {
                upstream = upstream.header(name, value);
            }
        }
        match upstream.send().await {
            Ok(response) if !response.headers().contains_key(ROUTER_ERROR_HEADER) => {
                forwarder.keep_awake().await;
                let mut out = Response::builder().status(response.status());
                for (name, value) in response.headers() {
                    if !hop_by_hop(name) {
                        out = out.header(name, value);
                    }
                }
                return out
                    .body(Body::from_stream(response.bytes_stream()))
                    .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
            }
            // Refused before it reached the core, or no connection: wake it, once.
            Ok(response) if attempt == 0 => drop(response),
            Err(_) if attempt == 0 => {}
            Ok(response) => {
                warn!(
                    "forwarding: the live core answered {} after a wake",
                    response.status()
                );
                return unreachable_live();
            }
            Err(error) => {
                warn!("forwarding: the live core didn't answer after a wake: {error}");
                return unreachable_live();
            }
        }
    }
    StatusCode::BAD_GATEWAY.into_response()
}

async fn forward_socket(
    forwarder: Arc<Forwarder>,
    upgrade: WebSocketUpgrade,
    request: Request,
) -> Response {
    let (parts, _) = request.into_parts();
    let path = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/")
        .to_owned();
    let (token, claims) = match forwarder.authorize(&parts.headers).await {
        Ok(found) => found,
        Err(response) => return *response,
    };
    let mut connected = None;
    let mut last_error = String::new();
    for attempt in 0..2 {
        let target = match forwarder.target(&token, &claims, attempt > 0).await {
            Ok(target) => target,
            Err(error) => {
                last_error = error;
                continue;
            }
        };
        let url = format!("{}{path}", target.url.replacen("http", "ws", 1));
        let Ok(mut upstream) = url.as_str().into_client_request() else {
            return StatusCode::BAD_GATEWAY.into_response();
        };
        for (name, value) in parts.headers.iter() {
            let n = name.as_str();
            if hop_by_hop(name) || n.starts_with("sec-websocket-") && n != "sec-websocket-protocol"
            {
                continue;
            }
            upstream.headers_mut().insert(name.clone(), value.clone());
        }
        // TLS as the server's HTTP clients do it, never with a process-wide
        // default crypto provider (see http.rs).
        let tls = tokio_tungstenite::Connector::Rustls(crate::http::tls_client_config());
        match tokio_tungstenite::connect_async_tls_with_config(upstream, None, false, Some(tls))
            .await
        {
            Ok((socket, response)) => {
                connected = Some((
                    socket,
                    response.headers().get("sec-websocket-protocol").cloned(),
                ));
                break;
            }
            Err(error) => last_error = error.to_string(),
        }
    }
    let Some((upstream, protocol)) = connected else {
        warn!("forwarding a socket: {last_error}");
        return unreachable_live();
    };
    let upgrade = match protocol.and_then(|p| p.to_str().ok().map(str::to_owned)) {
        Some(protocol) => upgrade.protocols([protocol]),
        None => upgrade,
    };
    upgrade.on_upgrade(move |client| pump(forwarder, client, upstream))
}

async fn pump(
    forwarder: Arc<Forwarder>,
    client: WebSocket,
    upstream: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) {
    let (mut client_tx, mut client_rx) = client.split();
    let (mut up_tx, mut up_rx) = upstream.split();
    let to_upstream = async {
        while let Some(Ok(message)) = client_rx.next().await {
            let message = match message {
                ClientMessage::Text(text) => UpstreamMessage::text(text.as_str()),
                ClientMessage::Binary(bytes) => UpstreamMessage::binary(bytes),
                ClientMessage::Ping(bytes) => UpstreamMessage::Ping(bytes),
                ClientMessage::Pong(bytes) => UpstreamMessage::Pong(bytes),
                // Passed on as it came, then this direction ends.
                ClientMessage::Close(frame) => {
                    let _ = up_tx
                        .send(UpstreamMessage::Close(frame.map(|f| {
                            tokio_tungstenite::tungstenite::protocol::CloseFrame {
                                code: f.code.into(),
                                reason: f.reason.as_str().into(),
                            }
                        })))
                        .await;
                    break;
                }
            };
            if up_tx.send(message).await.is_err() {
                break;
            }
        }
        let _ = up_tx.close().await;
    };
    let to_client = async {
        while let Some(Ok(message)) = up_rx.next().await {
            let message = match message {
                UpstreamMessage::Text(text) => ClientMessage::text(text.as_str()),
                UpstreamMessage::Binary(bytes) => ClientMessage::binary(bytes),
                UpstreamMessage::Ping(bytes) => ClientMessage::Ping(bytes),
                UpstreamMessage::Pong(bytes) => ClientMessage::Pong(bytes),
                // Passed on as it came (a core restarting says 1012, say).
                UpstreamMessage::Close(frame) => {
                    let _ = client_tx
                        .send(ClientMessage::Close(frame.map(|f| {
                            axum::extract::ws::CloseFrame {
                                code: f.code.into(),
                                reason: f.reason.as_str().into(),
                            }
                        })))
                        .await;
                    break;
                }
                UpstreamMessage::Frame(_) => continue,
            };
            if client_tx.send(message).await.is_err() {
                break;
            }
        }
        let _ = client_tx.close().await;
    };
    // The live session stays awake while the socket is open.
    let keep = async {
        loop {
            tokio::time::sleep(Duration::from_secs(60)).await;
            forwarder.keep_awake().await;
        }
    };
    tokio::select! {
        _ = to_upstream => {},
        _ = to_client => {},
        _ = keep => {},
    }
}

async fn handle(State(forwarder): State<Arc<Forwarder>>, request: Request) -> Response {
    let wants_socket = request
        .headers()
        .get(http::header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    if !wants_socket {
        return forward_http(&forwarder, request).await;
    }
    let (mut parts, body) = request.into_parts();
    match <WebSocketUpgrade as axum::extract::FromRequestParts<()>>::from_request_parts(
        &mut parts,
        &(),
    )
    .await
    {
        Ok(upgrade) => forward_socket(forwarder, upgrade, Request::from_parts(parts, body)).await,
        Err(rejection) => rejection.into_response(),
    }
}

/// The forwarder's router (for tests; `run_until` serves it).
pub fn router(config: ForwardConfig) -> Router {
    let verifier = config
        .trusted
        .clone()
        .map(crate::middleware::workload::WorkloadVerifier::new);
    let forwarder = Arc::new(Forwarder {
        config,
        // The server's own TLS setup: no process-wide crypto provider (http.rs).
        http: crate::http::http_client_builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("an HTTP client"),
        verifier,
        target: tokio::sync::Mutex::new(None),
        waking: tokio::sync::Mutex::new(()),
        latest: tokio::sync::Mutex::new(None),
    });
    Router::new().fallback(handle).with_state(forwarder)
}

/// Serve the forwarder on `port` until `stop` turns `true`.
pub async fn run_until(
    port: u16,
    config: ForwardConfig,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!(
        "This core moved: forwarding to the Sandbox {}'s {LIVE_TAG} tag names (the store here is never opened)",
        config.base
    );
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    info!("Forwarding on http://0.0.0.0:{port}");
    axum::serve(listener, router(config))
        .with_graceful_shutdown(async move {
            while !*stop.borrow() {
                if stop.changed().await.is_err() {
                    break;
                }
            }
        })
        .await?;
    Ok(())
}

/// A header value, for tests.
#[doc(hidden)]
pub fn header_value(s: &str) -> HeaderValue {
    HeaderValue::from_str(s).expect("a header value")
}
