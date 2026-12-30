//! A stand-in for an app backend's Jazz endpoint (`createJazz`'s handler
//! at `/jazz`), as far as an end user's client meets it: `backend-sign-in`,
//! and the sync socket, whose prelude it admits and relays to the core the
//! way `admitPrelude` does (`packages/jazz-tools/src/backend/create-jazz.ts`).
//!
//! It also links a device account to a user (`backend-link`, with its
//! challenge), and forwards a device account's post-quantum key publish to
//! the core (`device-account-key`), as `createJazz` does: a client signs in
//! with that key once published. Its `authenticate` reads `Authorization: Bearer token-<user>`,
//! or a JWT ([`jwt`]) whose `sub` is `<user>`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use futures::{SinkExt, StreamExt};
use jazz_app_support::AppId;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

pub const BACKEND_ISSUER: &str = "jazz:backend";

#[derive(Clone)]
struct Backend {
    core: String,
    app: AppId,
    backend_secret: String,
    admin_secret: String,
    bundle: String,
    /// Link challenges issued, with the user each is for.
    challenges: Arc<Mutex<std::collections::HashMap<String, String>>>,
    links: Arc<Mutex<Links>>,
    events: Events,
    /// How long, in milliseconds, what a client sends waits before it is
    /// passed on ([`Relay::delay_uploads`]).
    upload_delay: Arc<std::sync::atomic::AtomicU64>,
}

/// What the relay saw, with the time since it started: for a test to show
/// when it fails ([`Relay::event_log`]).
#[derive(Clone)]
struct Events(Arc<(std::time::Instant, Mutex<Vec<String>>)>);

impl Events {
    fn new() -> Self {
        Self(Arc::new((
            std::time::Instant::now(),
            Mutex::new(Vec::new()),
        )))
    }

    fn log(&self, what: impl std::fmt::Display) {
        let at = self.0.0.elapsed();
        self.0
            .1
            .lock()
            .unwrap()
            .push(format!("{:>9.3?} {what}", at));
    }
}

/// How `backend-link` behaves, beyond the core's own answer.
#[derive(Default)]
pub struct Links {
    /// Users whose links are refused (`409 link_refused`).
    pub refused: std::collections::HashSet<String>,
    /// Users who get an account of their own while their link runs, which
    /// then is refused (`409`): the race of a sign-in elsewhere.
    pub appear: std::collections::HashSet<String>,
    /// Retire the guest's key once linked (`guestKeyAfterLink: "revoke"`).
    pub revoke: bool,
    /// Links attempted so far.
    pub attempts: usize,
    /// How long a link waits, once counted, before it is answered: a slow
    /// backend, for what a client does meanwhile.
    pub answer_delay: std::time::Duration,
    /// Users whose next `backend-sign-in` fails (`503`), once each.
    pub fail_sign_in: std::collections::HashSet<String>,
    /// Users `backend-sign-in` names no one for (`401`).
    pub no_one: std::collections::HashSet<String>,
    /// Users `backend-sign-in` signs in as another user's account.
    pub sign_in_as: HashMap<String, String>,
    /// `backend-sign-in` requests answered so far, by user.
    pub sign_ins: Vec<String>,
    /// Users `backend-sign-in` answers with this status (and no sign-in),
    /// every time.
    pub sign_in_status: HashMap<String, u16>,
}

pub struct Relay {
    /// The app's Jazz endpoint, as a client's `Config::server`.
    pub endpoint: String,
    /// Sockets admitted so far, by who they were for.
    pub admitted: Arc<Mutex<Vec<String>>>,
    /// Bearers whose sockets the backend refuses, with what it says (the
    /// client reads `expired`, `revoked` … from it), as `admitPrelude`
    /// answers an unverified credential.
    pub refusing: Arc<Mutex<HashMap<String, String>>>,
    connections: Arc<Mutex<Vec<tokio::task::AbortHandle>>>,
    /// How `backend-link` behaves.
    #[allow(dead_code)]
    pub links: Arc<Mutex<Links>>,
    /// While set, connections are dropped as they arrive: the backend is
    /// unreachable.
    unreachable: Arc<std::sync::atomic::AtomicBool>,
    task: tokio::task::JoinHandle<()>,
    events: Events,
    upload_delay: Arc<std::sync::atomic::AtomicU64>,
}

impl Relay {
    /// What the relay saw, one line each with the time since it started
    /// (connections accepted, socket preludes passed on or refused, sockets
    /// admitted and ended, kicks), readable from any thread, at any time:
    /// for a test to show when it fails.
    #[allow(dead_code)]
    pub fn event_log(&self) -> impl Fn() -> Vec<String> + Send + 'static {
        let events = self.events.clone();
        move || events.0.1.lock().unwrap().clone()
    }

    /// Drops every open connection, as a backend restart would.
    pub fn kick(&self) {
        // Counted under the same lock as the drain: what was kicked.
        let mut connections = self.connections.lock().unwrap();
        self.events
            .log(format_args!("kick: {} connection(s)", connections.len()));
        for connection in connections.drain(..) {
            connection.abort();
        }
    }

    /// Makes the backend unreachable (`true`: open connections drop, new
    /// ones are closed at once) or reachable again. Nothing a client sends
    /// after this returns reaches the core while it is unreachable.
    pub fn set_unreachable(&self, unreachable: bool) {
        self.unreachable
            .store(unreachable, std::sync::atomic::Ordering::SeqCst);
        if unreachable {
            self.kick();
        }
    }

    /// Sets how long what clients send waits before it is passed on (a
    /// slow uplink), from any thread: a socket that ends before its delay
    /// passed has sent nothing, as a client that closes before its upload
    /// went out. `ZERO` passes things on at once again.
    #[allow(dead_code)]
    pub fn upload_delay(&self) -> impl Fn(std::time::Duration) + Send + 'static {
        let delay = self.upload_delay.clone();
        move |to: std::time::Duration| {
            delay.store(
                u64::try_from(to.as_millis()).unwrap(),
                std::sync::atomic::Ordering::SeqCst,
            );
        }
    }

    pub fn refuse(&self, bearer: &str, message: &str) {
        self.refusing
            .lock()
            .unwrap()
            .insert(bearer.to_owned(), message.to_owned());
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub async fn start(
    core: &str,
    app: AppId,
    backend_secret: &str,
    admin_secret: &str,
    bundle: &str,
) -> Relay {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/jazz", listener.local_addr().unwrap());
    let backend = Backend {
        core: core.trim_end_matches('/').to_owned(),
        app,
        backend_secret: backend_secret.to_owned(),
        admin_secret: admin_secret.to_owned(),
        bundle: bundle.to_owned(),
        challenges: Arc::default(),
        links: Arc::default(),
        events: Events::new(),
        upload_delay: Arc::default(),
    };
    let events = backend.events.clone();
    let links = backend.links.clone();
    let upload_delay = backend.upload_delay.clone();
    let admitted = Arc::new(Mutex::new(Vec::new()));
    let refusing = Arc::new(Mutex::new(HashMap::new()));
    let connections = Arc::new(Mutex::new(Vec::new()));
    let unreachable = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (log, refused, open) = (admitted.clone(), refusing.clone(), connections.clone());
    let down = unreachable.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            backend.events.log("accepted a connection");
            // Checked and registered under `kick`'s lock: a connection is
            // either there to be dropped, or sees the backend unreachable.
            let mut open = open.lock().unwrap();
            if down.load(std::sync::atomic::Ordering::SeqCst) {
                drop(stream);
                continue;
            }
            let connection = tokio::spawn(serve(
                stream,
                backend.clone(),
                log.clone(),
                refused.clone(),
                down.clone(),
            ));
            open.push(connection.abort_handle());
        }
    });
    Relay {
        endpoint,
        admitted,
        refusing,
        connections,
        links,
        unreachable,
        task,
        events,
        upload_delay,
    }
}

/// `backendClients`: a machine credential trusted as the backend
/// (`trustWorkload({ as: "backend" })`), `machine-trusted[.<n>]`.
fn trusted_machine(authorization: Option<&str>) -> bool {
    authorization
        .and_then(|header| header.strip_prefix("Bearer machine-trusted"))
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
}

/// `existingAccountOf`: the account the core holds for `user`, if any.
async fn existing_account_of(backend: &Backend, user: &str) -> Result<Option<String>, u16> {
    let response = jazz_native_transport::http_client_builder()
        .build()
        .unwrap()
        .post(format!(
            "{}/apps/{}/admin/accounts/resolve",
            backend.core, backend.app
        ))
        .header("X-Jazz-Backend-Secret", &backend.backend_secret)
        .json(&json!({ "identity": { "issuer": BACKEND_ISSUER, "subject": user } }))
        .send()
        .await
        .map_err(|_| 502u16)?;
    match response.status().as_u16() {
        404 => Ok(None),
        200 => {
            let body: Value = response.json().await.map_err(|_| 502u16)?;
            Ok(body["account"].as_str().map(str::to_owned))
        }
        status => Err(status),
    }
}

/// `authenticate`: the user a bearer names (`token-<user>[.<n>]`).
fn authenticate(authorization: Option<&str>) -> Option<String> {
    let bearer = authorization?.strip_prefix("Bearer ")?;
    if let Some(sub) = jwt_subject(bearer) {
        return Some(sub);
    }
    let token = bearer.strip_prefix("token-")?;
    let user = token.split('.').next()?;
    (!user.is_empty()).then(|| user.to_owned())
}

const BASE64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn base64url(bytes: &[u8]) -> String {
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, byte)| n | (u32::from(*byte) << (16 - 8 * i)));
        for i in 0..=chunk.len() {
            out.push(BASE64URL[((n >> (18 - 6 * i)) & 63) as usize] as char);
        }
    }
    out
}

fn unbase64url(text: &str) -> Option<Vec<u8>> {
    let mut bits = 0u32;
    let mut count = 0;
    let mut out = Vec::new();
    for c in text.bytes() {
        let value = BASE64URL.iter().position(|b| *b == c)? as u32;
        bits = (bits << 6) | value;
        count += 6;
        if count >= 8 {
            count -= 8;
            out.push((bits >> count) as u8);
        }
    }
    Some(out)
}

/// An (unsigned) JWT from the app's identity provider for `user`, as the
/// app hands its bearer over: `iss` is the provider, `sub` the user, and
/// `n` makes another token for the same user.
#[allow(dead_code)]
pub fn jwt(user: &str, n: u32) -> String {
    jwt_from("https://idp.test", user, n)
}

/// A JWT from `issuer`: this backend authenticates only its own provider's.
#[allow(dead_code)]
pub fn jwt_from(issuer: &str, user: &str, n: u32) -> String {
    let header = base64url(br#"{"alg":"none","typ":"JWT"}"#);
    let claims = json!({ "iss": issuer, "sub": user, "n": n });
    format!("{header}.{}.sig", base64url(claims.to_string().as_bytes()))
}

/// The `sub` of a JWT this provider issued.
fn jwt_subject(token: &str) -> Option<String> {
    let mut parts = token.split('.');
    let (_, claims, _) = (parts.next()?, parts.next()?, parts.next()?);
    let claims: Value = serde_json::from_slice(&unbase64url(claims)?).ok()?;
    if claims["iss"] != "https://idp.test" {
        return None;
    }
    claims["sub"].as_str().map(str::to_owned)
}

async fn serve(
    stream: TcpStream,
    backend: Backend,
    admitted: Arc<Mutex<Vec<String>>>,
    refusing: Arc<Mutex<HashMap<String, String>>>,
    unreachable: Arc<std::sync::atomic::AtomicBool>,
) {
    let mut head = vec![0; 8192];
    let n = loop {
        let n = stream.peek(&mut head).await.unwrap_or(0);
        if n == 0 {
            return;
        }
        if head[..n].windows(4).any(|w| w == b"\r\n\r\n") {
            break n;
        }
        tokio::task::yield_now().await;
    };
    let text = String::from_utf8_lossy(&head[..n]).to_string();
    if text.to_ascii_lowercase().contains("upgrade: websocket") {
        relay_socket(stream, backend, admitted, refusing, unreachable).await;
    } else {
        http(stream, &text, backend).await;
    }
}

async fn http(mut stream: TcpStream, head: &str, backend: Backend) {
    let end = head.find("\r\n\r\n").unwrap() + 4;
    let mut consumed = vec![0; end];
    stream.read_exact(&mut consumed).await.unwrap();
    let path = head.split_whitespace().nth(1).unwrap_or_default();
    let header = |name: &str| {
        head.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name)
                .then(|| value.trim().to_owned())
        })
    };
    let length: usize = header("content-length")
        .and_then(|length| length.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.unwrap();
    let user = authenticate(header("authorization").as_deref());
    let authorization = header("authorization");
    let (status, body) = if path.ends_with("/backend/admit") {
        if trusted_machine(authorization.as_deref()) {
            ("204 No Content", String::new())
        } else {
            (
                "401 Unauthorized",
                "not a trusted backend client".to_owned(),
            )
        }
    } else if path.ends_with("/backend/user-session") {
        let user_id = serde_json::from_slice::<Value>(&body)
            .ok()
            .and_then(|body| body["userId"].as_str().map(str::to_owned));
        match (trusted_machine(authorization.as_deref()), user_id) {
            (false, _) => (
                "401 Unauthorized",
                "not a trusted backend client".to_owned(),
            ),
            (true, None) => (
                "400 Bad Request",
                "userId must be a non-empty string".to_owned(),
            ),
            (true, Some(user_id)) => match existing_account_of(&backend, &user_id).await {
                Ok(Some(account)) => (
                    "200 OK",
                    json!({ "account": account, "issuer": BACKEND_ISSUER }).to_string(),
                ),
                Ok(None) => ("404 Not Found", json!({ "code": "no_account" }).to_string()),
                Err(403) => (
                    "403 Forbidden",
                    json!({ "code": "identity_not_authorized" }).to_string(),
                ),
                Err(_) => ("502 Bad Gateway", String::new()),
            },
        }
    } else if path.ends_with("/accounts/device-account-key") {
        // Forwarded to the core, which checks the publish and stores the
        // key; its answer goes back as it is.
        let forwarded = jazz_native_transport::http_client_builder()
            .build()
            .unwrap()
            .post(format!(
                "{}/apps/{}/admin/accounts/publish-device-account-key",
                backend.core, backend.app
            ))
            .header("X-Jazz-Backend-Secret", &backend.backend_secret)
            .header("content-type", "application/json")
            .body(body.clone())
            .send()
            .await;
        match forwarded {
            Ok(answer) => {
                let status = answer.status().as_u16();
                let text = answer.text().await.unwrap_or_default();
                let line = match status {
                    200 => "200 OK",
                    400 => "400 Bad Request",
                    404 => "404 Not Found",
                    409 => "409 Conflict",
                    426 => "426 Upgrade Required",
                    _ => "503 Service Unavailable",
                };
                (line, text)
            }
            Err(_) => ("503 Service Unavailable", String::new()),
        }
    } else if path.ends_with("/accounts/backend-link/challenge") {
        match user {
            None => ("401 Unauthorized", "signed_out".to_owned()),
            Some(user) => {
                let challenge = format!("{user}:{}", uuid_v4());
                backend
                    .challenges
                    .lock()
                    .unwrap()
                    .insert(challenge.clone(), user);
                ("200 OK", json!({ "challenge": challenge }).to_string())
            }
        }
    } else if path.ends_with("/accounts/backend-link") {
        match user {
            None => ("401 Unauthorized", "signed_out".to_owned()),
            Some(user) => match link(&backend, &user, &body).await {
                Some(body) => ("200 OK", body.to_string()),
                None => ("409 Conflict", "link_refused".to_owned()),
            },
        }
    } else if path.ends_with("/accounts/backend-user") {
        // Who is signed in, assigning nothing: `account` null while they
        // have none yet.
        match user {
            None => ("200 OK", json!({ "user": null }).to_string()),
            Some(user) => match existing_account_of(&backend, &user).await {
                Ok(account) => (
                    "200 OK",
                    json!({
                        "account": account,
                        "identity": { "issuer": BACKEND_ISSUER, "subject": user },
                        "claims": {},
                    })
                    .to_string(),
                ),
                Err(_) => ("502 Bad Gateway", String::new()),
            },
        }
    } else if path.ends_with("/accounts/backend-sign-in") {
        let (failing, no_one, status, user) = {
            let mut links = backend.links.lock().unwrap();
            if let Some(user) = &user {
                links.sign_ins.push(user.clone());
            }
            let status = user
                .as_ref()
                .and_then(|user| links.sign_in_status.get(user).copied());
            let failing = user
                .as_ref()
                .is_some_and(|user| links.fail_sign_in.remove(user));
            let no_one = user
                .as_ref()
                .is_some_and(|user| links.no_one.contains(user));
            let user = user.map(|user| links.sign_in_as.get(&user).cloned().unwrap_or(user));
            (failing, no_one, status, user)
        };
        let status_line = status.map(|status| match status {
            400 => "400 Bad Request",
            403 => "403 Forbidden",
            404 => "404 Not Found",
            429 => "429 Too Many Requests",
            503 => "503 Service Unavailable",
            _ => "500 Internal Server Error",
        });
        match user {
            Some(_) if status_line.is_some() => (status_line.unwrap(), "nope".to_owned()),
            None => ("401 Unauthorized", "signed_out".to_owned()),
            Some(_) if no_one => ("401 Unauthorized", "signed_out".to_owned()),
            Some(_) if failing => (
                "503 Service Unavailable",
                "account_request_failed".to_owned(),
            ),
            Some(user) => {
                let account = account_of(&backend, &user).await;
                let body = json!({
                    "account": account,
                    "identity": { "issuer": BACKEND_ISSUER, "subject": user },
                    "claims": {},
                    "expiresAt": 0,
                });
                ("200 OK", body.to_string())
            }
        }
    } else {
        ("404 Not Found", "Not found".to_owned())
    };
    // `backend/admit` names the bundle the main backend serves (jazz#5808).
    let bundle = if path.ends_with("/backend/admit") {
        format!("x-jazz-bundle: {}\r\n", backend.bundle)
    } else {
        String::new()
    };
    let response = format!(
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n{bundle}connection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

fn uuid_v4() -> String {
    jazz_app_support::ObjectId::new().to_string()
}

/// `backendLink`: the challenge was issued for this user, the device's proof
/// signs it; the core founds the device's account and links the user to it.
async fn link(backend: &Backend, user: &str, body: &[u8]) -> Option<Value> {
    let body: Value = serde_json::from_slice(body).ok()?;
    let challenge = body["challenge"].as_str()?;
    let issued_for = backend.challenges.lock().unwrap().remove(challenge)?;
    if issued_for != user {
        return None;
    }
    // An Ed25519 proof, or a composite one by the key the account published.
    let verified = jazz_app_support::jazz::tools::identity::verify_device_account_challenge_any(
        body["proof"].as_str()?,
        challenge,
    )
    .ok()?;
    let subject = verified.user_id.to_string();
    if let Some(key) = &verified.composite_public_key {
        let published: Value = jazz_native_transport::http_client_builder()
            .build()
            .unwrap()
            .post(format!(
                "{}/apps/{}/admin/accounts/device-account-key",
                backend.core, backend.app
            ))
            .header("X-Jazz-Backend-Secret", &backend.backend_secret)
            .json(&json!({ "subject": subject }))
            .send()
            .await
            .ok()?
            .json()
            .await
            .ok()?;
        let published = base64::Engine::decode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            published["publicKey"].as_str()?,
        )
        .ok()?;
        if &published != key {
            return None;
        }
    }
    let mechanism = verified
        .composite_public_key
        .as_ref()
        .map(|_| jazz_app_support::jazz::tools::identity::SignInMechanism::COMPOSITE);
    let guest = json!({
        "issuer": jazz_app_support::jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
        "subject": subject,
    });
    let (refused, appears, revoke, delay) = {
        let mut links = backend.links.lock().unwrap();
        links.attempts += 1;
        (
            links.refused.contains(user),
            links.appear.contains(user),
            links.revoke,
            links.answer_delay,
        )
    };
    tokio::time::sleep(delay).await;
    if appears {
        account_of(backend, user).await;
    }
    if refused || appears {
        return None;
    }
    let admin = |operation: &str, body: Value| {
        jazz_native_transport::http_client_builder()
            .build()
            .unwrap()
            .post(format!(
                "{}/apps/{}/admin/accounts/{operation}",
                backend.core, backend.app
            ))
            .header("X-Jazz-Admin-Secret", &backend.admin_secret)
            .json(&body)
            .send()
    };
    let with_mechanism = |mut body: Value| {
        if let Some(mechanism) = mechanism {
            body["proofMechanism"] = json!(mechanism);
        }
        body
    };
    let founded = admin(
        "found-local-first",
        with_mechanism(json!({ "identity": guest })),
    )
    .await
    .ok()?;
    if !founded.status().is_success() {
        return None;
    }
    let linked = admin(
        "link",
        with_mechanism(json!({
            "from": guest,
            "to": { "issuer": BACKEND_ISSUER, "subject": user },
            // The challenge's single-use intent, as createJazz passes it.
            "nonce": challenge.rsplit(':').next(),
        })),
    )
    .await
    .ok()?;
    if !linked.status().is_success() {
        return None;
    }
    let account: Value = linked.json().await.ok()?;
    if revoke {
        // The link stands; the guest's key is retired.
        let revoked = admin(
            "revoke",
            json!({
                "approver": { "issuer": BACKEND_ISSUER, "subject": user },
                "target": guest,
            }),
        )
        .await
        .ok()?;
        if !revoked.status().is_success() {
            return None;
        }
    }
    Some(json!({
        "account": account["account"],
        "identity": { "issuer": BACKEND_ISSUER, "subject": user },
        "claims": {},
        "expiresAt": 0,
    }))
}

/// The core resolves (or creates) the user's account.
async fn account_of(backend: &Backend, user: &str) -> String {
    let response: Value = jazz_native_transport::http_client_builder()
        .build()
        .unwrap()
        .post(format!(
            "{}/apps/{}/admin/accounts/login-or-register",
            backend.core, backend.app
        ))
        .header("X-Jazz-Backend-Secret", &backend.backend_secret)
        .json(&json!({ "identity": { "issuer": BACKEND_ISSUER, "subject": user } }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    response["account"].as_str().unwrap().to_owned()
}

#[allow(
    clippy::result_large_err,
    reason = "tungstenite's handshake callback fixes its error type to an HTTP response"
)]
async fn relay_socket(
    stream: TcpStream,
    backend: Backend,
    admitted: Arc<Mutex<Vec<String>>>,
    refusing: Arc<Mutex<HashMap<String, String>>>,
    unreachable: Arc<std::sync::atomic::AtomicBool>,
) {
    let authorization = Arc::new(Mutex::new(None::<String>));
    let seen = authorization.clone();
    let Ok(mut client) = tokio_tungstenite::accept_hdr_async(
        stream,
        move |request: &Request, response: Response| {
            *seen.lock().unwrap() = request
                .headers()
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            Ok(response)
        },
    )
    .await
    else {
        return;
    };
    let Some(Ok(Message::Binary(prelude))) = client.next().await else {
        return;
    };
    let authorization = authorization.lock().unwrap().clone();
    let refusal = authorization
        .as_deref()
        .and_then(|header| header.strip_prefix("Bearer "))
        .and_then(|bearer| refusing.lock().unwrap().get(bearer).cloned());
    backend.events.log(format_args!(
        "socket prelude for {:?}: {}",
        authorization.as_deref().unwrap_or("no authorization"),
        if refusal.is_some() {
            "refused"
        } else {
            "passed on"
        }
    ));
    if let Some(message) = refusal {
        use jazz_app_support::jazz::wire::{
            WireError, WireErrorCode, WireFrame, WireRetry, encode_frame,
            encode_websocket_frame_batch,
        };
        let error = WireError::new(WireErrorCode::AuthFailed, WireRetry::Never, message);
        let frame = encode_frame(&WireFrame::Error(error)).unwrap();
        let batch = encode_websocket_frame_batch(&[frame]).unwrap();
        let _ = client.send(Message::Binary(batch.into())).await;
        let _ = client.close(None).await;
        return;
    }
    let Some((prelude, who)) = admit(&backend, &prelude, authorization.as_deref()).await else {
        backend.events.log("socket: not admitted");
        let _ = client.close(None).await;
        return;
    };
    backend
        .events
        .log(format_args!("socket admitted for {who}"));
    admitted.lock().unwrap().push(who);
    let url = format!(
        "{}/apps/{}/ws",
        backend.core.replacen("http", "ws", 1),
        backend.app
    );
    let Ok((mut core, _)) = tokio_tungstenite::connect_async(url).await else {
        backend
            .events
            .log("socket: the core refused the connection");
        return;
    };
    if core.send(Message::Binary(prelude.into())).await.is_err() {
        return;
    }
    let (mut to_client, mut from_client) = client.split();
    let (mut to_core, mut from_core) = core.split();
    let up = async {
        'socket: while let Some(Ok(message)) = from_client.next().await {
            let mut held = vec![message];
            let delay = backend
                .upload_delay
                .load(std::sync::atomic::Ordering::SeqCst);
            if delay > 0 {
                // What arrives meanwhile waits too; a socket that ends
                // before the delay passes has sent nothing.
                let passed = tokio::time::sleep(std::time::Duration::from_millis(delay));
                tokio::pin!(passed);
                loop {
                    tokio::select! {
                        () = &mut passed => break,
                        next = from_client.next() => match next {
                            Some(Ok(message)) if !message.is_close() => held.push(message),
                            _ => {
                                backend.events.log(format_args!(
                                    "socket ended with {} delayed message(s), dropped",
                                    held.len()
                                ));
                                break 'socket;
                            }
                        },
                    }
                }
            }
            for message in held {
                // An aborted task runs on until it next waits: it passes
                // nothing on meanwhile.
                if unreachable.load(std::sync::atomic::Ordering::SeqCst) {
                    break 'socket;
                }
                if to_core.send(message).await.is_err() {
                    break 'socket;
                }
            }
        }
        let _ = to_core.close().await;
    };
    let down = async {
        while let Some(Ok(message)) = from_core.next().await {
            if to_client.send(message).await.is_err() {
                break;
            }
        }
        let _ = to_client.close().await;
    };
    tokio::select! {
        () = up => backend.events.log("socket ended by the client"),
        () = down => backend.events.log("socket ended by the core"),
    }
}

/// `admitPrelude`: a device's own proof, or a session its bearer vouches
/// for, rewritten with the backend's secret and the bundle it serves.
async fn admit(
    backend: &Backend,
    prelude: &[u8],
    authorization: Option<&str>,
) -> Option<(Vec<u8>, String)> {
    let mut prelude: Value = serde_json::from_slice(prelude).ok()?;
    let auth = prelude.get_mut("auth")?.as_object_mut()?;
    if trusted_machine(authorization) {
        // A trusted backend client states a stand-in secret (and maybe a
        // user's session), never a token or the admin secret of its own.
        for credential in ["jwt_token", "admin_secret"] {
            if !auth.get(credential).unwrap_or(&Value::Null).is_null() {
                return None;
            }
        }
        auth.get("backend_secret")?.as_str()?;
        auth.insert(
            "backend_secret".into(),
            backend.backend_secret.clone().into(),
        );
        prelude["bundle"] = backend.bundle.clone().into();
        return Some((serde_json::to_vec(&prelude).ok()?, "trusted".to_owned()));
    }
    for credential in ["backend_secret", "admin_secret"] {
        if !auth.get(credential).unwrap_or(&Value::Null).is_null() {
            return None;
        }
    }
    let token = auth.get("jwt_token").cloned().unwrap_or(Value::Null);
    let who = if let Some(token) = token.as_str() {
        // A guest: alone, and its own token says who it is.
        if !auth
            .get("backend_session")
            .unwrap_or(&Value::Null)
            .is_null()
        {
            return None;
        }
        auth.insert(
            "backend_secret".into(),
            backend.backend_secret.clone().into(),
        );
        format!("device:{}", token.len())
    } else {
        let stated = auth.get("backend_session")?.get("user_id")?.as_str()?;
        let user = authenticate(authorization)?;
        if user != stated {
            return None;
        }
        let account = account_of(backend, &user).await;
        let session = json!({
            "account_id": account,
            "issuer": BACKEND_ISSUER,
            "user_id": user,
            "claims": {},
        });
        auth.insert(
            "backend_secret".into(),
            backend.backend_secret.clone().into(),
        );
        auth.insert("backend_session".into(), session);
        format!("user:{user}")
    };
    prelude["bundle"] = backend.bundle.clone().into();
    Some((serde_json::to_vec(&prelude).ok()?, who))
}
