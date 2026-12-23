//! The forwarder a handed-over core runs (`jazz_server::forward`), against a
//! stand-in for Vercel's Sandbox API, one for the live core, and one for the
//! workload's OIDC issuer.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use axum::extract::ws::{CloseFrame, Message, WebSocketUpgrade};
use axum::extract::{Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use jazz_server::forward::{ForwardConfig, Moved, read_moved, router};
use jazz_server::middleware::workload::TrustedWorkload;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde_json::json;

const SUBJECT: &str = "owner:team:project:app:environment:production";
const AUDIENCE: &str = "https://vercel.com/team";
const SIGNING_KEY: &str = "synthetic-forwarder-signing-key-0123456789";

async fn serve(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{address}")
}

/// The workload's OIDC issuer: discovery and one HS256 key.
async fn issuer() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (iss, jwks) = (base.clone(), format!("{base}/jwks"));
    let router = Router::new()
        .route(
            "/.well-known/openid-configuration",
            get(move || {
                let (iss, jwks) = (iss.clone(), jwks.clone());
                async move { Json(json!({ "issuer": iss, "jwks_uri": jwks })) }
            }),
        )
        .route(
            "/jwks",
            get(|| async {
                let k = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(SIGNING_KEY);
                Json(json!({ "keys": [{ "kty": "oct", "kid": "w1", "alg": "HS256", "k": k }] }))
            }),
        );
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    base
}

fn token(issuer: &str, subject: &str, key: &str) -> String {
    let mut header = Header::new(Algorithm::HS256);
    header.kid = Some("w1".into());
    let exp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 600;
    let claims = json!({
        "iss": issuer, "aud": AUDIENCE, "sub": subject, "exp": exp,
        "owner_id": "team_1", "project_id": "prj_1",
    });
    encode(&header, &claims, &EncodingKey::from_secret(key.as_bytes())).unwrap()
}

#[derive(Default)]
struct Live {
    up: AtomicBool,
    requests: AtomicUsize,
}

/// The live core: answers while up, else as Vercel's router does.
async fn live_core(live: Arc<Live>) -> String {
    async fn any_path(State(live): State<Arc<Live>>, request: Request) -> Response {
        let (mut parts, body) = request.into_parts();
        let ws = if parts.headers.contains_key("upgrade") {
            <WebSocketUpgrade as axum::extract::FromRequestParts<()>>::from_request_parts(
                &mut parts,
                &(),
            )
            .await
            .ok()
        } else {
            None
        };
        if !live.up.load(Ordering::SeqCst) {
            return (
                StatusCode::BAD_GATEWAY,
                [("x-vercel-error", "SANDBOX_NOT_LISTENING")],
                "",
            )
                .into_response();
        }
        live.requests.fetch_add(1, Ordering::SeqCst);
        let credential = parts.headers.contains_key("x-jazz-backend-credential");
        if let Some(ws) = ws {
            return ws.on_upgrade(|mut socket| async move {
                while let Some(Ok(message)) = socket.next().await {
                    if let Message::Binary(bytes) = message {
                        if bytes.as_ref() == b"bye" {
                            // A core that restarts closes with 1012.
                            let _ = socket
                                .send(Message::Close(Some(CloseFrame {
                                    code: 1012,
                                    reason: "restarting".into(),
                                })))
                                .await;
                            break;
                        }
                        let mut echoed = b"echo:".to_vec();
                        echoed.extend_from_slice(&bytes);
                        if socket.send(Message::Binary(echoed.into())).await.is_err() {
                            break;
                        }
                    }
                }
            });
        }
        let path = parts.uri.path().to_owned();
        let body = axum::body::to_bytes(body, 1 << 20).await.unwrap();
        (
            StatusCode::CREATED,
            [("x-seen-credential", if credential { "yes" } else { "no" })],
            format!("{path}:{}", String::from_utf8_lossy(&body)),
        )
            .into_response()
    }
    serve(Router::new().fallback(any_path).with_state(live)).await
}

#[derive(Default)]
struct Api {
    live_url: std::sync::Mutex<String>,
    /// What the base's `jazz-live` tag says.
    live_name: std::sync::Mutex<String>,
    base_lookups: AtomicUsize,
    resumes: AtomicUsize,
    starts: AtomicUsize,
    extends: AtomicUsize,
    /// When the live session ends, relative to now (ms).
    ends_in_ms: std::sync::atomic::AtomicU64,
    /// The API refuses every call (with a body the caller must never see).
    refuse: AtomicBool,
    /// Starting base-g1's core does nothing (a fenced source refuses it).
    g1_refuses_starts: AtomicBool,
    /// A second live core, base-g2 (session s2), once a handover moves there.
    g2: std::sync::Mutex<Option<(String, Arc<Live>)>>,
    live: Arc<Live>,
    calls: AtomicUsize,
}

async fn vercel_api(api: Arc<Api>) -> String {
    async fn sandbox(
        State(api): State<Arc<Api>>,
        axum::extract::Path(name): axum::extract::Path<String>,
        Query(query): Query<std::collections::HashMap<String, String>>,
        headers: HeaderMap,
    ) -> Response {
        api.calls.fetch_add(1, Ordering::SeqCst);
        if api.refuse.load(Ordering::SeqCst) {
            return (StatusCode::FORBIDDEN, "secret internal detail").into_response();
        }
        assert!(
            headers
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("Bearer ")
        );
        assert_eq!(query.get("teamId").map(String::as_str), Some("team_1"));
        assert_eq!(query.get("projectId").map(String::as_str), Some("prj_1"));
        if name == "base" {
            api.base_lookups.fetch_add(1, Ordering::SeqCst);
            // Slow enough that concurrent requests queue behind it.
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            let live = api.live_name.lock().unwrap().clone();
            return Json(json!({ "sandbox": { "name": "base", "tags": { "jazz-live": live } } }))
                .into_response();
        }
        if query.get("resume").map(String::as_str) == Some("true") {
            api.resumes.fetch_add(1, Ordering::SeqCst);
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let (session, url) = if name == "base-g2" {
            ("s2", api.g2.lock().unwrap().as_ref().unwrap().0.clone())
        } else {
            ("s1", api.live_url.lock().unwrap().clone())
        };
        Json(json!({
            "sandbox": { "name": name },
            "session": { "id": session, "startedAt": now, "timeout": api.ends_in_ms.load(Ordering::SeqCst) },
            "routes": [{ "port": 1625, "subdomain": "x", "url": url }],
        }))
        .into_response()
    }
    async fn command(
        State(api): State<Arc<Api>>,
        axum::extract::Path(session): axum::extract::Path<String>,
        body: String,
    ) -> Response {
        api.calls.fetch_add(1, Ordering::SeqCst);
        assert!(body.contains("/data/start.sh"), "{body}");
        api.starts.fetch_add(1, Ordering::SeqCst);
        if session == "s2" {
            api.g2
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .1
                .up
                .store(true, Ordering::SeqCst);
        } else if !api.g1_refuses_starts.load(Ordering::SeqCst) {
            api.live.up.store(true, Ordering::SeqCst);
        }
        Json(json!({ "command": { "id": "c1" } })).into_response()
    }
    async fn extend(State(api): State<Arc<Api>>) -> Response {
        api.calls.fetch_add(1, Ordering::SeqCst);
        api.extends.fetch_add(1, Ordering::SeqCst);
        Json(json!({ "session": {} })).into_response()
    }
    serve(
        Router::new()
            .route("/v2/sandboxes/{name}", get(sandbox))
            .route("/v2/sandboxes/sessions/{session}/cmd", post(command))
            .route("/v2/sandboxes/sessions/s1/extend-timeout", post(extend))
            .with_state(api),
    )
    .await
}

struct Setup {
    forwarder: String,
    api: Arc<Api>,
    live: Arc<Live>,
    issuer: String,
}

impl Setup {
    fn token(&self) -> String {
        token(&self.issuer, SUBJECT, SIGNING_KEY)
    }
}

async fn setup(live_up: bool, ends_in_ms: u64) -> Setup {
    let live = Arc::new(Live::default());
    live.up.store(live_up, Ordering::SeqCst);
    let live_url = live_core(live.clone()).await;
    let api = Arc::new(Api {
        live: live.clone(),
        ..Default::default()
    });
    *api.live_url.lock().unwrap() = live_url;
    *api.live_name.lock().unwrap() = "base-g1".into();
    api.ends_in_ms.store(ends_in_ms, Ordering::SeqCst);
    let api_url = vercel_api(api.clone()).await;
    let issuer = issuer().await;
    let config = ForwardConfig {
        base: "base".into(),
        trusted: Some(TrustedWorkload {
            issuer: issuer.clone(),
            audience: AUDIENCE.into(),
            subject: SUBJECT.into(),
        }),
        api: api_url,
    };
    let forwarder = serve(router(config)).await;
    Setup {
        forwarder,
        api,
        live,
        issuer,
    }
}

async fn get_with(s: &Setup, token: &str) -> reqwest::Response {
    jazz_server::http_client()
        .get(format!("{}/apps/a", s.forwarder))
        .header("x-jazz-backend-credential", token)
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn forwards_requests_to_the_core_the_base_names_live() {
    let s = setup(true, 3_600_000).await;
    let response = jazz_server::http_client()
        .post(format!("{}/apps/a/sync?x=1", s.forwarder))
        .header("x-jazz-backend-credential", s.token())
        .body("hello")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    assert_eq!(response.headers()["x-seen-credential"], "yes");
    assert_eq!(response.text().await.unwrap(), "/apps/a/sync:hello");
    // A live core that answers is neither resumed nor started, nor extended
    // while its session has long to go.
    assert_eq!(s.api.resumes.load(Ordering::SeqCst), 0);
    assert_eq!(s.api.starts.load(Ordering::SeqCst), 0);
    assert_eq!(s.api.extends.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn answers_health_itself_and_says_it_forwards() {
    let s = setup(false, 3_600_000).await;
    let response = jazz_server::http_client()
        .get(format!("{}/health", s.forwarder))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    // Newer backends look the live core up instead of coming through here.
    assert_eq!(response.headers()["x-jazz-forwarding"], "1");
    assert_eq!(s.api.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn refuses_any_token_but_the_trusted_workloads_before_calling_vercel() {
    let s = setup(true, 3_600_000).await;
    // Another environment's workload, correctly signed.
    let other = token(
        &s.issuer,
        "owner:team:project:app:environment:preview",
        SIGNING_KEY,
    );
    assert_eq!(get_with(&s, &other).await.status(), 401);
    // The trusted workload's subject, but forged: signed with another key.
    let forged = token(&s.issuer, SUBJECT, "not-the-issuers-key-0123456789abcdef");
    assert_eq!(get_with(&s, &forged).await.status(), 401);
    // Unsigned, or none at all.
    let part = |v: serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v.to_string())
    };
    let unsigned = format!(
        "{}.{}.",
        part(json!({ "alg": "none" })),
        part(
            json!({ "sub": SUBJECT, "owner_id": "team_1", "project_id": "prj_1", "exp": 9_999_999_999u64 })
        )
    );
    assert_eq!(get_with(&s, &unsigned).await.status(), 401);
    let anonymous = jazz_server::http_client()
        .get(format!("{}/apps/a", s.forwarder))
        .send()
        .await
        .unwrap();
    assert_eq!(anonymous.status(), 401);
    assert_eq!(s.api.calls.load(Ordering::SeqCst), 0);
    assert_eq!(s.live.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn wakes_a_live_core_that_stopped_then_forwards() {
    let s = setup(false, 3_600_000).await;
    let response = jazz_server::http_client()
        .put(format!("{}/apps/a/write", s.forwarder))
        .header("x-jazz-backend-credential", s.token())
        .body("w1")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    assert_eq!(response.text().await.unwrap(), "/apps/a/write:w1");
    assert_eq!(s.api.resumes.load(Ordering::SeqCst), 1);
    assert_eq!(s.api.starts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn follows_a_handover_while_waking_a_core_that_never_starts() {
    // The live core is a source being fenced: its start is refused. Its
    // handover commits 1.5 s later, to base-g2.
    let s = setup(false, 3_600_000).await;
    s.api.g1_refuses_starts.store(true, Ordering::SeqCst);
    let g2 = Arc::new(Live::default());
    g2.up.store(true, Ordering::SeqCst);
    *s.api.g2.lock().unwrap() = Some((live_core(g2.clone()).await, g2.clone()));
    let api = s.api.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
        *api.live_name.lock().unwrap() = "base-g2".into();
    });
    let t0 = std::time::Instant::now();
    let response = get_with(&s, &s.token()).await;
    assert_eq!(response.status(), 201);
    // Served by base-g2 (its health was checked too); base-g1 never answered.
    assert!(g2.requests.load(Ordering::SeqCst) >= 1);
    assert_eq!(s.live.requests.load(Ordering::SeqCst), 0);
    // About a second after the commit, not the wake's 60 s deadline.
    assert!(
        t0.elapsed() < std::time::Duration::from_secs(5),
        "{:?}",
        t0.elapsed()
    );
}

#[tokio::test]
async fn never_forwards_to_itself() {
    let s = setup(true, 3_600_000).await;
    *s.api.live_name.lock().unwrap() = "base".into();
    let response = get_with(&s, &s.token()).await;
    assert_eq!(response.status(), 502);
    assert_eq!(s.live.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn refuses_a_live_tag_that_isnt_a_sandbox_name() {
    let s = setup(true, 3_600_000).await;
    *s.api.live_name.lock().unwrap() = "../../v2/teams".into();
    assert_eq!(get_with(&s, &s.token()).await.status(), 502);
    assert_eq!(s.live.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn never_passes_vercels_errors_to_the_caller() {
    let s = setup(true, 3_600_000).await;
    s.api.refuse.store(true, Ordering::SeqCst);
    let response = get_with(&s, &s.token()).await;
    assert_eq!(response.status(), 502);
    let body = response.text().await.unwrap();
    assert!(!body.contains("secret internal detail"), "{body}");
}

#[tokio::test]
async fn looks_the_live_core_up_once_for_requests_that_arrive_together() {
    let s = setup(true, 3_600_000).await;
    let token = s.token();
    let requests = (0..10).map(|_| get_with(&s, &token));
    for response in futures_util::future::join_all(requests).await {
        assert_eq!(response.status(), 201);
    }
    assert_eq!(s.api.base_lookups.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn keeps_the_live_session_awake_while_traffic_flows() {
    // Two minutes left: under the forwarder's margin.
    let s = setup(true, 120_000).await;
    assert_eq!(get_with(&s, &s.token()).await.status(), 201);
    assert_eq!(s.api.extends.load(Ordering::SeqCst), 1);
}

async fn socket(
    s: &Setup,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let mut request =
        tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(format!(
            "{}/apps/a/ws",
            s.forwarder.replacen("http", "ws", 1)
        ))
        .unwrap();
    request.headers_mut().insert(
        "x-jazz-backend-credential",
        jazz_server::forward::header_value(&s.token()),
    );
    tokio_tungstenite::connect_async(request).await.unwrap().0
}

#[tokio::test]
async fn forwards_websockets_and_wakes_for_them() {
    let s = setup(false, 3_600_000).await;
    let mut socket = socket(&s).await;
    socket
        .send(tokio_tungstenite::tungstenite::Message::binary(
            b"ping".to_vec(),
        ))
        .await
        .unwrap();
    let reply = socket.next().await.unwrap().unwrap();
    assert_eq!(reply.into_data().as_ref(), b"echo:ping");
    assert_eq!(s.api.starts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn passes_the_live_cores_close_code_on() {
    let s = setup(true, 3_600_000).await;
    let mut socket = socket(&s).await;
    socket
        .send(tokio_tungstenite::tungstenite::Message::binary(
            b"bye".to_vec(),
        ))
        .await
        .unwrap();
    match socket.next().await.unwrap().unwrap() {
        tokio_tungstenite::tungstenite::Message::Close(Some(frame)) => {
            assert_eq!(u16::from(frame.code), 1012);
            assert_eq!(frame.reason.as_str(), "restarting");
        }
        other => panic!("expected a close frame, got {other:?}"),
    }
}

#[test]
fn reads_the_moved_file_of_a_handed_over_store() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    assert!(read_moved(&store).unwrap().is_none());
    std::fs::write(
        dir.path().join("moved"),
        "{\"format\":1,\"successor\":\"base-g1\",\"base\":\"base\"}\n",
    )
    .unwrap();
    let moved: Moved = read_moved(&store).unwrap().unwrap();
    assert_eq!(moved.successor, "base-g1");
    assert_eq!(moved.base.as_deref(), Some("base"));
    // Another format, or garbage, is refused: the store is never opened.
    std::fs::write(
        dir.path().join("moved"),
        "{\"format\":2,\"successor\":\"x\"}",
    )
    .unwrap();
    assert!(read_moved(&store).unwrap_err().contains("format 2"));
    std::fs::write(dir.path().join("moved"), "jazz-prj-x-g1").unwrap();
    assert!(read_moved(&store).is_err());
    // An empty one too: it fails closed.
    std::fs::write(dir.path().join("moved"), "  \n").unwrap();
    assert!(read_moved(&store).unwrap_err().contains("is empty"));
}
