//! The forwarder a handed-over core runs (`jazz_server::forward`), against a
//! stand-in for Vercel's Sandbox API and a stand-in for the live core.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use axum::Router;
use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::extract::{Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use jazz_server::forward::{ForwardConfig, Moved, read_moved, router};

const SUBJECT: &str = "owner:team:project:app:environment:production";

fn token(subject: &str) -> String {
    let part = |v: serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v.to_string())
    };
    format!(
        "{}.{}.sig",
        part(serde_json::json!({ "alg": "RS256" })),
        part(
            serde_json::json!({ "sub": subject, "owner_id": "team_1", "project_id": "prj_1", "exp": 9_999_999_999u64 })
        )
    )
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
        let request = Request::from_parts(parts, body);
        if !live.up.load(Ordering::SeqCst) {
            return (
                StatusCode::BAD_GATEWAY,
                [("x-vercel-error", "SANDBOX_NOT_LISTENING")],
                "",
            )
                .into_response();
        }
        live.requests.fetch_add(1, Ordering::SeqCst);
        let credential = request
            .headers()
            .get("x-jazz-backend-credential")
            .map(|v| v.to_str().unwrap().to_owned())
            .unwrap_or_default();
        if let Some(ws) = ws {
            return ws.on_upgrade(|mut socket| async move {
                while let Some(Ok(message)) = socket.next().await {
                    if let Message::Binary(bytes) = message {
                        let mut echoed = b"echo:".to_vec();
                        echoed.extend_from_slice(&bytes);
                        if socket.send(Message::Binary(echoed.into())).await.is_err() {
                            break;
                        }
                    }
                }
            });
        }
        let path = request.uri().path().to_owned();
        let body = axum::body::to_bytes(request.into_body(), 1 << 20)
            .await
            .unwrap();
        (
            StatusCode::CREATED,
            [(
                "x-seen-credential",
                if credential.is_empty() { "no" } else { "yes" },
            )],
            format!("{path}:{}", String::from_utf8_lossy(&body)),
        )
            .into_response()
    }
    serve(Router::new().fallback(any_path).with_state(live)).await
}

#[derive(Default)]
struct Api {
    live_url: std::sync::Mutex<String>,
    resumes: AtomicUsize,
    starts: AtomicUsize,
    extends: AtomicUsize,
    /// When the live session ends, relative to now (ms).
    ends_in_ms: std::sync::atomic::AtomicU64,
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
            return axum::Json(serde_json::json!({ "sandbox": { "name": "base", "tags": { "jazz-live": "base-g1" } } }))
                .into_response();
        }
        if query.get("resume").map(String::as_str) == Some("true") {
            api.resumes.fetch_add(1, Ordering::SeqCst);
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        axum::Json(serde_json::json!({
            "sandbox": { "name": name },
            "session": { "id": "s1", "startedAt": now, "timeout": api.ends_in_ms.load(Ordering::SeqCst) },
            "routes": [{ "port": 1625, "subdomain": "x", "url": api.live_url.lock().unwrap().clone() }],
        }))
        .into_response()
    }
    async fn command(State(api): State<Arc<Api>>, body: String) -> Response {
        api.calls.fetch_add(1, Ordering::SeqCst);
        assert!(body.contains("/data/start.sh"), "{body}");
        api.starts.fetch_add(1, Ordering::SeqCst);
        api.live.up.store(true, Ordering::SeqCst);
        axum::Json(serde_json::json!({ "command": { "id": "c1" } })).into_response()
    }
    async fn extend(State(api): State<Arc<Api>>) -> Response {
        api.calls.fetch_add(1, Ordering::SeqCst);
        api.extends.fetch_add(1, Ordering::SeqCst);
        axum::Json(serde_json::json!({ "session": {} })).into_response()
    }
    serve(
        Router::new()
            .route("/v2/sandboxes/{name}", get(sandbox))
            .route("/v2/sandboxes/sessions/s1/cmd", post(command))
            .route("/v2/sandboxes/sessions/s1/extend-timeout", post(extend))
            .with_state(api),
    )
    .await
}

async fn serve(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{address}")
}

struct Setup {
    forwarder: String,
    api: Arc<Api>,
    live: Arc<Live>,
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
    api.ends_in_ms.store(ends_in_ms, Ordering::SeqCst);
    let api_url = vercel_api(api.clone()).await;
    let config = ForwardConfig {
        base: "base".into(),
        trusted_subject: Some(SUBJECT.into()),
        api: api_url,
    };
    let forwarder = serve(router(config)).await;
    Setup {
        forwarder,
        api,
        live,
    }
}

#[tokio::test]
async fn forwards_requests_to_the_core_the_base_names_live() {
    let s = setup(true, 3_600_000).await;
    let response = reqwest::Client::new()
        .post(format!("{}/apps/a/sync?x=1", s.forwarder))
        .header("x-jazz-backend-credential", token(SUBJECT))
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
async fn answers_health_itself() {
    let s = setup(false, 3_600_000).await;
    let response = reqwest::get(format!("{}/health", s.forwarder))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(s.api.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn refuses_another_workload_before_calling_vercel() {
    let s = setup(true, 3_600_000).await;
    let response = reqwest::Client::new()
        .get(format!("{}/apps/a", s.forwarder))
        .header(
            "x-jazz-backend-credential",
            token("owner:team:project:app:environment:preview"),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);
    let anonymous = reqwest::get(format!("{}/apps/a", s.forwarder))
        .await
        .unwrap();
    assert_eq!(anonymous.status(), 401);
    assert_eq!(s.api.calls.load(Ordering::SeqCst), 0);
    assert_eq!(s.live.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn wakes_a_live_core_that_stopped_then_forwards() {
    let s = setup(false, 3_600_000).await;
    let response = reqwest::Client::new()
        .put(format!("{}/apps/a/write", s.forwarder))
        .header("x-jazz-backend-credential", token(SUBJECT))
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
async fn keeps_the_live_session_awake_while_traffic_flows() {
    // Two minutes left: under the forwarder's margin.
    let s = setup(true, 120_000).await;
    let response = reqwest::Client::new()
        .get(format!("{}/apps/a", s.forwarder))
        .header("x-jazz-backend-credential", token(SUBJECT))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 201);
    assert_eq!(s.api.extends.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn forwards_websockets_and_wakes_for_them() {
    let s = setup(false, 3_600_000).await;
    let mut request =
        tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(format!(
            "{}/apps/a/ws",
            s.forwarder.replacen("http", "ws", 1)
        ))
        .unwrap();
    request.headers_mut().insert(
        "x-jazz-backend-credential",
        jazz_server::forward::header_value(&token(SUBJECT)),
    );
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();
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
