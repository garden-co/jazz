//! A browser's device account on an app that encrypts, behind a Rust
//! backend's Jazz endpoint ([`jazz_app_support::Endpoint`]).
//!
//! A browser signs its device-account proof for the endpoint's URL, not the
//! app id, and founds its account under the app id its backend names
//! (`GET <base>/apps/<id>/accounts/founding`), stated beside its token as
//! `auth.local_first_founding`. The endpoint checks it and vouches for both
//! to the core (`local_first_audience`, `local_first_founding`). An app that
//! encrypts refuses an account founded under the endpoint, and keys are
//! shared within the app id's domain: so the browser is admitted, and a
//! Node client (whose proof is for the app id) reads what it encrypted, only
//! when the endpoint does that.
//!
//! The browser here is the Rust client with its socket's prelude rewritten
//! on the way in, as a browser sends it: the proof re-signed for the
//! endpoint URL with the same key, and the founding stated beside it.
#![cfg(feature = "e2ee-client")]

#[allow(dead_code)]
#[path = "bindings/encrypted.rs"]
mod bindings;

use std::collections::HashMap;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use jazz_app_support::endpoint::{Answer, Closed, Endpoint, Request};
use jazz_app_support::jazz::query::Query;
use jazz_app_support::jazz::tools::{ObjectId, ReadTier, Value};
use jazz_app_support::{AppFiles, AppId, Auth, Backend, Config, DeviceKey, EncryptionConfig, Jazz};
use jazz_e2ee_client::MemoryStore;
use jazz_server::JazzServer;
use serde_json::json;
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request as Upgrade, Response as Upgraded};

const DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/encrypted");

/// How the test host passes a browser's prelude on to the endpoint.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Browser {
    /// Not a browser: the client's prelude as it sent it (a Node or native
    /// client, whose proof is for the app id).
    No,
    /// A browser that learned the app id: its proof for the endpoint URL,
    /// and `auth.local_first_founding` naming the app id.
    FoundedUnderAppId,
    /// An older browser bundle: its proof for the endpoint URL, no founding.
    FoundedUnderEndpoint,
}

struct App {
    app_id: AppId,
    server: JazzServer,
    backend: Jazz,
    endpoint: Endpoint,
    /// The endpoint's URL: what a browser signs its proof for.
    url: String,
    /// How each socket the host served ended.
    closed: Arc<Mutex<Vec<Closed>>>,
    host: tokio::task::JoinHandle<()>,
}

impl App {
    async fn start() -> Self {
        let app_id = AppId::random();
        let server = JazzServer::builder()
            .with_app_id(app_id)
            .start()
            .await
            .expect("start a Jazz server");
        let backend = Jazz::open(
            AppFiles::read(DIR).unwrap(),
            Config::new(app_id)
                .server(server.base_url())
                .backend(Backend::new(
                    server.backend_secret(),
                    server.admin_secret(),
                    "service",
                )),
        )
        .await
        .expect("an encrypted app opens as a backend, which holds no keys");
        // Device accounts are let in, as `acceptDeviceAccounts`.
        let endpoint = Endpoint::new(&backend, |_: Request| async {
            Ok(Some(Answer::DeviceAccount))
        })
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/jazz", listener.local_addr().unwrap());
        let closed = Arc::new(Mutex::new(Vec::new()));
        let host = tokio::spawn(host(
            listener,
            endpoint.clone(),
            app_id,
            url.clone(),
            closed.clone(),
        ));
        Self {
            app_id,
            server,
            backend,
            endpoint,
            url,
            closed,
            host,
        }
    }

    /// A device of the account `key` is, with a private store of its own,
    /// connecting as `browser` says.
    fn device_config(&self, key: &DeviceKey, browser: Browser) -> Config {
        connects_as(key, browser);
        Config::new(self.app_id)
            .server(&self.url)
            .user(Auth::Device(key.clone()))
            .encryption(EncryptionConfig::store(|| Rc::new(MemoryStore::new())))
    }

    async fn device(&self, key: &DeviceKey, browser: Browser) -> Jazz {
        Jazz::open(client_files(), self.device_config(key, browser))
            .await
            .expect("open as a device with a private store")
    }

    async fn stop(self) {
        self.host.abort();
        self.endpoint.shutdown().await.unwrap();
        self.backend.shutdown().await.unwrap();
        self.server.shutdown().await;
    }
}

fn client_files() -> AppFiles {
    AppFiles::new(std::fs::read(format!("{DIR}/jazz.app.json")).unwrap(), None)
}

/// The seed a device key is the account of.
fn seed_of(key: &DeviceKey) -> [u8; 32] {
    use base64::Engine as _;
    let text = key.to_string();
    let encoded = text
        .strip_prefix("jazz-auth-v1:")
        .unwrap()
        .trim_end_matches('=');
    base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(encoded)
        .unwrap()
        .try_into()
        .unwrap()
}

/// The prelude a browser with `seed` sends: the Rust client's, with its
/// proof re-signed for the endpoint URL and, for a browser that learned the
/// app id, the founding stated beside it.
fn as_browser(
    prelude: Vec<u8>,
    browser: Browser,
    seed: &[u8; 32],
    url: &str,
    app: AppId,
) -> Vec<u8> {
    if browser == Browser::No {
        return prelude;
    }
    let mut prelude: serde_json::Value = serde_json::from_slice(&prelude).unwrap();
    let token = jazz_app_support::jazz::tools::identity::mint_jazz_self_signed_token(
        seed,
        "urn:jazz:local-first",
        url,
        3600,
    )
    .unwrap();
    let auth = prelude["auth"].as_object_mut().expect("a device's auth");
    assert!(auth.get("jwt_token").is_some_and(|token| token.is_string()));
    auth.insert("jwt_token".into(), json!(token));
    match browser {
        Browser::FoundedUnderAppId => {
            auth.insert("local_first_founding".into(), json!(app.to_string()));
        }
        // An older browser's account is the one founded under its endpoint:
        // its peer identity names that account.
        Browser::FoundedUnderEndpoint => {
            let (_, issuer, subject): (String, String, String) =
                serde_json::from_str(prelude["peer_identity"].as_str().unwrap()).unwrap();
            let account = jazz_app_support::jazz::account_registry::device_account_id(
                *AppId::from_text(url).uuid(),
                &subject,
            );
            prelude["peer_identity"] =
                json!(serde_json::to_string(&(account.0.to_string(), issuer, subject)).unwrap());
        }
        Browser::No => {}
    }
    if prelude
        .get("jwt_token")
        .is_some_and(|token| !token.is_null())
    {
        prelude["jwt_token"] = json!(token);
    }
    serde_json::to_vec(&prelude).unwrap()
}

/// How each device key's sockets reach the endpoint, by its subject, with
/// its seed: the host re-signs a browser's proof with the device's own key.
type Devices = Mutex<HashMap<String, ([u8; 32], Browser)>>;

fn devices() -> &'static Devices {
    static DEVICES: std::sync::OnceLock<Devices> = std::sync::OnceLock::new();
    DEVICES.get_or_init(Devices::default)
}

/// What the endpoint sent each device's sockets, by its subject.
fn relayed() -> &'static Mutex<HashMap<String, Vec<Vec<u8>>>> {
    static RELAYED: std::sync::OnceLock<Mutex<HashMap<String, Vec<Vec<u8>>>>> =
        std::sync::OnceLock::new();
    RELAYED.get_or_init(Default::default)
}

/// Whether the endpoint sent `key`'s sockets a message containing `text`.
fn was_sent(key: &DeviceKey, text: &str) -> bool {
    relayed()
        .lock()
        .unwrap()
        .get(&key.user_id())
        .into_iter()
        .flatten()
        .any(|message| message.windows(text.len()).any(|w| w == text.as_bytes()))
}

fn connects_as(key: &DeviceKey, browser: Browser) {
    devices()
        .lock()
        .unwrap()
        .insert(key.user_id(), (seed_of(key), browser));
}

/// A host's HTTP server, sockets only: upgraded sockets go to
/// `Endpoint::serve_socket`, their prelude rewritten as the device's
/// browser sends it.
async fn host(
    listener: TcpListener,
    endpoint: Endpoint,
    app: AppId,
    url: String,
    closed: Arc<Mutex<Vec<Closed>>>,
) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        tokio::spawn(serve(
            stream,
            endpoint.clone(),
            app,
            url.clone(),
            closed.clone(),
        ));
    }
}

// The upgrade callback's error is tungstenite's own (large) response type.
#[allow(clippy::result_large_err)]
async fn serve(
    stream: TcpStream,
    endpoint: Endpoint,
    app: AppId,
    url: String,
    closed: Arc<Mutex<Vec<Closed>>>,
) {
    let seen = Arc::new(Mutex::new(None::<Request>));
    let upgrade = seen.clone();
    let Ok(socket) = tokio_tungstenite::accept_hdr_async(
        stream,
        move |request: &Upgrade, response: Upgraded| {
            *upgrade.lock().unwrap() = Some(Request {
                method: request.method().to_string(),
                path: request.uri().to_string(),
                headers: request
                    .headers()
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or_default().to_owned()))
                    .collect(),
                body: Vec::new(),
            });
            Ok(response)
        },
    )
    .await
    else {
        return;
    };
    let request = seen.lock().unwrap().take().unwrap();
    let (mut sink, stream) = socket.split();
    let mut first = true;
    // Whose socket this is, once its prelude names them.
    let whose = Arc::new(Mutex::new(String::new()));
    let named = whose.clone();
    let incoming = Box::pin(
        stream
            .take_while(|message| std::future::ready(matches!(message, Ok(m) if !m.is_close())))
            .filter_map(|message| {
                std::future::ready(match message {
                    Ok(Message::Binary(data)) => Some(data.to_vec()),
                    Ok(Message::Text(text)) => Some(text.as_bytes().to_vec()),
                    _ => None,
                })
            })
            .map(move |data| {
                if !std::mem::take(&mut first) {
                    return data;
                }
                let prelude: serde_json::Value =
                    serde_json::from_slice(&data).expect("a JSON prelude");
                let subject = prelude["peer_identity"]
                    .as_str()
                    .and_then(|peer| serde_json::from_str::<(String, String, String)>(peer).ok())
                    .map(|(_, _, subject)| subject)
                    .unwrap_or_default();
                *named.lock().unwrap() = subject.clone();
                let device = devices().lock().unwrap().get(&subject).copied();
                match device {
                    Some((seed, browser)) => as_browser(data, browser, &seed, &url, app),
                    None => panic!("a device the test didn't name: {prelude}"),
                }
            }),
    );
    let (to_client, mut from_relay) = tokio::sync::mpsc::channel::<Vec<u8>>(64);
    let outgoing = Box::pin(futures::sink::unfold(
        to_client,
        |sender, data: Vec<u8>| async move { sender.send(data).await.map(|()| sender) },
    ));
    let relay = endpoint.serve_socket(request, incoming, outgoing);
    let forward = async {
        while let Some(data) = from_relay.recv().await {
            let subject = whose.lock().unwrap().clone();
            relayed()
                .lock()
                .unwrap()
                .entry(subject)
                .or_default()
                .push(data.clone());
            if sink.send(Message::Binary(data.into())).await.is_err() {
                break;
            }
        }
    };
    let (ended, ()) = futures::future::join(relay, forward).await;
    closed.lock().unwrap().push(ended.clone());
    let _ = sink
        .send(Message::Close(Some(
            tokio_tungstenite::tungstenite::protocol::CloseFrame {
                code: ended.code.into(),
                reason: ended.reason.into(),
            },
        )))
        .await;
    let _ = sink.close().await;
}

async fn ready(jazz: &Jazz) -> String {
    jazz.encryption()
        .ready(Duration::from_secs(30))
        .await
        .unwrap()
}

async fn deliver(jazz: &Jazz) {
    jazz.encryption()
        .call("keysDeliver", json!({}))
        .await
        .unwrap();
}

fn uuid(value: &str) -> Value {
    Value::Uuid(ObjectId::from_uuid(value.parse().unwrap()))
}

/// A project of `owner`'s, with `owner` its first member.
async fn make_project(owner: &Jazz, name: &str) -> String {
    let account = owner.account().expect("a signed-in user").0;
    let name = name.to_owned();
    let id = owner
        .with_client(move |client| async move {
            let tx = client.begin_transaction()?;
            let (id, _, _) = tx.insert(
                "projects",
                HashMap::from([
                    ("name".to_owned(), Value::Text(name)),
                    (
                        "ownerId".to_owned(),
                        Value::Uuid(ObjectId::from_uuid(account)),
                    ),
                ]),
            )?;
            let at = client.table_identity("projects").await?;
            tx.insert(
                "__e2ee_members",
                HashMap::from([
                    ("scopeId".to_owned(), Value::Uuid(at)),
                    ("identifier".to_owned(), Value::Uuid(id)),
                    (
                        "accountId".to_owned(),
                        Value::Uuid(ObjectId::from_uuid(account)),
                    ),
                ]),
            )?;
            let written = tx.commit()?;
            client
                .wait_for_transaction(written, jazz_app_support::DurabilityTier::GlobalServer)
                .await?;
            Ok(id)
        })
        .await
        .unwrap();
    id.uuid().to_string()
}

async fn add_member(owner: &Jazz, project: &str, member: &Jazz) {
    use bindings::NewE2eeMember;
    let at = owner
        .encryption()
        .call("spaceRow", json!({ "table": "projects", "id": project }))
        .await
        .unwrap();
    let id =
        |value: &serde_json::Value| ObjectId::from_uuid(value.as_str().unwrap().parse().unwrap());
    owner
        .durable(jazz_app_support::DurabilityTier::GlobalServer)
        .insert(NewE2eeMember::new(
            id(&at["scopeId"]),
            id(&at["identifier"]),
            ObjectId::from_uuid(member.account().unwrap().0),
        ))
        .await
        .expect("a member row");
}

async fn add_task(jazz: &Jazz, project: &str, title: &str) {
    let (project, title) = (project.to_owned(), title.to_owned());
    jazz.with_client(move |client| async move {
        let cells = HashMap::from([
            ("projectId".to_owned(), uuid(&project)),
            ("title".to_owned(), Value::Text(title)),
        ]);
        let (_, _, written) =
            jazz_app_support::with_key_wait(&client, || client.insert("tasks", cells.clone()))
                .await?;
        client
            .wait_for_transaction(
                written.unwrap(),
                jazz_app_support::DurabilityTier::GlobalServer,
            )
            .await?;
        Ok(())
    })
    .await
    .expect("an encrypted write");
}

/// The titles of the tasks `jazz` reads from the server, once there are
/// `count`.
async fn titles(jazz: &Jazz, count: usize) -> Vec<String> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let rows = jazz
                .with_client(|client| async move {
                    Ok(client.query(Query::from("tasks"), ReadTier::Remote).await?)
                })
                .await
                .unwrap_or_default();
            let mut titles: Vec<String> = rows
                .iter()
                .filter_map(|row| {
                    row.fields
                        .iter()
                        .find_map(|field| match (&*field.name, &field.value) {
                            ("title", Value::Text(title)) => Some(title.clone()),
                            _ => None,
                        })
                })
                .collect();
            if titles.len() >= count {
                titles.sort();
                break titles;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the rows reach this device and open")
}

/// The browser's device account is admitted on the encrypting app, under
/// the app id, through the Rust endpoint; a Node client reads what it
/// encrypted, and it reads the Node client's reply: one E2EE domain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_browsers_device_account_on_an_encrypting_app_shares_keys_with_a_node_client() {
    let app = App::start().await;
    let founding = app
        .endpoint
        .handle(Request::new(
            "GET",
            format!("/jazz/apps/{}/accounts/founding", app.app_id),
        ))
        .await;
    assert_eq!(founding.status, 200);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&founding.body).unwrap(),
        json!({ "appId": app.app_id.to_string() }),
        "the browser learns the app id to found under"
    );

    let key = DeviceKey::generate().unwrap();
    let browser = app.device(&key, Browser::FoundedUnderAppId).await;
    let node = app
        .device(&DeviceKey::generate().unwrap(), Browser::No)
        .await;
    assert_eq!(ready(&browser).await, "active", "the browser is admitted");
    assert_eq!(ready(&node).await, "active");

    // Another browser restoring the key asks where its account was founded:
    // a plain-text POST of a proof the key signs for the endpoint, from any
    // origin. The core founded it under the app id.
    let host = app
        .url
        .trim_start_matches("http://")
        .trim_end_matches("/jazz")
        .to_owned();
    let mut lookup = Request::new(
        "POST",
        format!("/jazz/apps/{}/accounts/founding", app.app_id),
    )
    .header("host", &host)
    .header("origin", "https://another-app.example.com")
    .header("content-type", "text/plain;charset=UTF-8");
    lookup.body = jazz_app_support::jazz::tools::identity::mint_jazz_self_signed_token(
        &seed_of(&key),
        "urn:jazz:local-first",
        &app.url,
        60,
    )
    .unwrap()
    .into_bytes();
    let located = app.endpoint.handle(lookup).await;
    assert_eq!(located.status, 200);
    assert!(
        located
            .headers
            .contains(&("access-control-allow-origin".into(), "*".into()))
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&located.body).unwrap(),
        json!({ "appId": app.app_id.to_string(), "founded": "app" }),
        "a restore of the browser's key finds its account under the app id"
    );

    let project = make_project(&browser, "plans").await;
    add_member(&browser, &project, &node).await;
    add_task(&browser, &project, "from the browser").await;
    deliver(&browser).await;
    assert_eq!(titles(&node, 1).await, ["from the browser"]);
    add_task(&node, &project, "from node").await;
    assert_eq!(titles(&browser, 2).await, ["from node", "from the browser"]);
    assert!(
        !app.closed
            .lock()
            .unwrap()
            .iter()
            .any(|closed| closed.code == 1008),
        "no socket was refused: {:?}",
        app.closed.lock().unwrap()
    );

    browser.shutdown().await.unwrap();
    node.shutdown().await.unwrap();
    app.stop().await;
}

/// An older browser bundle states no founding: its account is founded under
/// the endpoint, which an app that encrypts refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_encrypting_app_refuses_a_browser_account_founded_under_the_endpoint() {
    let app = App::start().await;
    let key = DeviceKey::generate().unwrap();
    let config = app.device_config(&key, Browser::FoundedUnderEndpoint);
    let browser = tokio::spawn({
        async move {
            let jazz = Jazz::open(client_files(), config).await?;
            let ready = jazz.encryption().ready(Duration::from_secs(10)).await;
            let _ = jazz.shutdown().await;
            ready
        }
    });
    let ready = tokio::time::timeout(Duration::from_secs(30), browser)
        .await
        .expect("the refused browser gives up")
        .unwrap();
    assert!(
        ready.is_err(),
        "an endpoint-founded account isn't admitted on an encrypting app: {ready:?}"
    );
    // Refused by the core, for its founding (`refuse_foreign_founding`).
    assert!(
        was_sent(
            &key,
            "an app that encrypts columns serves device accounts founded for its own app id only"
        ),
        "the core refuses the account for its founding: {ready:?}"
    );
    app.stop().await;
}
