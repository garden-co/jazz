//! `JazzCore`: a Jazz core served by the host's own HTTP server.
//!
//! The JavaScript handler (`createJazz` in jazz-tools) passes requests to
//! [`JazzCore::handle`] and each socket it upgraded to
//! [`JazzCore::open_socket`]. Nothing listens on a port.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use jazz::tools::AppId;
use jazz_server::{
    AuthConfig, BlobStore, EmbeddedOutgoing, EmbeddedServer, ServerBuilder, StorageBackend,
};
use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi_derive::napi;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct JazzCoreOpenOptions {
    backend_secret: String,
    admin_secret: String,
    telemetry_collector_url: Option<String>,
    storage: CoreStorage,
    /// The backend's `deviceAccounts.classicalKeys`: stored when the store
    /// holds no stage yet, in place of the one the core would decide.
    classical_keys: Option<jazz_server::portable::device_account_keys::ClassicalKeys>,
    /// The backend's `encryption.classicalKeys`: stored when the store holds
    /// no stage yet, in place of the one the core would decide.
    encryption_classical_keys: Option<jazz_server::portable::encryption_settings::ClassicalKeys>,
    /// Read workers beside a SQLite store's thread: `"auto"` (the
    /// default), `"off"` or a count.
    read_workers: Option<crate::serve_core::ReadWorkersOption>,
}

#[derive(Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "kebab-case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum CoreStorage {
    Memory {
        app_id: String,
    },
    Sqlite {
        path: PathBuf,
        app_id: Option<String>,
        blobs: jazz_server::BlobDestination,
    },
}

#[napi(object)]
pub struct JazzCoreResponse {
    pub status: u32,
    pub headers: Vec<Vec<String>>,
    pub body: Buffer,
}

#[napi(object)]
pub struct JazzCoreSocketEvent {
    /// `"message"` or `"close"`.
    pub kind: String,
    pub data: Option<Uint8Array>,
    pub code: Option<u32>,
    pub reason: Option<String>,
}

#[napi]
pub struct JazzCore {
    server: Arc<EmbeddedServer>,
    /// The OS lock on `<dataDir>/jazz.lock`, held while the core is open.
    /// The kernel drops it when the process exits, however it exits.
    dir_lock: Mutex<Option<std::fs::File>>,
    app_id: String,
    /// What the backend signs agent tokens with, beside a persistent store.
    token_secret: Option<String>,
}

#[napi]
impl JazzCore {
    /// Open the core's storage and serve it in this process.
    #[napi(
        factory,
        ts_args_type = r#"options: { backendSecret: string; adminSecret: string; telemetryCollectorUrl?: string; classicalKeys?: "accept" | "unpublished-only" | "refuse"; encryptionClassicalKeys?: "accept" | "unpublished-only" | "refuse"; readWorkers?: "auto" | "off" | number; storage: { kind: "memory"; appId: string } | { kind: "sqlite"; path: string; appId?: string; blobs: { kind: "sqlite" } | { kind: "files"; dir?: string } | { kind: "s3"; bucket?: string; region?: string; endpoint?: string; prefix?: string; credentials?: { accessKeyId: string; secretAccessKey: string; sessionToken?: string } } | { kind: "vercel-blob"; storeId?: string; prefix?: string; credentials?: { readWriteToken: string } } } }"#,
        ts_return_type = "Promise<JazzCore>"
    )]
    pub async fn open(options: serde_json::Value) -> napi::Result<Self> {
        let opts: JazzCoreOpenOptions = serde_json::from_value(options).map_err(|error| {
            napi::Error::from_reason(format!("Invalid JazzCore options: {error}"))
        })?;
        crate::init_jazz_server_telemetry(opts.telemetry_collector_url.as_deref());
        let auth_config = AuthConfig {
            backend_secret: Some(opts.backend_secret),
            admin_secret: Some(opts.admin_secret),
            ..Default::default()
        };
        let mut dir_lock = None;
        let mut token_secret = None;
        let (storage, app_id_text, blobs) = match opts.storage {
            CoreStorage::Memory { app_id } => (StorageBackend::InMemory, app_id, BlobStore::Sqlite),
            CoreStorage::Sqlite {
                path,
                app_id,
                blobs,
            } => {
                let blobs = blobs.resolve(None).map_err(napi::Error::from_reason)?;
                dir_lock = Some(lock_data_dir(&path)?);
                let identity = jazz_server::open_store_identity(
                    &path,
                    jazz_server::IdentityOpen::Embedded {
                        app_id: app_id.as_deref(),
                    },
                )
                .map_err(|error| napi::Error::from_reason(format!("JazzCore: {error}")))?;
                token_secret = identity.token_secret;
                (StorageBackend::Persistent { path }, identity.app_id, blobs)
            }
        };
        let app_id = AppId::from_text(&app_id_text);
        let mut builder = ServerBuilder::new(app_id)
            .with_auth_config(auth_config)
            .with_storage(storage)
            .with_blob_store(blobs);
        if let Some(stage) = opts.classical_keys {
            builder = builder.with_classical_keys(stage);
        }
        if let Some(stage) = opts.encryption_classical_keys {
            builder = builder.with_encryption_classical_keys(stage);
        }
        builder = builder.with_read_workers(embedded_read_workers(
            opts.read_workers
                .map(crate::serve_core::ReadWorkersOption::into_workers),
            jazz_server::runtime::ReadWorkers::from_env(),
        ));
        let built = builder.build().await.map_err(napi::Error::from_reason)?;
        Ok(Self {
            server: Arc::new(EmbeddedServer::new(built)),
            dir_lock: Mutex::new(dir_lock),
            app_id: app_id_text,
            token_secret,
        })
    }

    /// The app this core serves: the one its store keeps, or the one it was
    /// opened with in memory.
    #[napi(getter)]
    pub fn app_id(&self) -> String {
        self.app_id.clone()
    }

    /// The secret a backend signs agent tokens with, kept in
    /// `<dataDir>/inspect-token-secret` (`null` in memory).
    #[napi(getter)]
    pub fn token_secret(&self) -> Option<String> {
        self.token_secret.clone()
    }

    /// Route one HTTP request. `url` is the path and query, as the core's
    /// router sees them (`/apps/<appId>/...` or `/health`).
    #[napi]
    pub async fn handle(
        &self,
        method: String,
        url: String,
        headers: Vec<Vec<String>>,
        body: Buffer,
    ) -> napi::Result<JazzCoreResponse> {
        let headers = pairs(&headers);
        let (status, headers, body) = self
            .server
            .handle_parts(&method, &url, &headers, body.to_vec())
            .await
            .map_err(napi::Error::from_reason)?;
        let headers = headers
            .into_iter()
            .map(|(name, value)| vec![name, value])
            .collect();
        Ok(JazzCoreResponse {
            status: u32::from(status),
            headers,
            body: body.into(),
        })
    }

    /// Start a sync session over a socket the host upgraded. `onEvent` gets
    /// each message for the client and, last, the close.
    #[napi(
        js_name = "openSocket",
        ts_args_type = "headers: Array<Array<string>>, onEvent: (err: Error | null, event: JazzCoreSocketEvent) => void"
    )]
    pub fn open_socket(
        &self,
        headers: Vec<Vec<String>>,
        on_event: Function<'_, JazzCoreSocketEvent, ()>,
    ) -> napi::Result<JazzCoreSocket> {
        let peer = self
            .server
            .open_socket_with(&pairs(&headers))
            .map_err(|refused| napi::Error::from_reason(refused.to_string()))?;
        self.carry(peer, on_event)
    }

    /// Start a sync session for a client in this process. Unlike
    /// `openSocket` it has no handshake deadline: the client's Hello waits on
    /// this event loop, which synchronous work can hold for seconds.
    #[napi(
        js_name = "openInProcessSocket",
        ts_args_type = "onEvent: (err: Error | null, event: JazzCoreSocketEvent) => void"
    )]
    pub fn open_in_process_socket(
        &self,
        on_event: Function<'_, JazzCoreSocketEvent, ()>,
    ) -> napi::Result<JazzCoreSocket> {
        let peer = self
            .server
            .open_in_process_socket()
            .map_err(|refused| napi::Error::from_reason(refused.to_string()))?;
        self.carry(peer, on_event)
    }

    /// Hand `peer`'s messages for the client to `on_event`, and, last, its close.
    fn carry(
        &self,
        mut peer: jazz_server::EmbeddedSocketPeer,
        on_event: Function<'_, JazzCoreSocketEvent, ()>,
    ) -> napi::Result<JazzCoreSocket> {
        let callback: ThreadsafeFunction<
            JazzCoreSocketEvent,
            (),
            JazzCoreSocketEvent,
            Status,
            true,
        > = on_event
            .build_threadsafe_function::<JazzCoreSocketEvent>()
            .callee_handled::<true>()
            .build()?;
        let sender = peer.sender();
        self.server.runtime().spawn(async move {
            loop {
                let event = match peer.recv().await {
                    Some(EmbeddedOutgoing::Binary(bytes)) => JazzCoreSocketEvent {
                        kind: "message".to_owned(),
                        data: Some(bytes.into()),
                        code: None,
                        reason: None,
                    },
                    Some(EmbeddedOutgoing::Close { code, reason }) => JazzCoreSocketEvent {
                        kind: "close".to_owned(),
                        data: None,
                        code: Some(u32::from(code)),
                        reason: Some(reason),
                    },
                    None => JazzCoreSocketEvent {
                        kind: "close".to_owned(),
                        data: None,
                        code: Some(1000),
                        reason: Some(String::new()),
                    },
                };
                let last = event.kind == "close";
                callback.call(Ok(event), ThreadsafeFunctionCallMode::NonBlocking);
                if last {
                    break;
                }
            }
        });
        Ok(JazzCoreSocket {
            peer: Mutex::new(Some(sender)),
        })
    }

    /// Close every session and the storage.
    #[napi]
    pub async fn close(&self) -> napi::Result<()> {
        let phase = self.server.shutdown().await;
        if phase == jazz_server::ShutdownPhase::StorageClosed {
            self.dir_lock.lock().expect("dir lock").take();
            Ok(())
        } else {
            Err(napi::Error::from_reason(format!(
                "JazzCore shutdown ended in {phase:?}"
            )))
        }
    }
}

/// The host's handle on one session.
#[napi]
pub struct JazzCoreSocket {
    peer: Mutex<Option<jazz_server::EmbeddedSocketSender>>,
}

#[napi]
impl JazzCoreSocket {
    /// Pass one binary message from the client. False once the session ended.
    #[napi]
    pub fn send(&self, data: Uint8Array) -> bool {
        let peer = self.peer.lock().expect("socket lock");
        peer.as_ref().is_some_and(|peer| peer.send(data.to_vec()))
    }

    /// `send`, resolving once the session has read enough of the messages
    /// before it. A host that awaits it before reading more from its client
    /// holds a fast client back instead of queueing all it sends.
    #[napi(js_name = "sendWithRoom")]
    pub async fn send_with_room(&self, data: Uint8Array) -> bool {
        let bytes = data.to_vec();
        let peer = self.peer.lock().expect("socket lock").clone();
        match peer {
            Some(peer) => peer.send_with_room(bytes).await,
            None => false,
        }
    }

    /// The client's socket closed.
    #[napi]
    pub fn close(&self) {
        if let Some(peer) = self.peer.lock().expect("socket lock").take() {
            peer.close();
        }
    }
}

/// Hold `dir` for this core with an OS file lock: two cores on one sqlite
/// directory (a hot reload without a cached instance, cluster mode, a
/// rolling deploy on one volume) would each believe they own its data. The
/// lock is per open file, so a second core in the same process is refused
/// too, and it goes away with the process, so a crash or `docker stop`
/// never leaves the directory locked.
fn lock_data_dir(dir: &std::path::Path) -> napi::Result<std::fs::File> {
    jazz_server::lock_data_dir(dir).map_err(|error| match error {
        jazz_server::DataDirLockError::Held(holder) => napi::Error::from_reason(format!(
            "sqlite(): {} is already open{}. createJazz shares one core per directory within a process, \
             so another process holds it (a second dev server, a build worker that used Jazz, a replica on \
             the same volume): give each process its own directory, or use remote().",
            dir.display(),
            if holder.is_empty() {
                String::new()
            } else {
                format!(" ({holder})")
            },
        )),
        jazz_server::DataDirLockError::Io(error) => {
            napi::Error::from_reason(format!("sqlite(): {error}"))
        }
    })
}

fn pairs(headers: &[Vec<String>]) -> Vec<(String, String)> {
    headers
        .iter()
        .filter_map(|pair| match pair.as_slice() {
            [name, value] => Some((name.clone(), value.clone())),
            _ => None,
        })
        .collect()
}

/// Make the stopped store in `dataDir` a store of its own: it forgets its
/// store id and where its large values live, so its next start claims a
/// chunk directory or bucket prefix of its own instead of the original's,
/// and its agent-token secret, so the original's tokens don't open it. For
/// a copy of a store (a staging copy of a backup) opened next to the
/// original. It keeps the app id: the copy serves the same app.
#[napi(js_name = "detachStore")]
#[cfg_attr(
    test,
    allow(
        dead_code,
        reason = "a JS export: napi registers it only outside test builds"
    )
)]
pub fn detach_store(data_dir: String) -> napi::Result<()> {
    let path = std::path::Path::new(&data_dir);
    if !path.join("jazz.sqlite").exists() {
        return Err(napi::Error::from_reason(format!(
            "'{data_dir}' holds no store"
        )));
    }
    let _lock = lock_data_dir(path)?;
    jazz_server::detach_store_identity(path).map_err(napi::Error::from_reason)
}

/// Make the stopped store in `dataDir` serve `appId` from its next start. A
/// store refuses any app but the one it was first opened for; this is the
/// way to change it (a wrong first `--app-id`, or a renamed app).
#[napi(js_name = "setStoreAppId")]
#[cfg_attr(
    test,
    allow(
        dead_code,
        reason = "a JS export: napi registers it only outside test builds"
    )
)]
pub fn set_store_app_id(data_dir: String, app_id: String) -> napi::Result<()> {
    let path = std::path::Path::new(&data_dir);
    if !path.join("jazz.sqlite").exists() {
        return Err(napi::Error::from_reason(format!(
            "'{data_dir}' holds no store"
        )));
    }
    let _lock = lock_data_dir(path)?;
    jazz_server::set_store_app_id(path, &app_id).map_err(napi::Error::from_reason)
}

/// The read workers an embedded core runs: the option, else
/// `JAZZ_READ_WORKERS`, else Auto. Auto runs one worker here, not one per
/// CPU: an embedded core has no memory governor to shed workers under
/// pressure, so it adds at most one worker's cache it can't give back (idle
/// close still applies). A count is taken as given.
fn embedded_read_workers(
    option: Option<jazz_server::runtime::ReadWorkers>,
    env: Option<jazz_server::runtime::ReadWorkers>,
) -> jazz_server::runtime::ReadWorkers {
    use jazz_server::runtime::ReadWorkers;
    match option.or(env).unwrap_or(ReadWorkers::Auto) {
        ReadWorkers::Auto => ReadWorkers::Count(1),
        workers => workers,
    }
}

#[cfg(test)]
mod tests {
    use super::JazzCoreOpenOptions;

    /// Auto runs one worker in an embedded core, which has no governor; a
    /// count or off is taken as given, the option before the env.
    #[test]
    fn an_embedded_core_runs_one_worker_on_auto() {
        use jazz_server::runtime::ReadWorkers::{Auto, Count, Off};
        let workers = super::embedded_read_workers;
        assert_eq!(workers(None, None), Count(1));
        assert_eq!(workers(Some(Auto), None), Count(1));
        assert_eq!(workers(None, Some(Auto)), Count(1));
        assert_eq!(workers(Some(Count(3)), None), Count(3));
        assert_eq!(workers(None, Some(Count(3))), Count(3));
        assert_eq!(workers(Some(Off), Some(Count(3))), Off);
        assert_eq!(workers(Some(Count(2)), Some(Off)), Count(2));
    }

    /// `JazzCore.open` takes `readWorkers` beside the store.
    #[test]
    fn open_options_take_read_workers() {
        let options: JazzCoreOpenOptions = serde_json::from_value(serde_json::json!({
            "backendSecret": "b",
            "adminSecret": "a",
            "storage": { "kind": "memory", "appId": "x" },
            "readWorkers": 2,
        }))
        .unwrap();
        assert_eq!(
            options
                .read_workers
                .map(crate::serve_core::ReadWorkersOption::into_workers),
            Some(jazz_server::runtime::ReadWorkers::Count(2))
        );
    }
}
