//! The native process host: running the server, its data directory lock,
//! blob options, shutdown signals and cache budget (moved unchanged from
//! `lib.rs`).

use crate::{
    middleware, profiling, resources, runtime, s3, server, storage_cache, tcp, vercel_blob,
};

pub use middleware::AuthConfig;
pub use server::{
    BlobStore, BuiltServer, IdentityOpen, PreparedServer, RecordedIdentity, ServerBuilder,
    ServerState, ShutdownController, ShutdownPhase, StorageBackend, StoreIdentity,
    detach_store_identity, open_store_identity, read_store_identity, set_store_app_id,
};
#[cfg(feature = "embedded-server")]
pub use server::{
    EmbeddedOutgoing, EmbeddedServer, EmbeddedSocketPeer, EmbeddedSocketSender, OpenSocketRefused,
};
#[cfg(feature = "embedded-server")]
pub use server::{
    JazzServer, JazzServerBuilder, ServerDataDir, TEST_JWT_ISSUER, push_catalogue_in_memory,
};

use std::net::SocketAddr;
use std::time::Duration;

use axum::serve;
use jazz::tools::AppId;
use profiling::DiagnosticsConfig;
use tokio::task::JoinHandle;
use tracing::info;

const STANDALONE_INSPECTOR_URL: &str = "https://jazz2-inspector.vercel.app/";

/// Why [`lock_data_dir`] could not lock a data dir.
#[derive(Debug)]
pub enum DataDirLockError {
    /// Another open core holds it; the text names the holder, if it said.
    Held(String),
    Io(String),
}

impl std::fmt::Display for DataDirLockError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Held(holder) if holder.is_empty() => write!(f, "already open"),
            Self::Held(holder) => write!(f, "already open ({holder})"),
            Self::Io(error) => f.write_str(error),
        }
    }
}

impl std::error::Error for DataDirLockError {}

/// Lock `<dir>/jazz.lock` for as long as the returned file is open, so two
/// cores (a restart racing the old process, two replicas on one volume, two
/// cores in one process) never open one data dir. The lock is the OS's on
/// the open file, so it goes away with the process however it exits.
pub fn lock_data_dir(dir: &std::path::Path) -> Result<std::fs::File, DataDirLockError> {
    use std::io::Write;
    std::fs::create_dir_all(dir)
        .map_err(|e| DataDirLockError::Io(format!("{}: {e}", dir.display())))?;
    let path = dir.join("jazz.lock");
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|e| DataDirLockError::Io(format!("{}: {e}", path.display())))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            let holder = std::fs::read_to_string(&path).unwrap_or_default();
            return Err(DataDirLockError::Held(holder.trim().to_owned()));
        }
        Err(std::fs::TryLockError::Error(e)) => {
            return Err(DataDirLockError::Io(format!(
                "could not lock {}: {e}",
                path.display()
            )));
        }
    }
    // Who holds it, for the message above; the lock itself is what counts.
    let _ = file.set_len(0);
    let _ = write!(file, "process {}", std::process::id());
    Ok(file)
}

/// Where a served core keeps large values' bytes, as its launcher names it:
/// `kind` is `files`, `s3`, `vercel-blob` or `sqlite`; each other field
/// belongs to one kind and otherwise defaults from the environment.
#[derive(Debug, Default)]
pub struct BlobOptions {
    pub kind: String,
    pub dir: Option<String>,
    pub s3_bucket: Option<String>,
    pub s3_region: Option<String>,
    pub s3_endpoint: Option<String>,
    pub s3_prefix: Option<String>,
    /// Assume AWS_ROLE_ARN with the trusted workload's own OIDC token.
    pub s3_role_from_workload: bool,
    pub vercel_blob_store_id: Option<String>,
    pub vercel_blob_prefix: Option<String>,
    /// Authenticate to Vercel Blob with the trusted workload's OIDC token.
    pub vercel_blob_token_from_workload: bool,
    /// The environment an S3 bucket or Blob store is claimed for: one
    /// environment's credential reaches the whole store, so two never share one.
    pub environment: Option<String>,
}

/// A native destination before the core resolves its host's defaults.
/// Embedded callers supply credential values. Launchers can select workload
/// credentials for their own environment before calling the same resolver.
#[derive(serde::Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "kebab-case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum BlobDestination {
    Sqlite {},
    Files {
        dir: Option<std::path::PathBuf>,
    },
    S3 {
        bucket: Option<String>,
        region: Option<String>,
        endpoint: Option<String>,
        prefix: Option<String>,
        #[serde(default, deserialize_with = "deserialize_keys")]
        credentials: Option<s3::S3Credentials>,
    },
    VercelBlob {
        store_id: Option<String>,
        prefix: Option<String>,
        #[serde(default, deserialize_with = "deserialize_blob_token")]
        credentials: Option<vercel_blob::VercelBlobCredentials>,
    },
}

fn deserialize_keys<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<s3::S3Credentials>, D::Error> {
    use serde::Deserialize;
    Ok(Option::<s3::Keys>::deserialize(input)?.map(s3::S3Credentials::Static))
}

fn deserialize_blob_token<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<vercel_blob::VercelBlobCredentials>, D::Error> {
    use serde::Deserialize;
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct BlobToken {
        read_write_token: String,
    }
    Ok(Option::<BlobToken>::deserialize(input)?
        .map(|c| vercel_blob::VercelBlobCredentials::ReadWriteToken(c.read_write_token)))
}

impl BlobDestination {
    pub fn resolve(self, environment: Option<String>) -> Result<BlobStore, String> {
        match self {
            Self::Sqlite {} => Ok(BlobStore::Sqlite),
            Self::Files { dir } => Ok(BlobStore::Files { dir }),
            Self::S3 {
                bucket,
                region,
                endpoint,
                prefix,
                credentials,
            } => {
                let mut options =
                    s3::S3Options::with_credentials(bucket, region, endpoint, prefix, credentials)?;
                options.environment = environment;
                Ok(BlobStore::S3(options))
            }
            Self::VercelBlob {
                store_id,
                prefix,
                credentials,
            } => {
                let mut options =
                    vercel_blob::VercelBlobOptions::from_env(store_id, prefix, credentials)?;
                options.environment = environment;
                Ok(BlobStore::VercelBlob(options))
            }
        }
    }
}

impl BlobOptions {
    pub fn resolve(self) -> Result<BlobStore, String> {
        let destination = match self.kind.as_str() {
            "sqlite" => BlobDestination::Sqlite {},
            "files" => BlobDestination::Files {
                dir: self.dir.map(Into::into),
            },
            "s3" => BlobDestination::S3 {
                bucket: self.s3_bucket,
                region: self.s3_region,
                endpoint: self.s3_endpoint,
                prefix: self.s3_prefix,
                credentials: if self.s3_role_from_workload {
                    let role_arn = std::env::var("AWS_ROLE_ARN")
                        .ok()
                        .filter(|arn| !arn.is_empty())
                        .ok_or("s3 role from workload needs AWS_ROLE_ARN")?;
                    Some(s3::S3Credentials::WebIdentity {
                        role_arn,
                        token: s3::WebIdentityToken::Workload,
                    })
                } else {
                    None
                },
            },
            "vercel-blob" => BlobDestination::VercelBlob {
                store_id: self.vercel_blob_store_id,
                prefix: self.vercel_blob_prefix,
                credentials: self.vercel_blob_token_from_workload.then_some(
                    vercel_blob::VercelBlobCredentials::Oidc(s3::WebIdentityToken::Workload),
                ),
            },
            other => {
                return Err(format!(
                    "blobs must be files, s3, vercel-blob or sqlite, not {other:?}"
                ));
            }
        };
        destination.resolve(self.environment)
    }
}

/// What starts a served core's controlled shutdown.
pub enum ShutdownSignal {
    /// The process's SIGTERM or SIGINT: for an executable that owns them.
    Process,
    /// The receiver turning `true`: for a host, such as Node, that owns the
    /// process's signals and asks the core to stop.
    External(tokio::sync::watch::Receiver<bool>),
}

/// Run the native Jazz server process shell.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    app_id_str: &str,
    port: u16,
    data_dir: &str,
    in_memory: bool,
    blobs: BlobStore,
    auth_config: AuthConfig,
    bound_port_file: Option<String>,
    shutdown_timeout: Duration,
    diagnostics: DiagnosticsConfig,
    limits: resources::ServerResourceLimits,
) -> Result<(), Box<dyn std::error::Error>> {
    run_until(
        app_id_str,
        port,
        data_dir,
        in_memory,
        blobs,
        auth_config,
        bound_port_file,
        shutdown_timeout,
        diagnostics,
        limits,
        None,
        ShutdownSignal::Process,
    )
    .await
}

/// The server's connection caps and read workers, from its resource
/// limits. Its memory governor sheds read workers under a memory limit,
/// so Auto runs as many as suit the machine; with no limit known nothing
/// sheds them, as nothing caps the process's memory either (the docs say
/// so, and how to cap them).
fn with_limits(builder: ServerBuilder, limits: &resources::ServerResourceLimits) -> ServerBuilder {
    let builder = builder
        .with_memory_governor()
        .with_max_websocket_connections(limits.max_websocket_connections)
        .with_max_websocket_connections_per_user(limits.max_websocket_connections_per_user);
    match limits.read_workers {
        Some(workers) => builder.with_read_workers(workers),
        None => builder,
    }
}

/// [`run`], stopping on `signal`.
#[allow(clippy::too_many_arguments)]
pub async fn run_until(
    app_id_str: &str,
    port: u16,
    data_dir: &str,
    in_memory: bool,
    blobs: BlobStore,
    auth_config: AuthConfig,
    bound_port_file: Option<String>,
    shutdown_timeout: Duration,
    diagnostics: DiagnosticsConfig,
    limits: resources::ServerResourceLimits,
    memory_warning: Option<crate::memory_warning::MemoryWarningOptions>,
    signal: ShutdownSignal,
) -> Result<(), Box<dyn std::error::Error>> {
    let app_id = AppId::from_string(app_id_str)?;
    diagnostics.validate()?;
    let app_id_string = app_id.to_string();
    let admin_secret = auth_config.admin_secret.clone();
    info!("Starting Jazz server for app: {}", app_id);
    if in_memory {
        info!("Storage mode: in-memory");
    } else {
        info!("Data directory: {}", data_dir);
        match &blobs {
            BlobStore::Sqlite => info!("Large values: in jazz.sqlite"),
            BlobStore::Files { dir } => info!(
                "Large values: files in {}",
                dir.as_ref()
                    .map(|dir| dir.display().to_string())
                    .unwrap_or_else(|| format!("{data_dir}/blobs"))
            ),
            BlobStore::S3(options) => info!("Large values: {}", options.describe()),
            BlobStore::VercelBlob(options) => info!("Large values: {}", options.describe()),
        }
    }
    match limits.memory_limit_bytes {
        Some(limit) => info!("Memory limit: {} MiB", limit / (1024 * 1024)),
        None => info!("Memory limit: none detected"),
    }
    info!(
        "WebSocket connection cap: {} ({} per user)",
        limits.max_websocket_connections, limits.max_websocket_connections_per_user
    );
    if !limits.stored_arrangements {
        tracing::warn!("--no-stored-arrangements has no effect: SQLite reads stored tables by key");
    }
    let egress = limits.egress_limits();
    if let (Some(floor), Some(max)) = (
        limits.session_backlog_bytes,
        limits.session_backlog_max_bytes,
    ) && max < floor
    {
        tracing::warn!(
            "JAZZ_SESSION_BACKLOG_MAX_BYTES ({max}) is under JAZZ_SESSION_BACKLOG_BYTES ({floor}): \
             the ceiling is raised to the floor"
        );
    }
    runtime::set_egress_limits(egress);
    let mib = |bytes: usize| format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0));
    info!(
        "Client egress: closes a session past {} undrained (at most {}), the stalled sessions \
         holding the most past {} for all sessions, or one that reads nothing for {}s",
        mib(egress.session_backlog_bytes),
        mib(egress.session_backlog_max_bytes),
        mib(egress.egress_budget_bytes),
        egress.slow_reader_timeout.as_secs()
    );
    let ceiling = limits.query_cache_ceiling_bytes();
    storage_cache::set_budget(ceiling);
    if let Some(ceiling) = ceiling {
        info!(
            "Storage cache budget: {} MiB{}",
            ceiling / (1024 * 1024),
            if limits.memory_limit_bytes.is_some() {
                ", lowered under memory pressure"
            } else {
                ""
            }
        );
    }
    // Serves until this function returns, and leaves the process unbounded
    // again for a server started after it.
    let _cache_budget = CacheBudgetGuard(
        limits
            .cache_budget_governor()
            .map(|governor| AbortOnDrop(tokio::spawn(govern_cache_budget(governor)))),
    );
    // One process per data dir: held until this function returns, and
    // dropped by the kernel however the process exits.
    let _data_dir_lock = if in_memory {
        None
    } else {
        Some(
            lock_data_dir(std::path::Path::new(data_dir)).map_err(|error| {
                format!("data dir '{data_dir}' {error}; give each server its own data dir")
            })?,
        )
    };
    // Warms the store beside the listener: serving doesn't wait for it, but
    // queries share the disk with it (`store_warmup` says how it leaves them
    // room). It stops when this function returns. Its files are opened before
    // the store opens and never closed: closing a handle would drop SQLite's
    // locks on the file.
    let warm_files = if in_memory {
        None
    } else if limits.warm_store {
        Some(crate::store_warmup::StoreFiles::open(std::path::Path::new(
            data_dir,
        )))
    } else {
        info!("Store warm-up: off");
        None
    };
    let mut builder = ServerBuilder::new(app_id)
        .with_auth_config(auth_config)
        .with_shutdown_timeout(shutdown_timeout);
    builder = with_limits(builder, &limits);
    if let Some(dump) = diagnostics.heap_profiler {
        builder = builder.with_heap_profiler(dump);
    }
    let built = if in_memory {
        builder.with_storage(StorageBackend::InMemory).build().await
    } else {
        builder
            .with_storage(StorageBackend::Persistent {
                path: data_dir.into(),
            })
            .with_blob_store(blobs)
            .build()
            .await
    }
    .map_err(|error| format!("failed to build server: {error}"))?;
    let _store_warmup = match warm_files {
        Some(files) => crate::store_warmup::spawn(
            &files,
            crate::store_warmup::memory_budget(
                limits.memory_limit_bytes,
                memory_warning
                    .as_ref()
                    .map(|options| options.per_vcpu_bytes),
            ),
            built.state.warmup.clone(),
        ),
        None => None,
    };
    // Serves until this function returns; its warning stops with it.
    let _memory_warning = match (memory_warning, built.state.store.clone()) {
        (Some(options), Some(store)) => {
            let config = options.config(app_id_string.clone(), limits.memory_limit_bytes);
            info!("{}", config.armed_line());
            Some(crate::memory_warning::WatchGuard(tokio::spawn(
                crate::memory_warning::watch(
                    crate::memory_warning::MemoryWarning::new(config),
                    store,
                ),
            )))
        }
        _ => None,
    };
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port))).await?;
    let bound_addr = listener.local_addr()?;
    // Serves until this function returns, including while the app drains.
    let _diagnostics_task = match diagnostics.listen {
        Some(addr) => {
            let listener = tokio::net::TcpListener::bind(addr).await?;
            info!("Diagnostics listening on http://{}", listener.local_addr()?);
            let router =
                profiling::diagnostics_router(diagnostics.heap_profiler, diagnostics.token.clone());
            Some(AbortOnDrop(tokio::spawn(async move {
                if let Err(error) = serve(listener, router).await {
                    tracing::warn!("diagnostics listener stopped: {error}");
                }
            })))
        }
        None => None,
    };
    let shutdown = built.state.shutdown.clone();
    let mut sigterm_task = install_signal_before_readiness(
        || match signal {
            ShutdownSignal::Process => spawn_sigterm_shutdown_task(shutdown.clone()),
            ShutdownSignal::External(mut stop) => {
                let shutdown = shutdown.clone();
                Ok(tokio::spawn(async move {
                    // A dropped sender stops it too: whoever held it can no
                    // longer ask, so the core must not outlive it unstoppable.
                    let _ = stop.wait_for(|stop| *stop).await;
                    if shutdown.request_shutdown() {
                        info!("Asked to stop; starting controlled shutdown");
                    }
                }))
            }
        },
        || {
            bound_port_file.map_or(Ok(()), |path| {
                // The bound-port file is a readiness record consumed by process
                // tests. Terminate it so readers can distinguish a complete
                // record from a file observed while its write is in progress.
                std::fs::write(&path, format!("{}\n", bound_addr.port())).map_err(|error| {
                    std::io::Error::new(
                        error.kind(),
                        format!("failed to write bound port file {path}: {error}"),
                    )
                })
            })
        },
    )?;
    info!("Listening on http://{}", bound_addr);
    info!(
        "Open the inspector: {}",
        build_inspector_link(bound_addr.port(), &app_id_string)
    );
    if admin_secret.is_some() {
        info!("Enter your admin secret in the inspector to publish schemas and policies.");
    }
    #[cfg(feature = "otel")]
    let _active_ws_gauge = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .is_ok()
        .then(|| {
            let meter = opentelemetry::global::meter("jazz-server");
            let shutdown = built.state.shutdown.clone();
            jazz_otel::register_active_websockets_gauge(&meter, move || {
                shutdown.active_websockets() as u64
            })
        });
    #[cfg(feature = "otel")]
    let _query_cache_gauges = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .is_ok()
        .then(|| {
            let meter = opentelemetry::global::meter("jazz-server");
            jazz_otel::register_query_cache_metrics(&meter, || jazz_otel::QueryCacheUsage {
                budget_bytes: storage_cache::budget().map(|bytes| bytes as u64),
                resident_bytes: storage_cache::resident_bytes() as u64,
                // SQLite recycles pages rather than evicting buckets.
                evicted_buckets: 0,
                process_rss_bytes: resources::process_rss_bytes(),
            })
        });
    let shutdown_budget = shutdown_timeout
        .saturating_mul(2)
        .saturating_add(Duration::from_secs(5));
    let (serve_shutdown_tx, serve_shutdown_rx) = tokio::sync::oneshot::channel();
    let state = built.state.clone();
    let mut shutdown_task = tokio::spawn(async move {
        state.shutdown.wait_requested().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let phase = state.run_shutdown_finalization().await;
        let _ = serve_shutdown_tx.send(());
        phase
    });
    let mut serve_task = tokio::spawn(async move {
        serve(tcp::low_latency_listener(listener), built.app)
            .with_graceful_shutdown(async {
                let _ = serve_shutdown_rx.await;
            })
            .await
    });
    let mut forced_shutdown = false;
    let serve_join_result = tokio::select! {
        result = &mut serve_task => result,
        _ = async { shutdown.wait_requested().await; tokio::time::sleep(shutdown_budget).await; } => { forced_shutdown = true; serve_task.abort(); match tokio::time::timeout(Duration::from_millis(50), &mut serve_task).await { Ok(result) => result, Err(_) => Ok(Ok(())) } }
    };
    let serve_result = match serve_join_result {
        Ok(result) => result,
        Err(error) if forced_shutdown && error.is_cancelled() => Ok(()),
        Err(error) => {
            abort_task(&mut shutdown_task).await;
            abort_task(&mut sigterm_task).await;
            return Err(Box::new(error));
        }
    };
    if let Err(error) = serve_result {
        abort_task(&mut shutdown_task).await;
        abort_task(&mut sigterm_task).await;
        return Err(Box::new(error));
    }
    if forced_shutdown {
        abort_task(&mut sigterm_task).await;
        return Err("server shutdown timed out while waiting for active requests to finish".into());
    }
    if shutdown.is_shutting_down() {
        match tokio::time::timeout(Duration::from_secs(5), &mut shutdown_task).await {
            Ok(Ok(ShutdownPhase::Failed)) => {
                abort_task(&mut sigterm_task).await;
                return Err("server shutdown finalization failed".into());
            }
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                abort_task(&mut sigterm_task).await;
                return Err(Box::new(error));
            }
            Err(_) => {
                abort_task(&mut shutdown_task).await;
                abort_task(&mut sigterm_task).await;
                return Err("server shutdown finalization did not finish".into());
            }
        }
    } else {
        abort_task(&mut shutdown_task).await;
    }
    abort_task(&mut sigterm_task).await;
    Ok(())
}

fn install_signal_before_readiness<T, E>(
    install_signal: impl FnOnce() -> Result<T, E>,
    publish_readiness: impl FnOnce() -> Result<(), E>,
) -> Result<T, E> {
    let signal = install_signal()?;
    publish_readiness()?;
    Ok(signal)
}
#[cfg(unix)]
fn spawn_sigterm_shutdown_task(
    shutdown: ShutdownController,
) -> Result<JoinHandle<()>, std::io::Error> {
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    Ok(tokio::spawn(async move {
        let signal_name = tokio::select! {
            result = sigterm.recv() => result.map(|_| "SIGTERM"),
            result = sigint.recv() => result.map(|_| "SIGINT"),
        };
        if let Some(signal_name) = signal_name {
            if shutdown.request_shutdown() {
                info!("Received {signal_name}; starting controlled shutdown");
            } else {
                info!("Received {signal_name}; controlled shutdown is already in progress");
            }
        }
    }))
}
#[cfg(not(unix))]
fn spawn_sigterm_shutdown_task(_: ShutdownController) -> Result<JoinHandle<()>, std::io::Error> {
    Ok(tokio::spawn(async { std::future::pending::<()>().await }))
}
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Resets the process-wide storage cache budget when its server stops.
struct CacheBudgetGuard(#[allow(dead_code)] Option<AbortOnDrop>);

impl Drop for CacheBudgetGuard {
    fn drop(&mut self) {
        storage_cache::set_budget(None);
    }
}

/// How often the storage cache budget follows the resident set.
const CACHE_BUDGET_INTERVAL: Duration = Duration::from_secs(1);

/// Keep the process-wide storage cache budget in step with memory pressure.
async fn govern_cache_budget(mut governor: resources::CacheBudgetGovernor) {
    let ceiling = governor.ceiling_bytes();
    let floor = governor.floor_bytes();
    let mib = |bytes: usize| bytes / (1024 * 1024);
    let mut interval = tokio::time::interval(CACHE_BUDGET_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let allowance = storage_cache::read_worker_allowance();
    let mut shedder = resources::ReadWorkerShedder::default();
    loop {
        interval.tick().await;
        let Some(rss) = resources::process_rss_bytes() else {
            return;
        };
        // Read workers go first: their schema and caches are memory the
        // cache budget cannot release.
        let allowed = shedder.allowance();
        let hold = shedder.step(
            rss,
            governor.target_rss_bytes(),
            crate::runtime::most_open_read_workers(),
            governor.budget_bytes() == ceiling,
        );
        if shedder.allowance() != allowed {
            allowance.store(shedder.allowance(), std::sync::atomic::Ordering::Relaxed);
            let rss_mib = rss / (1024 * 1024);
            match shedder.allowance() {
                0 => tracing::warn!(
                    rss_mib,
                    "memory pressure: read workers closed, reads run on the store thread"
                ),
                1 => tracing::info!(rss_mib, "read workers: one per store while memory is tight"),
                _ => tracing::info!(rss_mib, "read workers: all back"),
            }
        }
        if hold {
            continue;
        }
        let current = governor.budget_bytes();
        let next = governor.step(rss, storage_cache::resident_bytes());
        if next == current {
            continue;
        }
        storage_cache::set_budget(Some(next));
        let rss_mib = rss / (1024 * 1024);
        if current == ceiling {
            tracing::info!(
                rss_mib,
                budget_mib = mib(next),
                "memory pressure: storage cache budget lowered, queries read more from disk"
            );
        } else if next == floor {
            tracing::warn!(
                rss_mib,
                budget_mib = mib(next),
                "memory pressure: storage cache budget at its floor"
            );
        } else if next == ceiling {
            tracing::info!(
                rss_mib,
                budget_mib = mib(next),
                "storage cache budget back at its ceiling"
            );
        } else {
            tracing::debug!(rss_mib, budget_mib = mib(next), "storage cache budget");
        }
    }
}

async fn abort_task<T>(task: &mut JoinHandle<T>) {
    task.abort();
    let _ = tokio::time::timeout(Duration::from_millis(50), task).await;
}
fn build_inspector_link(port: u16, app_id: &str) -> String {
    let server_url = format!("http://localhost:{port}");
    format!(
        "{STANDALONE_INSPECTOR_URL}#serverUrl={}&appId={}",
        percent_encode_fragment_value(&server_url),
        percent_encode_fragment_value(app_id)
    )
}
fn percent_encode_fragment_value(input: &str) -> String {
    input.bytes().fold(String::new(), |mut encoded, byte| {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
        encoded
    })
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::{BlobOptions, build_inspector_link, install_signal_before_readiness};

    /// `--read-workers` (the limits' `read_workers`) reaches the server.
    #[test]
    fn read_workers_from_the_limits_reach_the_server() {
        use crate::runtime::ReadWorkers;
        let builder = |read_workers| {
            super::with_limits(
                crate::server::ServerBuilder::new(jazz::tools::AppId::from_name("limits")),
                &crate::resources::ServerResourceLimits {
                    read_workers,
                    ..Default::default()
                },
            )
        };
        assert_eq!(builder(None).read_workers_setting(), None);
        // `run_until`'s governor can shed them: Auto runs in full.
        assert!(builder(None).is_governed());
        assert!(
            !crate::server::ServerBuilder::new(jazz::tools::AppId::from_name("plain"))
                .is_governed()
        );
        assert_eq!(
            builder(Some(ReadWorkers::Off)).read_workers_setting(),
            Some(ReadWorkers::Off)
        );
        assert_eq!(
            builder(Some(ReadWorkers::Count(3))).read_workers_setting(),
            Some(ReadWorkers::Count(3))
        );
    }

    #[test]
    fn refuses_a_blob_store_it_does_not_know() {
        let error = BlobOptions {
            kind: "ftp".to_owned(),
            ..Default::default()
        }
        .resolve()
        .expect_err("an unknown kind is refused");
        assert_eq!(
            error,
            "blobs must be files, s3, vercel-blob or sqlite, not \"ftp\""
        );
    }

    #[test]
    fn signal_registration_precedes_readiness_publication() {
        let events = RefCell::new(Vec::new());
        let installed = install_signal_before_readiness(
            || {
                events.borrow_mut().push("signal-installed");
                Ok::<_, ()>(7)
            },
            || {
                events.borrow_mut().push("readiness-published");
                Ok(())
            },
        )
        .unwrap();

        assert_eq!(installed, 7);
        assert_eq!(
            events.into_inner(),
            ["signal-installed", "readiness-published"]
        );
    }

    #[test]
    fn failed_signal_registration_never_publishes_readiness() {
        let readiness_published = RefCell::new(false);
        let result = install_signal_before_readiness(
            || Err::<(), _>("signal registration failed"),
            || {
                *readiness_published.borrow_mut() = true;
                Ok(())
            },
        );

        assert_eq!(result, Err("signal registration failed"));
        assert!(!readiness_published.into_inner());
    }

    #[test]
    fn inspector_link_percent_encodes_fragment_values() {
        let link = build_inspector_link(4200, "app:one/two");

        assert_eq!(
            link,
            "https://jazz2-inspector.vercel.app/#serverUrl=http%3A%2F%2Flocalhost%3A4200&appId=app%3Aone%2Ftwo"
        );
    }

    #[test]
    fn inspector_link_does_not_include_admin_secret() {
        let link = build_inspector_link(4200, "my-app");

        assert!(
            !link.contains("adminSecret"),
            "admin secret must not appear in logged link"
        );
    }

    #[test]
    fn semantic_runtime_facade_is_consumable_without_core_state_access() {
        let _boundary = |runtime: &crate::runtime::ServerRuntimeHandle| {
            let _activity = runtime.subscribe_activity();
            runtime.notify_activity();
        };
    }
}

#[cfg(test)]
mod data_dir_lock_tests {
    #[test]
    fn a_second_server_on_one_data_dir_is_refused_until_the_first_lets_go() {
        let dir = tempfile::TempDir::new().unwrap();
        let first = super::lock_data_dir(dir.path()).expect("first");
        let error = super::lock_data_dir(dir.path()).expect_err("second refused");
        assert!(matches!(error, super::DataDirLockError::Held(_)), "{error}");
        drop(first);
        super::lock_data_dir(dir.path()).expect("free again");
    }
}
