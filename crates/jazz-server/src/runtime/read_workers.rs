//! Read workers for a native file store's runtime: thin clients' one-shot
//! queries run beside the store thread on a [`ReadPool`], so a slow query
//! holds up neither the writer nor other sessions' reads (design:
//! "Jazz Core read worker pool: design").
//!
//! Each worker opens the store read-only and configures it as the runtime
//! configured its writer ([`ReaderSetup`]): the store's current revision,
//! its chunk store and its account registry; each read carries the
//! writer's encryption stages as they are when it is handed over. The
//! store thread hands a read over between its own commits and answers
//! it once a worker finished it, in the session's order
//! (`Owner::offload_thin`); a read the worker hands back (it would write,
//! or it waits for offloaded nodes) runs on the writer as before.
//!
//! A pool that cannot open its store faults: its reads run on the writer
//! again, which is logged once, counted, and shown in `/health`
//! ([`AppStore::read_workers`]). Under the `test` feature a fault fails
//! the read instead, so a broken pool can't hide behind the fallback.
//!
//! On by default for a persistent store ([`ReadWorkers::Auto`]);
//! `JAZZ_READ_WORKERS` or [`StorageConfig::with_read_workers`] set how many,
//! `off` or `0` none. Shadow mode
//! (`JAZZ_READ_WORKERS_SHADOW=1`, `test` feature) has the store thread
//! answer pooled reads too and fails when the answers differ.

use super::*;

use jazz::db::read_pool::{ReadPool, ReadPoolConfig};

/// How many read workers a native file store's runtime runs beside its
/// store thread. In-memory, managed and Durable Object stores run none.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReadWorkers {
    /// None: every read runs on the store thread.
    Off,
    /// One per available CPU, at most 4 (the default).
    #[default]
    Auto,
    /// This many (0 is [`ReadWorkers::Off`]).
    Count(usize),
}

/// How often a read goes to a faulted pool, to see whether its workers
/// open again. A single transient failure (a `begin_read_snapshot` error)
/// faults the pool too, so it keeps reads on the store thread for up to
/// this long: slower, never wrong.
const PROBE_EVERY: Duration = Duration::from_secs(5);

/// A session's queries handed to workers at once, at most: a pipelined
/// burst is served in parallel, and one session can't take every worker.
/// Answers go out in the session's order, but within a burst that is not
/// snapshot order: workers pin their snapshots in any order, and a read
/// handed back runs on the store thread later, so a later answer may
/// reflect an older state. Requests in flight together are concurrent, so
/// either order is allowed; a query sent after an answer arrived sees at
/// least what that answer saw.
pub(super) const SESSION_READS_IN_FLIGHT: usize = 4;

/// The most workers a store runs.
pub(super) const MAX_READ_WORKERS: usize = 64;

impl ReadWorkers {
    /// `JAZZ_READ_WORKERS`, if set (see [`ReadWorkers::from_setting`]).
    pub fn from_env() -> Option<Self> {
        std::env::var("JAZZ_READ_WORKERS")
            .ok()
            .map(|value| Self::from_setting(&value))
    }

    /// A setting as an operator writes it: one [`ReadWorkers::parse`]
    /// refuses is logged and turns the workers off, so a misspelled off
    /// switch never leaves them running.
    pub fn from_setting(value: &str) -> Self {
        Self::parse(value).unwrap_or_else(|| {
            tracing::warn!(
                %value,
                "JAZZ_READ_WORKERS is not auto, off or a count; read workers are off"
            );
            Self::Off
        })
    }

    /// `auto`, `off` (or `false`, `no`, `none`), or a count, in any case.
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "off" | "false" | "no" | "none" => Some(Self::Off),
            count => count.parse().ok().map(Self::Count),
        }
    }

    /// How many workers this is on this machine.
    pub fn count(self) -> usize {
        match self {
            Self::Off => 0,
            Self::Auto => std::thread::available_parallelism()
                .map_or(1, |n| n.get())
                .clamp(1, 4),
            Self::Count(n) => n.min(MAX_READ_WORKERS),
        }
    }
}

/// Whether pooled reads are checked against the store thread
/// (`JAZZ_READ_WORKERS_SHADOW=1`), under the `test` feature only: CI runs
/// suites with it on.
fn shadow_mode() -> bool {
    cfg!(any(test, feature = "test"))
        && std::env::var("JAZZ_READ_WORKERS_SHADOW").is_ok_and(|value| value == "1")
}

/// What a worker opens its store as: the writer's configuration.
#[derive(Clone)]
pub(super) struct ReaderSetup {
    /// The schema the writer was opened with: each worker opens under the
    /// store's current revision, as the writer did ([`current_schema`]).
    pub(super) schema: JazzSchema,
    pub(super) chunk_store: Option<ChunkStoreChoice>,
    /// The founding app of the account registry the writer installed.
    pub(super) registry: Option<String>,
    /// Tests: workers cannot open the store while set.
    #[cfg(test)]
    pub(super) fail_open: Arc<std::sync::atomic::AtomicBool>,
}

impl ReaderSetup {
    /// Open `file` (read-only) as the writer is configured.
    fn open(&self, file: StoreFile) -> Result<Db, jazz::db::Error> {
        let storage_error =
            |message: String| jazz::db::Error::new(jazz::db::ErrorCode::Storage, message);
        #[cfg(test)]
        if self.fail_open.load(Ordering::Acquire) {
            return Err(storage_error("the test broke the read workers".to_owned()));
        }
        // The writer's current revision, as the writer opened under it.
        let current = current_schema(&file, self.schema.clone(), true)
            .map_err(|error| storage_error(String::from(error)))?;
        let mut config = config(current).map_err(storage_error)?;
        config = match &self.chunk_store {
            Some(choice) if choice.network => config
                .with_chunk_store(Arc::clone(&choice.store))
                .with_host_chunk_io(),
            Some(choice) => config.with_chunk_store(Arc::clone(&choice.store)),
            None => config,
        };
        let db = block_on(Db::open_file(config, file))?;
        block_on(db.set_authority())?;
        db.require_session_pins();
        // The store thread reports slow queries; a worker's go to the log
        // as they happen, the threshold the writer's.
        db.set_slow_query_threshold(slow_query_threshold());
        if let Some(app) = &self.registry {
            let app = crate::portable::accounts::device_account_founding_app(app);
            db.set_account_registry(Rc::new(crate::portable::accounts::RegistryFounders::new(
                *app.uuid(),
            )));
        }
        Ok(db)
    }
}

/// A runtime's read workers.
pub(super) struct Reads {
    pub(super) pool: ReadPool,
    /// The writer's cache generation (catalogue admissions and other
    /// cache-changing writes, which a commit seq does not count).
    pub(super) generation: jazz::db::read_pool::CacheGeneration,
    /// Shadow mode (tests and CI, `JAZZ_READ_WORKERS_SHADOW`): the store
    /// thread answers pooled reads too, and the answers must match.
    pub(super) shadow: bool,
    /// Whether a read the pool could not serve fails instead of running on
    /// the store thread: under the `test` feature, so a broken pool can't
    /// hide behind the fallback.
    pub(super) fail_hard: bool,
    /// Shadow mode: pooled answers checked against the store thread's.
    shadow_checks: std::cell::Cell<u64>,
    /// The fault last logged, so each is logged once.
    logged: std::cell::RefCell<Option<String>>,
    /// When a read last went to a faulted pool ([`Reads::serving`]).
    probed: std::cell::Cell<Option<Instant>>,
    /// How often a read goes to a faulted pool ([`PROBE_EVERY`]).
    pub(super) probe_every: Duration,
    status: ReadWorkersStatus,
}

/// What `/health` shows of a store's read workers.
/// What `/health` says while workers cannot serve: the endpoint is
/// unauthenticated, so the error itself only goes to the log.
const UNAVAILABLE: &str = "read workers cannot open the store; reads run on the store thread";
/// What `/health` says when the workers did not start.
const NOT_STARTED: &str = "read workers did not start; reads run on the store thread";

#[derive(Clone, Default)]
pub(crate) struct ReadWorkersStatus {
    state: Arc<Mutex<Option<ReadWorkersState>>>,
    /// The SQLite memory each worker's connection holds, as of its last
    /// read ([`jazz::db::read_pool::ReadPool::worker_memory`]).
    cache_bytes: Arc<Mutex<Vec<u64>>>,
}

/// A store's read workers, as `/health` shows them.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadWorkersState {
    pub workers: usize,
    /// Why reads run on the store thread instead, while they do (a fixed
    /// message: the error itself is logged).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fault: Option<String>,
    /// Reads served on the store thread because the pool faulted.
    pub fallbacks: u64,
}

impl ReadWorkersStatus {
    pub(crate) fn get(&self) -> Option<ReadWorkersState> {
        self.state.lock().ok().and_then(|state| state.clone())
    }

    /// The SQLite memory each worker's connection holds (page cache,
    /// schema, prepared statements), while workers run. It counts toward
    /// the process's SQLite budget, which the memory governor lowers under
    /// pressure.
    pub(crate) fn cache_bytes(&self) -> Option<Vec<u64>> {
        self.get()?;
        self.cache_bytes.lock().ok().map(|bytes| bytes.clone())
    }

    fn set_cache_bytes(&self, bytes: Vec<u64>) {
        if let Ok(mut cache_bytes) = self.cache_bytes.lock() {
            *cache_bytes = bytes;
        }
    }

    /// `workers` workers were wanted but did not start (logged): reads run
    /// on the store thread, and `/health` says so.
    pub(crate) fn not_started(&self, workers: usize) {
        self.set_cache_bytes(Vec::new());
        self.update(|state| {
            *state = Some(ReadWorkersState {
                workers,
                fault: Some(NOT_STARTED.to_owned()),
                fallbacks: 0,
            })
        });
    }

    fn update(&self, f: impl FnOnce(&mut Option<ReadWorkersState>)) {
        if let Ok(mut state) = self.state.lock() {
            f(&mut state);
        }
    }
}

impl Reads {
    /// Start `workers` workers on the WAL file at `path`, beside `writer`.
    /// `wake` asks the store thread for a tick.
    pub(super) fn start(
        writer: &Db,
        path: &std::path::Path,
        workers: usize,
        setup: ReaderSetup,
        wake: jazz::db::read_pool::Wake,
        status: ReadWorkersStatus,
    ) -> Result<Self, jazz::db::Error> {
        let generation = writer.track_cache_generation()?;
        let pool = ReadPool::start(
            path,
            None,
            generation.clone(),
            ReadPoolConfig {
                workers,
                // A quarter of the writer's page cache each.
                cache_kib: FileOptions::default().cache_kib / 4,
                name: "jazz-read".to_owned(),
            },
            Arc::new(move |file| setup.open(file)),
            wake,
        )?;
        tracing::info!(
            workers,
            "read workers serve thin queries beside the store thread"
        );
        status.update(|state| {
            *state = Some(ReadWorkersState {
                workers,
                fault: None,
                fallbacks: 0,
            })
        });
        status.set_cache_bytes(vec![0; workers]);
        Ok(Self {
            pool,
            generation,
            shadow: shadow_mode(),
            fail_hard: cfg!(any(test, feature = "test")),
            shadow_checks: Default::default(),
            logged: Default::default(),
            probed: Default::default(),
            probe_every: PROBE_EVERY,
            status,
        })
    }

    /// A worker could not take a read (it could not open its store or
    /// begin a snapshot, [`ReadOutcome::Unavailable`]): whether to run it
    /// on the store thread instead, which it does (logged once per fault,
    /// shown in `/health`, counted) unless [`Reads::fail_hard`].
    ///
    /// [`ReadOutcome::Unavailable`]: jazz::db::read_pool::ReadOutcome::Unavailable
    pub(super) fn unavailable(&self, error: &jazz::db::Error) -> bool {
        let fault = error.to_string();
        if self.logged.borrow().as_deref() != Some(fault.as_str()) {
            tracing::error!(%fault, "read workers cannot open the store; reads run on the store thread");
            *self.logged.borrow_mut() = Some(fault.clone());
        }
        let falls_back = !self.fail_hard;
        self.status.update(|state| {
            if let Some(state) = state {
                state.fault = Some(UNAVAILABLE.to_owned());
                state.fallbacks += u64::from(falls_back);
            }
        });
        falls_back
    }

    /// Whether to hand a read to the workers: yes unless the pool is
    /// faulted, and then once every [`PROBE_EVERY`] to see whether a worker
    /// opens again (each other read runs on the store thread, counted,
    /// without a failed open first). Under [`Reads::fail_hard`] always.
    /// [`PROBE_EVERY`] is [`Reads::probe_every`].
    pub(super) fn serving(&self) -> bool {
        if self.fail_hard || self.pool.fault().is_none() {
            return true;
        }
        let now = Instant::now();
        if self
            .probed
            .get()
            .is_none_or(|probed| now.duration_since(probed) >= self.probe_every)
        {
            self.probed.set(Some(now));
            return true;
        }
        self.status.update(|state| {
            if let Some(state) = state {
                state.fallbacks += 1;
            }
        });
        false
    }

    /// Shadow mode: a pooled answer was checked against the store
    /// thread's (and matched, or the check fails).
    pub(super) fn shadowed(&self, matched: bool) {
        if matched {
            self.shadow_checks.set(self.shadow_checks.get() + 1);
        }
    }

    /// Shadow mode: how many pooled answers matched the store thread's.
    #[cfg(test)]
    pub(super) fn shadow_checks(&self) -> u64 {
        self.shadow_checks.get()
    }

    /// A worker answered: a fault logged before is over, and the workers'
    /// memory is as of now.
    pub(super) fn answered(&self) {
        let recovered = self.logged.borrow_mut().take().is_some();
        if recovered {
            tracing::info!("read workers serve reads again");
        }
        if recovered {
            self.status.update(|state| {
                if let Some(state) = state {
                    state.fault = None;
                }
            });
        }
        self.status.set_cache_bytes(self.pool.worker_memory());
    }
}

impl Drop for Reads {
    fn drop(&mut self) {
        self.status.update(|state| *state = None);
        self.status.set_cache_bytes(Vec::new());
    }
}
