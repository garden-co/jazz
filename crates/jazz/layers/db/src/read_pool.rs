//! Read workers: reads served beside the store's writer, each on a thread
//! of its own with its own read-only connection to the store's WAL file.
//!
//! A store has one writer, and a read that runs long on it delays every
//! other session and every write (see [`crate::slow`]). A [`ReadPool`]
//! moves reads off it. Each worker opens its own [`Db`] on the file,
//! read-only ([`crate::host::StoreFile::open_read_only`]), through the
//! ordinary open path, configured as its host configures the writer: a
//! read runs the same code on a worker as on the writer, policies and
//! nested relations included. SQLite refuses any write on a worker's
//! connection, so a read that would write (it interns an author no write
//! has yet) is handed back to run on the writer
//! ([`ReadOutcome::NeedsWriter`]) instead of touching the store.
//!
//! # Snapshots
//!
//! A worker runs each read inside one read transaction, which pins the WAL
//! snapshot it began at. It begins after the writer handed it the read,
//! and the writer hands a read over only between its own commits, so the
//! snapshot holds everything committed before the read was handed over:
//! a session's own writes that came before its read, in particular. The
//! snapshot's position (`at`, the store's commit seq inside it) comes back
//! with the answer; it may be past the writer's position when it handed
//! the read over, never before.
//!
//! # Caches
//!
//! A worker's [`Db`] keeps the caches the writer keeps (schema, names and
//! enum tags, withheld rows, ...), loaded from the file when it opened.
//! They must describe the snapshot each read runs at. A worker loads them
//! inside the read transaction of the first read it serves with them, so
//! they describe that snapshot; a later read reuses them only if nothing
//! they depend on committed in between. The writer's cache generation
//! ([`Db::track_cache_generation`], a [`CacheGeneration`]) says so with
//! two counters:
//!
//! - `started`, bumped as the writer prepares any statement that writes
//!   one of Jazz's own tables other than the ones only rows and their
//!   bookkeeping live in ([`feeds_caches`]), or changes the schema: before
//!   that statement runs, and so before its commit is visible;
//! - `done`, which catches up with `started` when the writer ends a
//!   transaction and is outside any (that commit is visible, or rolled
//!   back). A cache write outside any transaction is counted done at the
//!   end of the writer's next one; until then workers only reopen more.
//!
//! A worker notes `done` before it begins the snapshot it loads its caches
//! in: every write counted there is visible in that snapshot. A later read
//! reuses them only if `started`, read inside its own snapshot, still
//! equals that note: no write that may change a cache began since, so none
//! is in the new snapshot that was not in the old one. Otherwise, or if
//! the file's `schema_version` (which any DDL moves) changed, the worker
//! opens a new [`Db`] inside the new snapshot. A write counted but not
//! committed yet, or one that rolled back, only costs reopens.
//!
//! # Writes
//!
//! A read that would write is noticed where the engine turns a backend
//! error into its own (`values::storage`): SQLite's `SQLITE_READONLY` there
//! hands the read back ([`ReadOutcome::NeedsWriter`]). A read that swallows
//! a backend error itself and goes on without its write is not noticed;
//! the host's shadow checks (which answer pooled reads on the writer too)
//! are where such a read would show up.
//!
//! # Cancellation and failures
//!
//! Dropping (or cancelling) a [`ReadTicket`] cancels its read: one still
//! queued never runs, and one running is interrupted, or stops at its
//! next check every few SQLite steps (where no statement was running to
//! interrupt); either way no outcome is kept. A read that panics fails
//! alone ([`ReadOutcome::Failed`]) and its worker opens a new [`Db`]; so
//! does one whose worker panicked outside it. A worker that cannot open a
//! [`Db`] or begin a snapshot hands its reads back unrun
//! ([`ReadOutcome::Unavailable`]) and marks the pool faulted
//! ([`ReadPool::fault`]) until a worker opens again: the host decides
//! whether to serve those reads on the writer.

use std::any::Any;
use std::cell::Cell;
use std::collections::VecDeque;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::host::StoreFile;
use crate::options::{Error, ErrorCode};
use crate::values::storage;

use super::Db;

/// Opens a worker's [`Db`] on the read-only file it is handed, configured
/// as the host configures its writer. Runs on the worker's thread, inside
/// the read transaction of the read it is opened for, and again each time
/// the worker's caches may be stale.
///
/// Whatever the host sets on its writer after opening it, and is not kept
/// in the file, must be set here again, since every reopen builds a new
/// [`Db`]: session pins ([`Db::require_session_pins`]), the account
/// registry, the authority role, encryption stages and E2EE settings, the
/// chunk store and fetch deferral, the merge budget, staging policy and
/// durability. Per-read state (claims, the schema version and bundle a
/// session is pinned to) travels with each read instead.
pub type OpenReader = Arc<dyn Fn(StoreFile) -> Result<Db, Error> + Send + Sync>;

/// Wakes the writer's host to take finished reads.
pub type Wake = Arc<dyn Fn() + Send + Sync>;

/// A writer's cache generation (see the module docs): writes that may
/// change what a store keeps in memory, as begun (`started`) and as
/// finished (`done`, visible or rolled back).
#[derive(Clone, Default)]
pub struct CacheGeneration {
    started: Arc<AtomicU64>,
    done: Arc<AtomicU64>,
}

impl CacheGeneration {
    /// Cache-changing writes begun so far.
    pub fn started(&self) -> u64 {
        self.started.load(Ordering::Acquire)
    }

    /// Cache-changing writes finished so far.
    pub fn done(&self) -> u64 {
        self.done.load(Ordering::Acquire)
    }
}

type Job = Box<dyn FnOnce(&Db) -> Box<dyn Any + Send> + Send>;

/// How a [`ReadPool`] is opened.
pub struct ReadPoolConfig {
    /// Worker threads (at least 1).
    pub workers: usize,
    /// Each worker's SQLite page cache, in KiB.
    pub cache_kib: u64,
    /// The thread names' prefix (`<name>-<index>`).
    pub name: String,
}

/// How long a worker keeps its connection open with nothing to read, by
/// default ([`ReadPoolTuning::idle_close`]).
pub const IDLE_CLOSE: Duration = Duration::from_secs(60);

/// How often an idle worker looks at its pool's allowance
/// ([`ReadPoolTuning::allowance`]).
const ALLOWANCE_POLL: Duration = Duration::from_millis(250);

/// How a [`ReadPool`] trades memory for reads.
#[derive(Clone)]
pub struct ReadPoolTuning {
    /// A worker that has had nothing to read for this long closes its
    /// connection (and its [`Db`]'s caches), and reopens at its next read.
    /// New reads go to the worker that read last, so a steady trickle keeps
    /// one worker warm while the others close.
    pub idle_close: Duration,
    /// How many workers may hold a connection, set from outside (a memory
    /// governor): workers from this index up close theirs within
    /// a quarter second and take no reads, so at most this many
    /// connections are open. At 0 the host should not submit (a read would
    /// still be served, by the first worker, which closes again after).
    pub allowance: Arc<AtomicUsize>,
}

impl Default for ReadPoolTuning {
    fn default() -> Self {
        Self {
            idle_close: IDLE_CLOSE,
            allowance: Arc::new(AtomicUsize::new(usize::MAX)),
        }
    }
}

/// A handle on a pool's workers' memory, for a status page: shareable
/// across threads, valid after the pool drops (it then reports nothing
/// open).
#[derive(Clone)]
pub struct ReadPoolUsage(Arc<Shared>);

impl ReadPoolUsage {
    /// The SQLite memory each worker's connection holds: its page cache as
    /// of its last read, its schema and prepared statements as measured in
    /// the last minute or so it read; 0 for a worker with no connection
    /// open.
    pub fn worker_memory(&self) -> Vec<u64> {
        self.0
            .memory
            .iter()
            .map(|bytes| bytes.load(Ordering::Relaxed))
            .collect()
    }

    /// Workers holding a connection now.
    pub fn open(&self) -> usize {
        self.0
            .connected
            .iter()
            .filter(|open| open.load(Ordering::Relaxed))
            .count()
    }

    /// How many workers may hold a connection now
    /// ([`ReadPoolTuning::allowance`]), at most the pool's size.
    pub fn allowed(&self) -> usize {
        self.0
            .tuning
            .allowance
            .load(Ordering::Relaxed)
            .min(self.0.memory.len())
    }
}

/// Read workers for one store (see the module docs).
pub struct ReadPool {
    shared: Arc<Shared>,
    joins: Vec<JoinHandle<()>>,
}

struct Shared {
    path: PathBuf,
    vfs: Option<&'static str>,
    cache_kib: u64,
    open: OpenReader,
    generation: CacheGeneration,
    queue: Mutex<Queue>,
    /// One per worker: a read for it, a pool closing, or its allowance.
    ready: Vec<Condvar>,
    tuning: ReadPoolTuning,
    /// The read each worker is running, cancelled when the pool drops.
    running: Mutex<Vec<Option<Arc<TicketState>>>>,
    wake: Wake,
    stats: Stats,
    fault: Mutex<Option<String>>,
    /// The SQLite memory each worker's connection held after its last
    /// read ([`ReadPool::worker_memory`]).
    memory: Vec<AtomicU64>,
    /// Whether each worker holds a connection.
    connected: Vec<AtomicBool>,
    #[cfg(any(test, feature = "testing"))]
    pinned: Mutex<Option<Wake>>,
}

#[derive(Default)]
struct Queue {
    jobs: VecDeque<Queued>,
    closed: bool,
    /// Workers waiting for a read, the one that went idle last at the end.
    idle: Vec<Idle>,
}

struct Idle {
    index: usize,
    /// It holds a connection: a read it takes needs no open.
    warm: bool,
}

impl Queue {
    fn forget_idle(&mut self, index: usize) {
        self.idle.retain(|idle| idle.index != index);
    }

    /// The idle worker to wake for a read: the warm one that read last
    /// among those `admitted` takes in (see [`Shared::admitted`]), else
    /// any of them. None idle: a busy one takes the read when it is done.
    fn pick_idle(&mut self, admitted: usize) -> Option<usize> {
        let at = (self
            .idle
            .iter()
            .rposition(|idle| idle.warm && idle.index < admitted))
        .or_else(|| self.idle.iter().rposition(|idle| idle.index < admitted))?;
        Some(self.idle.remove(at).index)
    }
}

struct Queued {
    job: Job,
    ticket: Arc<TicketState>,
}

/// What a pool did so far.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadPoolStats {
    /// Reads handed to the pool.
    pub submitted: u64,
    /// Reads a worker answered.
    pub answered: u64,
    /// Reads cancelled before they finished.
    pub cancelled: u64,
    /// Reads handed back because they would write.
    pub needs_writer: u64,
    /// Reads that failed (a panic, a worker that could not open).
    pub failed: u64,
    /// Worker [`Db`]s opened, the first ones included.
    pub opened: u64,
    /// Times a worker measured its schema and statement memory, which
    /// takes SQLite a walk over the whole schema: once per opened [`Db`],
    /// then at most once a minute.
    pub measured: u64,
    /// Reads waiting for a worker now.
    pub queued: u64,
}

#[derive(Default)]
struct Stats {
    submitted: AtomicU64,
    answered: AtomicU64,
    cancelled: AtomicU64,
    needs_writer: AtomicU64,
    failed: AtomicU64,
    opened: AtomicU64,
    measured: AtomicU64,
}

/// The outcome of a read a worker took.
#[derive(Debug)]
pub enum ReadOutcome<R> {
    /// The read's value, read at the store's commit seq `at`.
    Done { value: R, at: u64 },
    /// The read would have written: run it on the writer.
    NeedsWriter,
    /// The read itself failed on the worker (it panicked). Running it on
    /// the writer would fail the same way.
    Failed(Error),
    /// The worker could not take the read, which did not run: it could not
    /// open its store or begin a snapshot. The pool is faulted
    /// ([`ReadPool::fault`]) until a worker opens again; the host decides
    /// whether to run the read on the writer.
    Unavailable(Error),
}

/// A read handed to a [`ReadPool`]. Dropping it cancels the read.
pub struct ReadTicket<R> {
    state: Arc<TicketState>,
    _value: PhantomData<fn() -> R>,
}

#[derive(Default)]
struct TicketState {
    cancelled: AtomicBool,
    outcome: Mutex<Option<ReadOutcome<Box<dyn Any + Send>>>>,
    interrupt: Mutex<Option<rusqlite::InterruptHandle>>,
    /// The flag of the worker running it, which its connection's progress
    /// handler checks ([`Worker::cancel`]).
    watch: Mutex<Option<Arc<AtomicBool>>>,
}

impl TicketState {
    fn cancel(&self) {
        if self.cancelled.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Ok(watch) = self.watch.lock()
            && let Some(watch) = watch.as_ref()
        {
            watch.store(true, Ordering::Release);
        }
        if let Ok(interrupt) = self.interrupt.lock()
            && let Some(interrupt) = interrupt.as_ref()
        {
            interrupt.interrupt();
        }
    }
}

impl<R: Send + 'static> ReadTicket<R> {
    /// The read's outcome once a worker finished it; `None` until then.
    pub fn take(&self) -> Option<ReadOutcome<R>> {
        let outcome = self.state.outcome.lock().ok()?.take()?;
        Some(match outcome {
            ReadOutcome::Done { value, at } => ReadOutcome::Done {
                value: *value
                    .downcast::<R>()
                    .expect("a ticket's value has the type it was submitted with"),
                at,
            },
            ReadOutcome::NeedsWriter => ReadOutcome::NeedsWriter,
            ReadOutcome::Failed(error) => ReadOutcome::Failed(error),
            ReadOutcome::Unavailable(error) => ReadOutcome::Unavailable(error),
        })
    }

    /// Whether a worker finished the read ([`Self::take`] has its outcome).
    pub fn is_finished(&self) -> bool {
        self.state
            .outcome
            .lock()
            .is_ok_and(|outcome| outcome.is_some())
    }

    /// Cancel the read (as dropping the ticket does).
    pub fn cancel(&self) {
        self.state.cancel();
    }
}

impl<R> Drop for ReadTicket<R> {
    fn drop(&mut self) {
        self.state.cancel();
    }
}

impl ReadPool {
    /// Start `config.workers` workers on the WAL file at `path` (`vfs`
    /// as the writer opened it), whose writer tracks `generation`
    /// ([`Db::track_cache_generation`]). Each opens its [`Db`] with
    /// `open` on its own thread before it takes a read; a worker that
    /// cannot open fails reads until it can. `wake` is called after each
    /// read finishes.
    pub fn start(
        path: &Path,
        vfs: Option<&'static str>,
        generation: CacheGeneration,
        config: ReadPoolConfig,
        open: OpenReader,
        wake: Wake,
    ) -> Result<Self, Error> {
        Self::start_with(
            path,
            vfs,
            generation,
            config,
            ReadPoolTuning::default(),
            open,
            wake,
        )
    }

    /// [`ReadPool::start`], trading memory for reads as `tuning` says.
    pub fn start_with(
        path: &Path,
        vfs: Option<&'static str>,
        generation: CacheGeneration,
        config: ReadPoolConfig,
        tuning: ReadPoolTuning,
        open: OpenReader,
        wake: Wake,
    ) -> Result<Self, Error> {
        if config.workers == 0 {
            return Err(Error::new(
                ErrorCode::Protocol,
                "a read pool needs at least one worker",
            ));
        }
        let shared = Arc::new(Shared {
            path: path.to_owned(),
            vfs,
            cache_kib: config.cache_kib,
            open,
            generation,
            queue: Mutex::default(),
            ready: (0..config.workers).map(|_| Condvar::new()).collect(),
            tuning,
            running: Mutex::new(vec![None; config.workers]),
            wake,
            stats: Stats::default(),
            fault: Mutex::default(),
            memory: (0..config.workers).map(|_| AtomicU64::new(0)).collect(),
            connected: (0..config.workers)
                .map(|_| AtomicBool::new(false))
                .collect(),
            #[cfg(any(test, feature = "testing"))]
            pinned: Mutex::default(),
        });
        let mut pool = Self {
            shared,
            joins: Vec::new(),
        };
        for index in 0..config.workers {
            let shared = Arc::clone(&pool.shared);
            let join = std::thread::Builder::new()
                .name(format!("{}-{index}", config.name))
                .spawn(move || {
                    let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        Worker::default().run(&shared, index)
                    }));
                    if let Err(panic) = ran {
                        // Nothing a worker runs should get here (reads and
                        // opens are caught where they run): say so loudly.
                        if let Ok(mut fault) = shared.fault.lock() {
                            *fault = Some(format!(
                                "read worker {index} stopped: {}",
                                panic_message(&panic)
                            ));
                        }
                    }
                })
                .map_err(|error| {
                    Error::new(
                        ErrorCode::Storage,
                        format!("start read worker {index}: {error}"),
                    )
                })?;
            pool.joins.push(join);
        }
        Ok(pool)
    }

    /// Hand `read` to the next free worker. It runs inside the worker's
    /// read transaction, on the worker's [`Db`].
    pub fn submit<R: Send + 'static>(
        &self,
        read: impl FnOnce(&Db) -> R + Send + 'static,
    ) -> ReadTicket<R> {
        let state = Arc::new(TicketState::default());
        let job: Job = Box::new(move |db| Box::new(read(db)) as Box<dyn Any + Send>);
        self.shared.stats.submitted.fetch_add(1, Ordering::Relaxed);
        let mut queue = self.shared.queue.lock().unwrap_or_else(|e| e.into_inner());
        if queue.closed {
            drop(queue);
            Self::finish(&self.shared, &state, ReadOutcome::Failed(closed()));
        } else {
            queue.jobs.push_back(Queued {
                job,
                ticket: Arc::clone(&state),
            });
            // None idle: a busy worker takes it when it is done.
            let woken = queue.pick_idle(self.shared.admitted());
            drop(queue);
            if let Some(index) = woken {
                self.shared.ready[index].notify_one();
            }
        }
        ReadTicket {
            state,
            _value: PhantomData,
        }
    }

    /// Why the pool cannot serve, once a worker failed to open its store.
    pub fn fault(&self) -> Option<String> {
        self.shared
            .fault
            .lock()
            .ok()
            .and_then(|fault| fault.clone())
    }

    /// What the pool did so far.
    pub fn stats(&self) -> ReadPoolStats {
        let stats = &self.shared.stats;
        ReadPoolStats {
            submitted: stats.submitted.load(Ordering::Relaxed),
            answered: stats.answered.load(Ordering::Relaxed),
            cancelled: stats.cancelled.load(Ordering::Relaxed),
            needs_writer: stats.needs_writer.load(Ordering::Relaxed),
            failed: stats.failed.load(Ordering::Relaxed),
            opened: stats.opened.load(Ordering::Relaxed),
            measured: stats.measured.load(Ordering::Relaxed),
            queued: self
                .shared
                .queue
                .lock()
                .map_or(0, |queue| queue.jobs.len() as u64),
        }
    }

    /// The SQLite memory each worker's connection held after its last read
    /// (its page cache, schema and prepared statements; 0 before it
    /// opened). The process's SQLite budget
    /// ([`sqlite3_soft_heap_limit64`](https://sqlite.org/c3ref/hard_heap_limit64.html))
    /// already bounds it, with the writer's.
    pub fn worker_memory(&self) -> Vec<u64> {
        self.usage().worker_memory()
    }

    /// A handle on the workers' memory and connections, for a status page.
    pub fn usage(&self) -> ReadPoolUsage {
        ReadPoolUsage(Arc::clone(&self.shared))
    }

    /// Workers.
    pub fn workers(&self) -> usize {
        self.joins.len()
    }

    /// Tests: call `pinned` on the worker's thread after it pinned a read's
    /// snapshot and before it runs the read (a barrier holds it there).
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn set_pinned_hook_for_test(&self, pinned: Option<Wake>) {
        *self.shared.pinned.lock().unwrap_or_else(|e| e.into_inner()) = pinned;
    }

    fn finish(shared: &Shared, state: &TicketState, outcome: ReadOutcome<Box<dyn Any + Send>>) {
        if state.cancelled.load(Ordering::Acquire) {
            shared.stats.cancelled.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let counter = match &outcome {
            ReadOutcome::Done { .. } => &shared.stats.answered,
            ReadOutcome::NeedsWriter => &shared.stats.needs_writer,
            ReadOutcome::Failed(_) | ReadOutcome::Unavailable(_) => &shared.stats.failed,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut slot) = state.outcome.lock() {
            *slot = Some(outcome);
        }
        (shared.wake)();
    }
}

impl Drop for ReadPool {
    /// Cancel what is queued and running and join the workers, whose
    /// connections close before the writer's (so its last checkpoint
    /// still runs).
    fn drop(&mut self) {
        let queued = {
            let mut queue = self.shared.queue.lock().unwrap_or_else(|e| e.into_inner());
            queue.closed = true;
            std::mem::take(&mut queue.jobs)
        };
        for queued in queued {
            queued.ticket.cancel();
        }
        for running in self
            .shared
            .running
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .flatten()
        {
            running.cancel();
        }
        for ready in &self.shared.ready {
            ready.notify_all();
        }
        for join in self.joins.drain(..) {
            let _ = join.join();
        }
    }
}

fn closed() -> Error {
    Error::new(ErrorCode::Closed, "the read pool is closed")
}

/// What a worker does next ([`Worker::next`]).
enum Next {
    Read(Queued),
    Close,
    Stop,
}

impl Shared {
    /// How many workers may hold a connection now.
    fn allowed(&self) -> usize {
        self.tuning
            .allowance
            .load(Ordering::Relaxed)
            .min(self.ready.len())
    }

    /// The workers that take reads: those the allowance admits, and at
    /// least the first, so reads queued before it fell to 0 still run
    /// (the caller sends new ones elsewhere then). A worker beyond this
    /// never opens a connection.
    fn admitted(&self) -> usize {
        self.allowed().max(1)
    }
}

/// A worker's [`Db`] and what its caches were loaded under.
struct Reader {
    db: Db,
    /// [`CacheGeneration::done`] before the snapshot its caches were
    /// loaded in began.
    done: u64,
    schema_version: i64,
    /// What its connection's schema and statements held, and when that was
    /// measured (see [`Reader::memory`]).
    measured: Cell<Option<(Instant, u64)>>,
}

impl Reader {
    /// What its connection holds in SQLite's memory: its page cache now,
    /// and its schema and prepared statements as last measured. SQLite
    /// walks every table, index and trigger to add those up (milliseconds
    /// for a wide schema), so a read doesn't pay for it: they are measured
    /// after the read that opened the connection (a changed schema opens a
    /// new one) and then by [`Self::remeasure`].
    fn memory(&self, shared: &Shared) -> u64 {
        let conn = self.db.inner.conn.native_connection();
        let (_, measured) = self.measured.get().unwrap_or_else(|| self.measure(shared));
        measured + db_status(conn, rusqlite::ffi::SQLITE_DBSTATUS_CACHE_USED)
    }

    /// Measure the schema and statements again if the last measurement is
    /// older than [`REMEASURE_AFTER`]; whether it did.
    fn remeasure(&self, shared: &Shared) -> bool {
        let due = self
            .measured
            .get()
            .is_none_or(|(at, _)| at.elapsed() >= REMEASURE_AFTER);
        if due {
            self.measure(shared);
        }
        due
    }

    fn measure(&self, shared: &Shared) -> (Instant, u64) {
        use rusqlite::ffi;
        let conn = self.db.inner.conn.native_connection();
        let bytes = db_status(conn, ffi::SQLITE_DBSTATUS_SCHEMA_USED)
            + db_status(conn, ffi::SQLITE_DBSTATUS_STMT_USED);
        let measured = (Instant::now(), bytes);
        self.measured.set(Some(measured));
        shared.stats.measured.fetch_add(1, Ordering::Relaxed);
        measured
    }
}

/// How old a worker's measured schema and statement memory may get while
/// it reads (new statements are prepared as it does).
const REMEASURE_AFTER: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Worker {
    reader: Option<Reader>,
    /// Set while the read it runs is cancelled: its connection's progress
    /// handler stops the statement running then (one per worker, so the
    /// check every few steps takes no lock).
    cancel: Arc<AtomicBool>,
}

thread_local! {
    /// Set when SQLite refused a write on this thread's connection
    /// (`SQLITE_READONLY`): the read in progress would have written.
    static REFUSED_WRITE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Note a refused write (see [`REFUSED_WRITE`]); `code` is SQLite's
/// extended result code.
pub(crate) fn note_refused_write(code: i32) {
    const SQLITE_READONLY: i32 = 8;
    if code & 0xff == SQLITE_READONLY {
        REFUSED_WRITE.with(|refused| refused.set(true));
    }
}

/// A read found that a value of its snapshot is no longer stored (see
/// `large::Chunks::descriptor`). On a worker the writer answers the read
/// instead, as it is now; elsewhere this does nothing.
pub(crate) fn note_value_gone() {
    note_refused_write(8);
}

impl Worker {
    fn run(mut self, shared: &Shared, index: usize) {
        let mut last_read = Instant::now();
        loop {
            let Queued { job, ticket } = match self.next(shared, index, last_read) {
                Next::Read(queued) => queued,
                Next::Close => {
                    self.close(shared, index);
                    continue;
                }
                Next::Stop => break,
            };
            if ticket.cancelled.load(Ordering::Acquire) {
                shared.stats.cancelled.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            self.watch(&ticket);
            let served = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.serve(shared, job, &ticket)
            }));
            if let Ok(mut watch) = ticket.watch.lock() {
                watch.take();
            }
            self.cancel.store(false, Ordering::Release);
            let outcome = served.unwrap_or_else(|panic| {
                // Outside the read itself (opening, pinning): start afresh.
                self.reader = None;
                ReadOutcome::Failed(Error::new(
                    ErrorCode::Storage,
                    format!("a read worker panicked: {}", panic_message(&panic)),
                ))
            });
            if let Ok(mut running) = shared.running.lock() {
                running[index] = None;
            }
            if index >= shared.allowed() {
                // Served beyond the allowance (queued before it fell).
                self.close(shared, index);
            } else {
                self.note_memory(shared, index);
            }
            let finished = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                ReadPool::finish(shared, &ticket, outcome)
            }));
            if let Err(panic) = finished {
                tracing::error!(panic = %panic_message(&panic), "a read pool's wake panicked");
            }
            // Its answer is out: no read waits for this one's measurement.
            if self
                .reader
                .as_ref()
                .is_some_and(|reader| reader.remeasure(shared))
            {
                self.note_memory(shared, index);
            }
            // Idle from when the read ended: a long read doesn't count.
            last_read = Instant::now();
        }
        // Closes the worker's connection before the pool's drop returns.
        self.close(shared, index);
    }

    /// Close the worker's connection and drop its [`Db`]'s caches.
    fn close(&mut self, shared: &Shared, index: usize) {
        self.reader = None;
        self.note_memory(shared, index);
    }

    /// Note what the worker's connection holds (see
    /// [`ReadPoolUsage::worker_memory`]).
    fn note_memory(&self, shared: &Shared, index: usize) {
        shared.memory[index].store(
            self.reader
                .as_ref()
                .map_or(0, |reader| reader.memory(shared)),
            Ordering::Relaxed,
        );
        shared.connected[index].store(self.reader.is_some(), Ordering::Relaxed);
    }

    /// Point `ticket`'s cancellation at this worker's flag.
    fn watch(&self, ticket: &TicketState) {
        if let Ok(mut watch) = ticket.watch.lock() {
            *watch = Some(Arc::clone(&self.cancel));
        }
        // Cancelled before the flag was in place.
        if ticket.cancelled.load(Ordering::Acquire) {
            self.cancel.store(true, Ordering::Release);
        }
    }

    /// What to do next: the next read, noted as worker `index`'s while it
    /// runs (under the queue's lock, so the pool's drop cancels it whether
    /// queued or running); or close the connection, idle since `last_read`
    /// for [`ReadPoolTuning::idle_close`] or beyond the allowance; or stop.
    fn next(&self, shared: &Shared, index: usize, last_read: Instant) -> Next {
        let mut queue = shared.queue.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            // One reading of the allowance per pass: the hand-off below
            // must not pick this worker, which would then sleep on its own
            // wake.
            let admitting = shared.admitted();
            let admitted = index < admitting;
            if let Some(queued) = queue.jobs.pop_front_if(|_| admitted) {
                queue.forget_idle(index);
                if let Ok(mut running) = shared.running.lock() {
                    running[index] = Some(Arc::clone(&queued.ticket));
                }
                return Next::Read(queued);
            }
            if queue.closed {
                queue.forget_idle(index);
                return Next::Stop;
            }
            let warm = self.reader.is_some();
            let idle_for = last_read.elapsed();
            if warm && (index >= shared.allowed() || idle_for >= shared.tuning.idle_close) {
                // Waiting as a cold worker from here.
                queue.forget_idle(index);
                return Next::Close;
            }
            match queue.idle.iter_mut().find(|idle| idle.index == index) {
                Some(idle) => idle.warm = warm,
                None => queue.idle.push(Idle { index, warm }),
            }
            if !admitted && !queue.jobs.is_empty() {
                // Woken for a read the allowance no longer lets it take:
                // hand it to an admitted worker.
                if let Some(other) = queue.pick_idle(admitting) {
                    shared.ready[other].notify_one();
                }
            }
            queue = if warm {
                let wait = (shared.tuning.idle_close - idle_for).min(ALLOWANCE_POLL);
                shared.ready[index]
                    .wait_timeout(queue, wait)
                    .unwrap_or_else(|e| e.into_inner())
                    .0
            } else {
                shared.ready[index]
                    .wait(queue)
                    .unwrap_or_else(|e| e.into_inner())
            };
        }
    }

    fn serve(
        &mut self,
        shared: &Shared,
        job: Job,
        ticket: &TicketState,
    ) -> ReadOutcome<Box<dyn Any + Send>> {
        let at = match self.pin(shared) {
            Ok(at) => at,
            Err(error) => return ReadOutcome::Unavailable(error),
        };
        let reader = self.reader.as_ref().expect("pinned on an open reader");
        if let Ok(mut interrupt) = ticket.interrupt.lock() {
            *interrupt = Some(
                reader
                    .db
                    .inner
                    .conn
                    .native_connection()
                    .get_interrupt_handle(),
            );
        }
        // Cancelled while it pinned: the interrupt was not installed yet.
        if ticket.cancelled.load(Ordering::Acquire) {
            let _ = reader.db.end_read_snapshot();
            return ReadOutcome::Failed(closed());
        }
        #[cfg(any(test, feature = "testing"))]
        if let Some(pinned) = shared.pinned.lock().ok().and_then(|pinned| pinned.clone()) {
            pinned();
        }
        REFUSED_WRITE.with(|refused| refused.set(false));
        let db = &reader.db;
        let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| job(db)));
        let refused = REFUSED_WRITE.with(|refused| refused.replace(false));
        if let Ok(mut interrupt) = ticket.interrupt.lock() {
            interrupt.take();
        }
        let ended = reader.db.end_read_snapshot();
        match (ran, ended) {
            (Err(panic), _) => {
                self.reader = None;
                ReadOutcome::Failed(Error::new(
                    ErrorCode::Storage,
                    format!("a read worker panicked: {}", panic_message(&panic)),
                ))
            }
            (Ok(_), Err(error)) => {
                self.reader = None;
                ReadOutcome::Failed(error)
            }
            (Ok(_), Ok(())) if refused => ReadOutcome::NeedsWriter,
            (Ok(value), Ok(())) => ReadOutcome::Done { value, at },
        }
    }

    /// Begin a read transaction on a reader whose caches describe its
    /// snapshot, opening a new one inside it when they may not; the
    /// snapshot's commit seq.
    /// A worker that cannot faults the pool, unless its read's cancellation
    /// interrupted it; one that can clears the fault.
    fn pin(&mut self, shared: &Shared) -> Result<u64, Error> {
        let pinned = self.pin_or_open(shared);
        match &pinned {
            Ok(_) => {
                if let Ok(mut fault) = shared.fault.lock() {
                    fault.take();
                }
            }
            Err(_) if self.cancel.load(Ordering::Acquire) => {}
            Err(error) => {
                if let Ok(mut fault) = shared.fault.lock() {
                    *fault = Some(error.to_string());
                }
            }
        }
        pinned
    }

    fn pin_or_open(&mut self, shared: &Shared) -> Result<u64, Error> {
        if let Some(reader) = &self.reader {
            let pinned = match reader.db.begin_read_snapshot() {
                Ok(pinned) => pinned,
                Err(error) => {
                    self.reader = None;
                    return Err(error);
                }
            };
            if shared.generation.started() == reader.done
                && pinned.schema_version == reader.schema_version
            {
                return Ok(pinned.seq);
            }
            let _ = reader.db.end_read_snapshot();
            self.reader = None;
        }
        let (reader, seq) = Self::open(shared, &self.cancel)?;
        self.reader = Some(reader);
        Ok(seq)
    }

    /// Open a [`Db`] inside a new read transaction, which the read it is
    /// opened for runs in; the snapshot's commit seq.
    fn open(shared: &Shared, cancel: &Arc<AtomicBool>) -> Result<(Reader, u64), Error> {
        // Before the snapshot: every write counted here is in it.
        let done = shared.generation.done();
        let file = crate::db::block_on(StoreFile::open_read_only(
            &shared.path,
            shared.vfs,
            shared.cache_kib,
        ))?;
        let conn = file.conn.native_connection();
        conn.execute_batch("BEGIN").map_err(storage)?;
        let opened = (|| {
            let schema_version = schema_version(conn)?;
            // A read is cancelled at its next steps even where no
            // statement was running when it was interrupted. That
            // includes this open, when it is for a cancelled read: it
            // fails, without faulting the pool (`pin`).
            let cancel = Arc::clone(cancel);
            conn.progress_handler(
                CANCEL_CHECK_STEPS,
                Some(move || cancel.load(Ordering::Acquire)),
            )
            .map_err(storage)?;
            Ok::<_, Error>(schema_version)
        })();
        let schema_version = match opened {
            Ok(schema_version) => schema_version,
            Err(error) => {
                let _ = conn.execute_batch("COMMIT");
                return Err(error);
            }
        };
        // A host's open that panics fails like one that errs (and faults
        // the pool, `pin`).
        let db = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| (shared.open)(file)))
            .unwrap_or_else(|panic| {
                Err(Error::new(
                    ErrorCode::Storage,
                    format!(
                        "opening a read worker's store panicked: {}",
                        panic_message(&panic)
                    ),
                ))
            })?;
        let seq = db.read_snapshot_position()?;
        shared.stats.opened.fetch_add(1, Ordering::Relaxed);
        Ok((
            Reader {
                db,
                done,
                schema_version,
                measured: Cell::new(None),
            },
            seq,
        ))
    }
}

/// One of `conn`'s memory figures (`SQLITE_DBSTATUS_*`), in bytes.
fn db_status(conn: &rusqlite::Connection, op: i32) -> u64 {
    use rusqlite::ffi;
    let (mut current, mut highwater) = (0, 0);
    // SAFETY: `conn` is open for the call; the status is read under the
    // connection's own mutex, into the two locals.
    let status =
        unsafe { ffi::sqlite3_db_status(conn.handle(), op, &mut current, &mut highwater, 0) };
    if status == ffi::SQLITE_OK {
        u64::try_from(current).unwrap_or(0)
    } else {
        0
    }
}

/// SQLite steps between a worker's checks for a cancelled read.
const CANCEL_CHECK_STEPS: i32 = 1000;

fn panic_message(panic: &Box<dyn Any + Send>) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|message| (*message).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "(no message)".to_owned())
}

fn schema_version(conn: &rusqlite::Connection) -> Result<i64, Error> {
    conn.query_row("PRAGMA schema_version", [], |row| row.get(0))
        .map_err(storage)
}

/// A worker's pinned snapshot.
pub(crate) struct Pinned {
    /// The store's commit seq inside it.
    pub(crate) seq: u64,
    pub(crate) schema_version: i64,
}

/// Whether a write to `table`, by the trigger `trigger` if any, may change
/// what a store keeps in memory: every table of Jazz's own except those
/// only rows, their history and their bookkeeping live in, whose reads
/// never go through a cache. New tables count until listed here.
pub(crate) fn feeds_caches(table: &str, trigger: Option<&str>) -> bool {
    if !table.starts_with("_jazz") {
        // Application tables and their history (`<table>__h`), and SQLite's
        // own (`sqlite_*`).
        return false;
    }
    match table {
        // Commit records.
        "_jazz_transactions" => false,
        // Every write's commit-seq triggers raise the seq row; other writes
        // there (the namespace) are cached.
        "_jazz_meta" => !trigger.is_some_and(crate::commit_seq::is_seq_trigger),
        // Author codes never change once committed, and a miss reads the
        // table (`Store::author_parts`).
        "_jazz_authors" => false,
        // A node's code is cached once its row is committed, and a node's
        // claiming author (`claim_node`) is read from the table, never
        // cached: inserts and updates change no cache. Pruning deletes
        // rows, whose codes may be reused (the writer drops them from its
        // facts), so a delete counts (see the authorizer).
        "_jazz_nodes" => false,
        // Large-value nodes are content-addressed: a cached node never
        // changes. Their bookkeeping is read where it is needed.
        _ if table.starts_with("_jazz_lv_") => false,
        _ => true,
    }
}

/// The writer's side of a pool's cache generation (see the module docs):
/// bumped while a statement that may change a cache is prepared, which is
/// before it runs and so before its commit. SQLite's authorizer names
/// every table a statement (and the triggers it fires) writes, and any
/// DDL, but only when the statement is prepared; a statement served from
/// the connection's statement cache is not prepared again, so the ones
/// that write caches are remembered by their SQL and bump at each use
/// ([`note_prepare`]).
pub(crate) struct Tracker {
    generation: CacheGeneration,
    /// The authorizer saw a cache written since this was last cleared.
    saw: AtomicBool,
    /// Cached statements that write caches, by their SQL.
    writes: Mutex<std::collections::HashSet<String>>,
}

impl Tracker {
    fn bump(&self) {
        self.saw.store(true, Ordering::Release);
        self.generation.started.fetch_add(1, Ordering::AcqRel);
    }

    /// The writer ended a transaction: if it is outside any, every write
    /// begun is visible or rolled back. (Only at a transaction's end: a
    /// statement prepared, and counted, but not yet run is never left
    /// across one.)
    fn settle(&self, conn: &rusqlite::Connection) {
        if conn.is_autocommit() {
            let started = self.generation.started.load(Ordering::Acquire);
            self.generation.done.fetch_max(started, Ordering::AcqRel);
        }
    }
}

thread_local! {
    /// The trackers of the connections on this thread, by the address of
    /// their [`rusqlite::Connection`] (a writer keeps its connection in
    /// place for its life).
    static TRACKERS: std::cell::RefCell<Vec<(usize, std::sync::Weak<Tracker>)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn tracker_for(conn: &rusqlite::Connection) -> Option<Arc<Tracker>> {
    let key = conn as *const rusqlite::Connection as usize;
    TRACKERS.with(|trackers| {
        let mut trackers = trackers.borrow_mut();
        trackers.retain(|(_, tracker)| tracker.strong_count() > 0);
        trackers
            .iter()
            .find(|(at, _)| *at == key)
            .and_then(|(_, tracker)| tracker.upgrade())
    })
}

/// Around each prepare on a native connection (`cached`: through its
/// statement cache): a statement known to write caches bumps the
/// generation again; a newly prepared one that does is remembered. A
/// no-op on untracked connections.
pub(crate) fn note_prepare<T>(
    conn: &rusqlite::Connection,
    sql: &str,
    cached: bool,
    prepare: impl FnOnce() -> T,
) -> T {
    let Some(tracker) = tracker_for(conn) else {
        return prepare();
    };
    let known = cached
        && tracker
            .writes
            .lock()
            .is_ok_and(|writes| writes.contains(sql));
    if known {
        tracker.bump();
        return prepare();
    }
    tracker.saw.store(false, Ordering::Release);
    let prepared = prepare();
    if cached
        && tracker.saw.swap(false, Ordering::AcqRel)
        && let Ok(mut writes) = tracker.writes.lock()
    {
        writes.insert(sql.to_owned());
    }
    prepared
}

/// The writer ended a transaction (or savepoint) on `conn`: once it is
/// outside any, what it began is finished ([`Tracker::settle`]). A no-op
/// on untracked connections.
pub(crate) fn note_transaction_end(conn: &rusqlite::Connection) {
    if let Some(tracker) = tracker_for(conn) {
        tracker.settle(conn);
    }
}

impl Db {
    /// Track writes that may change what this store (and so a read
    /// worker's) keeps in memory: the returned generation is bumped before
    /// each such commit becomes visible (see the module docs and
    /// [`Tracker`]). For the writer a [`ReadPool`] serves, on the thread
    /// that runs it; once per store.
    pub fn track_cache_generation(&self) -> Result<CacheGeneration, Error> {
        use rusqlite::hooks::{AuthAction, Authorization};
        let generation = CacheGeneration::default();
        let tracker = Arc::new(Tracker {
            generation: generation.clone(),
            saw: AtomicBool::new(false),
            writes: Mutex::default(),
        });
        let conn = self.inner.conn.native_connection();
        let authorized = Arc::clone(&tracker);
        conn.authorizer(Some(move |context: rusqlite::hooks::AuthContext<'_>| {
            let writes_cache = match context.action {
                AuthAction::Delete {
                    table_name: "_jazz_nodes",
                } => true,
                AuthAction::Insert { table_name }
                | AuthAction::Delete { table_name }
                | AuthAction::Update { table_name, .. } => {
                    feeds_caches(table_name, context.accessor)
                }
                AuthAction::CreateIndex { .. }
                | AuthAction::CreateTable { .. }
                | AuthAction::CreateTrigger { .. }
                | AuthAction::CreateView { .. }
                | AuthAction::DropIndex { .. }
                | AuthAction::DropTable { .. }
                | AuthAction::DropTrigger { .. }
                | AuthAction::DropView { .. }
                | AuthAction::AlterTable { .. } => true,
                _ => false,
            };
            if writes_cache {
                authorized.bump();
            }
            Authorization::Allow
        }))
        .map_err(storage)?;
        // Statements cached before now were prepared untracked.
        conn.flush_prepared_statement_cache();
        let key = conn as *const rusqlite::Connection as usize;
        TRACKERS.with(|trackers| {
            let mut trackers = trackers.borrow_mut();
            trackers.retain(|(at, _)| *at != key);
            trackers.push((key, Arc::downgrade(&tracker)));
        });
        // The tracker lives as long as the connection's authorizer.
        drop(tracker);
        Ok(generation)
    }

    /// The position of the read transaction a worker opened its [`Db`]
    /// in, taken as this store's own (see [`Self::begin_read_snapshot`]).
    pub(crate) fn read_snapshot_position(&self) -> Result<u64, Error> {
        let seq = crate::db::block_on(crate::commit_seq::read(&self.inner.conn))?.unwrap_or(0);
        self.inner.seq.set(self.inner.seq.get().max(seq));
        Ok(seq)
    }

    /// Begin the read transaction a read worker runs a read in, and take
    /// its commit seq as this store's own.
    pub(crate) fn begin_read_snapshot(&self) -> Result<Pinned, Error> {
        let inner = &self.inner;
        let conn = inner.conn.native_connection();
        conn.execute_batch("BEGIN").map_err(storage)?;
        let pinned = (|| {
            let schema_version = schema_version(conn)?;
            let seq = crate::db::block_on(crate::commit_seq::read(&inner.conn))?.unwrap_or(0);
            Ok::<_, Error>(Pinned {
                seq,
                schema_version,
            })
        })();
        match pinned {
            Ok(pinned) => {
                // Reads clamp to what the store has served through: this
                // snapshot's position, not the one it opened at.
                inner.seq.set(inner.seq.get().max(pinned.seq));
                Ok(pinned)
            }
            Err(error) => {
                let _ = conn.execute_batch("COMMIT");
                Err(error)
            }
        }
    }

    /// End the read transaction [`Self::begin_read_snapshot`] began. It
    /// commits (nothing): a rollback would count as one for the caches
    /// that forget on rollbacks.
    pub(crate) fn end_read_snapshot(&self) -> Result<(), Error> {
        let conn = self.inner.conn.native_connection();
        if conn.is_autocommit() {
            return Ok(());
        }
        conn.execute_batch("COMMIT").map_err(storage)
    }
}
