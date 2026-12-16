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
//! They must describe the snapshot each read runs at. Two signals say
//! they may not:
//!
//! - the writer's cache generation ([`Db::track_cache_generation`]),
//!   bumped as the writer prepares any statement that writes one of
//!   Jazz's own tables other than the ones only rows and their
//!   bookkeeping live in ([`feeds_caches`]), or changes the schema. It is
//!   bumped before that statement runs, and so before its commit is
//!   visible, and a worker reads it after pinning its snapshot: a snapshot
//!   that holds such a commit always sees its bump;
//! - the file's `schema_version`, read inside the snapshot, which any DDL
//!   moves.
//!
//! On either, the worker drops its [`Db`] and opens a new one, inside the
//! new snapshot, before it runs the read. A bump for a commit past the
//! snapshot, or one that rolled back, only costs that reopen.
//!
//! # Cancellation and failures
//!
//! Dropping (or cancelling) a [`ReadTicket`] cancels its read: one still
//! queued never runs, and one running is interrupted at its next SQLite
//! step; either way no outcome is kept. A read that panics fails alone
//! ([`ReadOutcome::Failed`]) and its worker opens a new [`Db`]. A worker
//! that cannot open one fails the reads it takes, and marks the pool
//! faulted ([`ReadPool::fault`]): the host decides whether to serve those
//! reads on the writer.

use std::any::Any;
use std::collections::VecDeque;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

use crate::host::StoreFile;
use crate::options::{Error, ErrorCode};
use crate::values::storage;

use super::Db;

/// Opens a worker's [`Db`] on the read-only file it is handed, configured
/// as the host configures its writer. Runs on the worker's thread.
pub type OpenReader = Arc<dyn Fn(StoreFile) -> Result<Db, Error> + Send + Sync>;

/// Wakes the writer's host to take finished reads.
pub type Wake = Arc<dyn Fn() + Send + Sync>;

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
    generation: Arc<AtomicU64>,
    queue: Mutex<Queue>,
    ready: Condvar,
    /// The read each worker is running, cancelled when the pool drops.
    running: Mutex<Vec<Option<Arc<TicketState>>>>,
    wake: Wake,
    stats: Stats,
    fault: Mutex<Option<String>>,
    #[cfg(any(test, feature = "testing"))]
    pinned: Mutex<Option<Wake>>,
}

#[derive(Default)]
struct Queue {
    jobs: VecDeque<Queued>,
    closed: bool,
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
}

/// The outcome of a read a worker took.
#[derive(Debug)]
pub enum ReadOutcome<R> {
    /// The read's value, read at the store's commit seq `at`.
    Done { value: R, at: u64 },
    /// The read would have written: run it on the writer.
    NeedsWriter,
    /// The read failed on the worker: it panicked, or the worker could not
    /// open its store.
    Failed(Error),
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
}

impl TicketState {
    fn cancel(&self) {
        if self.cancelled.swap(true, Ordering::AcqRel) {
            return;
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
        })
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
        generation: Arc<AtomicU64>,
        config: ReadPoolConfig,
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
            ready: Condvar::new(),
            running: Mutex::new(vec![None; config.workers]),
            wake,
            stats: Stats::default(),
            fault: Mutex::default(),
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
                .spawn(move || Worker::default().run(&shared, index))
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
            drop(queue);
            self.shared.ready.notify_one();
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
            queued: self
                .shared
                .queue
                .lock()
                .map_or(0, |queue| queue.jobs.len() as u64),
        }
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
            ReadOutcome::Failed(_) => &shared.stats.failed,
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
        self.shared.ready.notify_all();
        for join in self.joins.drain(..) {
            let _ = join.join();
        }
    }
}

fn closed() -> Error {
    Error::new(ErrorCode::Closed, "the read pool is closed")
}

/// A worker's [`Db`] and what its caches were loaded under.
struct Reader {
    db: Db,
    generation: u64,
    schema_version: i64,
}

#[derive(Default)]
struct Worker {
    reader: Option<Reader>,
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

impl Worker {
    fn run(mut self, shared: &Shared, index: usize) {
        while let Some(Queued { job, ticket }) = Self::next(shared, index) {
            if ticket.cancelled.load(Ordering::Acquire) {
                shared.stats.cancelled.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let outcome = self.serve(shared, job, &ticket);
            if let Ok(mut running) = shared.running.lock() {
                running[index] = None;
            }
            ReadPool::finish(shared, &ticket, outcome);
        }
        // Closes the worker's connection before the pool's drop returns.
        self.reader.take();
    }

    /// The next read, noted as worker `index`'s while it runs (under the
    /// queue's lock, so the pool's drop cancels it whether queued or
    /// running).
    fn next(shared: &Shared, index: usize) -> Option<Queued> {
        let mut queue = shared.queue.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(queued) = queue.jobs.pop_front() {
                if let Ok(mut running) = shared.running.lock() {
                    running[index] = Some(Arc::clone(&queued.ticket));
                }
                return Some(queued);
            }
            if queue.closed {
                return None;
            }
            queue = shared.ready.wait(queue).unwrap_or_else(|e| e.into_inner());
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
            Err(error) => return ReadOutcome::Failed(error),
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
    /// snapshot, opening a new one when they may not; the snapshot's
    /// commit seq.
    fn pin(&mut self, shared: &Shared) -> Result<u64, Error> {
        loop {
            if self.reader.is_none() {
                match Self::open(shared) {
                    Ok(reader) => {
                        if let Ok(mut fault) = shared.fault.lock() {
                            fault.take();
                        }
                        self.reader = Some(reader);
                    }
                    Err(error) => {
                        if let Ok(mut fault) = shared.fault.lock() {
                            *fault = Some(error.to_string());
                        }
                        return Err(error);
                    }
                }
            }
            let reader = self.reader.as_ref().expect("opened above");
            let pinned = reader.db.begin_read_snapshot()?;
            if shared.generation.load(Ordering::Acquire) == reader.generation
                && pinned.schema_version == reader.schema_version
            {
                return Ok(pinned.seq);
            }
            let _ = reader.db.end_read_snapshot();
            self.reader = None;
        }
    }

    fn open(shared: &Shared) -> Result<Reader, Error> {
        // Read before the snapshot: a bump it misses is for a commit the
        // snapshot does not hold.
        let generation = shared.generation.load(Ordering::Acquire);
        let file = crate::db::block_on(StoreFile::open_read_only(
            &shared.path,
            shared.vfs,
            shared.cache_kib,
        ))?;
        file.conn
            .native_connection()
            .execute_batch("BEGIN")
            .map_err(storage)?;
        let schema_version = schema_version(file.conn.native_connection())?;
        let db = (shared.open)(file)?;
        db.inner
            .conn
            .native_connection()
            .execute_batch("COMMIT")
            .map_err(storage)?;
        shared.stats.opened.fetch_add(1, Ordering::Relaxed);
        Ok(Reader {
            db,
            generation,
            schema_version,
        })
    }
}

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
    generation: Arc<AtomicU64>,
    /// The authorizer saw a cache written since this was last cleared.
    saw: AtomicBool,
    /// Cached statements that write caches, by their SQL.
    writes: Mutex<std::collections::HashSet<String>>,
}

impl Tracker {
    fn bump(&self) {
        self.saw.store(true, Ordering::Release);
        self.generation.fetch_add(1, Ordering::AcqRel);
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

impl Db {
    /// Track writes that may change what this store (and so a read
    /// worker's) keeps in memory: the returned generation is bumped before
    /// each such commit becomes visible (see the module docs and
    /// [`Tracker`]). For the writer a [`ReadPool`] serves, on the thread
    /// that runs it; once per store.
    pub fn track_cache_generation(&self) -> Result<Arc<AtomicU64>, Error> {
        use rusqlite::hooks::{AuthAction, Authorization};
        let generation = Arc::new(AtomicU64::new(0));
        let tracker = Arc::new(Tracker {
            generation: Arc::clone(&generation),
            saw: AtomicBool::new(false),
            writes: Mutex::default(),
        });
        let conn = self.inner.conn.native_connection();
        let authorized = Arc::clone(&tracker);
        conn.authorizer(Some(move |context: rusqlite::hooks::AuthContext<'_>| {
            let writes_cache = match context.action {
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
