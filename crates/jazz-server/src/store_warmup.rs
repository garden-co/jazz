//! Warms a core's store into the page cache right after it opens.
//!
//! A store on a network disk (a Vercel Drive, a cloud volume) starts with an
//! empty page cache. SQLite then reads it one page at a time, each read
//! paying the disk's latency (about 9 ms on a Drive: about 1 MB/s), so for
//! minutes after a start queries crawl and time out. Reading the same file
//! in larger blocks from several readers at once runs at the disk's
//! bandwidth instead, and fills the page cache far sooner.
//!
//! The warm-up runs beside the core: connections are served while it reads,
//! and every page it has read is a page a query no longer waits for. But a
//! query's own reads share the disk with it. On a disk with a limited
//! bandwidth or number of reads per second (most cloud volumes), everything
//! the warm-up asks for beyond that limit only queues, and each page a query
//! needs waits behind that queue. So the warm-up starts with one reader and
//! uses more only while that reads clearly more (`Pace`): a Drive gets many
//! readers, a limited disk one or two, which read it about as fast. Queries
//! can still be slower than on an idle disk until it ends.
//!
//! It reads the WAL first, then the store from its start (where SQLite keeps
//! its schema and the first pages of its tables and indexes), and stops at
//! the smaller of the store's size and [`DEFAULT_SHARE_PERCENT`] of the
//! core's memory, the share past which the memory warning
//! ([`crate::memory_warning`]) fires, so the page cache it fills can't push
//! the core towards running out of memory.
//!
//! **Its file handles are never closed.** POSIX record locks belong to the
//! process, and closing *any* descriptor of a file drops all of the
//! process's locks on it, SQLite's included. A warm-up that closed its
//! handle on `jazz.sqlite` would leave the core without its locks, and
//! another process (a handover's copy) could then checkpoint and delete the
//! WAL under the live core. So [`StoreFiles::open`] opens them before the
//! store opens, and keeps them open for the life of the process.
//!
//! `posix_fadvise(WILLNEED)` would be cheaper, but it is only a hint: on a
//! FUSE disk it loads nothing. Plain parallel reads work on every disk.
//!
//! **Unix only.** Elsewhere (a Windows development machine) the warm-up finds
//! no files and does nothing: the store is on a local disk there, and handles
//! that are never closed would get in the way of deleting or replacing it.

#[cfg(unix)]
use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(unix)]
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use tracing::{info, warn};

/// The share of the core's memory the warm-up may fill: the memory
/// warning's threshold.
pub const DEFAULT_SHARE_PERCENT: u64 = crate::memory_warning::DEFAULT_THRESHOLD_PERCENT;
/// The most readers reading at once. A disk with a high latency (a Drive)
/// serves this many reads at many times the rate of one sequential reader;
/// `Pace` uses fewer where more would only queue.
pub const DEFAULT_MAX_READERS: usize = 64;
/// Bytes each read asks for: small, because a query's read waits for the
/// reads queued before it.
pub const DEFAULT_BLOCK_BYTES: usize = 256 * 1024;
/// How long the warm-up reads with one number of readers before `Pace`
/// looks at what that got.
const PACE_WINDOW: Duration = Duration::from_millis(200);
/// The blocks each reader reads in a window, on average: a window on a slow
/// or stalled disk lasts until they are read, so `Pace` never takes "too
/// little read to tell" for "no slower".
const PACE_WINDOW_BLOCKS: u64 = 4;
/// Windows without a single byte read after which the warm-up takes a read
/// for stuck and starts another reader in its place.
const STUCK_WINDOWS: u32 = 5;
/// The most stuck reads it replaces at once: a disk that hangs altogether
/// gets no more than these on top.
const MAX_STUCK: usize = 4;
/// Failed reads after which the warm-up gives up on a file.
const MAX_ERRORS: u64 = 16;

const MIB: u64 = 1024 * 1024;

/// The store's files, in the order the warm-up reads them.
const FILES: [&str; 2] = ["jazz.sqlite-wal", "jazz.sqlite"];

/// Every handle a warm-up opened, by `(device, inode)`: kept open until the
/// process exits (see the module docs), and reused by a later warm-up of the
/// same file in the same process.
#[cfg(unix)]
static KEPT: Mutex<Option<HashMap<FileId, Arc<File>>>> = Mutex::new(None);

/// A file's `(device, inode)`.
#[cfg(unix)]
type FileId = (u64, u64);

/// A kept-open handle on `path`, if it exists as a non-empty file. Never
/// opens a second handle on a file it already holds, and never closes one.
#[cfg(unix)]
fn kept_handle(path: &Path) -> Option<Arc<File>> {
    use std::os::unix::fs::MetadataExt;

    let meta = std::fs::metadata(path).ok()?;
    if !meta.is_file() || meta.len() == 0 {
        return None;
    }
    let mut kept = KEPT.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let kept = kept.get_or_insert_with(HashMap::new);
    if let Some(file) = kept.get(&(meta.dev(), meta.ino())) {
        return Some(file.clone());
    }
    let file = Arc::new(File::open(path).ok()?);
    // Key by the inode the handle has, which a rename in between may have
    // changed. The handle is kept either way: dropping it would close it.
    let key = file
        .metadata()
        .map_or((meta.dev(), meta.ino()), |meta| (meta.dev(), meta.ino()));
    let kept_file = kept.entry(key).or_insert_with(|| file.clone()).clone();
    if !Arc::ptr_eq(&kept_file, &file) {
        std::mem::forget(file);
    }
    Some(kept_file)
}

/// No warm-up off Unix (see the module docs).
#[cfg(not(unix))]
fn kept_handle(_path: &Path) -> Option<Arc<File>> {
    None
}

/// Read into `buf` from `offset`, without moving a cursor the readers share.
#[cfg(unix)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(file, buf, offset)
}

/// Never reached: off Unix there are no files to read.
#[cfg(not(unix))]
fn read_at(_file: &File, _buf: &mut [u8], _offset: u64) -> std::io::Result<usize> {
    Err(std::io::ErrorKind::Unsupported.into())
}

/// The store's files, opened before the store opens (see the module docs).
#[derive(Clone, Debug, Default)]
pub struct StoreFiles {
    files: Vec<(PathBuf, Arc<File>)>,
}

impl StoreFiles {
    /// Open the store's files in `data_dir` that exist. Call it before the
    /// store opens: its handles are never closed.
    pub fn open(data_dir: &Path) -> Self {
        Self {
            files: FILES
                .iter()
                .map(|name| data_dir.join(name))
                .filter_map(|path| kept_handle(&path).map(|file| (path, file)))
                .collect(),
        }
    }
}

/// One file of a warm-up: its handle, and how many bytes of it to read.
#[derive(Clone, Debug)]
pub struct WarmFile {
    pub path: PathBuf,
    file: Arc<File>,
    pub bytes: u64,
}

/// What one warm-up reads.
#[derive(Clone, Debug)]
pub struct WarmupPlan {
    /// The files and how many bytes of each to read, in order.
    pub files: Vec<WarmFile>,
    /// The store's total size.
    pub store_bytes: u64,
    /// What the memory budget allows.
    pub cap_bytes: u64,
}

impl WarmupPlan {
    /// The plan for `files` at their sizes now, reading at most
    /// `share_percent` of `memory_bytes`.
    pub fn new(files: &StoreFiles, memory_bytes: u64, share_percent: u64) -> Self {
        let cap_bytes = cap(memory_bytes, share_percent);
        let sized: Vec<_> = files
            .files
            .iter()
            .map(|(path, file)| (path, file, file.metadata().map_or(0, |meta| meta.len())))
            .filter(|(_, _, len)| *len > 0)
            .collect();
        let store_bytes = sized.iter().map(|(_, _, len)| *len).sum();
        let mut left = cap_bytes;
        let files = sized
            .into_iter()
            .map_while(|(path, file, len)| {
                let take = len.min(left);
                left -= take;
                (take > 0).then(|| WarmFile {
                    path: path.clone(),
                    file: file.clone(),
                    bytes: take,
                })
            })
            .collect();
        Self {
            files,
            store_bytes,
            cap_bytes,
        }
    }

    /// The bytes the warm-up reads: the smaller of the store and the cap.
    pub fn bytes(&self) -> u64 {
        self.files.iter().map(|file| file.bytes).sum()
    }
}

/// `share_percent` of `memory_bytes`.
pub fn cap(memory_bytes: u64, share_percent: u64) -> u64 {
    memory_bytes / 100 * share_percent.min(100)
}

/// The memory the warm-up sizes itself against: the core's memory limit,
/// else, as the memory warning budgets it, `per_vcpu_bytes` for each vCPU
/// (a Vercel Sandbox has no readable limit), else this machine's memory.
pub fn memory_budget(limit: Option<u64>, per_vcpu_bytes: Option<u64>) -> Option<u64> {
    if let Some(limit) = limit {
        return Some(limit);
    }
    if let Some(per_vcpu) = per_vcpu_bytes {
        let vcpus = std::thread::available_parallelism().map_or(1, |n| n.get() as u64);
        return Some(vcpus.saturating_mul(per_vcpu));
    }
    machine_memory_bytes()
}

fn machine_memory_bytes() -> Option<u64> {
    parse_mem_total(&std::fs::read_to_string("/proc/meminfo").ok()?)
}

fn parse_mem_total(meminfo: &str) -> Option<u64> {
    let line = meminfo.lines().find(|line| line.starts_with("MemTotal:"))?;
    let kib = line["MemTotal:".len()..]
        .trim()
        .strip_suffix("kB")?
        .trim()
        .parse::<u64>()
        .ok()?;
    Some(kib * 1024)
}

/// How far one core's warm-up has come, for its `/health`.
#[derive(Debug, Default)]
pub struct WarmupProgress {
    warming: AtomicBool,
    read_bytes: AtomicU64,
    of_bytes: AtomicU64,
}

impl WarmupProgress {
    /// `(read, of)` bytes while the store is warming, else `None`.
    pub fn get(&self) -> Option<(u64, u64)> {
        self.warming.load(Ordering::Acquire).then(|| {
            (
                self.read_bytes.load(Ordering::Relaxed),
                self.of_bytes.load(Ordering::Relaxed),
            )
        })
    }

    #[cfg(test)]
    pub(crate) fn set_for_test(&self, read: u64, of: u64) {
        self.read_bytes.store(read, Ordering::Relaxed);
        self.of_bytes.store(of, Ordering::Relaxed);
        self.warming.store(true, Ordering::Release);
    }
}

/// How many readers the warm-up uses, from how fast the last window read.
///
/// ```text
/// Up:   twice the readers, kept while they read at least 25% more
/// Hold: PACE_HOLD windows, then try Up or Down, in turns
/// Down: half the readers, kept while they read at least 90% as much
/// ```
///
/// It needs to know nothing about the disk, or about the queries running
/// beside it, and a wrong step (a window that read cached blocks, or shared
/// the disk with a burst of queries) is tried again `PACE_HOLD` windows
/// later: 3 s, or longer on a slow disk, whose windows last longer.
#[derive(Debug)]
struct Pace {
    readers: usize,
    max_readers: usize,
    /// Bytes per second before the step being tried.
    before: f64,
    step: PaceStep,
    try_up_next: bool,
}

#[derive(Clone, Copy, Debug)]
enum PaceStep {
    Up,
    Down,
    /// Windows left before the next try.
    Hold(u32),
}

/// Windows between two tries: 3 s, if none lasts longer than `PACE_WINDOW`.
const PACE_HOLD: PaceStep = PaceStep::Hold(15);

impl Pace {
    fn new(max_readers: usize) -> Self {
        Self {
            readers: 1,
            max_readers: max_readers.max(1),
            before: 0.0,
            step: PaceStep::Up,
            try_up_next: false,
        }
    }

    fn double(&mut self) {
        self.readers = (self.readers * 2).min(self.max_readers);
    }

    fn halve(&mut self) {
        self.readers = (self.readers / 2).max(1);
    }

    /// The last window read `rate` bytes per second with `self.readers`:
    /// set how many the next one uses.
    fn next(&mut self, rate: f64) {
        match self.step {
            PaceStep::Up if rate >= 1.25 * self.before => {
                self.before = rate;
                if self.readers < self.max_readers {
                    self.double();
                } else {
                    self.step = PACE_HOLD;
                }
            }
            PaceStep::Up => {
                self.halve();
                self.step = PACE_HOLD;
            }
            PaceStep::Down if rate >= 0.9 * self.before => {
                if self.readers > 1 {
                    self.halve();
                } else {
                    self.step = PACE_HOLD;
                }
            }
            PaceStep::Down => {
                self.double();
                self.step = PACE_HOLD;
            }
            PaceStep::Hold(left) if left > 1 => self.step = PaceStep::Hold(left - 1),
            PaceStep::Hold(_) => {
                self.before = rate;
                let up = self.try_up_next;
                self.try_up_next = !up;
                if up && self.readers < self.max_readers {
                    self.double();
                    self.step = PaceStep::Up;
                } else if !up && self.readers > 1 {
                    self.halve();
                    self.step = PaceStep::Down;
                } else {
                    self.step = PACE_HOLD;
                }
            }
        }
    }
}

/// What a finished warm-up did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WarmupOutcome {
    pub bytes: u64,
    pub elapsed: Duration,
    /// Whether it stopped early because it was asked to.
    pub stopped: bool,
    /// Reads that failed. The warm-up skips their blocks: it only ever speeds
    /// reads up, so it never retries.
    pub errors: u64,
    /// Whether it gave up on a file, after `MAX_ERRORS` failed reads in it.
    pub gave_up: bool,
    /// The most readers it used at once.
    pub peak_readers: usize,
}

/// Read `plan` with up to `max_readers` readers (`Pace`) taking `block`
/// bytes at a time, in file order, until done or `stop` is set, reporting to
/// `progress`.
pub fn warm(
    plan: &WarmupPlan,
    progress: &WarmupProgress,
    max_readers: usize,
    block: usize,
    stop: &AtomicBool,
) -> WarmupOutcome {
    warm_with(
        plan,
        progress,
        max_readers,
        block,
        stop,
        PACE_WINDOW,
        read_at,
    )
}

/// [`warm`], with the pace's window and the read itself given, for tests.
fn warm_with(
    plan: &WarmupPlan,
    progress: &WarmupProgress,
    max_readers: usize,
    block: usize,
    stop: &AtomicBool,
    pace_window: Duration,
    read_at: impl Fn(&File, &mut [u8], u64) -> std::io::Result<usize> + Sync,
) -> WarmupOutcome {
    let started = Instant::now();
    progress.read_bytes.store(0, Ordering::Relaxed);
    progress.of_bytes.store(plan.bytes(), Ordering::Relaxed);
    progress.warming.store(true, Ordering::Release);
    let read_bytes = AtomicU64::new(0);
    let mut errors = 0;
    let mut gave_up = false;
    let mut pace = Pace::new(max_readers);
    let mut peak_readers = 0;
    let mut stopped = false;
    for file in &plan.files {
        let cursor = AtomicU64::new(0);
        let failed = AtomicU64::new(0);
        // The readers from `first` on, this many, read; the others return
        // after their read. The pace may start later ones again; the ones
        // before `first` were stuck, and others took their place.
        let readers = AtomicUsize::new(pace.readers);
        let first = AtomicUsize::new(0);
        // Set by the first reader that finds nothing more to read.
        let ended = AtomicBool::new(false);
        let (end, file_end) = mpsc::channel();
        let read = |index: usize| {
            let mut buf = vec![0u8; block.max(4096)];
            loop {
                let first = first.load(Ordering::Relaxed);
                if !(first..first + readers.load(Ordering::Relaxed)).contains(&index) {
                    return false;
                }
                let offset = cursor.fetch_add(buf.len() as u64, Ordering::Relaxed);
                if stop.load(Ordering::Relaxed)
                    || ended.load(Ordering::Relaxed)
                    || offset >= file.bytes
                {
                    return true;
                }
                let want = (file.bytes - offset).min(buf.len() as u64) as usize;
                match read_at(&file.file, &mut buf[..want], offset) {
                    // The file shrank (a checkpoint truncated the WAL).
                    Ok(0) => return true,
                    Ok(read) => {
                        read_bytes.fetch_add(read as u64, Ordering::Relaxed);
                        progress
                            .read_bytes
                            .fetch_add(read as u64, Ordering::Relaxed);
                    }
                    Err(_) => {
                        if failed.fetch_add(1, Ordering::Relaxed) + 1 >= MAX_ERRORS {
                            return true;
                        }
                    }
                }
            }
        };
        let (read, ended) = (&read, &ended);
        std::thread::scope(|scope| {
            let mut running: Vec<std::thread::ScopedJoinHandle<'_, ()>> = Vec::new();
            loop {
                let from = first.load(Ordering::Relaxed);
                let stuck = running[..from]
                    .iter()
                    .filter(|reader| !reader.is_finished())
                    .count();
                peak_readers = peak_readers.max(stuck + pace.readers);
                for index in from..from + pace.readers {
                    if running
                        .get(index)
                        .is_some_and(|reader| !reader.is_finished())
                    {
                        continue;
                    }
                    let end = end.clone();
                    let reader = scope.spawn(move || {
                        if read(index) {
                            ended.store(true, Ordering::Relaxed);
                            let _ = end.send(());
                        }
                    });
                    if index < running.len() {
                        running[index] = reader;
                    } else {
                        running.push(reader);
                    }
                }
                let window = Instant::now();
                let before = read_bytes.load(Ordering::Relaxed);
                let enough = PACE_WINDOW_BLOCKS * (pace.readers * block.max(4096)) as u64;
                let (mut read, mut quiet) = (0, 0);
                while read < enough && quiet < STUCK_WINDOWS {
                    if file_end.recv_timeout(pace_window).is_ok() {
                        // The scope waits for the reads in flight.
                        return;
                    }
                    let now = read_bytes.load(Ordering::Relaxed) - before;
                    quiet = if now == read { quiet + 1 } else { 0 };
                    read = now;
                }
                if read >= enough {
                    pace.next(read as f64 / window.elapsed().as_secs_f64());
                } else if stuck < MAX_STUCK {
                    first.store(from + 1, Ordering::Relaxed);
                }
                readers.store(pace.readers, Ordering::Relaxed);
            }
        });
        let failed = failed.into_inner();
        errors += failed;
        gave_up |= failed >= MAX_ERRORS;
        if stop.load(Ordering::Relaxed) {
            stopped = true;
            break;
        }
    }
    progress.warming.store(false, Ordering::Release);
    WarmupOutcome {
        bytes: read_bytes.into_inner(),
        elapsed: started.elapsed(),
        stopped,
        errors,
        gave_up,
        peak_readers,
    }
}

/// A warm-up running in the background; dropping it stops it after the
/// reads in flight.
pub struct WarmupGuard {
    stop: Arc<AtomicBool>,
}

impl Drop for WarmupGuard {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// Start warming `files` on their own threads, logging when it starts and
/// ends, and reporting to `progress`. `None` when there is nothing to read.
pub fn spawn(
    files: &StoreFiles,
    memory_bytes: Option<u64>,
    progress: Arc<WarmupProgress>,
) -> Option<WarmupGuard> {
    let Some(memory_bytes) = memory_bytes else {
        info!("Store warm-up: skipped, no memory size to cap it at");
        return None;
    };
    let plan = WarmupPlan::new(files, memory_bytes, DEFAULT_SHARE_PERCENT);
    if plan.bytes() == 0 {
        return None;
    }
    let capped = if plan.bytes() < plan.store_bytes {
        format!(
            " (capped at {DEFAULT_SHARE_PERCENT}% of {} MiB of memory)",
            memory_bytes / MIB
        )
    } else {
        String::new()
    };
    info!(
        "Store warm-up: reading {} MiB of the {} MiB store{capped}",
        plan.bytes() / MIB,
        plan.store_bytes / MIB,
    );
    let stop = Arc::new(AtomicBool::new(false));
    let guard = WarmupGuard { stop: stop.clone() };
    let spawned = std::thread::Builder::new()
        .name("jazz-store-warmup".into())
        .spawn(move || {
            let outcome = warm(
                &plan,
                &progress,
                DEFAULT_MAX_READERS,
                DEFAULT_BLOCK_BYTES,
                &stop,
            );
            let secs = outcome.elapsed.as_secs_f64();
            let line = format!(
                "Store warm-up: {} {} MiB in {secs:.1}s ({:.0} MiB/s, up to {} at once)",
                if outcome.stopped {
                    "stopped after"
                } else {
                    "read"
                },
                outcome.bytes / MIB,
                outcome.bytes as f64 / MIB as f64 / secs.max(0.001),
                match outcome.peak_readers {
                    1 => "1 read".to_owned(),
                    readers => format!("{readers} reads"),
                },
            );
            if outcome.errors > 0 {
                warn!(
                    "{line}; {} read{} failed{}",
                    outcome.errors,
                    if outcome.errors == 1 { "" } else { "s" },
                    if outcome.gave_up {
                        ", so it ended early"
                    } else {
                        ""
                    }
                );
            } else {
                info!("{line}");
            }
        });
    match spawned {
        Ok(_) => Some(guard),
        Err(error) => {
            warn!("Store warm-up: could not start: {error}");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    //! Lower-level tests: what the warm-up does is fill the page cache, which
    //! no client API shows. These check what it reads, in which order, where
    //! it stops, and that it leaves SQLite's locks alone; the cold-start
    //! effect on queries is measured in the PR.
    use super::*;

    const GIB: u64 = 1024 * MIB;

    fn store(dir: &Path, main: usize, wal: usize) -> StoreFiles {
        std::fs::write(dir.join("jazz.sqlite"), vec![7u8; main]).unwrap();
        if wal > 0 {
            std::fs::write(dir.join("jazz.sqlite-wal"), vec![9u8; wal]).unwrap();
        }
        StoreFiles::open(dir)
    }

    fn sizes(plan: &WarmupPlan) -> Vec<(PathBuf, u64)> {
        plan.files
            .iter()
            .map(|file| (file.path.clone(), file.bytes))
            .collect()
    }

    fn run(plan: &WarmupPlan, readers: usize, block: usize) -> WarmupOutcome {
        warm(
            plan,
            &WarmupProgress::default(),
            readers,
            block,
            &AtomicBool::new(false),
        )
    }

    /// A store smaller than its share of memory is read whole, its WAL
    /// first (the WAL holds the newest pages).
    #[test]
    fn reads_the_whole_store_when_memory_allows() {
        let dir = tempfile::tempdir().unwrap();
        let files = store(dir.path(), 300_000, 50_000);
        let plan = WarmupPlan::new(&files, 100 * MIB, 70);
        assert_eq!(plan.store_bytes, 350_000);
        assert_eq!(
            sizes(&plan),
            vec![
                (dir.path().join("jazz.sqlite-wal"), 50_000),
                (dir.path().join("jazz.sqlite"), 300_000),
            ]
        );
        let outcome = run(&plan, 4, 64 * 1024);
        assert_eq!(
            (outcome.bytes, outcome.stopped, outcome.errors),
            (350_000, false, 0)
        );
    }

    /// The cap: 70% of 1 MiB is 734,000 bytes, so the warm-up reads the WAL
    /// whole and only the store's first 684,000 bytes, and the page cache it
    /// fills stays under the memory warning's threshold.
    #[test]
    fn stops_at_the_share_of_memory() {
        let dir = tempfile::tempdir().unwrap();
        let files = store(dir.path(), 2_000_000, 50_000);
        let plan = WarmupPlan::new(&files, MIB, 70);
        assert_eq!(plan.cap_bytes, MIB / 100 * 70);
        assert_eq!(
            sizes(&plan),
            vec![
                (dir.path().join("jazz.sqlite-wal"), 50_000),
                (dir.path().join("jazz.sqlite"), plan.cap_bytes - 50_000),
            ]
        );
        assert_eq!(run(&plan, 3, 100_000).bytes, plan.cap_bytes);
    }

    /// A warm-up starts with one reader, however many it may use. The store
    /// is smaller than the four blocks the first window reads, so it ends
    /// before the pace could change.
    #[test]
    fn a_warm_up_starts_with_one_reader() {
        let dir = tempfile::tempdir().unwrap();
        let files = store(dir.path(), 200_000, 0);
        let outcome = run(&WarmupPlan::new(&files, GIB, 70), 64, 64 * 1024);
        assert_eq!((outcome.bytes, outcome.peak_readers), (200_000, 1));
    }

    /// Warm a store of `blocks` 4 KiB blocks with up to 64 readers, 5 ms
    /// windows and `read` in place of the disk's reads, which gets each
    /// read's block number.
    fn warm_from(blocks: usize, read: impl Fn(u64) -> std::io::Result<()> + Sync) -> WarmupOutcome {
        let dir = tempfile::tempdir().unwrap();
        let files = store(dir.path(), blocks * 4096, 0);
        warm_with(
            &WarmupPlan::new(&files, GIB, 70),
            &WarmupProgress::default(),
            64,
            4096,
            &AtomicBool::new(false),
            Duration::from_millis(5),
            |_, buf, offset| read(offset / 4096).map(|()| buf.len()),
        )
    }

    /// One unreadable spot costs only its own block.
    #[test]
    fn a_failed_read_skips_its_block() {
        let outcome = warm_from(100, |block| match block {
            10 => Err(std::io::ErrorKind::Other.into()),
            _ => Ok(()),
        });
        assert_eq!((outcome.bytes, outcome.errors), (99 * 4096, 1));
        assert!(!outcome.gave_up);
    }

    /// A disk whose reads all fail is not read to the end: the warm-up gives
    /// up after `MAX_ERRORS`.
    #[test]
    fn many_failed_reads_end_the_warm_up() {
        let outcome = warm_from(10_000, |_| Err(std::io::ErrorKind::Other.into()));
        assert_eq!(outcome.bytes, 0);
        assert!(outcome.gave_up);
        // Each reader may have one more read in flight.
        let most = MAX_ERRORS + outcome.peak_readers as u64;
        assert!((MAX_ERRORS..most).contains(&outcome.errors), "{outcome:?}");
    }

    /// Failed reads count per file: a WAL the warm-up gave up on doesn't make
    /// it give up on the store at its first failed read.
    #[test]
    fn failed_reads_count_per_file() {
        let dir = tempfile::tempdir().unwrap();
        let (main, wal) = (100 * 4096, 40 * 4096);
        let files = store(dir.path(), main, wal);
        let outcome = warm_with(
            &WarmupPlan::new(&files, GIB, 70),
            &WarmupProgress::default(),
            64,
            4096,
            &AtomicBool::new(false),
            Duration::from_millis(5),
            |file, buf, offset| {
                if file.metadata()?.len() == wal as u64 || offset == 10 * 4096 {
                    return Err(std::io::ErrorKind::Other.into());
                }
                Ok(buf.len())
            },
        );
        assert_eq!(outcome.bytes, 99 * 4096, "all of the store but one block");
        assert!(outcome.gave_up, "on the WAL");
    }

    /// The first read hangs until everything else is read, while there is
    /// only one reader: another one takes its place.
    #[test]
    fn a_stuck_read_does_not_stop_the_warm_up() {
        let others = Mutex::new(0);
        let read_all = std::sync::Condvar::new();
        let held_up = AtomicBool::new(false);
        let outcome = warm_from(200, |block| {
            let mut read = others.lock().unwrap();
            if block > 0 {
                *read += 1;
                read_all.notify_all();
                return Ok(());
            }
            let (_read, waited) = read_all
                .wait_timeout_while(read, Duration::from_secs(30), |read| *read < 199)
                .unwrap();
            held_up.store(waited.timed_out(), Ordering::Relaxed);
            Ok(())
        });
        assert!(!held_up.into_inner(), "the stuck read held up the others");
        assert_eq!((outcome.bytes, outcome.errors), (200 * 4096, 0));
    }

    /// A disk that hangs altogether gets only `MAX_STUCK` readers on top of
    /// its one, however long it hangs, and is read whole once it is back.
    #[test]
    fn a_hanging_disk_gets_few_readers() {
        let hangs_until = Instant::now() + Duration::from_millis(500);
        let waiting = AtomicUsize::new(0);
        let most_waiting = AtomicUsize::new(0);
        let outcome = warm_from(200, |_| {
            let left = hangs_until.saturating_duration_since(Instant::now());
            if !left.is_zero() {
                most_waiting.fetch_max(
                    waiting.fetch_add(1, Ordering::Relaxed) + 1,
                    Ordering::Relaxed,
                );
                std::thread::sleep(left);
            }
            Ok(())
        });
        assert_eq!(outcome.bytes, 200 * 4096);
        assert!(most_waiting.into_inner() <= 1 + MAX_STUCK);
    }

    /// A disk that is only slow, each read taking longer than a window and
    /// one at a time, is not taken for stuck: it keeps few readers.
    #[test]
    fn a_slow_disk_gets_few_readers() {
        let disk = Mutex::new(());
        let outcome = warm_from(60, |_| {
            let _one_at_a_time = disk.lock().unwrap();
            std::thread::sleep(Duration::from_millis(8));
            Ok(())
        });
        assert_eq!(outcome.bytes, 60 * 4096);
        assert!(outcome.peak_readers <= 8, "{outcome:?}");
    }

    /// Pace a warm-up for `windows` windows on a disk that gives each reader
    /// `per_reader` MiB/s, and all of them at most `limit`: the readers of
    /// each window.
    fn paced(pace: &mut Pace, windows: usize, per_reader: f64, limit: f64) -> Vec<usize> {
        (0..windows)
            .map(|_| {
                let readers = pace.readers;
                pace.next((readers as f64 * per_reader).min(limit) * MIB as f64);
                readers
            })
            .collect()
    }

    /// On a limited disk (a cloud volume) more readers read no more, they
    /// only make queries' reads wait: the warm-up tries more now and then,
    /// for one window, and otherwise keeps to the fewest that use the disk.
    #[test]
    fn a_limited_disk_gets_few_readers() {
        // One reader nearly fills it.
        let mut pace = Pace::new(64);
        let readers = paced(&mut pace, 1000, 110.0, 125.0);
        assert_eq!(readers[..4], [1, 2, 1, 1]);
        assert_eq!(readers.iter().max(), Some(&2));
        let more = readers.iter().filter(|readers| **readers > 1).count();
        assert!(more <= 40, "{more} of 1000 windows used a second reader");

        // It takes two to fill it.
        let mut pace = Pace::new(64);
        let readers = paced(&mut pace, 1000, 70.0, 125.0);
        assert_eq!(readers[..5], [1, 2, 4, 2, 2]);
        let more = readers.iter().filter(|readers| **readers > 2).count();
        assert!(more <= 40, "{more} of 1000 windows used over two readers");
    }

    /// A Drive takes 9 ms for each read but serves many at once: 256 KiB
    /// per 9 ms is 28 MiB/s for one reader, and the warm-up is at full speed
    /// after six windows (1.2 s).
    #[test]
    fn a_disk_with_a_high_latency_gets_many_readers() {
        let mut pace = Pace::new(64);
        let readers = paced(&mut pace, 1000, 28.0, 10_000.0);
        assert_eq!(readers[..8], [1, 2, 4, 8, 16, 32, 64, 64]);
        let fewer = readers.iter().filter(|readers| **readers < 64).count();
        assert!(fewer <= 50, "{fewer} of 1000 windows used fewer readers");
    }

    /// A misleading window corrects itself: a Drive whose first blocks were
    /// cached (one reader looks faster than two) still gets its readers.
    #[test]
    fn a_misleading_window_is_tried_again() {
        let mut pace = Pace::new(64);
        pace.next(5_000.0 * MIB as f64);
        paced(&mut pace, 3, 28.0, 10_000.0);
        assert_eq!(pace.readers, 1, "two readers looked slower than the cache");
        paced(&mut pace, 50, 28.0, 10_000.0);
        assert_eq!(pace.readers, 64);
    }

    /// A cap under the WAL's size reads only part of the WAL, nothing of
    /// the store.
    #[test]
    fn a_cap_smaller_than_the_wal_reads_only_the_wal() {
        let dir = tempfile::tempdir().unwrap();
        let files = store(dir.path(), 5_000, 1_000);
        let plan = WarmupPlan::new(&files, 1_000, 70);
        assert_eq!(
            sizes(&plan),
            vec![(dir.path().join("jazz.sqlite-wal"), 700)]
        );
    }

    /// A data dir with no store yet (a first start) starts no warm-up.
    #[test]
    fn nothing_to_read_without_a_store() {
        let dir = tempfile::tempdir().unwrap();
        let files = StoreFiles::open(dir.path());
        assert_eq!(WarmupPlan::new(&files, GIB, 70).bytes(), 0);
        assert!(spawn(&files, Some(GIB), Default::default()).is_none());
    }

    /// A core that stops while warming (its guard dropped) reads no more.
    #[test]
    fn a_stopped_warm_up_reads_nothing_more() {
        let dir = tempfile::tempdir().unwrap();
        let files = store(dir.path(), 1_000_000, 0);
        let plan = WarmupPlan::new(&files, GIB, 70);
        let outcome = warm(
            &plan,
            &WarmupProgress::default(),
            2,
            4096,
            &AtomicBool::new(true),
        );
        assert_eq!((outcome.bytes, outcome.stopped), (0, true));
    }

    /// Two cores' warm-ups report their own progress: alice's warm-up
    /// neither shows in bob's `/health` nor clears it.
    #[test]
    fn progress_is_per_core() {
        let dir = tempfile::tempdir().unwrap();
        let files = store(dir.path(), 100_000, 0);
        let plan = WarmupPlan::new(&files, GIB, 70);
        let (alice, bob) = (WarmupProgress::default(), WarmupProgress::default());
        bob.set_for_test(0, 5);
        warm(&plan, &alice, 1, 4096, &AtomicBool::new(false));
        assert_eq!(alice.get(), None, "alice is done warming");
        assert_eq!(bob.get(), Some((0, 5)), "bob's progress is his own");
    }

    /// The memory the cap is a share of: the core's limit, else the memory
    /// warning's vCPU budget (a Vercel Sandbox), else the machine's.
    #[test]
    fn budget_prefers_the_limit_then_vcpus_then_the_machine() {
        assert_eq!(memory_budget(Some(123), Some(456)), Some(123));
        let vcpus = std::thread::available_parallelism().unwrap().get() as u64;
        assert_eq!(memory_budget(None, Some(MIB)), Some(vcpus * MIB));
        assert_eq!(
            parse_mem_total("MemTotal:        8291464 kB\nMemFree: 1 kB\n"),
            Some(8_291_464 * 1024)
        );
    }

    /// Whether this process holds a POSIX record lock on the file `probe`
    /// is open on. It asks the kernel with `F_OFD_GETLK`: an open file
    /// description lock conflicts with a traditional POSIX lock even when
    /// this same process holds it, so the kernel reports SQLite's lock with
    /// this process's pid. (Reading `/proc/locks` instead is racy: it is
    /// generated in chunks, so a line can be skipped while other tests take
    /// and release locks.) `probe` must be a handle that is never closed,
    /// such as a kept warm-up handle, or the check itself would drop the
    /// locks.
    #[cfg(target_os = "linux")]
    fn holds_posix_lock(probe: &File) -> bool {
        use std::os::fd::AsRawFd;
        // SAFETY: a zeroed `flock` is a valid value, and `fcntl` only writes
        // into it.
        let mut lock: libc::flock = unsafe { std::mem::zeroed() };
        lock.l_type = libc::F_WRLCK as libc::c_short;
        lock.l_whence = libc::SEEK_SET as libc::c_short;
        // `l_len` 0: the whole file, whatever byte SQLite locks.
        // SAFETY: a valid fd and a valid `flock` for `F_OFD_GETLK`.
        let result = unsafe { libc::fcntl(probe.as_raw_fd(), libc::F_OFD_GETLK, &mut lock) };
        assert_eq!(
            result,
            0,
            "F_OFD_GETLK: {}",
            std::io::Error::last_os_error()
        );
        lock.l_type != libc::F_UNLCK as libc::c_short
            && lock.l_pid == std::process::id() as libc::pid_t
    }

    /// The warm-up keeps the core's SQLite locks: alice's connection holds
    /// its WAL-mode lock on `jazz.sqlite` before, during and after a
    /// warm-up in the same process. A warm-up that closed its own handle on
    /// the file would drop that lock, since POSIX locks belong to the
    /// process (the control at the end shows it), and another process could
    /// then checkpoint and delete the WAL under the live core.
    ///
    /// ```
    /// StoreFiles::open ──► alice opens the store (lock) ──► warm ──► lock still held
    /// control: open + close one more handle ─────────────────────► lock gone
    /// ```
    #[cfg(target_os = "linux")]
    #[test]
    fn warming_leaves_the_stores_locks_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jazz.sqlite");
        {
            let setup = rusqlite::Connection::open(&path).unwrap();
            setup
                .execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE t(x BLOB);")
                .unwrap();
            for _ in 0..200 {
                setup
                    .execute("INSERT INTO t VALUES (randomblob(1000))", [])
                    .unwrap();
            }
        }
        let files = StoreFiles::open(dir.path());
        // The warm-up's kept handle on the store: never closed, so asking
        // through it can't drop any lock.
        let probe = kept_handle(&path).unwrap();
        assert!(!holds_posix_lock(&probe), "no lock before alice opens it");
        let alice = rusqlite::Connection::open(&path).unwrap();
        let rows: i64 = alice
            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 200);
        assert!(
            holds_posix_lock(&probe),
            "a WAL-mode connection holds a lock on the store"
        );

        assert!(run(&WarmupPlan::new(&files, GIB, 70), 4, 4096).bytes > 0);
        assert!(
            holds_posix_lock(&probe),
            "the warm-up left alice's lock alone"
        );
        // A second warm-up in the same process reuses the kept handles.
        let again = StoreFiles::open(dir.path());
        run(&WarmupPlan::new(&again, GIB, 70), 2, 4096);
        drop(again);
        drop(files);
        assert!(
            holds_posix_lock(&probe),
            "dropping StoreFiles closes nothing"
        );

        // Control: closing any other handle on the file drops alice's lock.
        drop(File::open(&path).unwrap());
        assert!(
            !holds_posix_lock(&probe),
            "closing a handle drops the process's locks"
        );
        drop(alice);
    }
}
