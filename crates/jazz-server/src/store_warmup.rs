//! Warms a core's store into the page cache right after it opens.
//!
//! A store on a network disk (a Vercel Drive, a cloud volume) starts with an
//! empty page cache. SQLite then reads it one page at a time, each read
//! paying the disk's latency (about 9 ms on a Drive: about 1 MB/s), so for
//! minutes after a start queries crawl and time out. Reading the same file
//! in large blocks from several readers at once runs at the disk's
//! bandwidth instead, and fills the page cache in seconds.
//!
//! The warm-up runs beside the core: connections are served while it reads,
//! and every page it has read is a page a query no longer waits for. It
//! reads the WAL first, then the store from its start (where SQLite keeps
//! its schema and the first pages of its tables and indexes), and stops at
//! the smaller of the store's size and [`DEFAULT_SHARE_PERCENT`] of the
//! core's memory, the share past which the memory warning
//! ([`crate::memory_warning`]) fires, so the page cache it fills can't push
//! the core towards running out of memory.
//!
//! `posix_fadvise(WILLNEED)` would be cheaper, but it is only a hint: on a
//! FUSE disk it loads nothing. Plain parallel reads work on every disk.

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tracing::info;

/// The share of the core's memory the warm-up may fill: the memory
/// warning's threshold.
pub const DEFAULT_SHARE_PERCENT: u64 = crate::memory_warning::DEFAULT_THRESHOLD_PERCENT;
/// Readers reading at once. A network disk serves parallel reads at many
/// times the rate of one sequential reader.
pub const DEFAULT_READERS: usize = 16;
/// Bytes each read asks for.
pub const DEFAULT_BLOCK_BYTES: usize = 2 * 1024 * 1024;

const MIB: u64 = 1024 * 1024;

/// The store's files, in the order the warm-up reads them.
const FILES: [&str; 2] = ["jazz.sqlite-wal", "jazz.sqlite"];

/// What one warm-up reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WarmupPlan {
    /// The files and how many bytes of each to read, in order.
    pub files: Vec<(PathBuf, u64)>,
    /// The store's total size.
    pub store_bytes: u64,
    /// What the memory budget allows.
    pub cap_bytes: u64,
}

impl WarmupPlan {
    /// The plan for the store in `data_dir`, reading at most
    /// `share_percent` of `memory_bytes`.
    pub fn for_data_dir(data_dir: &Path, memory_bytes: u64, share_percent: u64) -> Self {
        let sizes = FILES
            .iter()
            .map(|name| data_dir.join(name))
            .filter_map(|path| {
                let meta = std::fs::metadata(&path).ok()?;
                (meta.is_file() && meta.len() > 0).then_some((path, meta.len()))
            })
            .collect();
        Self::new(sizes, cap(memory_bytes, share_percent))
    }

    /// The plan for `files` (with their sizes), reading at most `cap_bytes`.
    pub fn new(files: Vec<(PathBuf, u64)>, cap_bytes: u64) -> Self {
        let store_bytes = files.iter().map(|(_, len)| *len).sum();
        let mut left = cap_bytes;
        let files = files
            .into_iter()
            .map_while(|(path, len)| {
                let take = len.min(left);
                left -= take;
                (take > 0).then_some((path, take))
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
        self.files.iter().map(|(_, len)| *len).sum()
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

/// How far the warm-up has come, for `/health`. Process-wide, like the
/// memory warning: one core per process warms its store.
static WARMING: AtomicBool = AtomicBool::new(false);
static WARMED_BYTES: AtomicU64 = AtomicU64::new(0);
static WARMING_BYTES: AtomicU64 = AtomicU64::new(0);

/// `(read, of)` bytes while the store is warming, else `None`.
pub fn progress() -> Option<(u64, u64)> {
    WARMING.load(Ordering::Acquire).then(|| {
        (
            WARMED_BYTES.load(Ordering::Relaxed),
            WARMING_BYTES.load(Ordering::Relaxed),
        )
    })
}

/// What a finished warm-up did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WarmupOutcome {
    pub bytes: u64,
    pub elapsed: Duration,
    /// Whether it stopped early because it was asked to.
    pub stopped: bool,
}

/// Read `plan` with `readers` readers taking `block` bytes at a time, in
/// file order, until done or `stop` is set. Errors (a file that vanished)
/// end the warm-up quietly: it only ever speeds reads up.
pub fn warm(plan: &WarmupPlan, readers: usize, block: usize, stop: &AtomicBool) -> WarmupOutcome {
    let started = Instant::now();
    WARMED_BYTES.store(0, Ordering::Relaxed);
    WARMING_BYTES.store(plan.bytes(), Ordering::Relaxed);
    WARMING.store(true, Ordering::Release);
    let read_bytes = AtomicU64::new(0);
    let mut stopped = false;
    for (path, len) in &plan.files {
        let Ok(file) = File::open(path) else { continue };
        let cursor = AtomicU64::new(0);
        std::thread::scope(|scope| {
            for _ in 0..readers.max(1) {
                scope.spawn(|| {
                    let mut buf = vec![0u8; block.max(4096)];
                    loop {
                        if stop.load(Ordering::Relaxed) {
                            return;
                        }
                        let offset = cursor.fetch_add(buf.len() as u64, Ordering::Relaxed);
                        if offset >= *len {
                            return;
                        }
                        let want = (*len - offset).min(buf.len() as u64) as usize;
                        match file.read_at(&mut buf[..want], offset) {
                            Ok(0) | Err(_) => return,
                            Ok(read) => {
                                read_bytes.fetch_add(read as u64, Ordering::Relaxed);
                                WARMED_BYTES.fetch_add(read as u64, Ordering::Relaxed);
                            }
                        }
                    }
                });
            }
        });
        if stop.load(Ordering::Relaxed) {
            stopped = true;
            break;
        }
    }
    WARMING.store(false, Ordering::Release);
    WarmupOutcome {
        bytes: read_bytes.into_inner(),
        elapsed: started.elapsed(),
        stopped,
    }
}

/// A warm-up running in the background; dropping it stops it.
pub struct WarmupGuard {
    stop: Arc<AtomicBool>,
}

impl Drop for WarmupGuard {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// Start warming the store in `data_dir` on its own threads, logging when
/// it starts and ends. `None` when there is nothing to read.
pub fn spawn(data_dir: &Path, memory_bytes: Option<u64>) -> Option<WarmupGuard> {
    let Some(memory_bytes) = memory_bytes else {
        info!("Store warm-up: skipped, no memory size to cap it at");
        return None;
    };
    let plan = WarmupPlan::for_data_dir(data_dir, memory_bytes, DEFAULT_SHARE_PERCENT);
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
        "Store warm-up: reading {} MiB of the {} MiB store{capped} with {DEFAULT_READERS} readers",
        plan.bytes() / MIB,
        plan.store_bytes / MIB,
    );
    let stop = Arc::new(AtomicBool::new(false));
    let guard = WarmupGuard { stop: stop.clone() };
    let spawned = std::thread::Builder::new()
        .name("jazz-store-warmup".into())
        .spawn(move || {
            let outcome = warm(&plan, DEFAULT_READERS, DEFAULT_BLOCK_BYTES, &stop);
            let secs = outcome.elapsed.as_secs_f64();
            info!(
                "Store warm-up: {} {} MiB in {secs:.1}s ({:.0} MiB/s)",
                if outcome.stopped {
                    "stopped after"
                } else {
                    "read"
                },
                outcome.bytes / MIB,
                outcome.bytes as f64 / MIB as f64 / secs.max(0.001),
            );
        });
    match spawned {
        Ok(_) => Some(guard),
        Err(error) => {
            tracing::warn!("Store warm-up: could not start: {error}");
            None
        }
    }
}

#[cfg(test)]
mod tests {
    //! Lower-level tests: what the warm-up does is fill the page cache, which
    //! no client API shows. These check what it reads, in which order, and
    //! where it stops; the cold-start effect on queries is measured in the PR.
    use super::*;

    const GIB: u64 = 1024 * MIB;

    fn store(dir: &Path, main: usize, wal: usize) {
        std::fs::write(dir.join("jazz.sqlite"), vec![7u8; main]).unwrap();
        if wal > 0 {
            std::fs::write(dir.join("jazz.sqlite-wal"), vec![9u8; wal]).unwrap();
        }
    }

    /// A store smaller than its share of memory is read whole, its WAL
    /// first (the WAL holds the newest pages).
    #[test]
    fn reads_the_whole_store_when_memory_allows() {
        let dir = tempfile::tempdir().unwrap();
        store(dir.path(), 300_000, 50_000);
        let plan = WarmupPlan::for_data_dir(dir.path(), 100 * MIB, 70);
        assert_eq!(plan.store_bytes, 350_000);
        assert_eq!(plan.bytes(), 350_000);
        assert_eq!(plan.files[0].0, dir.path().join("jazz.sqlite-wal"));
        let outcome = warm(&plan, 4, 64 * 1024, &AtomicBool::new(false));
        assert_eq!(outcome.bytes, 350_000);
        assert!(!outcome.stopped);
    }

    /// The cap: 70% of 1 MiB is 734,000 bytes, so the warm-up reads the WAL
    /// whole and only the store's first 684,000 bytes, and the page cache it
    /// fills stays under the memory warning's threshold.
    #[test]
    fn stops_at_the_share_of_memory() {
        let dir = tempfile::tempdir().unwrap();
        store(dir.path(), 2_000_000, 50_000);
        let plan = WarmupPlan::for_data_dir(dir.path(), MIB, 70);
        assert_eq!(plan.cap_bytes, MIB / 100 * 70);
        assert_eq!(plan.bytes(), plan.cap_bytes);
        assert_eq!(
            plan.files,
            vec![
                (dir.path().join("jazz.sqlite-wal"), 50_000),
                (dir.path().join("jazz.sqlite"), plan.cap_bytes - 50_000),
            ]
        );
        let outcome = warm(&plan, 3, 100_000, &AtomicBool::new(false));
        assert_eq!(outcome.bytes, plan.cap_bytes);
    }

    /// A cap under the WAL's size reads only part of the WAL, nothing of
    /// the store.
    #[test]
    fn a_cap_smaller_than_the_wal_reads_only_the_wal() {
        let plan = WarmupPlan::new(
            vec![("wal".into(), 1_000), ("main".into(), 5_000)],
            cap(1_000, 70),
        );
        assert_eq!(plan.files, vec![(PathBuf::from("wal"), 700)]);
    }

    /// A data dir with no store yet (a first start) starts no warm-up.
    #[test]
    fn nothing_to_read_without_a_store() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(WarmupPlan::for_data_dir(dir.path(), GIB, 70).bytes(), 0);
        assert!(spawn(dir.path(), Some(GIB)).is_none());
    }

    /// A core that stops while warming (its guard dropped) reads no more.
    #[test]
    fn a_stopped_warm_up_reads_nothing_more() {
        let dir = tempfile::tempdir().unwrap();
        store(dir.path(), 1_000_000, 0);
        let plan = WarmupPlan::for_data_dir(dir.path(), GIB, 70);
        let outcome = warm(&plan, 2, 4096, &AtomicBool::new(true));
        assert_eq!(outcome.bytes, 0);
        assert!(outcome.stopped);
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
}
