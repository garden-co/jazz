//! Warns when a core's memory is running out: when what the store holds in
//! memory plus the rows live subscriptions hold nears the core's memory.
//!
//! It only warns. Nothing is resized, shed or refused: the storage cache
//! governor ([`crate::resources::CacheBudgetGovernor`]) and the egress budget
//! keep doing what they do. The warning goes to the core's log, at most once
//! per [`MemoryWarningConfig::every`], and while memory stays over the
//! threshold its text rides on the core's app responses
//! ([`MEMORY_WARNING_HEADER`]), so the backend that started the core can log
//! it too.

use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The response header that carries a core's current memory warning to the
/// backend in front of it.
pub const MEMORY_WARNING_HEADER: &str = "x-jazz-memory-warning";

/// The share of the core's memory past which it warns.
pub const DEFAULT_THRESHOLD_PERCENT: u64 = 70;
/// The core logs the warning at most this often.
pub const DEFAULT_EVERY: Duration = Duration::from_secs(10 * 60);
/// How often the core checks.
pub const CHECK_INTERVAL: Duration = Duration::from_secs(10);

const GIB: u64 = 1024 * 1024 * 1024;
const MIB: u64 = 1024 * 1024;

/// Where the core's memory budget comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoryBudget {
    /// The core's memory limit: its cgroup's, or the one it was started with.
    Limit(u64),
    /// `vcpus` times the memory each vCPU comes with, when no cgroup limit
    /// is readable (a Vercel Sandbox: 2 GiB per vCPU).
    Vcpus { vcpus: u64, per_vcpu_bytes: u64 },
}

impl MemoryBudget {
    /// The memory limit if there is one (the cgroup's), else `vcpus` times
    /// `per_vcpu_bytes`.
    pub fn detect(limit: Option<u64>, vcpus: u64, per_vcpu_bytes: u64) -> Self {
        match limit {
            Some(limit) => Self::Limit(limit),
            None => Self::Vcpus {
                vcpus: vcpus.max(1),
                per_vcpu_bytes,
            },
        }
    }

    pub fn bytes(&self) -> u64 {
        match *self {
            Self::Limit(limit) => limit,
            Self::Vcpus {
                vcpus,
                per_vcpu_bytes,
            } => vcpus.saturating_mul(per_vcpu_bytes),
        }
    }

    fn describe(&self) -> String {
        match *self {
            Self::Limit(limit) => format!("{}, its memory limit", size(limit)),
            Self::Vcpus {
                vcpus,
                per_vcpu_bytes,
            } => format!(
                "{} for {vcpus} vCPU{} at {} each",
                size(vcpus.saturating_mul(per_vcpu_bytes)),
                if vcpus == 1 { "" } else { "s" },
                size(per_vcpu_bytes)
            ),
        }
    }
}

/// How a host turns the warning on ([`crate::run_until`]).
#[derive(Clone, Debug)]
pub struct MemoryWarningOptions {
    /// The core, as its host names it (a Vercel Sandbox's name).
    pub core: String,
    /// Memory per vCPU, for a core with no readable memory limit.
    pub per_vcpu_bytes: u64,
    pub threshold_percent: u64,
    pub every: Duration,
}

impl MemoryWarningOptions {
    /// The config for `app`, with the budget from `limit` or this
    /// machine's vCPUs.
    pub fn config(self, app: String, limit: Option<u64>) -> MemoryWarningConfig {
        let vcpus = std::thread::available_parallelism().map_or(1, |n| n.get() as u64);
        MemoryWarningConfig {
            app,
            core: self.core,
            budget: MemoryBudget::detect(limit, vcpus, self.per_vcpu_bytes),
            threshold_percent: self.threshold_percent,
            every: self.every,
        }
    }
}

/// What the warning watches and says.
#[derive(Clone, Debug)]
pub struct MemoryWarningConfig {
    /// The app, as its alerts name it.
    pub app: String,
    /// The core, as its host names it (a Vercel Sandbox's name).
    pub core: String,
    pub budget: MemoryBudget,
    pub threshold_percent: u64,
    /// The core logs the warning at most this often.
    pub every: Duration,
}

impl MemoryWarningConfig {
    /// What the store's memory plus the held rows must reach to warn.
    pub fn threshold_bytes(&self) -> u64 {
        self.budget.bytes() / 100 * self.threshold_percent
    }

    /// The line the core logs at start: the warning is on, and where it
    /// fires. Not a warning itself, so it says "armed", not "past".
    pub fn armed_line(&self) -> String {
        let mib = |bytes: u64| (bytes + MIB / 2) / MIB;
        format!(
            "Memory warning armed: warns past {}% of {} MiB ({} MiB)",
            self.threshold_percent,
            mib(self.budget.bytes()),
            mib(self.threshold_bytes())
        )
    }
}

/// One reading of the core's memory.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemorySample {
    /// What the store holds in memory now (SQLite's pages and caches).
    pub store_bytes: u64,
    /// Rows live subscriptions hold, each shared result counted once.
    pub held_rows: u64,
    /// An estimate of those rows' bytes.
    pub held_bytes: u64,
}

impl MemorySample {
    pub fn total_bytes(&self) -> u64 {
        self.store_bytes.saturating_add(self.held_bytes)
    }
}

/// The outcome of one check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryCheck {
    /// The warning while memory is over the threshold, else `None`.
    pub current: Option<String>,
    /// Whether to log it now: the first check over the threshold, then at
    /// most once per [`MemoryWarningConfig::every`].
    pub log: bool,
}

/// Decides, check by check, whether the core warns.
#[derive(Debug)]
pub struct MemoryWarning {
    config: MemoryWarningConfig,
    logged_at: Option<Instant>,
}

impl MemoryWarning {
    pub fn new(config: MemoryWarningConfig) -> Self {
        Self {
            config,
            logged_at: None,
        }
    }

    pub fn config(&self) -> &MemoryWarningConfig {
        &self.config
    }

    /// Check one sample taken at `now`.
    pub fn check(&mut self, sample: MemorySample, now: Instant) -> MemoryCheck {
        let budget = self.config.budget.bytes();
        let threshold = self.config.threshold_bytes();
        if budget == 0 || sample.total_bytes() < threshold {
            return MemoryCheck {
                current: None,
                log: false,
            };
        }
        let log = self
            .logged_at
            .is_none_or(|at| now.saturating_duration_since(at) >= self.config.every);
        if log {
            self.logged_at = Some(now);
        }
        MemoryCheck {
            current: Some(self.message(sample)),
            log,
        }
    }

    /// The warning's text: one line of ASCII, so it fits a header.
    fn message(&self, sample: MemorySample) -> String {
        let config = &self.config;
        let budget = config.budget.bytes();
        let percent = sample.total_bytes().saturating_mul(100) / budget.max(1);
        format!(
            "app {app} (core {core}) is running low on memory: the store holds {store} in memory \
             and live subscriptions hold {rows} row{s} (about {held}), together {total}, \
             {percent}% of the core's {budget}. Past {threshold}% it risks running out. \
             To make room: give the core more vCPUs (2 GiB of memory each), which applies from \
             its next session (`vercel sandbox config vcpus {core} <count>`, then \
             `vercel sandbox stop {core}`; the next request resumes it), or open fewer or \
             narrower subscriptions, or self-host the core on a larger machine.",
            app = config.app,
            core = config.core,
            store = size(sample.store_bytes),
            rows = sample.held_rows,
            s = if sample.held_rows == 1 { "" } else { "s" },
            held = size(sample.held_bytes),
            total = size(sample.total_bytes()),
            budget = config.budget.describe(),
            threshold = config.threshold_percent,
        )
    }
}

fn size(bytes: u64) -> String {
    if bytes >= GIB {
        format!("{:.1} GiB", bytes as f64 / GIB as f64)
    } else {
        format!("{} MiB", bytes / MIB)
    }
}

/// The warning the core's responses carry now. Process-wide, like the
/// storage cache budget: one core per process serves with a warning
/// ([`crate::run_until`]).
static CURRENT: Mutex<Option<String>> = Mutex::new(None);

/// The warning to send on responses, if memory is over the threshold.
pub fn current() -> Option<String> {
    CURRENT.lock().ok().and_then(|current| current.clone())
}

/// Watch `store`'s memory every [`CHECK_INTERVAL`] until dropped.
pub(crate) async fn watch(mut warning: MemoryWarning, store: crate::runtime::AppStore) {
    let mut interval = tokio::time::interval(CHECK_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let held = store.held_rows();
        let sample = MemorySample {
            store_bytes: crate::storage_cache::resident_bytes() as u64,
            held_rows: held.rows,
            held_bytes: held.bytes,
        };
        let check = warning.check(sample, Instant::now());
        if check.log
            && let Some(text) = &check.current
        {
            tracing::warn!(
                app = %warning.config().app,
                core = %warning.config().core,
                store_bytes = sample.store_bytes,
                held_rows = sample.held_rows,
                held_bytes = sample.held_bytes,
                budget_bytes = warning.config().budget.bytes(),
                "memory warning: {text}"
            );
        }
        set_current(check.current);
    }
}

/// Clears the process's warning when its core stops.
pub(crate) struct WatchGuard(pub(crate) tokio::task::JoinHandle<()>);

impl Drop for WatchGuard {
    fn drop(&mut self) {
        self.0.abort();
        set_current(None);
    }
}

pub(crate) fn set_current(warning: Option<String>) {
    if let Ok(mut current) = CURRENT.lock() {
        *current = warning;
    }
}

/// Adds the current warning, if any, to a response.
pub(crate) async fn add_header(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let mut response = next.run(request).await;
    if let Some(warning) = current()
        && let Ok(value) = axum::http::HeaderValue::from_str(&warning)
    {
        response.headers_mut().insert(MEMORY_WARNING_HEADER, value);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    fn warning(budget: MemoryBudget) -> MemoryWarning {
        MemoryWarning::new(MemoryWarningConfig {
            app: "00000000-0000-0000-0000-000000000001".into(),
            core: "jazz-prj-test-production".into(),
            budget,
            threshold_percent: DEFAULT_THRESHOLD_PERCENT,
            every: Duration::from_secs(600),
        })
    }

    fn sample(store_mib: u64, held_rows: u64, held_mib: u64) -> MemorySample {
        MemorySample {
            store_bytes: store_mib * MIB,
            held_rows,
            held_bytes: held_mib * MIB,
        }
    }

    #[test]
    fn the_budget_is_the_memory_limit_when_there_is_one() {
        assert_eq!(
            MemoryBudget::detect(Some(3 * GIB), 2, 2 * GIB),
            MemoryBudget::Limit(3 * GIB)
        );
        let vcpus = MemoryBudget::detect(None, 2, 2 * GIB);
        assert_eq!(
            vcpus,
            MemoryBudget::Vcpus {
                vcpus: 2,
                per_vcpu_bytes: 2 * GIB
            }
        );
        assert_eq!(vcpus.bytes(), 4 * GIB);
    }

    /// The start-up line says the warning is on and where it fires, in words
    /// that don't read as the warning itself (which says "running low").
    #[test]
    fn the_start_up_line_says_where_it_fires_without_sounding_an_alarm() {
        let line = warning(MemoryBudget::Limit(16 * GIB)).config().armed_line();
        assert_eq!(
            line,
            "Memory warning armed: warns past 70% of 16384 MiB (11469 MiB)"
        );
        assert!(!line.contains("running low"));
        let vcpus = warning(MemoryBudget::detect(None, 1, 2 * GIB));
        assert_eq!(
            vcpus.config().armed_line(),
            "Memory warning armed: warns past 70% of 2048 MiB (1434 MiB)"
        );
    }

    #[test]
    fn stays_quiet_below_the_threshold() {
        // 70% of 2 GiB is 1433.6 MiB.
        let mut warning = warning(MemoryBudget::Limit(2 * GIB));
        let now = Instant::now();
        for (store, rows, held) in [(0, 0, 0), (800, 10_000, 600), (1000, 50_000, 433)] {
            let check = warning.check(sample(store, rows, held), now);
            assert_eq!(check.current, None, "{store} + {held} MiB is under 70%");
            assert!(!check.log);
        }
    }

    #[test]
    fn warns_once_over_the_threshold_then_at_most_once_per_window() {
        let mut warning = warning(MemoryBudget::Limit(2 * GIB));
        let start = Instant::now();
        let over = sample(900, 40_000, 600);

        let first = warning.check(over, start);
        assert!(first.log, "the first check over the threshold logs");
        let text = first.current.expect("over the threshold");
        for part in [
            "app 00000000-0000-0000-0000-000000000001",
            "core jazz-prj-test-production",
            "the store holds 900 MiB in memory",
            "hold 40000 rows (about 600 MiB)",
            "together 1.5 GiB, 73% of the core's 2.0 GiB, its memory limit",
            "vercel sandbox config vcpus jazz-prj-test-production <count>",
            "vercel sandbox stop jazz-prj-test-production",
            "fewer or narrower subscriptions",
            "self-host",
        ] {
            assert!(text.contains(part), "{part:?} missing from {text:?}");
        }
        assert!(text.is_ascii(), "the warning fits a header");

        // Still over: it stays current but isn't logged again in the window,
        // even after dipping under the threshold.
        let later = warning.check(over, start + Duration::from_secs(60));
        assert!(later.current.is_some() && !later.log);
        assert_eq!(
            warning
                .check(sample(10, 1, 1), start + Duration::from_secs(120))
                .current,
            None
        );
        assert!(!warning.check(over, start + Duration::from_secs(300)).log);

        // Once the window has passed, it logs again.
        assert!(warning.check(over, start + Duration::from_secs(600)).log);
        assert!(!warning.check(over, start + Duration::from_secs(900)).log);
    }

    #[test]
    fn names_the_vcpus_without_a_cgroup_limit() {
        let mut warning = warning(MemoryBudget::detect(None, 1, 2 * GIB));
        let check = warning.check(sample(1200, 3, 300), Instant::now());
        let text = check.current.expect("1.5 GiB of 2 GiB is over 70%");
        assert!(
            text.contains("of the core's 2.0 GiB for 1 vCPU at 2.0 GiB each"),
            "{text}"
        );
        assert!(text.contains("hold 3 rows"), "{text}");
    }
}
