//! The process-wide SQLite memory budget.
//!
//! SQLite recycles page-cache memory to stay under its soft heap limit, so
//! lowering the limit trades storage reads for memory continuously, and a
//! store never fails a request for lack of cache.

/// How many read workers each store may keep a connection open for, as
/// the memory governor allows (`usize::MAX`: all of them). Lowered under
/// memory pressure before the SQLite budget is.
pub fn read_worker_allowance() -> std::sync::Arc<std::sync::atomic::AtomicUsize> {
    static ALLOWANCE: std::sync::LazyLock<std::sync::Arc<std::sync::atomic::AtomicUsize>> =
        std::sync::LazyLock::new(|| {
            std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(usize::MAX))
        });
    std::sync::Arc::clone(&ALLOWANCE)
}

/// Read worker pools running in this process (each counts once while it
/// runs): the memory governor sheds workers only when there are some.
pub(crate) static READ_POOLS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Set the budget; `None` is unbounded.
pub fn set_budget(bytes: Option<usize>) {
    let limit = bytes.map_or(0, |bytes| i64::try_from(bytes).unwrap_or(i64::MAX));
    // SAFETY: a plain setter on SQLite's global allocator state; it is
    // thread-safe in SQLite's default (serialized) threading mode.
    unsafe {
        rusqlite::ffi::sqlite3_soft_heap_limit64(limit);
    }
}

/// Memory SQLite currently holds.
pub fn resident_bytes() -> usize {
    // SAFETY: reads a counter SQLite maintains under its own mutex.
    let used = unsafe { rusqlite::ffi::sqlite3_memory_used() };
    usize::try_from(used).unwrap_or(0)
}

/// The current budget, or `None` when unbounded.
pub fn budget() -> Option<usize> {
    // SAFETY: a negative argument only reads the current limit.
    let limit = unsafe { rusqlite::ffi::sqlite3_soft_heap_limit64(-1) };
    (limit > 0).then(|| usize::try_from(limit).unwrap_or(usize::MAX))
}
