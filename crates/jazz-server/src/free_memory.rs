//! Handing freed memory back to the system.
//!
//! glibc keeps what a program frees for its next allocations, and gives the
//! system only what lies at the end of an arena. After a burst such as a
//! deployment, which compiles every schema version it ships, a server can
//! hold several times what it uses until it exits.

/// Give the system the memory glibc holds free, in every arena. Takes
/// milliseconds, up to tens with hundreds of MB to give back, and an
/// allocation may wait while its arena is trimmed: call it once after a
/// burst, off the async threads.
///
/// Elsewhere (macOS, Windows, musl) it does nothing. Under another Rust
/// allocator (the npm package uses mimalloc) it reaches only what C code
/// such as SQLite allocated from glibc.
pub(crate) fn give_back() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: takes no pointers and is thread-safe; it locks each arena
    // while it trims it.
    unsafe {
        libc::malloc_trim(0);
    }
}
