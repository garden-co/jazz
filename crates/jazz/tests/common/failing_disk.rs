//! SQLite's default file layer, where a chosen read, write, sync or truncate of
//! the current thread fails.

use std::cell::Cell;
use std::ffi::{c_char, c_int, c_void};
use std::sync::OnceLock;

use rusqlite::ffi;

pub const NAME: &str = "send_failing_disk";

thread_local! {
    static LEFT: Cell<u32> = const { Cell::new(0) };
    static LASTS: Cell<bool> = const { Cell::new(false) };
    static FAILED: Cell<bool> = const { Cell::new(false) };
}

/// Fail this thread's `nth` disk operation from now, and all after it if
/// it `lasts`.
pub fn fail(nth: u32, lasts: bool) {
    LEFT.set(nth);
    LASTS.set(lasts);
    FAILED.set(false);
}

/// Stop failing: whether any operation failed.
pub fn stop() -> bool {
    LEFT.set(0);
    FAILED.take()
}

/// Whether an operation failed since [`fail`].
pub fn failed() -> bool {
    FAILED.get()
}

fn fails() -> bool {
    match LEFT.get() {
        0 => return false,
        1 => FAILED.set(true),
        left => {
            LEFT.set(left - 1);
            return false;
        }
    }
    if !LASTS.get() {
        LEFT.set(0);
    }
    true
}

static VFS: OnceLock<usize> = OnceLock::new();
static FILE: OnceLock<ffi::sqlite3_io_methods> = OnceLock::new();

fn vfs() -> *mut ffi::sqlite3_vfs {
    *VFS.get().unwrap() as *mut ffi::sqlite3_vfs
}

fn file() -> &'static ffi::sqlite3_io_methods {
    FILE.get().unwrap()
}

// SAFETY, for each: the file was opened by the default layer, whose own
// function gets what SQLite passed.
unsafe extern "C" fn read(
    at: *mut ffi::sqlite3_file,
    to: *mut c_void,
    len: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    if fails() {
        return ffi::SQLITE_IOERR_READ;
    }
    unsafe { file().xRead.unwrap()(at, to, len, offset) }
}

unsafe extern "C" fn write(
    at: *mut ffi::sqlite3_file,
    from: *const c_void,
    len: c_int,
    offset: ffi::sqlite3_int64,
) -> c_int {
    if fails() {
        return ffi::SQLITE_IOERR_WRITE;
    }
    unsafe { file().xWrite.unwrap()(at, from, len, offset) }
}

unsafe extern "C" fn sync(at: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    if fails() {
        return ffi::SQLITE_IOERR_FSYNC;
    }
    unsafe { file().xSync.unwrap()(at, flags) }
}

unsafe extern "C" fn truncate(at: *mut ffi::sqlite3_file, len: ffi::sqlite3_int64) -> c_int {
    if fails() {
        return ffi::SQLITE_IOERR_TRUNCATE;
    }
    unsafe { file().xTruncate.unwrap()(at, len) }
}

unsafe extern "C" fn open(
    _: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    at: *mut ffi::sqlite3_file,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    // SAFETY: SQLite calls this as it would the default layer's own.
    unsafe {
        let opened = (*vfs()).xOpen.unwrap()(vfs(), name, at, flags, out);
        if !(*at).pMethods.is_null() {
            let mut methods = std::ptr::read((*at).pMethods);
            FILE.get_or_init(|| std::ptr::read((*at).pMethods));
            methods.xRead = Some(read);
            methods.xWrite = Some(write);
            methods.xSync = Some(sync);
            methods.xTruncate = Some(truncate);
            (*at).pMethods = Box::leak(Box::new(methods));
        }
        opened
    }
}

pub fn register() {
    static ONCE: OnceLock<()> = OnceLock::new();
    ONCE.get_or_init(|| {
        // SAFETY: a copy of the default layer under its own name, kept
        // for the life of the process.
        unsafe {
            let found = ffi::sqlite3_vfs_find(std::ptr::null());
            VFS.set(found as usize).unwrap();
            let mut vfs = std::ptr::read(found);
            vfs.zName = c"send_failing_disk".as_ptr();
            vfs.pNext = std::ptr::null_mut();
            vfs.xOpen = Some(open);
            assert_eq!(ffi::sqlite3_vfs_register(Box::leak(Box::new(vfs)), 0), 0);
        }
    });
}
