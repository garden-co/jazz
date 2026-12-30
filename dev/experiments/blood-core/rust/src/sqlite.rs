//! A small binding to the C SQLite, the same as the Blood one: connections, prepared statements,
//! bound values.
use std::{
    ffi::{CStr, c_char, c_int, c_void},
    marker::PhantomData,
    ptr,
};

type Raw = *mut c_void;

unsafe extern "C" {
    fn sqlite3_open_v2(
        path: *const c_char,
        db: *mut Raw,
        flags: c_int,
        vfs: *const c_char,
    ) -> c_int;
    fn sqlite3_close(db: Raw) -> c_int;
    fn sqlite3_exec(db: Raw, sql: *const c_char, callback: Raw, arg: Raw, message: Raw) -> c_int;
    fn sqlite3_prepare_v2(
        db: Raw,
        sql: *const c_char,
        len: c_int,
        st: *mut Raw,
        tail: Raw,
    ) -> c_int;
    fn sqlite3_step(st: Raw) -> c_int;
    fn sqlite3_reset(st: Raw) -> c_int;
    fn sqlite3_finalize(st: Raw) -> c_int;
    fn sqlite3_bind_int64(st: Raw, i: c_int, v: i64) -> c_int;
    fn sqlite3_bind_null(st: Raw, i: c_int) -> c_int;
    fn sqlite3_bind_text(st: Raw, i: c_int, v: *const u8, len: c_int, free: isize) -> c_int;
    fn sqlite3_bind_blob(st: Raw, i: c_int, v: *const u8, len: c_int, free: isize) -> c_int;
    fn sqlite3_column_int64(st: Raw, i: c_int) -> i64;
    fn sqlite3_column_blob(st: Raw, i: c_int) -> *const u8;
    fn sqlite3_column_bytes(st: Raw, i: c_int) -> c_int;
}

const ROW: c_int = 100;
const DONE: c_int = 101;
/// `READWRITE | CREATE | URI | NOMUTEX`, as rusqlite opens.
const OPEN_FLAGS: c_int = 0x8046;
/// `SQLITE_TRANSIENT`: SQLite copies the bytes before the call returns.
const TRANSIENT: isize = -1;

/// A SQLite result code other than success.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Error(pub i32);
pub type Result<T> = std::result::Result<T, Error>;

fn check(code: c_int) -> Result<()> {
    if code == 0 { Ok(()) } else { Err(Error(code)) }
}

pub struct Db(Raw);
pub struct Stmt<'db>(Raw, PhantomData<&'db Db>);

// SAFETY, for every call below: a `Db` and a `Stmt` hold live handles until dropped, a `Stmt` can't
// outlive its `Db`, strings end in a zero byte, and SQLite copies what is bound.
impl Db {
    pub fn open(path: &CStr) -> Result<Db> {
        let mut db = Db(ptr::null_mut());
        check(unsafe { sqlite3_open_v2(path.as_ptr(), &mut db.0, OPEN_FLAGS, ptr::null()) })?;
        Ok(db)
    }
    /// Run one or more statements that take no values.
    pub fn exec(&self, sql: &CStr) -> Result<()> {
        check(unsafe {
            sqlite3_exec(
                self.0,
                sql.as_ptr(),
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
            )
        })
    }
    pub fn prepare(&self, sql: &CStr) -> Result<Stmt<'_>> {
        let mut st = Stmt(ptr::null_mut(), PhantomData);
        check(unsafe { sqlite3_prepare_v2(self.0, sql.as_ptr(), -1, &mut st.0, ptr::null_mut()) })?;
        Ok(st)
    }
}
impl Drop for Db {
    fn drop(&mut self) {
        unsafe { sqlite3_close(self.0) };
    }
}
impl Drop for Stmt<'_> {
    fn drop(&mut self) {
        unsafe { sqlite3_finalize(self.0) };
    }
}

impl Stmt<'_> {
    /// Advance to the next row: true for a row, false when there are no more.
    pub fn step(&mut self) -> Result<bool> {
        match unsafe { sqlite3_step(self.0) } {
            ROW => Ok(true),
            DONE => Ok(false),
            code => Err(Error(code)),
        }
    }
    pub fn reset(&mut self) -> Result<()> {
        check(unsafe { sqlite3_reset(self.0) })
    }
    /// Run a statement that returns no rows, and make it ready to run again.
    pub fn run(&mut self) -> Result<()> {
        // Resetting also reports what went wrong in the step.
        unsafe { sqlite3_step(self.0) };
        self.reset()
    }
    pub fn bind_int(&mut self, i: i32, v: i64) -> Result<()> {
        check(unsafe { sqlite3_bind_int64(self.0, i, v) })
    }
    pub fn bind_null(&mut self, i: i32) -> Result<()> {
        check(unsafe { sqlite3_bind_null(self.0, i) })
    }
    pub fn bind_text(&mut self, i: i32, v: &str) -> Result<()> {
        check(unsafe { sqlite3_bind_text(self.0, i, v.as_ptr(), len(v.len()), TRANSIENT) })
    }
    pub fn bind_blob(&mut self, i: i32, v: &[u8]) -> Result<()> {
        check(unsafe { sqlite3_bind_blob(self.0, i, v.as_ptr(), len(v.len()), TRANSIENT) })
    }
    pub fn column_int(&self, i: i32) -> i64 {
        unsafe { sqlite3_column_int64(self.0, i) }
    }
    /// Copy a text or blob column into `out`, replacing what it held.
    pub fn column_into(&self, i: i32, out: &mut Vec<u8>) {
        out.clear();
        unsafe {
            let from = sqlite3_column_blob(self.0, i);
            let n = sqlite3_column_bytes(self.0, i) as usize;
            if n > 0 {
                out.extend_from_slice(std::slice::from_raw_parts(from, n))
            }
        }
    }
}
fn len(n: usize) -> c_int {
    c_int::try_from(n).expect("a value over 2 GB")
}
