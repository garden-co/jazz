//! The Wasm exports, for calling from JavaScript. SQLite is in memory here.
use crate::{core::*, sqlite::*, storage::*, types::*, work::*};
use std::alloc::{Layout, alloc, dealloc};

#[unsafe(no_mangle)]
extern "C" fn mj_all(n: u32) -> u64 {
    all(n as u64)
}
/// `n` commits through the core, without saving.
#[unsafe(no_mangle)]
extern "C" fn mj_ingest(n: u32) -> u64 {
    let mut core = Core::new(schema());
    ingest(&mut core, &commits(n as u64, 42));
    state_sum(&core)
}
/// The same commits, with rows and history saved to SQLite and read back; 0 on an SQLite error.
#[unsafe(no_mangle)]
extern "C" fn mj_durable(n: u32) -> u64 {
    saved(&commits(n as u64, 42)).unwrap_or(0)
}
fn saved(all: &[Vec<u8>]) -> Result<u64> {
    let db = Db::open(c":memory:")?;
    let mut core = Core::new(schema());
    ingest_saved(&db, &mut core, all)?;
    let listed = saved_lists(&db, state_sum(&core))?;
    history_sum(&db, listed)
}

/// SQLite's memory (sqlite/wasm_host.c), under the names Blood's runtime uses.
#[unsafe(no_mangle)]
unsafe extern "C" fn blood_alloc(n: usize, align: usize) -> *mut u8 {
    match Layout::from_size_align(n, align) {
        Ok(l) if n > 0 => unsafe { alloc(l) },
        _ => std::ptr::null_mut(),
    }
}
#[unsafe(no_mangle)]
unsafe extern "C" fn blood_free(p: *mut u8, n: usize) {
    unsafe { dealloc(p, Layout::from_size_align_unchecked(n, 16)) }
}
