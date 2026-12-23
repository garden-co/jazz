//! The Rust twin of ../blood: the same small core, SQLite binding and workloads.
pub mod client;
pub mod core;
pub mod map;
pub mod saver;
pub mod sqlite;
pub mod storage;
pub mod types;
#[cfg(target_family = "wasm")]
mod wasm;
pub mod wire;
pub mod work;

#[test]
fn matches_the_blood_checksum() {
    assert_eq!(work::all(2000), 0x876654e5793c922c)
}
