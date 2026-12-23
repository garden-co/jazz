//! The benchmark program:
//!
//!     minijazz memory [COMMITS] [ROUNDS]   the core alone
//!     minijazz plain FILE                  SQL alone
//!     minijazz durable FILE [COMMITS]      the core, saving to SQLite
use minijazz::{core::*, sqlite::*, storage::*, types::*, work::*};
use std::{ffi::CString, process::exit, time::Instant};

#[cfg(not(target_family = "wasm"))]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn time(name: &str, work: impl FnOnce() -> u64) {
    let t = Instant::now();
    let sum = work();
    println!("{name} {} {sum}", t.elapsed().as_nanos());
}
fn memory(n: u64, rounds: u64) {
    println!("check 0 {}", all(2000));
    let commits = commits(n, 42);
    let mut base = Core::new(schema());
    println!("state {} {}", ingest(&mut base, &commits), state_sum(&base));
    for _ in 0..rounds {
        let mut plain = Core::new(schema());
        time("ingest", || ingest(&mut plain, &commits));
        let mut watched = Core::new(schema());
        subscribe_projects(&mut watched);
        let mut messages = Vec::new();
        time("fanout", || {
            messages = fanout(&mut watched, &commits);
            messages.len() as u64
        });
        time("replicate", || replicate(&messages));
        time("query", || queries(&base, 50));
        time("history", || history(&base, n * 10));
        time("roundtrip", || round_trip(n));
    }
}
fn stored(file: &str, mode: &str, n: u64) -> Result<Times> {
    let db = Db::open(&CString::new(file).expect("a file name without zero bytes"))?;
    use_wal(&db)?;
    if mode == "plain" {
        plain(&db)
    } else {
        durable(&db, &commits(n, 42))
    }
}
fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let arg = |i: usize, default: u64| args.get(i).and_then(|a| a.parse().ok()).unwrap_or(default);
    let mode = args.first().map_or("memory", |m| m.as_str());
    match (mode, args.get(1)) {
        ("memory", _) => memory(arg(1, 60_000), arg(2, 5)),
        ("plain" | "durable", Some(file)) => match stored(file, mode, arg(2, 60_000)) {
            Ok(t) => println!(
                "write {} get {} list {} sum {}",
                t.write, t.get, t.list, t.sum
            ),
            Err(e) => {
                eprintln!("SQLite error {}", e.0);
                exit(1)
            }
        },
        _ => {
            eprintln!(
                "usage: minijazz memory [COMMITS] [ROUNDS] | plain FILE | durable FILE [COMMITS]"
            );
            exit(2)
        }
    }
}
