# A small Jazz core in Blood

An experiment: how does [Blood](https://blood-lang.org) do on speed, binary size and compile time, compared with Rust, for the kind of work Jazz's core does? Nothing in Jazz uses this. It isn't in the Cargo or pnpm workspace, CI or any package.

`blood/` and `rust/` hold the same program, written by hand in each language:

- a core that decides commits (whole or not at all), merges them per column in arrival order (last write wins, counters, sets), keeps every version, and answers queries, reads at an earlier position and live reads
- a client that writes optimistically and rebuilds from the authority's answers
- a binding to the normal C SQLite, and a saver that stores rows and history in it

It is not a port of Jazz: there are no policies beyond one owner rule, no query engine, sync protocol, branches, large values or encryption.

## Results

Blood 0.0.19, Rust 1.100.0 with mimalloc and overflow checks on (Blood always checks), SQLite 3.53.0, Linux x86-64, 8 vCPUs, 2026-12-23. Medians; lower is better. Both languages give the same checksums everywhere.

| Core only, 60,000 commits            | Blood  | Rust  | Blood / Rust |
| ------------------------------------ | ------ | ----- | ------------ |
| Apply commits                        | 56 ms  | 50 ms | 1.1×         |
| Apply, with 64 live reads            | 101 ms | 93 ms | 1.1×         |
| Client receives the changes          | 13 ms  | 12 ms | 1.1×         |
| 50 filtered, sorted queries          | 54 ms  | 35 ms | 1.5×         |
| 600,000 reads at an earlier position | 43 ms  | 32 ms | 1.3×         |
| Client writes and confirmations      | 110 ms | 74 ms | 1.5×         |

| With SQLite                                             | Blood    | Rust     | Blood / Rust |
| ------------------------------------------------------- | -------- | -------- | ------------ |
| 50,000 upserts, SQL only                                | 763 ms   | 750 ms   | 1.02×        |
| 60,000 commits through the core, rows and history saved | 2,291 ms | 2,165 ms | 1.06×        |
| 2,000 sorted lists from the saved rows                  | 85 ms    | 84 ms    | 1.01×        |

| Wasm in Node, 20,000 commits     | Blood  | Rust   | Blood / Rust |
| -------------------------------- | ------ | ------ | ------------ |
| Core only                        | 60 ms  | 34 ms  | 1.8×         |
| Core, saving to SQLite in memory | 260 ms | 237 ms | 1.1×         |

| Size, with SQLite | Blood                    | Rust                     |
| ----------------- | ------------------------ | ------------------------ |
| Native            | 2.07 MB                  | 2.36 MB                  |
| Wasm              | 1.31 MB (477 KB gzipped) | 1.24 MB (454 KB gzipped) |

| Compile, SQLite built already | Blood | Rust, Cargo's release settings | Rust, fat LTO |
| ----------------------------- | ----- | ------------------------------ | ------------- |
| From nothing                  | 1.7 s | 4.2 s                          | 7.2 s         |
| After an edit to the core     | 0.9 s | 0.7 s                          | 3.7 s         |

The speeds use the fat LTO build. Rust's compile time from nothing includes mimalloc's C code.

## Things to know

- The first table is the noisiest. A run with Rust 1.99.1 on the same machine had Rust at 39 ms for applying commits, and Blood 1.2 to 1.6× slower across that table. Read differences under 10% as none.
- The Wasm times include making the test commits, the same work in both. The database is in memory: there is no OPFS here.
- The Wasm SQLite leaves out SQLite's maths functions and uses 64-bit instead of 128-bit floats, because Blood's Wasm target lacks the helpers they need. `sqlite/wasm_host.c` has a fixed clock and random seed, so it is not for real use.
- How a line is written can matter a lot in Blood: in `Table.row_order`, holding the two values instead of the two versions made queries about 45% slower.
- `blood lint` has no findings. Blood 0.0.19 has no formatter yet.

## Run it

Needs Blood, Rust with the `wasm32-unknown-unknown` target, clang, llvm-ar, wasm-ld and Node.

```sh
sqlite/build.sh             # Jazz's vendored SQLite, native and Wasm; about half a minute
python3 bench.py            # everything; or: speed, wasm, size, compile
(cd blood && blood test && blood lint)
(cd rust && cargo test --release)
```
