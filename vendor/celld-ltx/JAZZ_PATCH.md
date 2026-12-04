# Jazz port of celld-ltx

Pristine source: `crates/ltx` of celld, Git commit
`8702f6d186c77698dbfb30cf29e3b1922a88f008` (2026-10-21).
Source: <https://github.com/denoland/celld/tree/8702f6d186c77698dbfb30cf29e3b1922a88f008/crates/ltx>.

celld-ltx is an in-process Rust port of Litestream v0.5 (replication behavior
from v0.5.11, block format from v0.5.16) and the LTX v0.5.2 file format. Its
README lists the full provenance: rustyriver, Litestream, superfly/ltx and
pierrec/lz4.

## Licenses and attribution

- `LICENSE`: Apache License 2.0, upstream's, unchanged.
- `LICENSE.pierrec-lz4`: BSD 3-Clause, for the LZ4 block compressor port,
  unchanged.
- `NOTICE`: celld's repository-root `NOTICE` at the same commit, unchanged.
  Apache-2.0 §4(d) asks a redistribution to carry it.
- `README.md`: upstream's, unchanged. It holds the attribution for the work
  celld-ltx itself ports.

The crate keeps its upstream name (`celld-ltx`) and license (Apache-2.0, not
Jazz's MIT), and is `publish = false`.

## What is copied

Upstream's whole crate is copied: `Cargo.toml`, `LICENSE`,
`LICENSE.pierrec-lz4`, `README.md`, `reference/` and `src/`. Every copied file
is byte-identical to upstream except the ones `jazz.patch` changes.

Jazz adds these files, which are not part of `jazz.patch`:

- `JAZZ_PATCH.md`: this file.
- `jazz.patch`: the changes to upstream files.
- `NOTICE`: see above.
- `TESTING.md` and `tests/litestream_roundtrip.rs`: the Litestream round-trip
  test.

To reproduce, check out upstream at the commit above, copy `crates/ltx`, and
run `patch -p1 < jazz.patch` at its root.

## What `jazz.patch` changes and why

1. **`Cargo.toml`: dependency versions.** celld resolves the dependencies from
   its own `[workspace.dependencies]`. Jazz's workspace doesn't declare them, so
   the port writes celld's version requirements at `8702f6d1` inline. The
   exception is rusqlite.
2. **`Cargo.toml`: rusqlite 0.31 → 0.40.** `libsqlite3-sys` declares
   `links = "sqlite3"`, so a workspace can hold only one rusqlite, and Jazz's is
   0.40. With 0.40, the bundled SQLite goes from 3.45.0 to 3.53.2. The WAL and
   database file formats are the same.
3. **`Cargo.toml`: `[dev-dependencies]`** for the Jazz-added test (tokio
   macros, plus `hmac`, `sha2` and `hex` for the test's SigV4 `CreateBucket`).
4. **`src/db.rs`: `Connection::authorizer`** returns `Result` in rusqlite
   0.40, and returned `()` in 0.31. The only caller is
   `internal::db::count_sql_compilations`, a verification hook, so the port
   panics if the authorizer can't be installed.
5. **`Cargo.toml` + `src/client/object_store.rs`: ureq without TLS.**
   Upstream takes ureq with its default `rustls` feature. In ureq 3.5 that
   feature requires rustls ≥ 0.23.46, and rustls 0.23.48 deprecates
   `rustls::crypto::ring::default_provider`. `jazz-server` and
   `jazz-native-transport` call it, and the lint gate's `-D warnings` turns
   the deprecation into an error. Moving Jazz off ring is a decision for its
   own PR. Until then, the port takes ureq with `default-features = false,
   features = ["gzip"]`, which leaves Jazz's rustls at 0.23.37.

   ureq is used only for `ObjectStoreClient::blocking_range_reader`, the
   signed range reads of the paged VFS (`S3RangeReader`). Jazz doesn't use
   it yet. That function now returns an error for an HTTPS endpoint
   ("Paged reads from an HTTPS S3 endpoint … are not supported in Jazz's
   celld-ltx build yet"). It used to fail at the first page fault, and it
   drops the TLS config that only applied there. Replication, restore and
   compaction go through `object_store`'s own reqwest/rustls client, so
   they keep HTTPS. Revert this change once Jazz's rustls can move past
   0.23.46.

Apart from item 4, rusqlite 0.40 needed no change. The crate uses `Connection`,
`OpenFlags`, `Transaction`, the error codes, `hooks` and raw `ffi` calls, and
all of these compile and behave unchanged. The behavior was checked with the
round-trip test below.

Upstream's `[lints.clippy] disallowed_macros = "forbid"` and the
`#![warn(clippy::disallowed_*)]` attributes stay. They take effect only with
celld's `clippy.toml`, and Jazz's `clippy.toml` doesn't declare those lists,
so they do nothing here.

## Litestream compatibility

`tests/litestream_roundtrip.rs` ships a WAL-mode database to MinIO through
`Db` + `Replica` + `ObjectStoreClient`. It then restores it with the stock
`litestream restore`, at the latest TXID and at an earlier one, and compares
`PRAGMA integrity_check`, the schema and every row. It passes with Litestream
**v0.5.19** (the latest v0.5.x on 2026-12-04) and **v0.5.11** (the oldest
release the L0 frame format targets). See `TESTING.md` to run it.

Only L0 files are written there. The object layout is Litestream v0.5's
`<prefix>/<level as %04x>/<min txid>-<max txid>.ltx`. Upstream's README sets
one reader boundary: the L0 writer emits the older LTX frame layout, which
Litestream ≥ v0.5.11 reads. The compactors (`compactor`, `replica_compactor`)
emit LTX v0.5.2 block files, which only Litestream ≥ v0.5.16 reads. Both
layouts use LTX file version 3. If Jazz turns compaction on, the minimum stock
Litestream for restore becomes v0.5.16.

Nothing in Jazz writes these bytes in production yet. Before the shipper is
wired into a core, the LTX encoding has to be pinned with byte-level fixtures
and get the compatibility write-up that the durable-encodings rule in
`AGENTS.md` requires.

## Updating from upstream

1. Copy `crates/ltx` from the new celld commit over this directory, keeping
   the Jazz-added files listed above.
2. Apply `jazz.patch`. Resolve any rejects, then regenerate the patch from a
   pristine copy:
   `diff -ruN <pristine>/ vendor/celld-ltx/ -x tests -x JAZZ_PATCH.md -x TESTING.md -x NOTICE -x jazz.patch`.
   Strip the timestamps from the `---`/`+++` lines.
3. Copy celld's root `NOTICE`, and update the commit hash and versions in this
   file.
4. Run `cargo clippy -p celld-ltx --all-targets -- -D warnings` and the
   round-trip test against the current Litestream v0.5.x.
