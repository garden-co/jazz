# Litestream round-trip test

`tests/litestream_roundtrip.rs` checks that a stock `litestream restore`
recovers what the vendored shipper writes to S3:

1. Write to a SQLite database in WAL mode. The writes cover a schema, many
   small transactions, overflow pages, updates, deletes and a TRUNCATE
   checkpoint between shipments.
2. Ship each capture to a MinIO bucket with `Db::sync` + `Replica::sync`.
3. Run stock `litestream restore` from the bucket, once to the latest TXID and
   once to the first shipment's TXID with `-txid`.
4. Check that `PRAGMA integrity_check` returns `ok`, and that the schema and
   every row match the source.

The test is `#[ignore]`d because it needs a running MinIO and the Litestream
binary, so `cargo test --workspace` and CI skip it.

## Run it locally

Start MinIO:

```sh
docker run --rm -d --name jazz-minio -p 9000:9000 \
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
  minio/minio server /data
```

Without Docker, the `minio` binary works the same way:
`MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin minio server /tmp/minio-data --address 127.0.0.1:9000`.

Get Litestream v0.5.x from
<https://github.com/benbjohnson/litestream/releases> and check it against
the release's `checksums.txt`:

```sh
curl -LO https://github.com/benbjohnson/litestream/releases/download/v0.5.19/litestream-0.5.19-linux-x86_64.tar.gz
tar -xzf litestream-0.5.19-linux-x86_64.tar.gz litestream
```

Run the test. It creates the bucket if it's missing, and writes under a fresh
`roundtrip-<pid>-<nanos>/` prefix on each run:

```sh
LITESTREAM_BIN=$PWD/litestream \
  cargo test -p celld-ltx --test litestream_roundtrip -- --ignored --nocapture
```

| Variable                | Default                  |
| ----------------------- | ------------------------ |
| `JAZZ_LTX_S3_ENDPOINT`  | `http://127.0.0.1:9000`  |
| `JAZZ_LTX_S3_BUCKET`    | `jazz-ltx-roundtrip`     |
| `AWS_REGION`            | `us-east-1`              |
| `AWS_ACCESS_KEY_ID`     | `minioadmin`             |
| `AWS_SECRET_ACCESS_KEY` | `minioadmin`             |
| `LITESTREAM_BIN`        | `litestream` (on `PATH`) |

The test was last run with Litestream 0.5.19 and 0.5.11, against MinIO built
from `github.com/minio/minio` at `7aac2a2c5b7c` (2026-02-12). See
`JAZZ_PATCH.md` for the compatibility boundary.
