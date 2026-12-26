//! Jazz-added (not upstream celld): proves that what the vendored shipper
//! writes to an S3 bucket is restorable by a stock `litestream restore`.
//!
//! Opt-in: it needs an S3-compatible endpoint (MinIO) and the Litestream
//! v0.5.x binary, so it is `#[ignore]`d. See `vendor/celld-ltx/TESTING.md`
//! for how to run it locally.
//!
//! Environment:
//!
//! | variable                | default                  |
//! | ----------------------- | ------------------------ |
//! | `JAZZ_LTX_S3_ENDPOINT`  | `http://127.0.0.1:9000`  |
//! | `JAZZ_LTX_S3_BUCKET`    | `jazz-ltx-roundtrip`     |
//! | `AWS_REGION`            | `us-east-1`              |
//! | `AWS_ACCESS_KEY_ID`     | `minioadmin`             |
//! | `AWS_SECRET_ACCESS_KEY` | `minioadmin`             |
//! | `LITESTREAM_BIN`        | `litestream` (on `PATH`) |
//!
//! This is a black-box test of the storage contract, which no public Jazz
//! API exposes yet: our shipper writes, a foreign implementation reads.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use celld_ltx::{CheckpointMode, Db, ObjectStoreClient, ObjectStoreConfig, Replica};
use rusqlite::{params, Connection};

struct S3Env {
    endpoint: String,
    bucket: String,
    region: String,
    access_key_id: String,
    secret_access_key: String,
}

impl S3Env {
    fn from_env() -> Self {
        let var = |name: &str, default: &str| {
            std::env::var(name)
                .ok()
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| default.to_owned())
        };
        S3Env {
            endpoint: var("JAZZ_LTX_S3_ENDPOINT", "http://127.0.0.1:9000"),
            bucket: var("JAZZ_LTX_S3_BUCKET", "jazz-ltx-roundtrip"),
            region: var("AWS_REGION", "us-east-1"),
            access_key_id: var("AWS_ACCESS_KEY_ID", "minioadmin"),
            secret_access_key: var("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        }
    }

    fn replica_config(&self, prefix: &str) -> ObjectStoreConfig {
        ObjectStoreConfig {
            bucket: self.bucket.clone(),
            path: prefix.to_owned(),
            region: self.region.clone(),
            endpoint: self.endpoint.clone(),
            access_key_id: self.access_key_id.clone(),
            secret_access_key: self.secret_access_key.clone(),
            force_path_style: true,
            ..Default::default()
        }
    }

    /// The replica URL as stock Litestream parses it.
    fn litestream_url(&self, prefix: &str) -> String {
        format!(
            "s3://{}/{}?endpoint={}&region={}&forcePathStyle=true",
            self.bucket, prefix, self.endpoint, self.region
        )
    }

    /// Creates the bucket if it is missing (an S3 `CreateBucket`, signed with
    /// SigV4), so the test needs nothing but a running MinIO.
    fn ensure_bucket(&self) {
        use hmac::{Hmac, Mac};
        use sha2::{Digest, Sha256};
        type HmacSha256 = Hmac<Sha256>;
        fn hmac(key: &[u8], data: &str) -> Vec<u8> {
            let mut mac = HmacSha256::new_from_slice(key).expect("hmac key");
            mac.update(data.as_bytes());
            mac.finalize().into_bytes().to_vec()
        }

        let url = format!("{}/{}", self.endpoint.trim_end_matches('/'), self.bucket);
        let host = self
            .endpoint
            .split("://")
            .nth(1)
            .expect("endpoint has a scheme")
            .trim_end_matches('/');
        let now = chrono::DateTime::from_timestamp(unix_now().as_secs() as i64, 0).unwrap();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date = now.format("%Y%m%d").to_string();
        let payload_hash = hex::encode(Sha256::digest(b""));
        let signed_headers = "host;x-amz-content-sha256;x-amz-date";
        let canonical = format!(
            "PUT\n/{}\n\nhost:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n\n{signed_headers}\n{payload_hash}",
            self.bucket
        );
        let scope = format!("{date}/{}/s3/aws4_request", self.region);
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex::encode(Sha256::digest(canonical.as_bytes()))
        );
        let key = hmac(
            &hmac(
                &hmac(
                    &hmac(format!("AWS4{}", self.secret_access_key).as_bytes(), &date),
                    &self.region,
                ),
                "s3",
            ),
            "aws4_request",
        );
        let signature = hex::encode(hmac(&key, &to_sign));
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.access_key_id
        );

        let agent: ureq::Agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .build()
            .into();
        let mut response = agent
            .put(&url)
            .header("x-amz-date", &amz_date)
            .header("x-amz-content-sha256", &payload_hash)
            .header("authorization", &authorization)
            .send_empty()
            .unwrap_or_else(|e| panic!("cannot reach S3 endpoint {}: {e}", self.endpoint));
        let status = response.status().as_u16();
        let body = response.body_mut().read_to_string().unwrap_or_default();
        // 409 BucketAlreadyOwnedByYou: an earlier run created it.
        assert!(
            status == 200 || (status == 409 && body.contains("BucketAlreadyOwnedByYou")),
            "create bucket {}: HTTP {status}: {body}",
            self.bucket
        );
    }
}

fn unix_now() -> std::time::Duration {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap()
}

/// Every row of `items`, in id order: what the restored copy must equal.
fn items(conn: &Connection) -> Vec<(i64, String, Vec<u8>)> {
    let mut stmt = conn
        .prepare("SELECT id, name, payload FROM items ORDER BY id")
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// The user schema (Litestream's own `_litestream_*` tables excluded).
fn schema(conn: &Connection) -> Vec<(String, String, String)> {
    let mut stmt = conn
        .prepare(
            "SELECT type, name, sql FROM sqlite_master \
             WHERE name NOT LIKE '_litestream_%' AND sql IS NOT NULL ORDER BY name",
        )
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn integrity_check(conn: &Connection) -> String {
    conn.query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap()
}

/// Runs stock `litestream restore` into `output`, optionally to `txid`.
fn litestream_restore(s3: &S3Env, prefix: &str, output: &Path, txid: Option<u64>) {
    let bin = std::env::var("LITESTREAM_BIN").unwrap_or_else(|_| "litestream".to_owned());
    let mut cmd = Command::new(&bin);
    cmd.arg("restore").arg("-o").arg(output);
    if let Some(txid) = txid {
        cmd.arg("-txid").arg(format!("{txid:016x}"));
    }
    cmd.arg(s3.litestream_url(prefix))
        .env("AWS_ACCESS_KEY_ID", &s3.access_key_id)
        .env("AWS_SECRET_ACCESS_KEY", &s3.secret_access_key);
    eprintln!("$ {cmd:?}");
    let out = cmd
        .output()
        .unwrap_or_else(|e| panic!("cannot run {bin} (set LITESTREAM_BIN): {e}"));
    eprint!("{}", String::from_utf8_lossy(&out.stdout));
    eprint!("{}", String::from_utf8_lossy(&out.stderr));
    assert!(
        out.status.success(),
        "litestream restore failed: {}",
        out.status
    );
}

fn litestream_version() -> String {
    let bin = std::env::var("LITESTREAM_BIN").unwrap_or_else(|_| "litestream".to_owned());
    let out = Command::new(&bin)
        .arg("version")
        .output()
        .unwrap_or_else(|e| panic!("cannot run {bin} (set LITESTREAM_BIN): {e}"));
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// Ships one capture: WAL → local L0 LTX file → bucket. Returns the TXID now
/// durable in the bucket.
async fn ship(replica: &mut Replica<ObjectStoreClient>) -> u64 {
    replica
        .db_mut()
        .unwrap()
        .sync()
        .expect("capture WAL into LTX");
    replica.sync().await.expect("upload LTX to the bucket");
    replica.pos().txid.0
}

/// Contract: a database alice writes in WAL mode, shipped by the vendored
/// celld-ltx `Db` + `Replica` + `ObjectStoreClient` to an S3 bucket, is
/// recovered by a stock Litestream v0.5.x `restore` from that bucket alone,
/// both at the latest TXID and at an earlier one, with a clean integrity check
/// and the same schema and rows.
///
/// ```
/// alice ──writes──► app.db (WAL) ──Db::sync──► L0 LTX ──Replica::sync──► MinIO
///                                                                          │
///            restored.db ◄──── stock `litestream restore` ◄────────────────┘
/// ```
///
/// The writes cover a fresh schema, many small transactions, overflow pages
/// (a 200 KB blob), updates and deletes, and a TRUNCATE checkpoint between
/// shipments, so the restore crosses a WAL restart.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs MinIO and the litestream v0.5.x binary; see vendor/celld-ltx/TESTING.md"]
async fn stock_litestream_restores_what_celld_ltx_ships() {
    let s3 = S3Env::from_env();
    s3.ensure_bucket();
    eprintln!("litestream version: {}", litestream_version());

    let prefix = format!("roundtrip-{}-{}", std::process::id(), unix_now().as_nanos());
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("app.db");

    // The managed Db must open before any other writer (see `Db::open`).
    let db = Db::open(&db_path).expect("open managed db");
    let client = ObjectStoreClient::new(s3.replica_config(&prefix));
    let mut replica = Replica::new(db, client);

    let alice = Connection::open(&db_path).unwrap();
    alice
        .busy_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    let mode: String = alice
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "wal", "the shipper puts the database in WAL mode");

    // 1. Schema and a first batch, shipped.
    alice
        .execute_batch(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, payload BLOB NOT NULL);
             CREATE INDEX items_name ON items(name);",
        )
        .unwrap();
    for i in 0..50 {
        alice
            .execute(
                "INSERT INTO items (id, name, payload) VALUES (?1, ?2, ?3)",
                params![i, format!("item-{i}"), vec![i as u8; 64]],
            )
            .unwrap();
    }
    let early_txid = ship(&mut replica).await;
    let early_rows = items(&alice);
    eprintln!("shipped TXID {early_txid:016x}: {} rows", early_rows.len());

    // 2. Overflow pages, updates and deletes in one transaction.
    {
        let tx = alice.unchecked_transaction().unwrap();
        let big: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
        tx.execute(
            "INSERT INTO items (id, name, payload) VALUES (1000, 'big', ?1)",
            params![big],
        )
        .unwrap();
        tx.execute("UPDATE items SET name = name || '-v2' WHERE id % 3 = 0", [])
            .unwrap();
        tx.execute("DELETE FROM items WHERE id % 7 = 0", [])
            .unwrap();
        tx.commit().unwrap();
    }
    ship(&mut replica).await;

    // 3. Checkpoint (WAL restarts), then more writes on the new WAL.
    replica
        .db_mut()
        .unwrap()
        .checkpoint(CheckpointMode::Truncate)
        .expect("truncate checkpoint");
    for i in 2000..2100 {
        alice
            .execute(
                "INSERT INTO items (id, name, payload) VALUES (?1, ?2, ?3)",
                params![
                    i,
                    format!("after-checkpoint-{i}"),
                    vec![(i % 256) as u8; 300]
                ],
            )
            .unwrap();
    }
    let final_txid = ship(&mut replica).await;
    let final_rows = items(&alice);
    let final_schema = schema(&alice);
    eprintln!("shipped TXID {final_txid:016x}: {} rows", final_rows.len());
    assert!(final_txid > early_txid);

    // Latest state.
    let restored_path: PathBuf = dir.path().join("restored.db");
    litestream_restore(&s3, &prefix, &restored_path, None);
    let restored = Connection::open(&restored_path).unwrap();
    let check = integrity_check(&restored);
    eprintln!("restored latest: integrity_check = {check}");
    assert_eq!(check, "ok");
    assert_eq!(schema(&restored), final_schema);
    let restored_rows = items(&restored);
    eprintln!(
        "restored latest: {} rows, match = {}",
        restored_rows.len(),
        restored_rows == final_rows
    );
    assert_eq!(restored_rows, final_rows);

    // Point in time: the first shipment.
    let early_path = dir.path().join("restored-early.db");
    litestream_restore(&s3, &prefix, &early_path, Some(early_txid));
    let early = Connection::open(&early_path).unwrap();
    let check = integrity_check(&early);
    eprintln!("restored TXID {early_txid:016x}: integrity_check = {check}");
    assert_eq!(check, "ok");
    let early_restored = items(&early);
    eprintln!(
        "restored TXID {early_txid:016x}: {} rows, match = {}",
        early_restored.len(),
        early_restored == early_rows
    );
    assert_eq!(early_restored, early_rows);

    drop(alice);
    replica.into_db().unwrap().close().unwrap();
}
