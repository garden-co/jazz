//! The pinned device-account host tables: a `jazz.sqlite` a server wrote after
//! one device account published its composite key and the app's backend set
//! `classicalKeys`, holding `_jazz_host_device_account_keys` and
//! `_jazz_host_device_account_settings` (see `dev/proofs/server-host-tables.md`).
//!
//! `fixtures/server-device-account-tables-v1/` was written once by
//! `produce_server_device_account_tables_v1` and is never regenerated once it
//! ships: current code must read its key and setting as they were, and keep
//! writing beside them.
//!
//! `dev/gates/storage-compat.sh` runs this by exact name.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use base64::Engine;
use jazz::tools::AppId;
use jazz::tools::identity::{
    DEVICE_ACCOUNT_ISSUER, derive_user_id, sign_device_account_key_publish,
};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

use super::routes::create_router;
use super::{BuiltServer, ServerBuilder, StorageBackend};
use crate::middleware::AuthConfig;

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/server-device-account-tables-v1/jazz.sqlite.gz.base64"
);
/// SHA-256 of the decoded file.
const SHA256: &str = "5e02a802fbbf5bc9752cd0e05c30486a13e867461befb6c99359687ec6d3df6c";
const ADMIN_SECRET: &str = "corpus-admin";
/// The seed of the account that published.
const SEED: [u8; 32] = [7; 32];

fn app_id() -> AppId {
    AppId::from_name("server-local-first-tables-corpus")
}

fn subject() -> String {
    derive_user_id(&SEED).to_string()
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

async fn open(dir: &Path) -> BuiltServer {
    ServerBuilder::new(app_id())
        .with_auth_config(AuthConfig {
            admin_secret: Some(ADMIN_SECRET.into()),
            ..Default::default()
        })
        .with_storage(StorageBackend::Persistent {
            path: dir.to_path_buf(),
        })
        .build()
        .await
        .expect("open the server data dir")
}

/// An account command, as the app's backend sends it with the admin secret.
async fn command(server: &BuiltServer, operation: &str, body: Json) -> (StatusCode, Json) {
    let response = create_router(server.state.clone())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/apps/{}/admin/accounts/{operation}", app_id()))
                .header("X-Jazz-Admin-Secret", ADMIN_SECRET)
                .header("Content-Type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or(Json::Null))
}

async fn ok(server: &BuiltServer, operation: &str, body: Json) -> Json {
    let (status, answer) = command(server, operation, body).await;
    assert_eq!(status, StatusCode::OK, "{operation}: {answer}");
    answer
}

fn publish() -> Json {
    serde_json::to_value(
        sign_device_account_key_publish(&SEED, &app_id().to_string(), now()).unwrap(),
    )
    .unwrap()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A fresh copy of the pinned file as `dir/jazz.sqlite`, after checking its
/// digest.
fn install(dir: &Path) -> PathBuf {
    let encoded = std::fs::read_to_string(FIXTURE).unwrap();
    let gz = base64::engine::general_purpose::STANDARD
        .decode(encoded.split_whitespace().collect::<String>())
        .unwrap();
    let mut bytes = Vec::new();
    flate2::read::GzDecoder::new(gz.as_slice())
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(hex(&Sha256::digest(&bytes)), SHA256, "the corpus is pinned");
    let path = dir.join("jazz.sqlite");
    std::fs::write(&path, bytes).unwrap();
    path
}

/// Writes the corpus when `JAZZ_WRITE_SERVER_DEVICE_ACCOUNT_TABLES=1`. Once it
/// has shipped its committed file is never regenerated, only added beside.
#[tokio::test]
#[ignore = "#1787: manual corpus producer; run once per new host-table layout"]
async fn produce_server_device_account_tables_v1() {
    assert_eq!(
        std::env::var("JAZZ_WRITE_SERVER_DEVICE_ACCOUNT_TABLES").as_deref(),
        Ok("1"),
        "set JAZZ_WRITE_SERVER_DEVICE_ACCOUNT_TABLES=1 to overwrite the pinned corpus"
    );
    let dir = tempfile::tempdir().unwrap();
    {
        let server = open(dir.path()).await;
        ok(&server, "publish-device-account-key", publish()).await;
        // A publish founds nothing: the device's composite sign-in does.
        let founded = ok(
            &server,
            "found-local-first",
            json!({
                "identity": { "issuer": DEVICE_ACCOUNT_ISSUER, "subject": subject() },
                "proofMechanism": "jazz.sign.mldsa65-ed25519/1",
            }),
        )
        .await;
        println!("ACCOUNT: {}", founded["account"]);
        ok(
            &server,
            "device-account-settings",
            json!({ "classicalKeys": "unpublished-only" }),
        )
        .await;
        server.shutdown().await;
    }
    let path = dir.path().join("jazz.sqlite");
    let wal = PathBuf::from(format!("{}-wal", path.display()));
    assert!(!wal.exists(), "closing checkpoints the WAL into the file");
    let bytes = std::fs::read(&path).unwrap();
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    gz.write_all(&bytes).unwrap();
    let encoded = base64::engine::general_purpose::STANDARD.encode(gz.finish().unwrap());
    std::fs::create_dir_all(Path::new(FIXTURE).parent().unwrap()).unwrap();
    std::fs::write(FIXTURE, encoded).unwrap();
    println!("SHA256: {}", hex(&Sha256::digest(&bytes)));
}

/// The pinned tables answer the published key, the counts and the setting;
/// the same key published again answers the same account; a new setting is
/// kept; and all of it reads back after a reopen.
#[tokio::test]
async fn pinned_device_account_tables_read_back_and_accept_current_writes() {
    let dir = tempfile::tempdir().unwrap();
    install(dir.path());
    let key = publish()["publicKey"].clone();
    let pinned = json!({
        "mechanism": "jazz.sign.mldsa65-ed25519",
        "version": 1,
        "publicKey": key,
    });
    let account = jazz::account_registry::device_account_id(*app_id().uuid(), &subject());
    {
        let server = open(dir.path()).await;
        let subject = json!({ "subject": subject() });
        assert_eq!(
            ok(&server, "device-account-key", subject.clone()).await,
            pinned
        );
        assert_eq!(
            ok(&server, "device-account-keys", json!({})).await,
            json!({
                "total": 1, "published": 1, "unpublished": 0,
                "classicalKeys": "unpublished-only",
            })
        );
        assert_eq!(
            ok(&server, "publish-device-account-key", publish()).await,
            json!({ "account": account.0.to_string(), "published": true })
        );
        ok(
            &server,
            "device-account-settings",
            json!({ "classicalKeys": "refuse" }),
        )
        .await;
        server.shutdown().await;

        let server = open(dir.path()).await;
        assert_eq!(ok(&server, "device-account-key", subject).await, pinned);
        assert_eq!(
            ok(&server, "device-account-settings", json!({})).await,
            json!({ "classicalKeys": "refuse" })
        );
        server.shutdown().await;
    }
}
