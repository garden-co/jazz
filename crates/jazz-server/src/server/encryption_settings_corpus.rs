//! The pinned encryption settings (encoding `encryption-settings-v1`): a
//! `jazz.sqlite` a server wrote after the app's backend moved
//! `encryption.classicalKeys` to `unpublished-only` and then to `refuse`
//! with rows accepted between, holding the stage and both cuts as rows of
//! `_jazz_host_device_account_settings` (see `dev/proofs/server-host-tables.md`).
//!
//! `fixtures/server-encryption-settings-v1/` was written once by
//! `produce_server_encryption_settings_v1` and is never regenerated once it
//! ships: current code must read its stage and cuts as they were, tell them
//! to clients when it opens, and keep writing beside them.
//! `fixtures/server-encryption-settings-v1-accept-after-refuse/` pins the
//! same store, with one more note accepted, moved back to `accept`, which
//! keeps both cuts and closes the refusal (`encryption.earlier`, through
//! that note): the core then tells clients the refusal held for the rows
//! accepted under it, and still refuses clients that cannot read the stage
//! (E2EE §2.13 "Older clients", "Records accepted at or before a cut keep
//! the rules they were written under").
//!
//! `dev/gates/storage-compat.sh` runs the readers by exact name.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use base64::Engine;
use jazz::protocol::{EarlierEncryptionStage, EncryptionStage, EncryptionStages};
use jazz::records::Value;
use jazz::tools::AppId;
use jazz::tools::public_schema::{ColumnType, PolicyExpr, Schema, SchemaBuilder, TablePolicies};
use serde_json::{Value as Json, json};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

use super::routes::create_router;
use super::{BuiltServer, ServerBuilder, StorageBackend};
use crate::middleware::AuthConfig;
use crate::portable::encryption_settings::{ClassicalKeys, EncryptionSettings};

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/server-encryption-settings-v1/jazz.sqlite.gz.base64"
);
/// SHA-256 of the decoded file.
const SHA256: &str = "76cefa56ac0b69b81ebefc771f06156be92f0def8ecf405017002d6e87947aa7";
const LOOSENED_FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/fixtures/server-encryption-settings-v1-accept-after-refuse/jazz.sqlite.gz.base64"
);
/// SHA-256 of the decoded loosened file.
const LOOSENED_SHA256: &str = "9de8813a6fc0340a4bcf889ee81acf5f46ccfbb7f08b6c46696223f90cfc1a71";
const ADMIN_SECRET: &str = "corpus-admin";
/// The accepted positions the producer recorded as the cuts (it prints
/// them).
const UNPUBLISHED_FROM: u64 = 62_434_051_863_552;
const REFUSE_FROM: u64 = 62_434_051_866_624;
/// The loosened corpus's cuts (its producer prints them).
const LOOSENED_UNPUBLISHED_FROM: u64 = 62_498_749_429_760;
const LOOSENED_REFUSE_FROM: u64 = 62_498_749_435_904;
/// Where the loosened corpus lowered the refusal (its producer prints it).
const LOOSENED_THROUGH: u64 = 62_498_749_441_024;

fn app_id() -> AppId {
    AppId::from_name("server-encryption-settings-corpus")
}

fn schema() -> Schema {
    SchemaBuilder::new()
        .table(
            jazz::tools::public_schema::TableSchema::builder("notes")
                .column("title", ColumnType::Text)
                .policies(
                    TablePolicies::new()
                        .with_select(PolicyExpr::True)
                        .with_insert(PolicyExpr::True),
                ),
        )
        .build()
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
        .with_schema(schema())
        .build()
        .await
        .expect("open the server data dir")
}

/// `encryption-settings`, as the app's backend sends it.
async fn settings(server: &BuiltServer, body: Json) -> Json {
    let response = create_router(server.state.clone())
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/apps/{}/admin/accounts/encryption-settings",
                    app_id()
                ))
                .header("X-Jazz-Admin-Secret", ADMIN_SECRET)
                .header("Content-Type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

/// Accept a note on the core; its accepted position after.
async fn accept_a_note(server: &BuiltServer) -> u64 {
    server
        .state
        .runtime()
        .expect("runtime")
        .with_db_for_test(|db| {
            jazz::db::block_on(db.insert(
                "notes",
                BTreeMap::from([("title".to_owned(), Value::String("note".to_owned()))]),
                Default::default(),
            ))
            .map_err(|error| error.to_string())?;
            Ok(db.accepted_through())
        })
        .await
        .unwrap()
}

/// The stage the running core tells its clients.
async fn told(server: &BuiltServer) -> Option<EncryptionStage> {
    server
        .state
        .runtime()
        .expect("runtime")
        .with_db_for_test(|db| Ok(db.encryption_stage()))
        .await
        .unwrap()
}

/// [`told`], with the stages it was lowered from.
async fn told_stages(server: &BuiltServer) -> Option<EncryptionStages> {
    server
        .state
        .runtime()
        .expect("runtime")
        .with_db_for_test(|db| Ok(db.encryption_stages()))
        .await
        .unwrap()
}

async fn stored(server: &BuiltServer) -> EncryptionSettings {
    server
        .state
        .accounts
        .as_ref()
        .expect("registry")
        .encryption_settings(None, false)
        .await
        .unwrap()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A fresh copy of the pinned `fixture` as `dir/jazz.sqlite`, after
/// checking its digest is `sha256`.
fn install(dir: &Path, fixture: &str, sha256: &str) -> PathBuf {
    let encoded = std::fs::read_to_string(fixture).unwrap();
    let gz = base64::engine::general_purpose::STANDARD
        .decode(encoded.split_whitespace().collect::<String>())
        .unwrap();
    let mut bytes = Vec::new();
    flate2::read::GzDecoder::new(gz.as_slice())
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(hex(&Sha256::digest(&bytes)), sha256, "the corpus is pinned");
    let path = dir.join("jazz.sqlite");
    std::fs::write(&path, bytes).unwrap();
    path
}

/// Writes the corpus when `JAZZ_WRITE_SERVER_ENCRYPTION_SETTINGS=1`. Once
/// it has shipped its committed file is never regenerated, only added
/// beside.
#[tokio::test]
#[ignore = "#1787: manual corpus producer; run once per new host-table layout"]
async fn produce_server_encryption_settings_v1() {
    assert_eq!(
        std::env::var("JAZZ_WRITE_SERVER_ENCRYPTION_SETTINGS").as_deref(),
        Ok("1"),
        "set JAZZ_WRITE_SERVER_ENCRYPTION_SETTINGS=1 to overwrite the pinned corpus"
    );
    write_corpus(FIXTURE, false).await;
}

/// Writes the loosened corpus when
/// `JAZZ_WRITE_SERVER_ENCRYPTION_SETTINGS=1`: the v1 steps, one more note,
/// then `accept`. Never regenerated once it ships.
#[tokio::test]
#[ignore = "#1787: manual corpus producer; run once per new host-table layout"]
async fn produce_server_encryption_settings_v1_accept_after_refuse() {
    assert_eq!(
        std::env::var("JAZZ_WRITE_SERVER_ENCRYPTION_SETTINGS").as_deref(),
        Ok("1"),
        "set JAZZ_WRITE_SERVER_ENCRYPTION_SETTINGS=1 to overwrite the pinned corpus"
    );
    write_corpus(LOOSENED_FIXTURE, true).await;
}

/// A server that moved to `unpublished-only` and then `refuse` with notes
/// accepted between (then, when `loosen`, accepted one more and moved back
/// to `accept`), written to `fixture`.
async fn write_corpus(fixture: &str, loosen: bool) {
    let dir = tempfile::tempdir().unwrap();
    {
        let server = open(dir.path()).await;
        accept_a_note(&server).await;
        println!("UNPUBLISHED_FROM: {}", accept_a_note(&server).await);
        settings(&server, json!({ "classicalKeys": "unpublished-only" })).await;
        println!("REFUSE_FROM: {}", accept_a_note(&server).await);
        settings(&server, json!({ "classicalKeys": "refuse" })).await;
        if loosen {
            println!("LOWERED_THROUGH: {}", accept_a_note(&server).await);
            settings(
                &server,
                json!({ "classicalKeys": "accept", "allowLowering": true }),
            )
            .await;
        }
        server.shutdown().await;
    }
    let path = dir.path().join("jazz.sqlite");
    let wal = PathBuf::from(format!("{}-wal", path.display()));
    assert!(!wal.exists(), "closing checkpoints the WAL into the file");
    let bytes = std::fs::read(&path).unwrap();
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    gz.write_all(&bytes).unwrap();
    let encoded = base64::engine::general_purpose::STANDARD.encode(gz.finish().unwrap());
    std::fs::create_dir_all(Path::new(fixture).parent().unwrap()).unwrap();
    std::fs::write(fixture, encoded).unwrap();
    println!("SHA256: {}", hex(&Sha256::digest(&bytes)));
}

/// The pinned settings read back with both cuts, and the reopened core
/// tells them to its clients; moving back to `unpublished-only` keeps that
/// cut and drops refusal's, and that reads back after another reopen.
#[tokio::test]
async fn pinned_encryption_settings_read_back_and_accept_current_writes() {
    let dir = tempfile::tempdir().unwrap();
    install(dir.path(), FIXTURE, SHA256);
    let refused = EncryptionSettings {
        classical_keys: ClassicalKeys::Refuse,
        unpublished_from: Some(UNPUBLISHED_FROM),
        refuse_from: Some(REFUSE_FROM),
        earlier: Vec::new(),
    };
    let server = open(dir.path()).await;
    assert_eq!(
        settings(&server, json!({})).await,
        json!({ "classicalKeys": "refuse" })
    );
    assert_eq!(stored(&server).await, refused);
    assert_eq!(told(&server).await, Some(refused.stage()));
    settings(
        &server,
        json!({ "classicalKeys": "unpublished-only", "allowLowering": true }),
    )
    .await;
    server.shutdown().await;

    let server = open(dir.path()).await;
    let unpublished = EncryptionStage::UnpublishedOnly {
        from: UNPUBLISHED_FROM,
    };
    assert_eq!(stored(&server).await.stage(), unpublished);
    assert_eq!(told(&server).await, Some(unpublished));
    server.shutdown().await;
}

/// The loosened store reads back as `accept` with both cuts kept and the
/// refusal closed through the position it was lowered at; its reopened
/// core tells clients `accept` with that refusal, still refuses those that
/// cannot read the stage, and admits current ones. Tightening again
/// records a new cut and keeps the closed refusal.
#[tokio::test]
async fn pinned_loosened_encryption_settings_keep_refusing_older_clients() {
    use jazz::wire::{FEATURE_ENCRYPTION_STAGE, current_wire_features};
    let dir = tempfile::tempdir().unwrap();
    install(dir.path(), LOOSENED_FIXTURE, LOOSENED_SHA256);
    let refusal = EarlierEncryptionStage {
        stage: EncryptionStage::Refuse {
            unpublished_from: LOOSENED_UNPUBLISHED_FROM,
            from: LOOSENED_REFUSE_FROM,
        },
        through: LOOSENED_THROUGH,
    };
    let loosened = EncryptionSettings {
        classical_keys: ClassicalKeys::Accept,
        unpublished_from: Some(LOOSENED_UNPUBLISHED_FROM),
        refuse_from: Some(LOOSENED_REFUSE_FROM),
        earlier: vec![refusal],
    };
    let server = open(dir.path()).await;
    assert_eq!(
        settings(&server, json!({})).await,
        json!({ "classicalKeys": "accept" })
    );
    assert_eq!(stored(&server).await, loosened);
    assert_eq!(told(&server).await, Some(EncryptionStage::Accept));
    assert_eq!(told_stages(&server).await, Some(loosened.stages()));
    let runtime = server.state.runtime().expect("runtime");
    let older = current_wire_features() & !FEATURE_ENCRYPTION_STAGE;
    assert!(!runtime.admits_link_for_test(older).await.unwrap());
    assert!(
        runtime
            .admits_link_for_test(current_wire_features())
            .await
            .unwrap()
    );
    let now = accept_a_note(&server).await;
    settings(&server, json!({ "classicalKeys": "unpublished-only" })).await;
    assert_eq!(
        told(&server).await,
        Some(EncryptionStage::UnpublishedOnly { from: now })
    );
    assert_eq!(stored(&server).await.earlier, [refusal]);
    server.shutdown().await;
}
