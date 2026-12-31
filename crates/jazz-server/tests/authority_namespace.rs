//! Run native servers in separate processes so their environment settings
//! never affect concurrent tests.

use std::{path::Path, process::Command};

use jazz::tools::{AppId, ColumnType, SchemaBuilder, TableSchema};
use jazz_server::JazzServer;
use uuid::Uuid;

/// Alice and Bob provision two stores for one history. Restarts must preserve
/// it, even after a misconfigured server tried to start on Alice's store.
#[tokio::test]
async fn provision_authority_namespace() {
    const DIR: &str = "JAZZ_TEST_NAMESPACE_DIR";
    const KEY: &str = "JAZZ_AUTHORITY_NAMESPACE";
    if let Some(path) = std::env::var_os(DIR) {
        let schema = SchemaBuilder::new()
            .table(TableSchema::builder("notes").column("text", ColumnType::Text))
            .build();
        let result = JazzServer::builder()
            .with_app_id(AppId::from_string(&std::env::var("JAZZ_TEST_APP").unwrap()).unwrap())
            .with_data_dir(path)
            .with_persistent_storage()
            .with_schema(schema)
            .start()
            .await;
        match (result, std::env::var("JAZZ_TEST_EXPECT_ERROR")) {
            (Ok(server), Err(_)) => {
                server.shutdown().await;
            }
            (Err(error), Ok(expected)) => assert!(error.contains(&expected), "{error}"),
            (Err(error), Err(_)) => panic!("{error}"),
            (Ok(_), Ok(expected)) => panic!("expected {expected}"),
        }
        return;
    }

    let app = AppId::random();
    let start = |path: &Path, namespace: Option<&str>, error: Option<&str>| {
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", "provision_authority_namespace"])
            .env(DIR, path)
            .env("JAZZ_TEST_APP", app.to_string())
            .env_remove(KEY)
            .env_remove("JAZZ_TEST_EXPECT_ERROR");
        if let Some(id) = namespace {
            cmd.env(KEY, id);
        }
        if let Some(expected) = error {
            cmd.env("JAZZ_TEST_EXPECT_ERROR", expected);
        }
        let output = cmd.output().unwrap();
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    };
    let alice = tempfile::tempdir().unwrap();
    let bob = tempfile::tempdir().unwrap();
    let shared = Uuid::new_v4().to_string();
    let independent = tempfile::tempdir().unwrap();
    start(independent.path(), None, None);
    start(independent.path(), Some(&shared), Some("namespace differs"));
    start(alice.path(), Some("invalid"), Some(KEY));
    for dir in [&alice, &bob] {
        start(dir.path(), Some(&shared), None);
        start(dir.path(), None, None);
        start(
            dir.path(),
            Some(&Uuid::new_v4().to_string()),
            Some("namespace differs"),
        );
        start(dir.path(), Some(&shared), None);
    }
}
