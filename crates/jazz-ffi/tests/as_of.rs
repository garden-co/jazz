mod common;
#[allow(dead_code)]
#[path = "../../jazz-app/tests/relay/mod.rs"]
mod relay;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::*;
use jazz_ffi::{JazzError, JazzHandle, generate_device_key};
use serde_json::json;

/// Alice edits a show, then asks the server for the venue before the edit.
/// The returned time describes the historical answer; a query that also
/// asks for the show's tasks is refused by her client.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_a_show_before_its_edit() {
    let app_id = jazz_app_support::AppId::random();
    let server = jazz_server::JazzServer::builder()
        .with_app_id(app_id)
        .start()
        .await
        .unwrap();
    let backend = jazz_app_support::Jazz::open(
        jazz_app_support::AppFiles::new(STAGE_PLAN_APP.as_bytes().to_vec(), None)
            .with_permissions(STAGE_PLAN_PERMISSIONS.as_bytes().to_vec()),
        jazz_app_support::Config::new(app_id)
            .server(server.base_url())
            .backend(jazz_app_support::Backend::new(
                server.backend_secret(),
                server.admin_secret(),
                "stage-plan",
            )),
    )
    .await
    .unwrap();
    let relay = relay::start(
        &server.base_url(),
        app_id,
        server.backend_secret(),
        server.admin_secret(),
        backend.bundle().unwrap(),
    )
    .await;

    let result = tokio::task::spawn_blocking(move || {
        let device_key = generate_device_key().unwrap();
        let config = json!({
            "app": STAGE_PLAN_APP, "appId": app_id.to_string(),
            "serverUrl": relay.endpoint, "auth": { "deviceKey": device_key }, "contract": 2,
        });
        let alice = JazzHandle::open(config.to_string()).unwrap();
        let account = alice.account().unwrap().unwrap();
        let original = parse(
            &alice
                .insert_at("shows".into(), show(&account), "global".into())
                .unwrap(),
        );
        let id = original["id"].as_str().unwrap();
        let query = json!({
            "table": "shows", "where": [{ "column": "id", "op": "eq", "value": id }],
        });
        let before = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        // A read at a millisecond includes every commit accepted in it.
        std::thread::sleep(Duration::from_millis(2));
        alice
            .update_at(
                "shows".into(),
                id.into(),
                json!({ "venue": "Annex" }).to_string(),
                "global".into(),
            )
            .unwrap();

        let past = parse(&alice.all_as_of(query.to_string(), before).unwrap());
        assert_eq!(past["asOf"], before);
        assert_eq!(past["rows"][0]["venue"], "Main Hall");
        assert_eq!(past["rows"][0]["id"], id);
        let latest = parse(&alice.one_as_of(query.to_string(), before + 60_000).unwrap());
        assert!(
            latest["asOf"]
                .as_u64()
                .is_some_and(|ms| ms > before && ms < before + 60_000)
        );
        assert_eq!(latest["row"]["venue"], "Annex");
        let mut empty = query.clone();
        empty["limit"] = json!(0);
        let empty = parse(&alice.one_as_of(empty.to_string(), before).unwrap());
        assert_eq!(empty, json!({ "row": null, "asOf": before }));

        let mut nested = query.clone();
        nested["include"] = json!([{ "relation": "tasks" }]);
        assert!(matches!(
            alice.all_as_of(nested.to_string(), before),
            Err(JazzError::Refused { reason }) if reason.contains("issues/6702")
        ));
        // Through another table: the show of a task, filtered by the task.
        let through = json!({
            "table": "tasks", "where": [{ "column": "showId", "op": "eq", "value": id }],
            "hopTo": "show",
        });
        assert!(matches!(
            alice.all_as_of(through.to_string(), before),
            Err(JazzError::Refused { reason }) if reason.contains("Reading `shows` through a join") &&
                reason.contains("issues/6702")
        ));
        for (key, shape) in [("aggregate", "an aggregate"), ("flatJoin", "a flat join")] {
            let mut unsupported = query.clone();
            unsupported[key] = json!({});
            assert!(matches!(
                alice.all_as_of(unsupported.to_string(), before),
                Err(JazzError::Refused { reason }) if reason.contains(shape) &&
                    reason.contains("issues/6702")
            ));
        }
        alice.shutdown().unwrap();

        if let Some(runner) = std::env::var_os("JAZZ_AS_OF_TEST_RUNNER") {
            let fixture = json!({
                "app": STAGE_PLAN_APP, "appId": config["appId"], "serverUrl": config["serverUrl"],
                "deviceKey": device_key, "id": id, "before": before,
            });
            assert!(
                std::process::Command::new(runner)
                    .env("JAZZ_AS_OF_TEST_FIXTURE", fixture.to_string())
                    .status()
                    .expect("start binding test runner")
                    .success()
            );
        }
    })
    .await;
    backend.shutdown().await.unwrap();
    server.shutdown().await;
    result.unwrap();
}

/// A store with no server can't read the past: it holds the versions it
/// has seen, not the complete history. It refuses at once rather than
/// wait for a server it doesn't have.
#[test]
fn a_store_without_a_server_refuses_a_read_of_the_past() {
    let local = std::sync::Arc::new(
        JazzHandle::open(json!({ "app": STAGE_PLAN_APP, "contract": 2 }).to_string()).unwrap(),
    );
    let (sent, answers) = std::sync::mpsc::channel();
    let reader = local.clone();
    std::thread::spawn(move || {
        let query = json!({ "table": "shows" }).to_string();
        let _ = sent.send(reader.all_as_of(query.clone(), 1));
        let _ = sent.send(reader.one_as_of(query, 1));
    });
    for _ in 0..2 {
        let read = answers
            .recv_timeout(Duration::from_secs(10))
            .expect("a read of the past waited instead of refusing");
        assert!(matches!(
            read,
            Err(JazzError::Refused { reason }) if reason.contains("historical_read_requires_server")
        ));
    }
    local.shutdown().unwrap();
}
