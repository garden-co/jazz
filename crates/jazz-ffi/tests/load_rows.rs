//! jazz-ffi: writes to rows this client hasn't loaded, as the Swift, Kotlin
//! and Go clients make them.

mod common;

use common::*;
use jazz_ffi::JazzHandle;
use serde_json::{Value, json};

fn one(client: &JazzHandle, id: &str) -> Value {
    let query = json!({
        "table": "shows",
        "where": [{ "column": "id", "op": "eq", "value": id }],
    });
    let row = client.one_at(query.to_string(), "remote".into()).unwrap();
    row.map_or(Value::Null, |row| parse(&row))
}

fn venue(venue: &str) -> String {
    json!({ "venue": venue }).to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_writes_rows_it_has_not_loaded() {
    let app_id = jazz_app_support::AppId::random();
    let server = jazz_server::JazzServer::builder()
        .with_app_id(app_id)
        .start()
        .await
        .unwrap();
    let mut config = parse(&backend_config(&server, &app_id.to_string(), "alice"));
    // The app's own rule looks the show up again, which a deleted one fails:
    // whoever can't read a deleted row can't load it to restore it either.
    let mut permissions = parse(STAGE_PLAN_PERMISSIONS);
    permissions["tables"]["shows"]["read"] = json!("chiefAccount = session.user");
    config["permissions"] = json!(permissions.to_string());
    let config = config.to_string();
    tokio::task::spawn_blocking(move || {
        let open = || JazzHandle::open(config.clone()).unwrap();
        let writer = open();
        let chief = writer.account().unwrap().unwrap();
        let add = || {
            let row = writer.insert_at("shows".into(), show(&chief), "global".into());
            parse(&row.unwrap())["id"].as_str().unwrap().to_owned()
        };
        for serializable in [false, true] {
            let [updated, upserted, deleted, restored] = [add(), add(), add(), add()];
            writer
                .delete_at("shows".into(), restored.clone(), "global".into())
                .unwrap();
            let client = open();
            let tx = if serializable {
                client.clone().begin().unwrap()
            } else {
                client.clone().begin_mergeable().unwrap()
            };
            let shows = || "shows".to_owned();
            tx.update(shows(), updated.clone(), venue("Annex")).unwrap();
            // A partial upsert, which can only update.
            let row = tx.upsert(shows(), upserted.clone(), venue("Yard")).unwrap();
            assert_eq!(parse(&row)["name"], "Spring Gala");
            tx.delete(shows(), deleted.clone()).unwrap();
            let row = tx.restore(shows(), restored.clone(), None).unwrap();
            assert_eq!(parse(&row)["venue"], "Main Hall");
            tx.commit(Some("global".into())).unwrap();

            let reader = open();
            assert_eq!(one(&reader, &updated)["venue"], "Annex");
            assert_eq!(one(&reader, &upserted)["venue"], "Yard");
            assert_eq!(one(&reader, &deleted), Value::Null);
            assert_eq!(one(&reader, &restored)["venue"], "Main Hall");
        }

        // Outside a transaction too.
        let id = add();
        open()
            .update("shows".into(), id.clone(), venue("Annex"))
            .unwrap();
        open()
            .upsert("shows".into(), id.clone(), venue("Yard"))
            .unwrap();
        writer
            .delete_at("shows".into(), id.clone(), "global".into())
            .unwrap();
        let row = open().restore("shows".into(), id, None).unwrap();
        assert_eq!(parse(&row)["name"], "Spring Gala");
    })
    .await
    .unwrap();
}
