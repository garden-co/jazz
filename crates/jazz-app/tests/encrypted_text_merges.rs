//! Encrypted text columns through the Rust client, with the
//! `e2ee-text-merge` gate on (E2EE protocol §5.7): two devices edit the same
//! encrypted `"merge": "text"` cell at once, one of them offline, and both
//! read the merge a plaintext app would show. The writer saves it (its
//! metrics say so), and `edit_text` edits the merged value.
//!
//! The app's Jazz endpoint is the stand-in in `relay/`; the core is an
//! in-process `JazzServer`, built with the same gate.
#![cfg(all(feature = "e2ee-client", feature = "e2ee-text-merge"))]

#[path = "relay/encrypted_app.rs"]
mod encrypted_app;
#[allow(dead_code)]
mod relay;

use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;

use encrypted_app::EncryptedApp as App;
use jazz_app_support::jazz::db::LargeValueUpdate;
use jazz_app_support::jazz::query::Query;
use jazz_app_support::jazz::tools::{ObjectId, ReadTier, Value};
use jazz_app_support::{
    AppFiles, Auth, Config, DeviceKey, DurabilityTier, EncryptionConfig, Jazz,
    MergeResolutionMetrics,
};
use jazz_e2ee_client::MemoryStore;
use serde_json::json;

const BASE: &str = "The cat sat.";
const ALICE: &str = "The black cat sat.";
const BOB: &str = "The cat slept.";
/// What a plaintext app shows for the two edits above.
const MERGED: &str = "The black cat slept.";

/// The encrypted fixture app with `tasks.body`, an encrypted text column,
/// and tasks that the project's readers may update (resolving a merge is
/// an update of the row).
fn files() -> (Vec<u8>, Vec<u8>) {
    let mut app: serde_json::Value =
        serde_json::from_slice(include_bytes!("fixtures/encrypted/jazz.app.json")).unwrap();
    let tasks = &mut app["tables"]["tasks"];
    tasks["columns"]["body"] = json!({ "type": "bytes", "merge": "text" });
    tasks["encryption"]["columns"]["body"] = json!("string");
    let mut permissions: serde_json::Value =
        serde_json::from_slice(include_bytes!("fixtures/encrypted/jazz.permissions.json")).unwrap();
    permissions["tables"]["tasks"]["update"] = json!("allowedTo.read(project)");
    (
        serde_json::to_vec(&app).unwrap(),
        serde_json::to_vec(&permissions).unwrap(),
    )
}

async fn start() -> (App, Vec<u8>) {
    let (app, permissions) = files();
    let served =
        App::start_with(AppFiles::new(app.clone(), None).with_permissions(permissions)).await;
    (served, app)
}

/// An end user's device, with a private store of its own.
async fn device(app: &App, file: &[u8]) -> Jazz {
    let config = Config::new(app.app_id)
        .server(&app.relay.endpoint)
        .user(Auth::Device(DeviceKey::generate().unwrap()))
        .encryption(EncryptionConfig::store(|| Rc::new(MemoryStore::new())));
    let jazz = Jazz::open(AppFiles::new(file.to_vec(), None), config)
        .await
        .expect("a gated build opens an app with an encrypted text column");
    assert_eq!(
        jazz.encryption()
            .ready(Duration::from_secs(30))
            .await
            .unwrap(),
        "active"
    );
    jazz
}

/// A project of `owner`'s, with `owner` its first member.
async fn make_project(owner: &Jazz) -> ObjectId {
    let account = owner.account().expect("a signed-in user").0;
    owner
        .with_client(move |client| async move {
            let tx = client.begin_transaction()?;
            let (id, _, _) = tx.insert(
                "projects",
                HashMap::from([
                    ("name".to_owned(), Value::Text("notes".to_owned())),
                    (
                        "ownerId".to_owned(),
                        Value::Uuid(ObjectId::from_uuid(account)),
                    ),
                ]),
            )?;
            let at = client.table_identity("projects").await?;
            tx.insert(
                "__e2ee_members",
                HashMap::from([
                    ("scopeId".to_owned(), Value::Uuid(at)),
                    ("identifier".to_owned(), Value::Uuid(id)),
                    (
                        "accountId".to_owned(),
                        Value::Uuid(ObjectId::from_uuid(account)),
                    ),
                ]),
            )?;
            let written = tx.commit()?;
            client
                .wait_for_transaction(written, DurabilityTier::GlobalServer)
                .await?;
            Ok(id)
        })
        .await
        .unwrap()
}

/// A task of `project` whose encrypted `body` is `body`.
async fn add_task(jazz: &Jazz, project: ObjectId, body: &str) -> ObjectId {
    let body = body.to_owned();
    jazz.with_client(move |client| async move {
        let cells = HashMap::from([
            ("projectId".to_owned(), Value::Uuid(project)),
            ("title".to_owned(), Value::Text("a note".to_owned())),
            ("body".to_owned(), Value::Text(body)),
        ]);
        let (id, _, written) =
            jazz_app_support::with_key_wait(&client, || client.insert("tasks", cells.clone()))
                .await?;
        client
            .wait_for_transaction(written.unwrap(), DurabilityTier::GlobalServer)
            .await?;
        Ok(id)
    })
    .await
    .unwrap()
}

/// Sets `body` of task `id` to `text`, as an edit of `edited_from`
/// (`editedFrom`). Waits for the server only when `online`.
async fn edit_body(jazz: &Jazz, id: ObjectId, edited_from: &str, text: &str, online: bool) {
    let edit = LargeValueUpdate::TextEdit {
        column: "body".to_owned(),
        text: text.to_owned(),
        edited_from: edited_from.to_owned(),
    };
    let who = if online { "online" } else { "offline" };
    jazz.with_client(move |client| async move {
        let written = jazz_app_support::with_key_wait(&client, || {
            client.update_with_edits("tasks", id, Vec::new(), vec![edit.clone()])
        })
        .await
        .map_err(|error| {
            jazz_app_support::jazz::tools::JazzError::Write(format!("{who} edit: {error}"))
        })?;
        if online {
            client
                .wait_for_transaction(written.unwrap(), DurabilityTier::GlobalServer)
                .await?;
        }
        Ok(())
    })
    .await
    .unwrap();
}

/// The body `jazz` reads for task `id` from the server, once it is `want`.
async fn body_becomes(jazz: &Jazz, id: ObjectId, want: &str) {
    let mut last = None;
    let read = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let rows = jazz
                .with_client(|client| async move {
                    Ok(client.query(Query::from("tasks"), ReadTier::Remote).await?)
                })
                .await
                .unwrap_or_default();
            let body = rows
                .iter()
                .find(|row| row.key.row_id() == Some(id))
                .and_then(|row| {
                    row.fields
                        .iter()
                        .find_map(|field| match (&*field.name, &field.value) {
                            ("body", Value::Text(body)) => Some(body.clone()),
                            _ => None,
                        })
                });
            if body.as_deref() == Some(want) {
                break;
            }
            last = body;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(read.is_ok(), "the body never read {want:?}; last {last:?}");
}

/// `jazz`'s resolving metrics, once `done` holds for them.
async fn metrics_until(
    jazz: &Jazz,
    done: impl Fn(&MergeResolutionMetrics) -> bool,
) -> MergeResolutionMetrics {
    let mut last = MergeResolutionMetrics::default();
    let settled = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            last = jazz.encryption().merge_resolution_metrics().await.unwrap();
            if done(&last) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(settled.is_ok(), "the metrics never settled: {last:?}");
    last
}

/// Alice and Bob edit a task's encrypted body at once, Bob offline. Both
/// read the plaintext merge; Bob, the writer whose edit was merged, saves
/// it; and Alice's `edit_text` of the merged value keeps both edits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_edits_of_an_encrypted_text_column_merge_as_plaintext() {
    let (app, file) = start().await;
    let alice = device(&app, &file).await;
    let bob = device(&app, &file).await;
    let project = make_project(&alice).await;
    alice
        .add_member_by_name("projects", project, bob.account().unwrap())
        .await
        .unwrap();
    alice
        .encryption()
        .call("keysDeliver", json!({}))
        .await
        .unwrap();
    let task = add_task(&alice, project, BASE).await;
    body_becomes(&bob, task, BASE).await;
    // Bob writes the space once while online, as a device that has been
    // editing has: a device checks a space's key before its first write to
    // it, which it can't do offline.
    add_task(&bob, project, "").await;

    bob.disconnect().await.unwrap();
    edit_body(&alice, task, BASE, ALICE, true).await;
    edit_body(&bob, task, BASE, BOB, false).await;
    bob.reconnect().await.unwrap();

    body_becomes(&bob, task, MERGED).await;
    body_becomes(&alice, task, MERGED).await;
    let saved = metrics_until(&bob, |metrics| {
        metrics.unresolved == 0 && metrics.in_flight == 0 && metrics.resolved_by_writer >= 1
    })
    .await;
    assert_eq!(saved.refused, 0, "{saved:?}");

    edit_body(&alice, task, MERGED, "The black cat slept all day.", true).await;
    body_becomes(&bob, task, "The black cat slept all day.").await;

    // The merge stayed within the budget, and the server accepted it.
    for jazz in [&alice, &bob] {
        for report in jazz.encryption().take_reports().await.unwrap() {
            assert!(
                !report.contains("\"merge-"),
                "an unexpected merge report: {report}"
            );
        }
    }

    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
    app.stop().await;
}

/// A device that opened no merge yet reports none, and every count is zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_device_with_no_merges_has_empty_metrics() {
    let (app, file) = start().await;
    let alice = device(&app, &file).await;
    assert_eq!(
        alice.encryption().merge_resolution_metrics().await.unwrap(),
        MergeResolutionMetrics::default()
    );
    alice.shutdown().await.unwrap();
    app.stop().await;
}
