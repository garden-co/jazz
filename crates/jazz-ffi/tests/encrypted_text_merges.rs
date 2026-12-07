//! jazz-ffi, the surface Swift, Kotlin and Go call: encrypted text columns
//! with the `e2ee-text-merge` gate on (E2EE protocol §5.7). Two devices edit
//! the same encrypted `"merge": "text"` cell at once, one offline, through
//! the JSON handle; both read the plaintext merge, `edit_text` (`editedFrom`)
//! edits the merged value, and `mergeResolutionMetrics` shows the writer
//! saved it.
#![cfg(feature = "e2ee-text-merge")]

mod common;
#[path = "../../jazz-app/tests/relay/encrypted_app.rs"]
mod encrypted_app;
#[allow(dead_code)]
#[path = "../../jazz-app/tests/relay/mod.rs"]
mod relay;

use std::sync::Arc;
use std::time::Duration;

use common::parse;
use encrypted_app::EncryptedApp as App;
use jazz_e2ee_client::MemoryStore;
use jazz_ffi::{
    JazzHandle, PrivateStore, PrivateStoreError, ScopeDocument, StoredDocument, generate_device_key,
};
use serde_json::{Value, json};

const BASE: &str = "The cat sat.";
const ALICE: &str = "The black cat sat.";
const BOB: &str = "The cat slept.";
/// What a plaintext app shows for the two edits above.
const MERGED: &str = "The black cat slept.";

/// A host-language store over memory.
#[derive(Default)]
struct HostStore(MemoryStore);

fn answer<T>(answer: Result<T, jazz_e2ee_client::StoreError>) -> Result<T, PrivateStoreError> {
    use jazz_e2ee_client::StoreError;
    answer.map_err(|error| match error {
        StoreError::Conflict => PrivateStoreError::Conflict,
        StoreError::Wiped => PrivateStoreError::Wiped,
        StoreError::Failed(reason) => PrivateStoreError::Failed { reason },
    })
}

impl PrivateStore for HostStore {
    fn open_scope(&self, scope: String) -> Result<u64, PrivateStoreError> {
        use jazz_e2ee_client::PrivateStore as _;
        answer(futures::executor::block_on(self.0.open_scope(&scope)))
    }

    fn load(
        &self,
        scope: String,
        doc: String,
    ) -> Result<Option<StoredDocument>, PrivateStoreError> {
        use jazz_e2ee_client::PrivateStore as _;
        answer(futures::executor::block_on(self.0.load(&scope, &doc))).map(|result| {
            result.map(|document| StoredDocument {
                bytes: document.bytes,
                revision: document.revision,
            })
        })
    }

    fn load_all(
        &self,
        scope: String,
        incarnation: u64,
    ) -> Result<Vec<ScopeDocument>, PrivateStoreError> {
        answer(self.0.snapshot(&scope, incarnation)).map(|documents| {
            documents
                .into_iter()
                .map(|(doc, stored)| ScopeDocument {
                    doc,
                    bytes: stored.bytes,
                    revision: stored.revision,
                })
                .collect()
        })
    }

    fn save(
        &self,
        scope: String,
        incarnation: u64,
        doc: String,
        bytes: zeroize::Zeroizing<Vec<u8>>,
        expected: Option<u64>,
    ) -> Result<u64, PrivateStoreError> {
        use jazz_e2ee_client::PrivateStore as _;
        answer(futures::executor::block_on(self.0.save(
            &scope,
            incarnation,
            &doc,
            &bytes,
            expected,
        )))
    }

    fn list(&self, scope: String) -> Result<Vec<String>, PrivateStoreError> {
        use jazz_e2ee_client::PrivateStore as _;
        answer(futures::executor::block_on(self.0.list(&scope)))
    }

    fn delete(&self, scope: String) -> Result<(), PrivateStoreError> {
        use jazz_e2ee_client::PrivateStore as _;
        answer(futures::executor::block_on(self.0.delete(&scope)))
    }

    fn protect(&self, secret: zeroize::Zeroizing<Vec<u8>>) -> Result<Vec<u8>, PrivateStoreError> {
        use jazz_e2ee_client::PrivateStore as _;
        answer(futures::executor::block_on(self.0.protect(&secret)))
    }

    fn unprotect(&self, blob: Vec<u8>) -> Result<Vec<u8>, PrivateStoreError> {
        use jazz_e2ee_client::PrivateStore as _;
        answer(futures::executor::block_on(self.0.unprotect(&blob))).map(|secret| secret.to_vec())
    }
}

/// The encrypted fixture app with `tasks.body`, an encrypted text column,
/// and tasks the project's readers may update (resolving a merge is an
/// update of the row).
fn app_file() -> (String, Vec<u8>) {
    let mut app: serde_json::Value = serde_json::from_slice(include_bytes!(
        "../../jazz-app/tests/fixtures/encrypted/jazz.app.json"
    ))
    .unwrap();
    let tasks = &mut app["tables"]["tasks"];
    tasks["columns"]["body"] = json!({ "type": "bytes", "merge": "text" });
    tasks["encryption"]["columns"]["body"] = json!("string");
    let mut permissions: serde_json::Value = serde_json::from_slice(include_bytes!(
        "../../jazz-app/tests/fixtures/encrypted/jazz.permissions.json"
    ))
    .unwrap();
    permissions["tables"]["tasks"]["update"] = json!("allowedTo.read(project)");
    (app.to_string(), serde_json::to_vec(&permissions).unwrap())
}

async fn start() -> (App, String) {
    let (app, permissions) = app_file();
    let files = jazz_app_support::AppFiles::new(app.clone().into_bytes(), None)
        .with_permissions(permissions);
    (App::start_with(files).await, app)
}

/// A device's config: a new device account.
fn config(app: &App, file: &str) -> String {
    json!({
        "app": file, "appId": app.app_id.to_string(),
        "serverUrl": app.relay.endpoint,
        "auth": { "deviceKey": generate_device_key().unwrap() },
        "environment": "test", "contract": 2,
    })
    .to_string()
}

/// Opens a device (blocking: off the runtime's threads) and waits until
/// it is active.
fn open(config: String) -> Arc<JazzHandle> {
    let handle = JazzHandle::open_with_store(config, Arc::new(HostStore::default()), None)
        .expect("a gated build opens an app with an encrypted text column");
    let ready = handle
        .encryption_call(
            "waitUntilReady".into(),
            json!({ "timeoutMs": 30_000 }).to_string(),
        )
        .unwrap();
    assert_eq!(parse(&ready), "active");
    handle
}

fn metrics(handle: &JazzHandle) -> Value {
    parse(
        &handle
            .encryption_call("mergeResolutionMetrics".into(), "{}".into())
            .unwrap(),
    )
}

/// Sets task `id`'s body to `text`, as an edit of `edited_from`. A partial
/// edit doesn't wait for a key: it fails at once, reported as "no such row"
/// (as for a row this device can't see), so this tries again, as an app
/// would after `keysDeliver`.
fn edit_text(handle: &JazzHandle, id: &str, edited_from: &str, text: &str) {
    let end = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match handle.edit_text(
            "tasks".into(),
            id.to_owned(),
            "body".into(),
            edited_from.to_owned(),
            text.to_owned(),
        ) {
            Ok(()) => return,
            Err(error)
                if error.to_string().contains("no tasks row")
                    && std::time::Instant::now() < end =>
            {
                eprintln!("edit {text:?}: {error}; trying again");
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(error) => panic!("edit {text:?}: {error}"),
        }
    }
}

/// Waits until `handle` reads task `id`'s body from the server as `want`.
fn body_becomes(handle: &JazzHandle, id: &str, want: &str) {
    let query = json!({ "table": "tasks" }).to_string();
    let end = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let read = handle.all_at(query.clone(), "remote".into());
        let rows = parse(read.as_deref().unwrap_or("[]"));
        let body = rows
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == id)
            .map(|row| row["body"].clone());
        if body.as_ref().and_then(Value::as_str) == Some(want) {
            return;
        }
        assert!(
            std::time::Instant::now() < end,
            "the body never read {want:?}: {body:?} (last read: {read:?})"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Contract: through the JSON handle, concurrent edits of an encrypted text
/// cell read as the plaintext merge on both devices, the writer saves the
/// merge (`resolvedByWriter`), `editedFrom` edits the merged value, and no
/// merge diagnostics are reported for a merge within the budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_apps_read_concurrent_encrypted_text_edits_as_the_plaintext_merge() {
    let (app, file) = start().await;
    let (alice, bob) = (config(&app, &file), config(&app, &file));
    let result = tokio::task::spawn_blocking(move || {
        let (alice, bob) = (open(alice), open(bob));
        let empty = metrics(&alice);
        assert_eq!(empty["unresolved"], 0, "{empty}");
        assert_eq!(empty["oldestUnresolvedMs"], Value::Null, "{empty}");

        let alice_account = alice.account().unwrap().unwrap();
        let bob_account = bob.account().unwrap().unwrap();
        let project = jazz_app_support::ObjectId::new().to_string();
        let address = parse(
            &alice
                .encryption_call(
                    "spaceRow".into(),
                    json!({ "table": "projects", "id": project }).to_string(),
                )
                .unwrap(),
        );
        let tx = alice.clone().begin().unwrap();
        tx.insert(
            "projects".into(),
            json!({ "id": project, "name": "notes", "ownerId": alice_account }).to_string(),
        )
        .unwrap();
        for account in [&alice_account, &bob_account] {
            tx.insert(
                "__e2ee_members".into(),
                json!({ "scopeId": address["scopeId"], "identifier": address["identifier"], "accountId": account })
                    .to_string(),
            )
            .unwrap();
        }
        tx.commit(Some("global".into())).unwrap();
        let task = parse(
            &alice
                .insert_at(
                    "tasks".into(),
                    json!({ "projectId": project, "title": "a note", "body": BASE }).to_string(),
                    "global".into(),
                )
                .unwrap(),
        );
        let task = task["id"].as_str().unwrap().to_owned();
        alice
            .encryption_call("keysDeliver".into(), "{}".into())
            .unwrap();
        body_becomes(&bob, &task, BASE);
        // Bob writes the space once while online, as a device that has been
        // editing has: a device checks a space's key before its first write
        // to it, which it can't do offline.
        bob.insert_at(
            "tasks".into(),
            json!({ "projectId": project, "title": "bob's note", "body": "" }).to_string(),
            "global".into(),
        )
        .unwrap();

        bob.disconnect().unwrap();
        edit_text(&alice, &task, BASE, ALICE);
        body_becomes(&alice, &task, ALICE);
        edit_text(&bob, &task, BASE, BOB);
        bob.reconnect().unwrap();

        body_becomes(&bob, &task, MERGED);
        body_becomes(&alice, &task, MERGED);
        let end = std::time::Instant::now() + Duration::from_secs(30);
        let saved = loop {
            let saved = metrics(&bob);
            if saved["unresolved"] == 0
                && saved["inFlight"] == 0
                && saved["resolvedByWriter"].as_u64() >= Some(1)
            {
                break saved;
            }
            assert!(
                std::time::Instant::now() < end,
                "bob never saved the merge: {saved}"
            );
            std::thread::sleep(Duration::from_millis(100));
        };
        assert_eq!(saved["refused"], 0, "{saved}");

        edit_text(&alice, &task, MERGED, "The black cat slept all day.");
        body_becomes(&bob, &task, "The black cat slept all day.");

        for handle in [&alice, &bob] {
            let reports = parse(
                &handle
                    .encryption_call("reports".into(), "{}".into())
                    .unwrap(),
            );
            for report in reports.as_array().unwrap() {
                let kind = report["type"].as_str().unwrap_or_default();
                assert!(!kind.starts_with("merge-"), "{report}");
            }
        }
        alice.shutdown().unwrap();
        bob.shutdown().unwrap();
    })
    .await;
    app.stop().await;
    result.unwrap();
}
