//! End-to-end encryption through the Rust client, against a real server: a
//! device app (an end user with a private store it supplies) and a backend
//! (which relays and serves, and holds no keys).
//!
//! The app's Jazz endpoint is the stand-in in `relay/`; the core is an
//! in-process `JazzServer`.
#![cfg(feature = "e2ee-client")]

#[path = "bindings/encrypted.rs"]
mod bindings;
#[path = "relay/encrypted_app.rs"]
mod encrypted_app;
#[path = "fixtures/encrypted/omitted_columns.rs"]
mod omitted_columns;
#[allow(dead_code)]
mod relay;

use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;

use encrypted_app::EncryptedApp as App;
use jazz_app_support::jazz::query::Query;
use jazz_app_support::jazz::tools::{ObjectId, ReadTier, TableName, Value};
use jazz_app_support::{
    AppFiles, AppId, Auth, Backend, Config, DeviceKey, EncryptionConfig, Error, Jazz, TokenReason,
};
use jazz_e2ee_client::testing::{StoreWithSaveHook, answer_memory_store};
use jazz_e2ee_client::{MemoryStore, StoreError};
use jazz_server::JazzServer;
use serde_json::json;

const DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/encrypted");

fn backend_files() -> AppFiles {
    AppFiles::read(DIR).unwrap()
}

fn client_files() -> AppFiles {
    AppFiles::new(std::fs::read(format!("{DIR}/jazz.app.json")).unwrap(), None)
}

impl App {
    /// A server, the app's backend (which holds no keys) and its endpoint.
    async fn start() -> Self {
        Self::start_with(backend_files()).await
    }

    fn user(&self, key: DeviceKey) -> Config {
        Config::new(self.app_id)
            .server(&self.relay.endpoint)
            .user(Auth::Device(key))
    }

    /// An end user's device, with a private store of its own.
    async fn device(&self) -> Jazz {
        self.device_with(client_files()).await
    }

    async fn device_with(&self, files: AppFiles) -> Jazz {
        self.open_device(files, DeviceKey::generate().unwrap())
            .await
    }

    /// A device of the account `key` is, with a private store of its own.
    async fn device_of(&self, key: DeviceKey) -> Jazz {
        self.open_device(client_files(), key).await
    }

    async fn open_device(&self, files: AppFiles, key: DeviceKey) -> Jazz {
        let config = self
            .user(key)
            .encryption(EncryptionConfig::store(|| Rc::new(MemoryStore::new())));
        Jazz::open(files, config)
            .await
            .expect("open as a device with a private store")
    }
}

async fn ready(jazz: &Jazz) -> String {
    jazz.encryption()
        .ready(Duration::from_secs(30))
        .await
        .unwrap()
}

async fn deliver(jazz: &Jazz) {
    jazz.encryption()
        .call("keysDeliver", json!({}))
        .await
        .unwrap();
}

#[track_caller]
fn refused_with<T: std::fmt::Debug>(result: Result<T, Error>, expected: &str) {
    match result {
        Err(Error::Encryption { code, .. }) => assert_eq!(code, expected),
        other => panic!("expected {expected}, got {other:?}"),
    }
}

fn text(value: &str) -> Value {
    Value::Text(value.to_owned())
}

fn uuid(value: &str) -> Value {
    Value::Uuid(ObjectId::from_uuid(value.parse().unwrap()))
}

/// A project of `owner`'s, with `owner` its first member in the same
/// transaction (the policy of a space's first member row: its creator, in the
/// transaction that makes the space row).
async fn make_project(owner: &Jazz, name: &str) -> String {
    let account = owner.account().expect("a signed-in user").0;
    let name = name.to_owned();
    let id = owner
        .with_client(move |client| async move {
            let tx = client.begin_transaction()?;
            let (id, _, _) = tx.insert(
                "projects",
                HashMap::from([
                    ("name".to_owned(), Value::Text(name)),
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
                .wait_for_transaction(written, jazz_app_support::DurabilityTier::GlobalServer)
                .await?;
            Ok(id)
        })
        .await
        .unwrap();
    id.uuid().to_string()
}

/// Writes an encrypted task, waiting for the space's key as a typed write
/// does.
async fn add_task(jazz: &Jazz, project: &str, title: &str) -> Result<(), Error> {
    let (project, title) = (project.to_owned(), title.to_owned());
    let title_again = title.clone();
    jazz.with_client(move |client| async move {
        let cells = HashMap::from([
            ("projectId".to_owned(), uuid(&project)),
            ("title".to_owned(), Value::Text(title)),
        ]);
        let (_, values, written) =
            jazz_app_support::with_key_wait(&client, || client.insert("tasks", cells.clone()))
                .await?;
        // The row an insert returns has the plaintext, not the sealed bytes.
        assert!(
            values
                .iter()
                .any(|value| matches!(value, Value::Text(text) if text == &title_again)),
            "the inserted row's values: {values:?}"
        );
        let written = written.unwrap();
        client
            .wait_for_transaction(written, jazz_app_support::DurabilityTier::GlobalServer)
            .await?;
        Ok(())
    })
    .await
}

/// The titles of the project's tasks that `jazz` reads from the server, once
/// there are `count`.
async fn titles(jazz: &Jazz, count: usize) -> Vec<String> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let rows = jazz
                .with_client(|client| async move {
                    Ok(client.query(Query::from("tasks"), ReadTier::Remote).await?)
                })
                .await
                .unwrap_or_default();
            let mut titles: Vec<String> = rows
                .iter()
                .filter_map(|row| {
                    row.fields
                        .iter()
                        .find_map(|field| match (&*field.name, &field.value) {
                            ("title", Value::Text(title)) => Some(title.clone()),
                            _ => None,
                        })
                })
                .collect();
            if titles.len() >= count {
                titles.sort();
                break titles;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the rows reach this device and open")
}

/// Alice can create a project owned by Bob and is still admitted as its first
/// member. Alice cannot change the project, but she can leave it. For another
/// project, Alice admits Bob and removes him using the generated member table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_project_creator_is_admitted_even_without_update_permission() {
    use bindings::{E2eeMember, NewE2eeMember, NewProject, ProjectUpdate, e2ee_members};

    let app = App::start().await;
    let alice = app.device().await;
    let bob = app.device().await;
    assert_eq!(ready(&alice).await, "active");
    assert_eq!(ready(&bob).await, "active");
    let alice_id = ObjectId::from_uuid(alice.account().unwrap().0);
    let bob_id = ObjectId::from_uuid(bob.account().unwrap().0);
    let scope = alice.table_identity("projects").await.unwrap();

    let project = alice
        .insert(NewProject::new("Bob's plans", bob_id))
        .await
        .unwrap();
    let members = e2ee_members::query().filter(e2ee_members::identifier().eq(project.id));
    let own = alice.all(members.clone()).await.unwrap();
    assert_eq!(own.len(), 1);
    assert_eq!((own[0].scope_id, own[0].account_id), (scope, alice_id));
    assert_eq!(
        alice
            .can_update(project.id, ProjectUpdate::default())
            .await
            .unwrap(),
        jazz_app_support::Advice::Denied,
    );
    alice.delete::<E2eeMember>(own[0].id).await.unwrap();
    assert!(alice.all(members).await.unwrap().is_empty());

    let project = alice
        .insert(NewProject::new("Alice's plans", alice_id))
        .await
        .unwrap();
    let added = alice
        .insert(NewE2eeMember::new(scope, project.id, bob_id))
        .await
        .unwrap();
    let members = e2ee_members::query().filter(e2ee_members::identifier().eq(project.id));
    assert_eq!(alice.all(members.clone()).await.unwrap().len(), 2);
    alice.delete::<E2eeMember>(added.id).await.unwrap();
    let remaining = alice.all(members).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].account_id, alice_id);
}

/// Raw inserts into `__e2ee_members` stay plain inserts: only the
/// `add_member` helpers check for an existing row. Alice inserting her own
/// member row after creating a project, in a write and in a transaction,
/// adds a row each time; so does inserting Bob's row twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raw_member_inserts_stay_plain_inserts() {
    use bindings::{NewE2eeMember, NewProject, e2ee_members};

    let app = App::start().await;
    let alice = app.device().await;
    let bob = app.device().await;
    assert_eq!(ready(&alice).await, "active");
    assert_eq!(ready(&bob).await, "active");
    let alice_id = ObjectId::from_uuid(alice.account().unwrap().0);
    let bob_id = ObjectId::from_uuid(bob.account().unwrap().0);
    let scope = alice.table_identity("projects").await.unwrap();

    let project = alice
        .insert(NewProject::new("plans", alice_id))
        .await
        .unwrap();
    let members = e2ee_members::query().filter(e2ee_members::identifier().eq(project.id));
    alice
        .insert(NewE2eeMember::new(scope, project.id, alice_id))
        .await
        .unwrap();
    alice
        .transaction(
            move |tx| async move { tx.insert(NewE2eeMember::new(scope, project.id, alice_id)) },
        )
        .await
        .unwrap();
    let rows = alice.all(members.clone()).await.unwrap();
    assert_eq!(
        rows.len(),
        3,
        "the automatic row and two raw ones: {rows:?}"
    );
    assert!(rows.iter().all(|row| row.account_id == alice_id));

    for _ in 0..2 {
        alice
            .insert(NewE2eeMember::new(scope, project.id, bob_id))
            .await
            .unwrap();
    }
    let rows = alice.all(members).await.unwrap();
    assert_eq!(
        rows.iter().filter(|row| row.account_id == bob_id).count(),
        2
    );

    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
    app.stop().await;
}

/// `add_member` reads, then writes, so two joined adds of the same account
/// outside a transaction can both find no row and both write one. Whichever
/// way they interleave, each returns a row Alice can list, Bob has one or
/// two rows, and `remove_member` clears them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_adds_leave_rows_that_remove_member_clears() {
    use bindings::{NewProject, Project};

    let app = App::start().await;
    let alice = app.device().await;
    let bob = app.device().await;
    assert_eq!(ready(&alice).await, "active");
    assert_eq!(ready(&bob).await, "active");
    let alice_id = ObjectId::from_uuid(alice.account().unwrap().0);
    let bob_account = bob.account().unwrap();
    let bob_id = ObjectId::from_uuid(bob_account.0);

    let project = alice
        .insert(NewProject::new("plans", alice_id))
        .await
        .unwrap()
        .id;
    let (first, second) = futures_util::join!(
        alice.add_member::<Project>(project, bob_account),
        alice.add_member::<Project>(project, bob_account)
    );
    let (first, second) = (first.unwrap(), second.unwrap());
    let rows = bob_rows(&alice, project, bob_id).await;
    assert!((1..=2).contains(&rows.len()), "{rows:?}");
    assert!(rows.contains(&first) && rows.contains(&second));
    assert_eq!(
        alice
            .remove_member::<Project>(project, bob_account)
            .await
            .unwrap(),
        rows.len()
    );
    assert!(bob_rows(&alice, project, bob_id).await.is_empty());

    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
    app.stop().await;
}

/// Inside one Rust transaction, `add_member` calls run in turn on the
/// client even when joined, so the second sees the row the first staged:
/// Bob gets exactly one row, returned to both, and `remove_member` clears it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn joined_adds_in_a_transaction_share_one_row() {
    use bindings::{NewProject, Project};

    let app = App::start().await;
    let alice = app.device().await;
    let bob = app.device().await;
    assert_eq!(ready(&alice).await, "active");
    assert_eq!(ready(&bob).await, "active");
    let alice_id = ObjectId::from_uuid(alice.account().unwrap().0);
    let bob_account = bob.account().unwrap();
    let bob_id = ObjectId::from_uuid(bob_account.0);

    let project = alice
        .insert(NewProject::new("plans", alice_id))
        .await
        .unwrap()
        .id;
    let (first, second) = alice
        .transaction(move |tx| async move {
            let (first, second) = futures_util::join!(
                tx.add_member::<Project>(project, bob_account),
                tx.add_member::<Project>(project, bob_account)
            );
            Ok((first?, second?))
        })
        .await
        .unwrap();
    assert_eq!(first, second);
    assert_eq!(bob_rows(&alice, project, bob_id).await, vec![first]);
    assert_eq!(
        alice
            .remove_member::<Project>(project, bob_account)
            .await
            .unwrap(),
        1
    );
    assert!(bob_rows(&alice, project, bob_id).await.is_empty());

    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
    app.stop().await;
}

/// Bob's membership rows in `project`, as Alice lists them.
async fn bob_rows(
    alice: &jazz_app_support::Jazz,
    project: ObjectId,
    bob_id: ObjectId,
) -> Vec<jazz_app_support::SpaceMember> {
    alice
        .list_members::<bindings::Project>(project)
        .await
        .unwrap()
        .into_iter()
        .filter(|row| row.account_id == bob_id)
        .collect()
}

/// Alice's app was written before creators became members automatically: it
/// still adds her as a member after creating a project. Adding her again,
/// directly or in a later transaction, returns her existing row and writes
/// nothing, so she stays a member once. Adding herself in the creating
/// transaction keeps that explicit row instead of the automatic one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn re_adding_the_creator_returns_the_existing_member_row() {
    use bindings::{NewProject, Project};

    let app = App::start().await;
    let alice = app.device().await;
    assert_eq!(ready(&alice).await, "active");
    let alice_account = alice.account().unwrap();
    let alice_id = ObjectId::from_uuid(alice_account.0);

    let project = alice
        .insert(NewProject::new("plans", alice_id))
        .await
        .unwrap();
    let creator = alice.list_members::<Project>(project.id).await.unwrap();
    assert_eq!(creator.len(), 1);
    assert_eq!(
        alice
            .add_member::<Project>(project.id, alice_account)
            .await
            .unwrap(),
        creator[0]
    );
    let in_transaction = alice
        .transaction(
            move |tx| async move { tx.add_member::<Project>(project.id, alice_account).await },
        )
        .await
        .unwrap();
    assert_eq!(in_transaction, creator[0]);
    assert_eq!(
        alice.list_members::<Project>(project.id).await.unwrap(),
        creator
    );

    let (created, explicit) = alice
        .transaction(move |tx| async move {
            let created = tx.insert(NewProject::new("drafts", alice_id))?;
            let explicit = tx.add_member::<Project>(created.id, alice_account).await?;
            Ok((created.id, explicit))
        })
        .await
        .unwrap();
    assert_eq!(explicit.account_id, alice_id);
    assert_eq!(
        alice.list_members::<Project>(created).await.unwrap(),
        vec![explicit]
    );

    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice can count the encrypted tasks in her project through the native app's untyped client.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_device_app_counts_tasks_with_a_plaintext_filter() {
    use jazz_app_support::jazz::query::{col, eq, lit};
    use jazz_app_support::jazz::records::Value as CoreValue;

    let app = App::start().await;
    let alice = app.device().await;
    assert_eq!(ready(&alice).await, "active");
    let project = make_project(&alice, "plans").await;
    add_task(&alice, &project, "first").await.unwrap();
    add_task(&alice, &project, "second").await.unwrap();

    let rows = alice
        .with_client(move |client| async move {
            let query = Query::from("tasks")
                .filter(eq(
                    col("projectId"),
                    lit(CoreValue::Uuid(project.parse().unwrap())),
                ))
                .count();
            Ok(client.query(query, ReadTier::Remote).await?)
        })
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0]
            .fields
            .iter()
            .any(|field| matches!((&*field.name, &field.value), ("count", Value::Timestamp(2))))
    );
}

/// One app-supplied store that successive clients can use from their own threads.
fn shared_private_store(store: MemoryStore) -> EncryptionConfig {
    EncryptionConfig::store_calls(move |request| answer_memory_store(&store, request))
}

/// Alice and Bob sign in on the same installation. Each opens their own local
/// rows and encryption keys, including when Alice returns after Bob signs out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signing_in_opens_the_same_accounts_rows_and_keys() {
    use bindings::{NewNote, notes, tasks};

    let app = App::start().await;
    let dir = tempfile::tempdir().unwrap();
    let store = shared_private_store(MemoryStore::new());
    let mut devices = HashMap::new();
    for user in ["alice", "bob", "alice"] {
        let config = Config::new(app.app_id)
            .server(&app.relay.endpoint)
            .user(Auth::bearer(move |_| async move {
                Ok(Some(format!("token-{user}")))
            }))
            .storage(jazz_app_support::Storage::Dir(dir.path().into()))
            .encryption(store.clone());
        let jazz = Jazz::open(client_files(), config).await.unwrap();
        assert_eq!(ready(&jazz).await, "active");
        let device = jazz.encryption().call("deviceId", json!({})).await.unwrap();
        assert!(
            dir.path()
                .join(jazz.account().unwrap().0.to_string())
                .join("jazz.sqlite")
                .is_file()
        );

        let returning = devices.contains_key(user);
        if let Some(original) = devices.get(user) {
            assert_eq!(original, &device);
        } else {
            assert!(!devices.values().any(|id| id == &device));
            devices.insert(user, device);
            let project = make_project(&jazz, user).await;
            add_task(&jazz, &project, user).await.unwrap();
        }
        jazz.disconnect().await.unwrap();
        let opened = jazz
            .all_with(tasks::query(), ReadTier::LocalOnly)
            .await
            .unwrap();
        assert_eq!(
            opened
                .iter()
                .map(|row| row.title.as_str())
                .collect::<Vec<_>>(),
            [user]
        );
        let local = jazz
            .all_with(notes::query(), ReadTier::LocalOnly)
            .await
            .unwrap();
        if returning {
            assert_eq!(
                local
                    .iter()
                    .map(|row| row.text.as_str())
                    .collect::<Vec<_>>(),
                [user]
            );
        } else {
            assert!(local.is_empty());
            jazz.insert(NewNote::new(user)).await.unwrap();
        }
        jazz.sign_out().await.unwrap();
    }
    app.stop().await;
}

/// Alice deletes her database after syncing an encrypted task. Her private
/// store keeps every document, so a fresh replica can decrypt the synced task.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleting_client_storage_preserves_keys_and_decrypts_the_resynced_row() {
    use jazz_e2ee_client::PrivateStore;

    let app = App::start().await;
    let dir = tempfile::tempdir().unwrap();
    let store = MemoryStore::new();
    let encryption = shared_private_store(store.clone());
    let documents = async || {
        let mut docs = std::collections::BTreeMap::new();
        for scope in store.scopes() {
            for name in store.list(&scope).await.unwrap() {
                let document = store.load(&scope, &name).await.unwrap().unwrap();
                docs.insert((scope.clone(), name), document);
            }
        }
        docs
    };
    let config = Config::new(app.app_id)
        .server(&app.relay.endpoint)
        .user(Auth::bearer(|_| async {
            Ok(Some("token-alice".to_owned()))
        }))
        .storage(jazz_app_support::Storage::Dir(dir.path().into()))
        .encryption(encryption);
    let alice = Jazz::open(client_files(), config.clone()).await.unwrap();
    assert_eq!(ready(&alice).await, "active");
    let project = make_project(&alice, "plans").await;
    add_task(&alice, &project, "private draft").await.unwrap();
    let database = dir
        .path()
        .join(alice.account().unwrap().0.to_string())
        .join("jazz.sqlite");
    assert!(database.is_file());
    let before = documents().await;
    assert!(before.keys().any(|(_, name)| name.starts_with("held-")));

    alice.delete_client_storage().await.unwrap();
    assert!(!database.exists());
    assert_eq!(
        documents().await,
        before,
        "deletion changed the private store"
    );

    let reopened = Jazz::open(client_files(), config).await.unwrap();
    assert_eq!(ready(&reopened).await, "active");
    assert_eq!(titles(&reopened, 1).await, ["private draft"]);
    reopened.shutdown().await.unwrap();
    app.stop().await;
}

/// Contract: a backend is never an encryption participant. It relays the
/// devices' ciphertext and works on plain tables, but it cannot write an
/// encrypted column, and no plaintext of one reaches it; its encryption
/// handle refuses use.
///
/// ```text
/// alice ──encrypted task──► server ──► backend (keyless)
///                                       │ reads the row without `title`
///                                       │ writes notes ✓
///                                       └ writes tasks.title ✗ (refused)
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backend_relays_and_serves_but_cannot_write_an_encrypted_column() {
    let app = App::start().await;
    let alice = app.device().await;
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    add_task(&alice, &project, "PLAINTEXT-ONLY-ALICE-KNOWS")
        .await
        .unwrap();

    // The backend reads the row's plain columns, never the encrypted one: a
    // read that selects it is refused, naming the pattern.
    let selecting = app
        .backend
        .with_client(|client| async move {
            let query = Query::from("tasks").select(["title"]);
            Ok(client.query(query, ReadTier::Remote).await?)
        })
        .await;
    let error = selecting.expect_err("selecting an encrypted column is refused");
    assert!(
        error.to_string().contains("an encrypted column selected"),
        "{error}"
    );
    let seen = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let rows = app
                .backend
                .with_client(|client| async move {
                    let query = Query::from("tasks").select(["projectId", "label"]);
                    Ok(client.query(query, ReadTier::Remote).await?)
                })
                .await
                .unwrap_or_else(|error| panic!("the backend's read failed: {error}"));
            if let Some(row) = rows.into_iter().next() {
                break row;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the backend reads alice's row");
    assert_eq!(seen.fields.len(), 2, "only the plain columns it selected");
    // A plain table works as usual; an encrypted column is refused.
    app.backend
        .with_client(|client| async move {
            client.insert(
                "notes",
                HashMap::from([("text".to_owned(), text("from the backend"))]),
            )?;
            Ok(())
        })
        .await
        .expect("a backend writes plain data");
    let project_id = project.clone();
    let refused = app
        .backend
        .with_client(move |client| async move {
            client.insert(
                "tasks",
                HashMap::from([
                    ("projectId".to_owned(), uuid(&project_id)),
                    ("title".to_owned(), text("BACKEND-PLAINTEXT")),
                ]),
            )?;
            Ok(())
        })
        .await
        .expect_err("a backend cannot write an encrypted column");
    assert!(
        refused.to_string().contains("holds no encryption keys"),
        "{refused}"
    );

    // Its encryption handle refuses use: it has no account, device or keys.
    refused_with(
        app.backend.encryption().ready(Duration::from_secs(1)).await,
        "keyless",
    );

    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Contract: a backend reads a table that has an encrypted column without
/// naming columns. Its rows come back without that column and its equality
/// token, as TypeScript's do, whether it reads all of them, filters, pages,
/// includes a plain table or subscribes. What a backend can't have is
/// refused by name: the encrypted column or its token selected, the column
/// filtered on, and the table's rows nested in another's.
///
/// ```text
/// alice ──encrypted tasks──► server ──► backend (keyless)
///                                        ├ reads tasks: projectId, label ✓
///                                        ├ subscribes, sees alice's next one
///                                        │ and her change to it ✓
///                                        ├ selects or filters on title ✗
///                                        └ reads projects with their tasks ✗
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backend_reads_an_encrypted_table_without_its_encrypted_column() {
    use jazz_app_support::jazz::query::{ArraySubquery, OrderDirection, col, eq, lit};
    use jazz_app_support::jazz::tools::{QueryResultField, SubscriptionStreamItem};

    async fn labelled(alice: &Jazz, project: &str, label: &str) {
        let cells = HashMap::from([
            ("projectId".to_owned(), uuid(project)),
            ("title".to_owned(), text("PLAINTEXT-ONLY-ALICE-KNOWS")),
            ("label".to_owned(), text(label)),
        ]);
        alice
            .with_client(move |client| async move {
                let (_, _, written) = jazz_app_support::with_key_wait(&client, || {
                    client.insert("tasks", cells.clone())
                })
                .await?;
                client
                    .wait_for_transaction(
                        written.unwrap(),
                        jazz_app_support::DurabilityTier::GlobalServer,
                    )
                    .await?;
                Ok(())
            })
            .await
            .unwrap();
    }
    let task = |project: &str, label: &str| {
        [("projectId", uuid(project)), ("label", text(label))].map(|(name, value)| {
            QueryResultField {
                name: name.to_owned(),
                value,
            }
        })
    };

    // The fixture's permissions, and members may change a task.
    let mut permissions: serde_json::Value =
        serde_json::from_slice(include_bytes!("fixtures/encrypted/jazz.permissions.json")).unwrap();
    permissions["tables"]["tasks"]["update"] = "allowedTo.read(project)".into();
    let app = App::start_with(backend_files().with_permissions(permissions.to_string())).await;
    let alice = app.device().await;
    ready(&alice).await;
    let (plans, other) = (
        make_project(&alice, "plans").await,
        make_project(&alice, "other").await,
    );
    labelled(&alice, &plans, "a").await;
    labelled(&alice, &plans, "b").await;
    labelled(&alice, &other, "c").await;

    let read = async |query: Query| {
        app.backend
            .with_client(
                move |client| async move { Ok(client.query(query, ReadTier::Remote).await?) },
            )
            .await
    };
    let tasks = || Query::from("tasks").order_by("label", OrderDirection::Asc);
    let of_plans = || {
        let project = jazz_app_support::jazz::records::Value::Uuid(plans.parse().unwrap());
        tasks().filter(eq(col("projectId"), lit(project)))
    };
    for (query, expected) in [
        (
            tasks(),
            vec![task(&plans, "a"), task(&plans, "b"), task(&other, "c")],
        ),
        (of_plans(), vec![task(&plans, "a"), task(&plans, "b")]),
        (tasks().limit(1), vec![task(&plans, "a")]),
        (tasks().limit(1).offset(2), vec![task(&other, "c")]),
    ] {
        let shown = format!("{query:?}");
        let rows = read(query).await.unwrap();
        let fields: Vec<_> = rows.iter().map(|row| row.fields.as_slice()).collect();
        assert_eq!(fields, expected, "{shown}");
    }
    // `project` is empty, as this backend acts as a user who is not in
    // alice's project (the C ABI's test reads one).
    let project = ArraySubquery::new("project", "projects", "id", "tasks.projectId");
    let rows = read(tasks().limit(1).array_subquery(project))
        .await
        .unwrap();
    let names: Vec<_> = rows[0].fields.iter().map(|field| &*field.name).collect();
    assert_eq!(names, ["projectId", "label", "project"]);

    // What it can't have is refused, naming the pattern.
    let nested = ArraySubquery::new("tasks", "tasks", "projectId", "projects.id");
    for (query, named) in [
        (
            Query::from("tasks").select(["title"]),
            "an encrypted column selected",
        ),
        (
            Query::from("tasks").select(["__e2ee_eq_title"]),
            "__e2ee_eq_title",
        ),
        (
            Query::from("tasks").filter(eq(col("title"), lit("PLAINTEXT-ONLY-ALICE-KNOWS"))),
            "an encrypted column filtered on a backend",
        ),
        (
            Query::from("projects").array_subquery(nested),
            "encrypted table `tasks`",
        ),
    ] {
        let error = read(query).await.expect_err("a refused read").to_string();
        assert!(error.contains(named), "{error}");
    }

    // Live: the rows there are, the next one alice adds, then her change.
    let (sent, mut seen) = tokio::sync::mpsc::unbounded_channel();
    app.backend
        .with_client(move |client| async move {
            let mut live = client.subscribe(tasks()).await?;
            tokio::task::spawn_local(async move {
                while let Some(item) = live.next().await {
                    let SubscriptionStreamItem::Delta(delta) = item else {
                        panic!("the subscription was refused: {item:?}");
                    };
                    let added = delta.added.into_iter().map(|added| added.row);
                    let updated = delta.updated.into_iter().filter_map(|updated| updated.row);
                    for row in added.chain(updated) {
                        let _ = sent.send(row.fields);
                    }
                }
            });
            Ok(())
        })
        .await
        .unwrap();
    let mut next = async || {
        tokio::time::timeout(Duration::from_secs(30), seen.recv())
            .await
            .expect("the live query delivers")
            .expect("the live query goes on")
    };
    for expected in [task(&plans, "a"), task(&plans, "b"), task(&other, "c")] {
        assert_eq!(next().await, expected);
    }
    labelled(&alice, &other, "d").await;
    assert_eq!(next().await, task(&other, "d"));
    alice
        .with_client(move |client| async move {
            let of_d = Query::from("tasks").filter(eq(col("label"), lit("d")));
            let id = client.query(of_d, ReadTier::LocalFirst).await?[0]
                .key
                .row_id();
            let changed = [("title", "CHANGED-BY-ALICE"), ("label", "e")];
            let changed = changed.map(|(name, value)| (name.to_owned(), text(value)));
            client.update("tasks", id.unwrap(), changed.to_vec())?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(next().await, task(&other, "e"));

    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Contract: a backend's read leaves out every column whose name has the
/// prefix of an equality token, also a plain one that no encrypted column
/// declares as its token. Alice reads that column of her task; the backend
/// reads the task without it, and is not refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backend_reads_past_a_plain_column_named_like_a_token() {
    let files = omitted_columns::app();
    let app = App::start_with(AppFiles::new(
        files.app.clone(),
        Some(files.permissions.into_bytes()),
    ))
    .await;
    let alice = app.device_with(AppFiles::new(files.app, None)).await;
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    add_task(&alice, &project, "for members").await.unwrap();

    let read = async |jazz: &Jazz| {
        let rows = jazz
            .with_client(|client| async move {
                Ok(client.query(Query::from("tasks"), ReadTier::Remote).await?)
            })
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        rows[0]
            .fields
            .iter()
            .map(|field| field.name.clone())
            .collect::<Vec<_>>()
    };
    assert!(
        read(&alice)
            .await
            .contains(&"__e2ee_eq_privateNote".to_owned())
    );
    assert_eq!(read(&app.backend).await, ["projectId", "label"]);

    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Contract: a device app opens an app that declares encryption only with a
/// private store it supplies; without one, opening fails with an error naming
/// the option. No store ships.
///
/// ```text
/// device (no store) ──open──► ✗ names Config::encryption
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_device_app_opens_an_encrypted_app_only_with_a_store() {
    let app = App::start().await;
    let config = app.user(DeviceKey::generate().unwrap());
    match Jazz::open(client_files(), config).await {
        Err(Error::App(message)) => {
            assert!(
                message.contains("declares end-to-end encryption"),
                "{message}"
            );
            assert!(message.contains("Config::encryption"), "{message}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    app.stop().await;
}

/// Contract: the encryption handle is always there, and refuses use for an
/// app that declares no encryption.
///
/// ```text
/// plain app ──encryption().ready()──► ✗ not declared
/// ```
#[tokio::test]
async fn the_encryption_handle_refuses_an_app_that_declares_none() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/todos");
    let jazz = Jazz::open(AppFiles::read(dir).unwrap(), Config::new(AppId::random()))
        .await
        .unwrap();
    refused_with(
        jazz.encryption().ready(Duration::from_secs(1)).await,
        "not-declared",
    );
    refused_with(
        jazz.encryption().call("deviceId", json!({})).await,
        "not-declared",
    );
    refused_with(jazz.encryption().state().await, "not-declared");
    refused_with(jazz.encryption().take_reports().await, "not-declared");
    jazz.shutdown().await.unwrap();
}

/// An account the app signs in itself (a bearer), on a device with a private
/// store of its own.
async fn bearer_device(app: &App, user: &str) -> Jazz {
    let token = format!("token-{user}");
    let config = Config::new(app.app_id)
        .server(&app.relay.endpoint)
        .user(Auth::bearer(move |_: TokenReason| {
            let token = token.clone();
            async move { Ok(Some(token)) }
        }))
        .encryption(EncryptionConfig::store(|| Rc::new(MemoryStore::new())));
    Jazz::open(client_files(), config)
        .await
        .expect("open as a signed-in user with a private store")
}

/// Contract: an account the app signs in itself recovers on a new device with
/// its recovery phrase (24 words): `recoveryCreate` makes it, `recoveryRegister`
/// registers it from a device that is active, and `recoveryRestore` approves a
/// new device with it. A wrong phrase is refused, naming why, and approves
/// nothing. A device account needs none of this (its secret is the recovery).
///
/// ```text
/// laptop ──recoveryCreate/Register(phrase)──► server
/// phone (new device, awaiting approval) ──recoveryRestore(phrase)──► active
/// laptop ──keysDeliver──► phone reads what the laptop wrote
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_in_account_recovers_a_new_device_with_its_phrase() {
    let app = App::start().await;
    let laptop = bearer_device(&app, "alice").await;
    assert_eq!(ready(&laptop).await, "active");
    let project = make_project(&laptop, "plans").await;
    add_task(&laptop, &project, "kept safe").await.unwrap();
    let phrase = laptop
        .encryption()
        .call("recoveryCreate", json!({}))
        .await
        .unwrap()["phrase"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(phrase.split(' ').count(), 24);
    laptop
        .encryption()
        .call("recoveryRegister", json!({ "phrase": phrase }))
        .await
        .unwrap();

    // The same account on a new device: no other device has approved it.
    let phone = bearer_device(&app, "alice").await;
    assert_eq!(ready(&phone).await, "awaiting-approval");
    // A phrase that is not the registered one approves nothing.
    let wrong = laptop
        .encryption()
        .call("recoveryCreate", json!({}))
        .await
        .unwrap()["phrase"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        phone
            .encryption()
            .call("recoveryRestore", json!({ "phrase": wrong }))
            .await
            .is_err()
    );
    refused_with(
        phone
            .encryption()
            .call("recoveryRestore", json!({ "phrase": "abandon ability" }))
            .await,
        "invalid-length",
    );
    let status = phone
        .encryption()
        .call("recoveryRestore", json!({ "phrase": phrase }))
        .await
        .unwrap();
    assert_eq!(status, "active");
    deliver(&laptop).await;
    assert_eq!(titles(&phone, 1).await, ["kept safe"]);

    laptop.shutdown().await.unwrap();
    phone.shutdown().await.unwrap();
    app.stop().await;
}

/// Contract: an app written against the generated bindings reads and writes
/// an encrypted column as an ordinary typed field: the typed insert waits for
/// the space's key and returns the row with its plaintext, and a typed read
/// with a filter on the encrypted column (and on the space) finds it.
///
/// ```text
/// alice ──NewTask { title }──► (space key made) ──► server
/// alice ──tasks::query().filter(project, title)──► Task { title }
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_bindings_read_and_write_an_encrypted_column() {
    use bindings::{NewTask, tasks};
    let app = App::start().await;
    let alice = app.device().await;
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    let project_id = ObjectId::from_uuid(project.parse().unwrap());

    let task = alice
        .insert(NewTask::new(project_id, "typed secret"))
        .await
        .expect("a typed write to an encrypted column waits for the space's key");
    assert_eq!(
        task.title, "typed secret",
        "the row has the plaintext, not sealed bytes"
    );
    let found = alice
        .all(
            tasks::query()
                .filter(tasks::project_id().eq(project_id))
                .filter(tasks::title().eq("typed secret")),
        )
        .await
        .expect("a typed read of an encrypted column");
    assert_eq!(found, vec![task]);

    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice inserts a project whose encrypted name uses the project itself as
/// its space. The write retries with the row ID used to prepare the first key.
///
/// ```text
/// alice ──insert──► missing key ──save once──► retry ──► project
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_insert_reuses_the_id_of_its_encrypted_space() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bindings::{NewProject, Project};
    use jazz_app_support::DurabilityTier;

    let mut file: serde_json::Value =
        serde_json::from_slice(include_bytes!("fixtures/encrypted/jazz.app.json")).unwrap();
    let mut self_space: serde_json::Value = serde_json::from_slice(include_bytes!(
        "../../jazz-codegen/tests/apps/encrypted/jazz.app.json"
    ))
    .unwrap();
    file["tables"]["projects"] = self_space["tables"]["projects"].take();
    let file = serde_json::to_vec(&file).unwrap();
    let app =
        App::start_with(AppFiles::new(file.clone(), None).with_permissions(
            include_bytes!("fixtures/encrypted/jazz.permissions.json").as_slice(),
        ))
        .await;
    let prepared = Arc::new(AtomicUsize::new(0));
    let store = store_with_hook({
        let prepared = prepared.clone();
        move |doc, expected| {
            let prepared = prepared.clone();
            let new_key = doc.starts_with("held-") && expected.is_none();
            Box::pin(async move {
                tokio::task::yield_now().await;
                if new_key {
                    prepared.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            })
        }
    });
    let config = app.user(DeviceKey::generate().unwrap()).encryption(store);
    let alice = Jazz::open(AppFiles::new(file, None), config).await.unwrap();
    ready(&alice).await;
    let account = ObjectId::from_uuid(alice.account().unwrap().0);

    let project = alice
        .durable(DurabilityTier::GlobalServer)
        .insert(NewProject::new("private plans", account))
        .await
        .expect("insert uses the ID whose key was prepared");
    assert_eq!(prepared.load(Ordering::Relaxed), 1);
    assert_eq!(project.name, "private plans");
    assert_eq!(
        alice.get::<Project>(project.id).await.unwrap(),
        Some(project)
    );

    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice's application exception can quote a key refusal. Only a typed
/// refusal from the encryption hooks lets her device repeat the write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_quoting_a_key_refusal_is_returned_unchanged() {
    let app = App::start().await;
    let alice = app.device().await;
    alice.with_client(|client| async move {
        let reason = "key-pending: space aa/bb is quoted by the application";
        let mut attempts = 0;
        let error = jazz_app_support::with_key_wait(&client, || {
            attempts += 1;
            Err::<(), _>(jazz::tools::JazzError::Write(reason.to_owned()))
        }).await.unwrap_err();
        assert!(
            matches!(error, Error::Jazz(jazz::tools::JazzError::Write(ref text)) if text == reason),
            "{error:?}"
        );
        assert_eq!(attempts, 1);
        Ok(())
    }).await.unwrap();
    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// The first typed stream prepares the project key before polling its source.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_streams_seal_siblings_and_refuse_an_indexed_text_target() {
    use bindings::{NewTask, Task, tasks};
    let app = App::start().await;
    let alice = app.device().await;
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    let id = ObjectId::from_uuid(project.parse().unwrap());
    let chunks = || futures::stream::iter([Ok::<_, Error>(b"public label")]);
    let task = alice
        .insert_streaming(NewTask::new(id, "private title"), tasks::label(), chunks())
        .await
        .unwrap();
    let staged = alice
        .transaction(move |tx| async move {
            tx.insert_streaming(NewTask::new(id, "closure title"), tasks::label(), chunks())
                .await
        })
        .await
        .unwrap();
    let open = alice.begin_transaction().await.unwrap();
    let parked = open
        .insert_streaming(NewTask::new(id, "open title"), tasks::label(), chunks())
        .await
        .unwrap();
    open.commit().await.unwrap();
    for (task, title) in [
        (task, "private title"),
        (staged, "closure title"),
        (parked, "open title"),
    ] {
        let read = alice.get::<Task>(task.id).await.unwrap().unwrap();
        assert_eq!(read.title, title);
        assert_eq!(read.label.as_deref(), Some("public label"));
    }

    let unread = futures::stream::poll_fn(|_| -> std::task::Poll<Option<Result<Vec<u8>, Error>>> {
        panic!("polled a stream for an indexed, encrypted text column")
    });
    let refused = alice
        .insert_streaming(NewTask::new(id, ""), tasks::title(), unread)
        .await
        .unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("only unindexed bytes columns stream"),
        "{refused}"
    );
    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// A device opens the typed bytes it streamed. The authority stores the sealed record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_streams_round_trip_encrypted_bytes_and_store_them_sealed() {
    use bindings::{NewTask, Task, tasks};
    use jazz_app_support::{Column, jazz::tools::ColumnType};

    let files = omitted_columns::with_private_note(ColumnType::Bytea);
    let server = JazzServer::builder()
        .with_persistent_storage()
        .start()
        .await
        .unwrap();
    let app = App::on_server(
        AppFiles::new(files.app.clone(), Some(files.permissions.into_bytes())),
        server,
    )
    .await;
    let alice = app.device_with(AppFiles::new(files.app, None)).await;
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    let id = ObjectId::from_uuid(project.parse().unwrap());
    struct Unread;
    impl std::io::Read for Unread {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            panic!("read the bytes before checking the plain label")
        }
    }
    let refused = alice
        .with_client(move |client| async move {
            let cells = HashMap::from([
                ("projectId".into(), Value::Uuid(id)),
                ("title".into(), text("private title")),
                ("label".into(), Value::Integer(4)),
            ]);
            Ok(client
                .insert_streaming_value("tasks", cells, "privateNote", Unread)
                .await?)
        })
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("label"), "{refused}");

    let attachment = Column::<Task, Option<Vec<u8>>>::new("privateNote");
    let plain = b"attachment plaintext marker";
    let task = alice
        .insert_streaming(
            NewTask::new(id, "private title"),
            attachment,
            futures::stream::iter([Ok::<_, Error>(plain)]),
        )
        .await
        .unwrap();
    let read = alice
        .one(
            tasks::query()
                .id(task.id)
                .select((tasks::project_id(), attachment)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.values.0, id);
    assert_eq!(read.values.1.as_deref(), Some(plain.as_slice()));
    alice.wait_for_sync().await.unwrap();

    let conn = rusqlite::Connection::open_with_flags(
        app.server.data_dir().join("jazz.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let (table, column): (String, String) = conn.query_row(
        "SELECT stored_tbl, stored_col FROM _jazz_names WHERE tbl = 'tasks' AND col = 'privateNote'",
        [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
    let sealed: Vec<u8> = conn
        .query_row(
            &format!(r#"SELECT "{column}" FROM "{table}" WHERE id = ?1"#),
            [task.id.uuid().as_bytes().as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert!(sealed.len() > plain.len());
    assert!(!sealed.windows(plain.len()).any(|bytes| bytes == plain));
    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice's deploy refuses a nullability change and her original title stays readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deploy_refuses_to_make_a_required_encrypted_column_optional() {
    check_required_title(AppFiles::new(
        include_bytes!("fixtures/encrypted/jazz.optional-title.app.json").as_slice(),
        None,
    ))
    .await;
}

/// Alice's title keeps its encoding when a backend deploys another physical
/// schema hash for the same stored column without a migration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_standalone_deploy_cannot_make_a_stored_encrypted_title_optional() {
    let mut next: serde_json::Value =
        serde_json::from_slice(include_bytes!("fixtures/encrypted/jazz.app.json")).unwrap();
    // Changing the physical column order gives this deployment a new hash.
    next.sort_all_objects();
    next["tables"]["tasks"]["encryption"]["columns"]["title"] =
        json!({"type": "string?", "sealedType": "string"});
    check_required_title(AppFiles::new(serde_json::to_vec(&next).unwrap(), None)).await;
}

async fn check_required_title(files: AppFiles) {
    let app = App::start().await;
    let alice = app.device().await;
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    add_task(&alice, &project, "original title").await.unwrap();
    assert_eq!(titles(&alice, 1).await, ["original title"]);

    let error = Jazz::open(
        files.with_permissions(
            include_bytes!("fixtures/encrypted/jazz.permissions.json").as_slice(),
        ),
        Config::new(app.app_id)
            .server(app.server.base_url())
            .backend(Backend::new(
                app.server.backend_secret(),
                app.server.admin_secret(),
                "service",
            )),
    )
    .await
    .expect_err("a pinned sealed type cannot change the stored layout");
    let reason = error.to_string();
    assert!(
        reason.contains("tasks.title") && reason.contains("copy it into a new encrypted table"),
        "{reason}"
    );
    assert_eq!(titles(&alice, 1).await, ["original title"]);
    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice opens the published app with a native codec for each supported encrypted type.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_device_opens_every_supported_encrypted_type_after_deployment() {
    let mut file: serde_json::Value =
        serde_json::from_slice(include_bytes!("fixtures/encrypted/jazz.app.json")).unwrap();
    let table = &mut file["tables"]["tasks"];
    for (name, ty) in [
        ("flag", json!("boolean")),
        ("count", json!("int")),
        ("large", json!("bigint")),
        ("amount", json!("float")),
        ("instant", json!("timestamp")),
        ("identifier", json!("uuid")),
        ("words", json!("string?")),
        ("blob", json!("bytes")),
        ("choice", json!({"enum":["a","b"]})),
        ("document", json!({"json":true})),
        (
            "constrained",
            json!({"json":{"type":"number","minimum":-1}}),
        ),
        (
            "groups",
            json!({"array":{"array":{"enum":["open","closed"]}}}),
        ),
    ] {
        table["columns"][name] = json!("bytes");
        table["columns"][format!("__e2ee_eq_{name}")] = json!("bytes");
        table["encryption"]["columns"][name] = ty;
        table["encryption"]["equality"]
            .as_array_mut()
            .unwrap()
            .push(json!(name));
    }
    let file = serde_json::to_vec(&file).unwrap();
    let app =
        App::start_with(AppFiles::new(file.clone(), None).with_permissions(
            include_bytes!("fixtures/encrypted/jazz.permissions.json").as_slice(),
        ))
        .await;
    let device = app.device_with(AppFiles::new(file, None)).await;
    ready(&device).await;
    device.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice writes a task, upgrades to a schema with an empty stored cell for priority,
/// and reads the declared priority from the row she wrote before the migration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_older_task_reads_the_new_encrypted_columns_declared_default() {
    let app = App::start().await;
    let alice = app.device().await;
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    add_task(&alice, &project, "before the migration")
        .await
        .unwrap();
    alice.shutdown().await.unwrap();
    app.backend.shutdown().await.unwrap();
    drop(app.relay);

    let mut file: serde_json::Value =
        serde_json::from_slice(include_bytes!("fixtures/encrypted/jazz.app.json")).unwrap();
    let mut before = file["tables"].clone();
    before["tasks"].as_object_mut().unwrap().remove("relations");
    before["tasks"]["columns"]["projectId"] = json!({"type":"uuid","references":"projects"});
    file["history"] = json!({"before": {"tables":before}});
    file["tables"]["tasks"]["columns"]["priority"] = json!({"type":"bytes","default":""});
    file["tables"]["tasks"]["encryption"]["columns"]["priority"] =
        json!({"type":"string","default":"normal"});
    file["migrations"] =
        json!([{"from":"before","migrate":{"tasks":{"priority":{"add":"bytes","default":""}}}}]);
    let file = serde_json::to_vec(&file).unwrap();
    let app = App::on_server(
        AppFiles::new(file.clone(), None).with_permissions(
            include_bytes!("fixtures/encrypted/jazz.permissions.json").as_slice(),
        ),
        app.server,
    )
    .await;
    let device = app.device_with(AppFiles::new(file, None)).await;
    ready(&device).await;
    let rows = device
        .with_client(|client| async move {
            Ok(client
                .query(
                    Query::from("tasks").select(["projectId", "priority"]),
                    ReadTier::Remote,
                )
                .await?)
        })
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0]
            .fields
            .iter()
            .any(|f| f.name == "priority" && f.value == text("normal"))
    );
    device.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice's first note in a project streams its label from a one-shot reader.
/// The encrypted title needs a space key before the label can be read.
///
/// ```text
/// begin → prepare the project key → begin again → read the label → one row
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rust_reader_waits_for_the_encrypted_metadata_key() {
    let app = App::start().await;
    let alice = app.device().await;
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    alice
        .with_client(move |client| async move {
            let cells = HashMap::from([
                ("projectId".to_owned(), uuid(&project)),
                ("title".to_owned(), text("private title")),
            ]);
            let (_, written) = client
                .insert_streaming_value(
                    "tasks",
                    cells,
                    "label",
                    std::io::Cursor::new(b"streamed label"),
                )
                .await?;
            client
                .wait_for_transaction(written, jazz_app_support::DurabilityTier::GlobalServer)
                .await?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(titles(&alice, 1).await, ["private title"]);
    let tasks = alice.all(bindings::tasks::query()).await.unwrap();
    assert_eq!(tasks[0].label.as_deref(), Some("streamed label"));
    alice.shutdown().await.unwrap();
}

/// Alice creates and deletes a project in one transaction. The authority
/// accepts the transaction without creating a membership for Alice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_project_deleted_in_its_creation_transaction_has_no_creator_member() {
    use bindings::{NewProject, Project};
    use jazz_app_support::DurabilityTier;
    use jazz_app_support::jazz::tools::PolicyExpr;
    use jazz_app_support::jazz::tools::deployment::artifact::{self, ArtifactInput};

    let fixture = artifact::load(
        include_bytes!("fixtures/encrypted/jazz.app.json"),
        include_bytes!("fixtures/encrypted/jazz.permissions.json"),
    )
    .unwrap();
    let mut permissions = fixture.permissions().clone();
    let projects = permissions.get_mut(&TableName::new("projects")).unwrap();
    *projects = projects.clone().with_delete(PolicyExpr::True);
    let files = artifact::write(ArtifactInput {
        current: fixture.current_hash().to_string(),
        schemas: vec![fixture.current_schema().clone()],
        migrations: Vec::new(),
        permissions,
        codegen: fixture.codegen().clone(),
    })
    .unwrap();
    let app = App::start_with(AppFiles::new(
        files.app,
        Some(files.permissions.into_bytes()),
    ))
    .await;
    let alice = app.device().await.durable(DurabilityTier::GlobalServer);
    assert_eq!(ready(&alice).await, "active");
    let account = ObjectId::from_uuid(alice.account().unwrap().0);
    let id = alice
        .transaction(move |tx| async move {
            let project = tx.insert(NewProject::new("discarded plans", account))?;
            tx.delete::<Project>(project.id)?;
            Ok(project.id)
        })
        .await
        .unwrap();
    let members = alice
        .all_with(
            bindings::e2ee_members::query().filter(bindings::e2ee_members::identifier().eq(id)),
            ReadTier::Remote,
        )
        .await
        .unwrap();
    assert!(members.is_empty(), "{members:?}");

    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Contract: an app written against the generated bindings manages a space's
/// members as typed rows: alice adds bob with a typed member insert, a typed
/// read of the members table lists the project's members, and bob, delivered
/// the space's key, reads her encrypted task and sends a reply she can read.
///
/// ```text
/// alice ──NewE2eeMember { bob }──► server
/// alice ──e2ee_members::query().filter(identifier)──► [alice, bob]
/// alice ──encrypted task, keys.deliver──► bob reads it ──reply──► alice reads it
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_bindings_add_and_list_a_spaces_members() {
    use bindings::{NewE2eeMember, e2ee_members};
    let app = App::start().await;
    let alice = app.device().await;
    let bob = app.device().await;
    for device in [&alice, &bob] {
        ready(device).await;
    }
    let project = make_project(&alice, "plans").await;
    let at = alice
        .encryption()
        .call("spaceRow", json!({ "table": "projects", "id": project }))
        .await
        .unwrap();
    let id =
        |value: &serde_json::Value| ObjectId::from_uuid(value.as_str().unwrap().parse().unwrap());
    let (scope, identifier) = (id(&at["scopeId"]), id(&at["identifier"]));
    let alice_account = ObjectId::from_uuid(alice.account().unwrap().0);
    let bob_account = ObjectId::from_uuid(bob.account().unwrap().0);

    let member = alice
        .durable(jazz_app_support::DurabilityTier::GlobalServer)
        .insert(NewE2eeMember::new(scope, identifier, bob_account))
        .await
        .expect("a typed insert of a member row");
    assert_eq!(
        (member.scope_id, member.identifier, member.account_id),
        (scope, identifier, bob_account)
    );
    let members = alice
        .all(
            e2ee_members::query()
                .filter(e2ee_members::scope_id().eq(scope))
                .filter(e2ee_members::identifier().eq(identifier)),
        )
        .await
        .expect("a typed read of the members table");
    let mut accounts: Vec<_> = members.iter().map(|row| row.account_id.uuid()).collect();
    accounts.sort();
    let mut expected = vec![alice_account.uuid(), bob_account.uuid()];
    expected.sort();
    assert_eq!(accounts, expected);
    assert!(members.contains(&member));

    add_task(&alice, &project, "for members").await.unwrap();
    deliver(&alice).await;
    assert_eq!(titles(&bob, 1).await, ["for members"]);
    add_task(&bob, &project, "bob's reply").await.unwrap();
    assert_eq!(titles(&alice, 2).await, ["bob's reply", "for members"]);

    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice omits two encrypted fields. The native insert returns the logical
/// default and null that she reads back from the stored row. The read keeps
/// a plain column whose name looks like a token for the unindexed field.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_insert_returns_omitted_encrypted_values() {
    let files = omitted_columns::app();
    let app = App::start_with(AppFiles::new(
        files.app.clone(),
        Some(files.permissions.into_bytes()),
    ))
    .await;
    let alice = app.device_with(AppFiles::new(files.app, None)).await;
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    alice
        .with_client(move |client| async move {
            let cells = HashMap::from([("projectId".into(), uuid(&project))]);
            let (id, values, _) =
                jazz_app_support::with_key_wait(&client, || client.insert("tasks", cells.clone()))
                    .await?;
            let schema = client.schema()?;
            let table = &schema[&TableName::new("tasks")];
            let inserted: HashMap<_, _> = table
                .columns
                .columns
                .iter()
                .map(|column| column.name_str())
                .zip(values)
                .collect();
            assert_eq!(inserted["title"], text("untitled"));
            assert_eq!(inserted["privateNote"], Value::Null);
            assert_eq!(inserted["__e2ee_eq_privateNote"], text("plain note"));
            let rows = client
                .query(Query::from("tasks"), ReadTier::LocalFirst)
                .await?;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].key.row_id(), Some(id));
            let read: HashMap<_, _> = rows[0]
                .fields
                .iter()
                .map(|field| (field.name.as_str(), &field.value))
                .collect();
            assert!(!read.contains_key("__e2ee_eq_title"));
            for name in ["title", "privateNote", "__e2ee_eq_privateNote"] {
                assert_eq!(read.get(name).copied(), inserted.get(name));
            }
            Ok(())
        })
        .await
        .unwrap();
    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Contract: a device account recovers from its own account key. A second
/// device with the same key and a private store of its own is `active` at
/// once, with no other device approving it, and reads what the first wrote
/// once the first serves it; nothing is shown to the user and no phrase exists.
///
/// ```text
/// laptop (key K) ──ready: registers recovery from K──► server
/// phone  (key K, new store) ──ready: awaiting ► recovers with K──► active
/// laptop ──keysDeliver──► phone reads the laptop's task
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_device_account_recovers_a_new_device_from_its_own_key() {
    let app = App::start().await;
    let key = DeviceKey::generate().unwrap();
    let laptop = app.device_of(key.clone()).await;
    assert_eq!(ready(&laptop).await, "active");
    let project = make_project(&laptop, "plans").await;
    add_task(&laptop, &project, "kept by the key")
        .await
        .unwrap();

    let phone = app.device_of(key).await;
    assert_eq!(
        ready(&phone).await,
        "active",
        "the account key is its recovery: no approval, no phrase"
    );
    deliver(&laptop).await;
    assert_eq!(titles(&phone, 1).await, ["kept by the key"]);

    laptop.shutdown().await.unwrap();
    phone.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice's laptop cannot retire the account-secret root. Her phone still
/// recovers from the secret after the laptop closes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retiring_the_device_account_root_is_refused() {
    let app = App::start().await;
    let key = DeviceKey::generate().unwrap();
    let laptop = app.device_of(key.clone()).await;
    let encryption = laptop.encryption();
    assert_eq!(ready(&laptop).await, "active");

    // Reverify until the root registered at startup is visible.
    let roots = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            encryption.call("ready", json!({})).await.unwrap();
            let roots = encryption.call("recoveryList", json!({})).await.unwrap();
            if !roots.as_array().unwrap().is_empty() {
                break roots;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the root was registered");
    assert_eq!(roots.as_array().unwrap().len(), 1);
    let refusal = encryption
        .call("recoveryRetire", json!({ "rootId": roots[0]["id"] }))
        .await
        .unwrap_err();
    assert!(matches!(refusal, Error::Encryption { code, message }
        if code == "device-account-root-required" && message.contains("prevent recovery")));
    laptop.shutdown().await.unwrap();

    let phone = app.device_of(key).await;
    assert_eq!(ready(&phone).await, "active");
    phone.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice's phone re-enrols on reopening when a private-store save marks its
/// recovery nonce spent but the save acknowledgment is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_continues_after_reopening_with_a_stranded_nonce() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let app = App::start().await;
    let key = DeviceKey::generate().unwrap();
    let laptop = app.device_of(key.clone()).await;
    assert_eq!(ready(&laptop).await, "active");

    let memory = MemoryStore::new();
    let lose_ack = AtomicBool::new(true);
    let store = EncryptionConfig::store_calls(move |request| {
        let parsed: serde_json::Value = serde_json::from_str(&request).unwrap();
        let save =
            parsed["op"] == "save" && parsed["doc"] == "device" && parsed["expected"].is_string();
        let (ok, payload) = answer_memory_store(&memory, request);
        if ok && save && lose_ack.swap(false, Ordering::SeqCst) {
            return (
                false,
                "lost acknowledgement of the recovery nonce save".to_owned(),
            );
        }
        (ok, payload)
    });
    let config = app.user(key).encryption(store);
    let phone = Jazz::open(client_files(), config.clone()).await.unwrap();
    let error = phone
        .encryption()
        .ready(Duration::from_secs(15))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Encryption { code, message }
        if code == "store" && message.contains("lost acknowledgement")));
    let stranded = phone
        .encryption()
        .call("deviceId", json!({}))
        .await
        .unwrap();
    phone.shutdown().await.unwrap();

    let reopened = Jazz::open(client_files(), config).await.unwrap();
    assert_eq!(
        reopened
            .encryption()
            .ready(Duration::from_secs(15))
            .await
            .unwrap(),
        "active"
    );
    let recovered = reopened
        .encryption()
        .call("deviceId", json!({}))
        .await
        .unwrap();
    assert_ne!(
        recovered, stranded,
        "the spent nonce belongs to the old device"
    );
    reopened.shutdown().await.unwrap();
    laptop.shutdown().await.unwrap();
    app.stop().await;
}

/// A private store with a hook that can fail or hold selected saves.
fn store_with_hook(
    hook: impl Fn(&str, Option<u64>) -> futures::future::LocalBoxFuture<'static, Result<(), StoreError>>
    + Send
    + Sync
    + 'static,
) -> EncryptionConfig {
    let hook = std::sync::Arc::new(hook);
    EncryptionConfig::store(move || {
        let hook = hook.clone();
        Rc::new(StoreWithSaveHook::new(
            MemoryStore::new(),
            move |_, doc, _, expected| hook(doc, expected),
        ))
    })
}

/// Updating the stored device, after creation, marks its recovery nonce
/// spent before publishing the device's approval.
fn saving_recovery_nonce(doc: &str, expected: Option<u64>) -> bool {
    doc == "device" && expected.is_some()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readiness_reports_the_store_failure_that_stopped_recovery() {
    let app = App::start().await;
    let key = DeviceKey::generate().unwrap();
    let laptop = app.device_of(key.clone()).await;
    assert_eq!(ready(&laptop).await, "active");
    let store = store_with_hook(|doc, expected| {
        let recovery = saving_recovery_nonce(doc, expected);
        Box::pin(async move {
            if recovery {
                return Err(StoreError::Failed("cannot save recovery nonce".to_owned()));
            }
            Ok(())
        })
    });
    let phone = Jazz::open(client_files(), app.user(key).encryption(store))
        .await
        .unwrap();
    let error = phone
        .encryption()
        .ready(Duration::from_secs(5))
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Encryption { code, message }
            if code == "store" && message.contains("cannot save recovery nonce")
    ));
    let reports = phone.encryption().take_reports().await.unwrap();
    assert!(reports.iter().any(|report| {
        let report: serde_json::Value = serde_json::from_str(report).unwrap();
        report["type"] == "ready-failed" && report["code"] == "store"
    }));

    phone.shutdown().await.unwrap();
    laptop.shutdown().await.unwrap();
    app.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readiness_has_its_own_deadline_while_startup_recovers_the_device() {
    use std::sync::Arc;
    use tokio::sync::Notify;

    let app = App::start().await;
    let key = DeviceKey::generate().unwrap();
    let laptop = app.device_of(key.clone()).await;
    assert_eq!(ready(&laptop).await, "active");
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let store = store_with_hook({
        let entered = entered.clone();
        let release = release.clone();
        move |doc, expected| {
            let entered = entered.clone();
            let release = release.clone();
            let recovery = saving_recovery_nonce(doc, expected);
            Box::pin(async move {
                if recovery {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(())
            })
        }
    });
    let phone = Jazz::open(client_files(), app.user(key).encryption(store))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), entered.notified())
        .await
        .expect("startup reaches the private store before the short call");
    let encryption = phone.encryption();
    let short = tokio::time::timeout(
        Duration::from_secs(1),
        encryption.ready(Duration::from_millis(20)),
    )
    .await;
    release.notify_one();
    assert!(matches!(
        short,
        Ok(Err(Error::Encryption { code, .. })) if code == "timeout"
    ));
    assert_eq!(
        encryption.ready(Duration::from_secs(15)).await.unwrap(),
        "active",
        "the timed-out caller leaves the startup recovery running"
    );

    phone.shutdown().await.unwrap();
    laptop.shutdown().await.unwrap();
    app.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_encrypted_write_reports_a_failure_to_store_its_space_key() {
    let app = App::start().await;
    let store = store_with_hook(|doc, _| {
        let held = doc.starts_with("held-");
        Box::pin(async move {
            if held {
                return Err(StoreError::Failed("cannot store the space key".to_owned()));
            }
            Ok(())
        })
    });
    let config = app.user(DeviceKey::generate().unwrap()).encryption(store);
    let alice = Jazz::open(client_files(), config).await.unwrap();
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    let error = add_task(&alice, &project, "unwritten").await.unwrap_err();
    assert!(matches!(
        error,
        Error::Encryption { code, message }
            if code == "store" && message.contains("cannot store the space key")
    ));

    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Contract: a private store that never answers fails the call waiting on
/// it at the store-call deadline (30 s) instead of holding the runtime for
/// good: preparing a space reports a `store` failure, and the client then
/// closes.
///
/// ```text
/// alice ──prepareSpace──► runtime ──save the space key──► store (silent)
///       ◄── store: the private store did not answer `save` in time
/// alice ──shutdown──► closed
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_that_never_answers_fails_the_call_and_the_client_closes() {
    use std::sync::Arc;
    use tokio::sync::Notify;

    let app = App::start().await;
    let entered = Arc::new(Notify::new());
    let store = store_with_hook({
        let entered = entered.clone();
        move |doc, _| {
            let entered = entered.clone();
            let held = doc.starts_with("held-");
            Box::pin(async move {
                if held {
                    entered.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(())
            })
        }
    });
    let config = app.user(DeviceKey::generate().unwrap()).encryption(store);
    let alice = Jazz::open(client_files(), config).await.unwrap();
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    let space = alice
        .encryption()
        .call("spaceRow", json!({ "table": "projects", "id": project }))
        .await
        .unwrap();
    let error = tokio::time::timeout(
        Duration::from_secs(150),
        alice.encryption().call("prepareSpace", space),
    )
    .await
    .expect("the store call ends at its deadline")
    .unwrap_err();
    assert!(
        matches!(
            &error,
            Error::Encryption { code, message }
                if code == "store" && message.contains("did not answer")
        ),
        "{error:?}"
    );
    tokio::time::timeout(Duration::from_secs(1), entered.notified())
        .await
        .expect("the preparation reached the silent store");
    tokio::time::timeout(Duration::from_secs(30), alice.shutdown())
        .await
        .expect("the client closes")
        .unwrap();
    app.stop().await;
}

/// Closing Alice's app ends her write that waits for its space's key: the
/// write fails `Stopped`, and the close doesn't wait out the write's 10 s
/// deadline (nor the 30 s drain).
///
/// ```text
/// alice ──insert──► key-pending ──prepare──► store (holds the space key)
/// alice ──shutdown──► the write ends Stopped ► closed
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_ends_a_write_waiting_for_its_key() {
    use std::sync::Arc;
    use tokio::sync::Notify;

    let app = App::start().await;
    let entered = Arc::new(Notify::new());
    let store = store_with_hook({
        let entered = entered.clone();
        move |doc, _| {
            let entered = entered.clone();
            let held = doc.starts_with("held-");
            Box::pin(async move {
                if held {
                    entered.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(())
            })
        }
    });
    let config = app.user(DeviceKey::generate().unwrap()).encryption(store);
    let alice = Jazz::open(client_files(), config).await.unwrap();
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    let writing = tokio::spawn({
        let alice = alice.clone();
        async move { add_task(&alice, &project, "unwritten").await }
    });
    tokio::time::timeout(Duration::from_secs(15), entered.notified())
        .await
        .expect("the write's preparation reached the store");
    let closing = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(60), alice.shutdown())
        .await
        .expect("the client closes")
        .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(60), writing)
        .await
        .expect("the write ends")
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, Error::Stopped), "{error:?}");
    assert!(
        closing.elapsed() < Duration::from_secs(5),
        "the close waited {:?} for the write",
        closing.elapsed()
    );
    app.stop().await;
}

/// Closing Alice's app ends her encrypted streaming upload that waits for
/// its space's key: the upload fails `Stopped` (`closed` through jazz-ffi),
/// and the close doesn't wait out the upload's 10 s deadline.
///
/// ```text
/// alice ──insert_streaming──► key-pending ──prepare──► store (holds the space key)
/// alice ──shutdown──► the upload ends Stopped ► closed
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_ends_a_streaming_upload_waiting_for_its_key() {
    use bindings::{NewTask, tasks};
    use std::sync::Arc;
    use tokio::sync::Notify;

    let app = App::start().await;
    let entered = Arc::new(Notify::new());
    let store = store_with_hook({
        let entered = entered.clone();
        move |doc, _| {
            let entered = entered.clone();
            let held = doc.starts_with("held-");
            Box::pin(async move {
                if held {
                    entered.notify_one();
                    std::future::pending::<()>().await;
                }
                Ok(())
            })
        }
    });
    let config = app.user(DeviceKey::generate().unwrap()).encryption(store);
    let alice = Jazz::open(client_files(), config).await.unwrap();
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    let id = ObjectId::from_uuid(project.parse().unwrap());
    let uploading = tokio::spawn({
        let alice = alice.clone();
        async move {
            let chunks = futures::stream::iter([Ok::<_, Error>(b"unwritten label")]);
            alice
                .insert_streaming(NewTask::new(id, "unwritten"), tasks::label(), chunks)
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(15), entered.notified())
        .await
        .expect("the upload's preparation reached the store");
    let closing = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(60), alice.shutdown())
        .await
        .expect("the client closes")
        .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(60), uploading)
        .await
        .expect("the upload ends")
        .unwrap()
        .unwrap_err();
    assert!(matches!(error, Error::Stopped), "{error:?}");
    assert!(
        closing.elapsed() < Duration::from_secs(5),
        "the close waited {:?} for the upload",
        closing.elapsed()
    );
    app.stop().await;
}

/// Closing the phone's app ends its wait for readiness while startup still
/// recovers the device: the wait fails `Stopped`, and the close doesn't wait
/// out the wait's timeout (nor the 30 s drain).
///
/// ```text
/// phone ──ready(60 s)──► startup recovery (store holds the nonce)
/// phone ──shutdown──► ready ends Stopped ► closed
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_ends_a_wait_for_readiness() {
    use std::sync::Arc;
    use tokio::sync::Notify;

    let app = App::start().await;
    let key = DeviceKey::generate().unwrap();
    let laptop = app.device_of(key.clone()).await;
    assert_eq!(ready(&laptop).await, "active");
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let store = store_with_hook({
        let entered = entered.clone();
        let release = release.clone();
        move |doc, expected| {
            let entered = entered.clone();
            let release = release.clone();
            let recovery = saving_recovery_nonce(doc, expected);
            Box::pin(async move {
                if recovery {
                    entered.notify_one();
                    release.notified().await;
                }
                Ok(())
            })
        }
    });
    let phone = Jazz::open(client_files(), app.user(key).encryption(store))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), entered.notified())
        .await
        .expect("startup reaches the private store");
    let waiting = tokio::spawn({
        let encryption = phone.encryption();
        async move { encryption.ready(Duration::from_secs(60)).await }
    });
    // The wait is on the client's thread before the close.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let closing = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(60), phone.shutdown())
        .await
        .expect("the client closes")
        .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(60), waiting)
        .await
        .expect("the wait ends")
        .unwrap()
        .unwrap_err();
    release.notify_one();
    assert!(matches!(error, Error::Stopped), "{error:?}");
    assert!(
        closing.elapsed() < Duration::from_secs(5),
        "the close waited {:?} for readiness",
        closing.elapsed()
    );
    laptop.shutdown().await.unwrap();
    app.stop().await;
}

/// Before Alice's device has a key, an encrypted transaction insert
/// returns the original write error with the project she wrote to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn key_refusal_on_transaction_write() {
    let app = App::start().await;
    let alice = app.device().await;
    ready(&alice).await;
    let project = ObjectId::new();
    let error = alice
        .transaction(move |tx| async move { tx.insert(bindings::NewTask::new(project, "private")) })
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::Jazz(jazz::tools::JazzError::Write(reason))
        if reason.contains("key-pending") && reason.contains(&project.to_string())),
        "{error:?}"
    );
    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice cannot create a root for a nonexistent project. Preparing the next
/// write stops at once. The next write waits on her device for the project's
/// key, until the server shows that she is no member: then it is refused too
/// (E2EE protocol §5.4).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preparation_after_root_refusal() {
    check_root_refusal(Some(Duration::ZERO)).await;
}

/// The same a moment after the refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delayed_preparation_after_root_refusal() {
    check_root_refusal(Some(Duration::from_millis(250))).await;
}

/// Alice receives the refusal of a locally committed write before preparing
/// the space again.
///
/// ```text
/// alice ──insert──► server ──refuse──► mutation_errors
/// alice ◄──refusal── reporter
/// alice ──prepareSpace──► false
/// alice ──insert──► waits ──no member──► mutation_errors
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preparation_after_root_refusal_is_collected() {
    check_root_refusal(None).await;
}

async fn check_root_refusal(delay_after_durable_write: Option<Duration>) {
    let app = App::start().await;
    let alice = app.device().await;
    ready(&alice).await;
    let project = ObjectId::new();
    let space = alice
        .encryption()
        .call(
            "spaceRow",
            json!({"table": "projects", "id": project.to_string()}),
        )
        .await
        .unwrap();
    if let Some(delay) = delay_after_durable_write {
        let first = add_task(&alice, &project.to_string(), "first")
            .await
            .unwrap_err();
        assert!(
            matches!(&first, Error::WriteRejected { code, .. } if code == "permission_denied"),
            "{first:?}"
        );
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
    } else {
        use futures_util::StreamExt;
        let mut errors = alice.mutation_errors().await.unwrap();
        alice
            .insert(bindings::NewTask::new(project, "first"))
            .await
            .unwrap();
        let refusal = tokio::time::timeout(Duration::from_secs(30), errors.next())
            .await
            .expect("the reporter collected the root transaction")
            .unwrap();
        assert_eq!(refusal.code, "permission_denied");
    }
    // At once, also while the runtime looks at the space in the background.
    let encryption = alice.encryption();
    let prepared = encryption.call("prepareSpace", space);
    let prepared = tokio::time::timeout(Duration::from_secs(5), prepared)
        .await
        .expect("no wait");
    assert_eq!(prepared.unwrap(), false);

    // The refusals up to here are told first.
    let mut errors = alice.mutation_errors().await.unwrap();
    alice
        .transaction(move |tx| async move { tx.insert(bindings::NewTask::new(project, "next")) })
        .await
        .unwrap();
    let told = async {
        use futures_util::StreamExt;
        while let Some(refusal) = errors.next().await {
            assert_eq!(refusal.code, "permission_denied");
            assert!(
                refusal.message.contains("not a member"),
                "{:?}",
                refusal.message
            );
            let waiting = alice
                .encryption()
                .call("waitingWrites", json!({}))
                .await
                .unwrap();
            let kept = alice.all(bindings::tasks::query()).await.unwrap();
            if waiting == json!([]) && kept.is_empty() {
                return;
            }
        }
        panic!("the refusals ended");
    };
    tokio::time::timeout(Duration::from_secs(30), told)
        .await
        .expect("the write that waited is refused");
    let next = add_task(&alice, &project.to_string(), "global")
        .await
        .unwrap_err();
    assert!(
        matches!(&next, Error::WriteRejected { code, .. } if code == "permission_denied"),
        "{next:?}"
    );
    // An edit of a task her device does not have still fails at once.
    let missing = ObjectId::new();
    let edit = alice
        .transaction(move |tx| async move {
            tx.update_edited(
                missing,
                bindings::TaskUpdate {
                    project_id: Some(project),
                    title: Some("edited".into()),
                    ..Default::default()
                },
                jazz_app_support::Edits::new(),
            )
        })
        .await
        .unwrap_err();
    assert!(
        matches!(&edit, Error::NotFound { table, id }
        if *table == "tasks" && *id == missing.to_string()),
        "{edit:?}"
    );
    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice creates a space and admits Bob. Admitting him again, directly or
/// in a transaction, returns his existing row and writes nothing; a
/// transaction that admits him to a fresh space twice stages one row, and
/// rolling it back leaves none. Removing Bob deletes his one membership and
/// keeps Alice's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_space_members_follow_insert_and_transaction_semantics() {
    use bindings::{NewProject, Project, Task};
    use jazz_app_support::{DurabilityTier, ReadTier};

    let app = App::start().await;
    let alice = app.device().await.durable(DurabilityTier::GlobalServer);
    let bob = app.device().await;
    assert_eq!(ready(&alice).await, "active");
    assert_eq!(ready(&bob).await, "active");
    let alice_id = ObjectId::from_uuid(alice.account().unwrap().0);
    let bob_account = bob.account().unwrap();
    let bob_id = ObjectId::from_uuid(bob_account.0);

    let first = alice
        .insert(NewProject::new("plans", alice_id))
        .await
        .unwrap()
        .id;
    let second = alice
        .insert(NewProject::new("other", alice_id))
        .await
        .unwrap()
        .id;
    let third = alice
        .insert(NewProject::new("spare", alice_id))
        .await
        .unwrap()
        .id;
    let creator = alice.list_members::<Project>(first).await.unwrap();
    assert_eq!(creator.len(), 1);
    assert_eq!(creator[0].account_id, alice_id);
    refused_with(alice.list_members::<Task>(first).await, "not-a-space-table");

    let admitted = alice
        .add_member::<Project>(first, bob_account)
        .await
        .unwrap();
    assert_eq!(admitted.account_id, bob_id);
    assert_eq!(admitted.identifier, first);
    assert_eq!(admitted.scope_id, creator[0].scope_id);
    let again = alice
        .add_member::<Project>(first, bob_account)
        .await
        .unwrap();
    assert_eq!(again, admitted);
    assert_eq!(alice.list_members::<Project>(first).await.unwrap().len(), 2);

    let staged = alice
        .transaction(move |tx| async move {
            tx.add_member::<Project>(second, bob_account).await?;
            tx.add_member::<Project>(first, bob_account).await
        })
        .await
        .unwrap();
    assert_eq!(staged, admitted);
    let listed = alice.list_members::<Project>(first).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert!(listed.contains(&admitted));
    assert!(listed.contains(&creator[0]));

    let open = alice.begin_transaction().await.unwrap();
    let abandoned = open
        .add_member::<Project>(third, bob_account)
        .await
        .unwrap();
    assert_eq!(
        open.add_member::<Project>(third, bob_account)
            .await
            .unwrap(),
        abandoned
    );
    open.rollback().await.unwrap();
    assert!(
        !alice
            .list_members::<Project>(third)
            .await
            .unwrap()
            .iter()
            .any(|row| row.account_id == bob_id)
    );

    assert_eq!(
        alice
            .remove_member::<Project>(first, bob_account)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        alice
            .remove_member::<Project>(first, bob_account)
            .await
            .unwrap(),
        0
    );
    let read = |id| {
        alice.all_with(
            bindings::e2ee_members::query().filter(bindings::e2ee_members::identifier().eq(id)),
            ReadTier::Remote,
        )
    };
    let remaining = read(first).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].id, creator[0].id);
    assert!(
        read(second)
            .await
            .unwrap()
            .iter()
            .any(|row| row.account_id == bob_id)
    );

    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
    app.stop().await;
}

/// `add_member` is idempotent only over what the client has synced. Alice
/// admits Bob while her other device is offline; that device doesn't see
/// his row, so admitting him there writes a second one. Once it syncs, Bob
/// has two rows, and removing him deletes both.
///
/// ```text
/// Alice's replica ──disconnect──┐
/// Alice ──admit Bob──────────────┼──► authority
/// replica ──admit Bob (local)───┘ ──reconnect──► authority: two rows for Bob
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unsynced_replica_adds_a_second_member_row() {
    use bindings::{NewProject, Project};
    use jazz_app_support::DurabilityTier;

    let app = App::start().await;
    let key = DeviceKey::generate().unwrap();
    let alice = app
        .device_of(key.clone())
        .await
        .durable(DurabilityTier::GlobalServer);
    assert_eq!(ready(&alice).await, "active");
    let replica = app.device_of(key).await;
    let bob = app.device().await;
    assert_eq!(ready(&replica).await, "active");
    assert_eq!(ready(&bob).await, "active");
    let alice_id = ObjectId::from_uuid(alice.account().unwrap().0);
    let bob_account = bob.account().unwrap();
    let bob_id = ObjectId::from_uuid(bob_account.0);
    let project = alice
        .insert(NewProject::new("plans", alice_id))
        .await
        .unwrap()
        .id;
    let bobs = |rows: Vec<jazz_app_support::SpaceMember>| {
        rows.into_iter()
            .filter(|row| row.account_id == bob_id)
            .collect::<Vec<_>>()
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while replica
        .list_members::<Project>(project)
        .await
        .unwrap()
        .is_empty()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the replica never saw the project"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    replica.disconnect().await.unwrap();
    let admitted = alice
        .add_member::<Project>(project, bob_account)
        .await
        .unwrap();
    let unsynced = replica
        .add_member::<Project>(project, bob_account)
        .await
        .unwrap();
    assert_eq!(unsynced.account_id, bob_id);
    assert_ne!(
        unsynced.id, admitted.id,
        "the replica couldn't see Bob's row"
    );

    replica.reconnect().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let rows = bobs(alice.list_members::<Project>(project).await.unwrap());
        if rows.len() == 2 {
            assert!(rows.contains(&admitted) && rows.contains(&unsynced));
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the replica's row never reached Alice: {rows:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        alice
            .remove_member::<Project>(project, bob_account)
            .await
            .unwrap(),
        2
    );

    replica.shutdown().await.unwrap();
    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice's offline replica lacks Bob's membership and must wait for the
/// authority or report a read failure. Online, an absent member yields zero
/// after the authority accepts the transaction.
///
/// ```text
/// Alice's replica ──disconnect──┐
/// Alice ──admit Bob──────────────┼──► authority
/// replica ──remove Bob──────────✗│
/// Alice ──remove absent member───┴──► authority ──accept──► zero
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_space_members_requires_the_authority() {
    use bindings::{NewProject, Project};
    use jazz_app_support::jazz::{db::ErrorCode, tools::JazzError};
    use jazz_app_support::{AccountId, DurabilityTier};

    let app = App::start().await;
    let key = DeviceKey::generate().unwrap();
    let alice = app
        .device_of(key.clone())
        .await
        .durable(DurabilityTier::GlobalServer);
    assert_eq!(ready(&alice).await, "active");
    let replica = app.device_of(key).await;
    let bob = app.device().await;
    assert_eq!(ready(&replica).await, "active");
    assert_eq!(ready(&bob).await, "active");
    let alice_id = ObjectId::from_uuid(alice.account().unwrap().0);
    let bob_account = bob.account().unwrap();
    let project = alice
        .insert(NewProject::new("plans", alice_id))
        .await
        .unwrap()
        .id;
    replica.disconnect().await.unwrap();
    alice
        .add_member::<Project>(project, bob_account)
        .await
        .unwrap();
    assert!(
        replica
            .list_members::<Project>(project)
            .await
            .unwrap()
            .iter()
            .all(|row| row.account_id != ObjectId::from_uuid(bob_account.0))
    );

    let offline = tokio::time::timeout(
        Duration::from_secs(1),
        replica.remove_member::<Project>(project, bob_account),
    )
    .await;
    assert!(
        offline.is_err()
            || matches!(&offline, Ok(Err(Error::Jazz(JazzError::Connection(_)))))
            || matches!(&offline, Ok(Err(Error::Jazz(JazzError::QueryFailed(error)))) if error.code == ErrorCode::NotObserved),
        "expected an authority read to wait or fail offline, got {offline:?}"
    );

    // An empty result alone cannot show that a commit went through sync.
    let upload_status = || alice.with_client(|client| async move { Ok(client.upload_status()) });
    let before = upload_status().await.unwrap();
    let absent = AccountId(*ObjectId::new().uuid());
    assert_eq!(
        alice
            .remove_member::<Project>(project, absent)
            .await
            .unwrap(),
        0
    );
    let after = upload_status().await.unwrap();
    assert!(after.pending_revision > before.pending_revision);
    assert_eq!(after.pending, 0);
    assert_eq!(after.rejected, before.rejected);

    replica.shutdown().await.unwrap();
    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
    app.stop().await;
}

/// Alice admits Bob at the authority while her second device is offline.
/// That device waits for an authority read before queuing a removal. Once
/// online, it removes the membership the authority found and counts it.
///
/// ```text
/// replica ──disconnect──┐
/// alice ──admit bob─────┼──► authority
/// replica ──remove bob──┘    waits for read, no upload
/// replica ──reconnect──────► authority ──find bob──► remove one
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_a_member_waits_for_an_authority_read_before_queuing_a_commit() {
    use bindings::{NewProject, Project};
    use jazz_app_support::DurabilityTier;

    let app = App::start().await;
    let key = DeviceKey::generate().unwrap();
    let alice = app
        .device_of(key.clone())
        .await
        .durable(DurabilityTier::GlobalServer);
    let replica = app.device_of(key).await;
    let bob = app.device().await;
    for device in [&alice, &replica, &bob] {
        assert_eq!(ready(device).await, "active");
    }
    let alice_id = ObjectId::from_uuid(alice.account().unwrap().0);
    let bob_account = bob.account().unwrap();
    let project = alice
        .insert(NewProject::new("plans", alice_id))
        .await
        .unwrap();
    replica.disconnect().await.unwrap();
    alice
        .add_member::<Project>(project.id, bob_account)
        .await
        .unwrap();

    let upload_revision =
        || replica.with_client(|client| async move { Ok(client.upload_status().pending_revision) });
    let before = upload_revision().await.unwrap();
    let mut removal = std::pin::pin!(replica.remove_member::<Project>(project.id, bob_account));
    assert!(
        tokio::time::timeout(Duration::from_secs(1), &mut removal)
            .await
            .is_err(),
        "the authority read waits while disconnected"
    );
    assert_eq!(
        upload_revision().await.unwrap(),
        before,
        "a stale read must not queue an empty removal commit"
    );

    replica.reconnect().await.unwrap();
    assert_eq!(removal.await.unwrap(), 1);

    replica.shutdown().await.unwrap();
    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
    app.stop().await;
}

/// Contract: permission advice on a write to an encrypted column judges the
/// cells the write would carry. alice's device seals her candidate task as
/// her insert seals it, so the server's dry run sees ciphertext and agrees
/// with the insert; mallory holds no key for the space, so her device cannot
/// seal the candidate and answers `Unknown` without asking. A plain table's
/// advice is unchanged.
///
/// ```text
/// alice ──can_insert(task, sealed)──► server dry run ✓ ══ insert ✓
/// mallory ──can_insert(task)──✗ no key: Unknown, nothing sent
/// mallory ──can_insert(note)──► server dry run ✓
/// ```
#[tokio::test]
async fn advice_on_an_encrypted_write_judges_its_sealed_cells() {
    use bindings::{NewNote, NewTask};
    use jazz_app_support::Advice;
    let app = App::start().await;
    let alice = app.device().await;
    let mallory = app.device().await;
    for device in [&alice, &mallory] {
        device
            .encryption()
            .ready(Duration::from_secs(30))
            .await
            .unwrap();
    }
    let project = make_project(&alice, "plans").await;
    // Her first write makes the space's key.
    add_task(&alice, &project, "first").await.unwrap();
    let project_id = ObjectId::from_uuid(project.parse().unwrap());

    assert_eq!(
        alice
            .can_insert(NewTask::new(project_id, "alice's secret"))
            .await
            .unwrap(),
        Advice::Allowed
    );
    add_task(&alice, &project, "alice's secret").await.unwrap();

    assert_eq!(
        mallory
            .can_insert(NewTask::new(project_id, "mallory's guess"))
            .await
            .unwrap(),
        Advice::Unknown
    );
    assert_eq!(
        mallory.can_insert(NewNote::new("a note")).await.unwrap(),
        Advice::Allowed
    );

    alice.shutdown().await.unwrap();
    mallory.shutdown().await.unwrap();
    app.stop().await;
}

/// Whether bob's key saves take [`SLOW_KEY_SAVE`] in
/// `a_single_waiting_read_returns_a_row_whose_key_is_still_being_saved`.
static SLOW_SAVES: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// How long one of bob's key saves takes there.
const SLOW_KEY_SAVE: Duration = Duration::from_millis(700);

/// Contract: through `JazzClient` (the path the FFI bindings and this
/// crate take), ONE read that waits for the server, a `Remote` read or a
/// first load that waits 5 s, returns alice's task to bob, a member whose
/// key was delivered but not yet acquired. Bob's key saves are slow, so
/// the runtime cannot hold the key before the read's server answer: the
/// read itself waits for it.
///
/// ```text
/// alice ──task, member row and delivery for bob──► server
/// bob ──one waiting read──► server answers: task left out (key-pending)
///        └─ acquire the key (saving it takes 700 ms) ──► [task]
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_waiting_read_returns_a_row_whose_key_is_still_being_saved() {
    use bindings::NewE2eeMember;
    use jazz_app_support::jazz::db::{FirstLoad, ReadOpts};
    use std::sync::atomic::Ordering;
    let app = App::start().await;
    let alice = app.device().await;
    ready(&alice).await;
    let project = make_project(&alice, "plans").await;
    let at = alice
        .encryption()
        .call("spaceRow", json!({ "table": "projects", "id": project }))
        .await
        .unwrap();
    let id =
        |value: &serde_json::Value| ObjectId::from_uuid(value.as_str().unwrap().parse().unwrap());
    let (scope, identifier) = (id(&at["scopeId"]), id(&at["identifier"]));
    add_task(&alice, &project, "for members").await.unwrap();
    for wait in [false, true] {
        SLOW_SAVES.store(false, Ordering::SeqCst);
        let config = app
            .user(DeviceKey::generate().unwrap())
            .encryption(store_with_hook(|_, _| {
                if SLOW_SAVES.load(Ordering::SeqCst) {
                    let (saved, done) = futures::channel::oneshot::channel::<()>();
                    std::thread::spawn(move || {
                        std::thread::sleep(SLOW_KEY_SAVE);
                        let _ = saved.send(());
                    });
                    Box::pin(async move {
                        let _ = done.await;
                        Ok(())
                    })
                } else {
                    Box::pin(async { Ok(()) })
                }
            }));
        let bob = Jazz::open(client_files(), config).await.unwrap();
        ready(&bob).await;
        SLOW_SAVES.store(true, Ordering::SeqCst);
        let bob_account = ObjectId::from_uuid(bob.account().unwrap().0);
        alice
            .durable(jazz_app_support::DurabilityTier::GlobalServer)
            .insert(NewE2eeMember::new(scope, identifier, bob_account))
            .await
            .unwrap();
        deliver(&alice).await;
        let rows = bob
            .with_client(move |client| async move {
                if wait {
                    let mut opts = ReadOpts::for_read_tier(ReadTier::LocalFirst);
                    opts.first_load = FirstLoad::WaitForRemote { timeout_ms: 5_000 };
                    Ok(client.query_with_opts(Query::from("tasks"), opts).await?)
                } else {
                    Ok(client.query(Query::from("tasks"), ReadTier::Remote).await?)
                }
            })
            .await
            .unwrap();
        assert_eq!(rows.len(), 1, "one read returns the task (waits: {wait})");
        SLOW_SAVES.store(false, Ordering::SeqCst);
        bob.shutdown().await.unwrap();
    }
    alice.shutdown().await.unwrap();
    app.stop().await;
}

/// Offline, a member writes a space under the key it holds (E2EE protocol
/// §3.5): only an online write waits for the check of the space's mark, and
/// the client tells its runtime when it disconnects. Bob holds the key
/// (he read Alice's task) but never wrote the space, so its mark is not
/// evaluated; a runtime that still took Bob for online refused every
/// write with `key-pending` until he reconnected. The write is tried once,
/// with no wait for a key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disconnected_member_writes_under_the_key_it_holds() {
    use bindings::Project;

    let app = App::start().await;
    let alice = app.device().await;
    let bob = app.device().await;
    assert_eq!(ready(&alice).await, "active");
    assert_eq!(ready(&bob).await, "active");
    let project = make_project(&alice, "notes").await;
    alice
        .add_member::<Project>(
            ObjectId::from_uuid(project.parse().unwrap()),
            bob.account().unwrap(),
        )
        .await
        .unwrap();
    deliver(&alice).await;
    add_task(&alice, &project, "from alice").await.unwrap();
    assert_eq!(titles(&bob, 1).await, ["from alice"]);

    bob.disconnect().await.unwrap();
    let cells = HashMap::from([
        ("projectId".to_owned(), uuid(&project)),
        ("title".to_owned(), text("from bob, offline")),
    ]);
    let written = bob
        .with_client(move |client| async move {
            let (_, _, written) = client.insert("tasks", cells)?;
            Ok(written)
        })
        .await;
    assert!(
        written.is_ok(),
        "an offline write seals under the held key: {written:?}"
    );

    bob.reconnect().await.unwrap();
    assert_eq!(titles(&alice, 2).await, ["from alice", "from bob, offline"]);

    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
    app.stop().await;
}

/// A device that starts offline writes a space under the key it holds, as
/// one that went offline does: the client tells its runtime the link is
/// down once it has failed, not only after it was first live. Bob read
/// Alice's task (his private store keeps its key and his directory the
/// row), then opens again with the server unreachable; this run never
/// evaluated the space's mark. The write is tried once, with no wait for
/// a key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_started_offline_writes_under_the_key_it_holds() {
    use bindings::Project;
    use jazz_app_support::jazz::link::LinkPhase;

    let app = App::start().await;
    let alice = app.device().await;
    assert_eq!(ready(&alice).await, "active");
    let dir = tempfile::tempdir().unwrap();
    let store = shared_private_store(MemoryStore::new());
    let key = DeviceKey::generate().unwrap();
    let bob_at = |server: &str| {
        Config::new(app.app_id)
            .server(server)
            .user(Auth::Device(key.clone()))
            .storage(jazz_app_support::Storage::Dir(dir.path().into()))
            .encryption(store.clone())
    };
    let bob = Jazz::open(client_files(), bob_at(&app.relay.endpoint))
        .await
        .unwrap();
    assert_eq!(ready(&bob).await, "active");
    let project = make_project(&alice, "notes").await;
    alice
        .add_member::<Project>(
            ObjectId::from_uuid(project.parse().unwrap()),
            bob.account().unwrap(),
        )
        .await
        .unwrap();
    deliver(&alice).await;
    add_task(&alice, &project, "from alice").await.unwrap();
    assert_eq!(titles(&bob, 1).await, ["from alice"]);
    bob.shutdown().await.unwrap();

    // Nothing listens on the discard port: every attempt fails.
    let bob = Jazz::open(client_files(), bob_at("http://127.0.0.1:9"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let phase = bob
                .with_client(|client| async move {
                    Ok(client.upstream_status().map(|status| status.phase))
                })
                .await
                .unwrap();
            if phase == Some(LinkPhase::Backoff) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the link fails and backs off");
    let cells = HashMap::from([
        ("projectId".to_owned(), uuid(&project)),
        ("title".to_owned(), text("from bob, offline")),
    ]);
    let written = bob
        .with_client(move |client| async move {
            let (_, _, written) = client.insert("tasks", cells)?;
            Ok(written)
        })
        .await;
    assert!(
        written.is_ok(),
        "an offline write seals under the held key: {written:?}"
    );

    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
    app.stop().await;
}

/// A disconnected device creates a space and writes to it (E2EE protocol
/// §3.2, §5.4): offline, its first write to a space with no root prepares
/// the root and stages it with that write, so the root and the first row
/// reach the server in one commit once the device reconnects, and another
/// member reads the row. A runtime that took the device for online read the
/// space's chain from the server first, which it couldn't reach.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disconnected_device_creates_a_space_and_writes_to_it() {
    let app = App::start().await;
    let alice = app.device().await;
    let bob = app.device().await;
    assert_eq!(ready(&alice).await, "active");
    assert_eq!(ready(&bob).await, "active");
    let (alice_account, bob_account) = (alice.account().unwrap().0, bob.account().unwrap().0);

    bob.disconnect().await.unwrap();
    // The project and its members, Bob first: written locally, unencrypted.
    let project = bob
        .with_client(move |client| async move {
            let tx = client.begin_transaction()?;
            let (id, _, _) = tx.insert(
                "projects",
                HashMap::from([
                    ("name".to_owned(), text("made offline")),
                    (
                        "ownerId".to_owned(),
                        Value::Uuid(ObjectId::from_uuid(bob_account)),
                    ),
                ]),
            )?;
            let at = client.table_identity("projects").await?;
            for account in [bob_account, alice_account] {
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
            }
            tx.commit()?;
            Ok(id.uuid().to_string())
        })
        .await
        .unwrap();
    // The space's first encrypted write: the root is created and staged with it.
    let written = {
        let cells = HashMap::from([
            ("projectId".to_owned(), uuid(&project)),
            ("title".to_owned(), text("from bob, offline")),
        ]);
        tokio::time::timeout(
            Duration::from_secs(30),
            bob.with_client(move |client| async move {
                let (_, _, written) = jazz_app_support::with_key_wait(&client, || {
                    client.insert("tasks", cells.clone())
                })
                .await?;
                Ok(written)
            }),
        )
        .await
        .expect("an offline device creates the space without the server")
        .expect("the write seals under the new space's key")
        .expect("an encrypted write commits")
    };

    bob.reconnect().await.unwrap();
    bob.with_client(move |client| async move {
        client
            .wait_for_transaction(written, jazz_app_support::DurabilityTier::GlobalServer)
            .await?;
        Ok(())
    })
    .await
    .expect("the server accepts the root with the write");
    deliver(&bob).await;
    assert_eq!(titles(&alice, 1).await, ["from bob, offline"]);

    alice.shutdown().await.unwrap();
    bob.shutdown().await.unwrap();
    app.stop().await;
}
