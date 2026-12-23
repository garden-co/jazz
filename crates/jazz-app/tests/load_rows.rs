//! Writes to rows this client hasn't loaded: the row is read from the
//! server first, in and outside transactions.

#[path = "bindings/todos.rs"]
mod bindings;

use std::time::Duration;

use bindings::{NewTodo, Todo, TodoUpdate, todos};
use futures::StreamExt;
use jazz_app_support::{AppId, Backend, Config, DurabilityTier, Jazz, Link, ObjectId, Result};
use jazz_server::JazzServer;

struct App {
    server: JazzServer,
    id: AppId,
}

impl App {
    async fn start() -> Self {
        let id = AppId::random();
        let server = JazzServer::builder().with_app_id(id).start().await.unwrap();
        Self { server, id }
    }

    /// A client with an empty store.
    async fn client(&self) -> Jazz {
        let backend = Backend::new(
            self.server.backend_secret(),
            self.server.admin_secret(),
            "alice",
        )
        .permissions(include_bytes!("fixtures/todos/jazz.permissions.json").as_slice());
        let config = Config::new(self.id).server(self.server.base_url());
        let jazz = bindings::open(config.backend(backend)).await.unwrap();
        jazz.durable(DurabilityTier::GlobalServer)
    }
}

async fn linked(jazz: &Jazz, up: bool) {
    let mut changes = jazz.sync_changes();
    tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(status) = changes.next().await {
            if (status.link == Link::Connected) == up {
                return;
            }
        }
        panic!("the client closed");
    })
    .await
    .expect("the link reaches the state");
}

fn todo(title: &str) -> NewTodo {
    NewTodo {
        description: Some("kept".into()),
        ..NewTodo::new(title, false)
    }
}

fn titled(title: &str) -> TodoUpdate {
    TodoUpdate {
        title: Some(title.into()),
        ..Default::default()
    }
}

/// Runs `body` in a transaction of either kind on a client that holds
/// nothing yet.
async fn in_transaction<R, F, Fut>(app: &App, serializable: bool, body: F) -> Result<R>
where
    F: FnOnce(jazz_app_support::Transaction) -> Fut + Send + 'static,
    Fut: Future<Output = Result<R>> + 'static,
    R: Send + 'static,
{
    let jazz = app.client().await;
    if serializable {
        jazz.serializable_transaction(body).await
    } else {
        jazz.transaction(body).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_writes_rows_it_has_not_loaded() {
    let app = App::start().await;
    let writer = app.client().await;
    for serializable in [false, true] {
        let changed = writer.insert(todo("old")).await.unwrap().id;
        let removed = writer.insert(todo("gone")).await.unwrap().id;
        let deleted = writer.insert(todo("back")).await.unwrap().id;
        writer.delete::<Todo>(deleted).await.unwrap();

        // Two writes to one unloaded row, then an insert, keep their order,
        // and a read made after them sees them.
        let (seen, added) = in_transaction(&app, serializable, move |tx| async move {
            tx.update(changed, titled("first"))?;
            tx.update(changed, titled("second"))?;
            let added = tx.insert(todo("added"))?;
            tx.delete::<Todo>(removed)?;
            let seen = tx.get::<Todo>(changed).await?;
            assert_eq!(tx.get::<Todo>(added.id).await?, Some(added.clone()));
            assert_eq!(tx.restore::<Todo>(deleted).await?.title, "back");
            Ok((seen, added))
        })
        .await
        .unwrap();
        let seen = seen.expect("the updated row");
        assert_eq!(
            (seen.title.as_str(), seen.description.as_deref()),
            ("second", Some("kept"))
        );

        let reader = app.client().await;
        assert_eq!(
            reader.get_remote(changed).await,
            Some(("second".into(), Some("kept".into())))
        );
        assert_eq!(reader.get_remote(removed).await, None);
        assert_eq!(
            reader.get_remote(deleted).await,
            Some(("back".into(), Some("kept".into())))
        );
        assert_eq!(
            reader.get_remote(added.id).await,
            Some(("added".into(), Some("kept".into())))
        );
    }
}

/// Nothing reads after the write: the commit loads the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_makes_the_writes_held_back() {
    let app = App::start().await;
    let writer = app.client().await;
    for serializable in [false, true] {
        let id = writer.insert(todo("old")).await.unwrap().id;
        in_transaction(&app, serializable, move |tx| async move {
            tx.update(id, titled("new"))
        })
        .await
        .unwrap();
        assert_eq!(app.client().await.get_remote(id).await.unwrap().0, "new");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plain_write_loads_its_row() {
    let app = App::start().await;
    let writer = app.client().await;
    let id = writer.insert(todo("old")).await.unwrap().id;
    app.client().await.update(id, titled("new")).await.unwrap();
    assert_eq!(app.client().await.get_remote(id).await.unwrap().0, "new");

    writer.delete::<Todo>(id).await.unwrap();
    let restorer = app.client().await;
    assert_eq!(restorer.restore::<Todo>(id).await.unwrap().title, "new");
    assert!(app.client().await.get_remote(id).await.is_some());

    // Call by call, the write that needs the row reports its failure.
    let open = app.client().await.begin_transaction().await.unwrap();
    open.update(id, titled("newer")).await.unwrap();
    assert!(
        open.update(ObjectId::new(), titled("nothing"))
            .await
            .is_err()
    );
    assert!(open.commit().await.is_err());
}

/// A write to a row that doesn't exist fails the transaction, whose other
/// writes are dropped with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_row_fails_the_transaction() {
    let app = App::start().await;
    let jazz = app.client().await;
    linked(&jazz, true).await;
    for serializable in [false, true] {
        let failed = in_transaction(&app, serializable, |tx| async move {
            let kept = tx.insert(todo("not kept"))?;
            tx.update(ObjectId::new(), titled("nothing"))?;
            let failed = tx.get::<Todo>(kept.id).await.unwrap_err();
            assert!(
                failed.to_string().contains("not loaded locally"),
                "{failed}"
            );
            assert!(tx.insert(todo("nor this")).is_err());
            Ok(())
        })
        .await;
        assert!(failed.is_err());
    }
    assert_eq!(app.client().await.count_remote().await, 0);
}

/// Offline, a write that needs a row fails where it is made, at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_a_write_does_not_wait() {
    let app = App::start().await;
    let id = app.client().await.insert(todo("old")).await.unwrap().id;
    let jazz = app.client().await;
    linked(&jazz, true).await;
    jazz.disconnect().await.unwrap();
    linked(&jazz, false).await;
    let refused = jazz
        .transaction(move |tx| async move {
            let refused = tx.update(id, titled("new")).unwrap_err();
            Ok(refused.to_string())
        })
        .await
        .unwrap();
    assert!(refused.contains("not loaded locally"), "{refused}");
}

/// A deleted row a restore loaded stays out of live queries until it is
/// back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loaded_deleted_row_is_not_shown() {
    let app = App::start().await;
    let writer = app.client().await;
    let id = writer.insert(todo("old")).await.unwrap().id;
    writer.delete::<Todo>(id).await.unwrap();

    let jazz = app.client().await;
    let open = jazz.begin_transaction().await.unwrap();
    assert_eq!(open.restore::<Todo>(id).await.unwrap().title, "old");
    // The row is in the store now, deleted outside the transaction.
    assert_eq!(jazz.all(todos::query()).await.unwrap(), []);
    let mut live = Box::pin(jazz.subscribe(todos::query()).await.unwrap());
    assert_eq!(live.next().await.unwrap().unwrap().added, []);
    open.rollback().await.unwrap();
    assert_eq!(jazz.all(todos::query()).await.unwrap(), []);
}

trait Remote {
    async fn get_remote(&self, id: ObjectId) -> Option<(String, Option<String>)>;
    async fn count_remote(&self) -> usize;
}

impl Remote for Jazz {
    async fn get_remote(&self, id: ObjectId) -> Option<(String, Option<String>)> {
        let rows = self
            .all_with(todos::query().id(id), jazz_app_support::ReadTier::Remote)
            .await
            .unwrap();
        rows.into_iter()
            .next()
            .map(|row| (row.title, row.description))
    }

    async fn count_remote(&self) -> usize {
        self.all_with(todos::query(), jazz_app_support::ReadTier::Remote)
            .await
            .unwrap()
            .len()
    }
}
