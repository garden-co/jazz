//! Edit metadata: `Query::with_metadata` reads when and by whom each row
//! was created and last updated; `created_at`/`updated_at` filter and
//! order rows, `created_by`/`updated_by` filter them by author.

#[path = "bindings/todos.rs"]
mod bindings;

use std::time::Duration;

use bindings::{NewProject, NewTodo, Todo, TodoUpdate, projects, todos};
use futures::StreamExt;
use jazz_app_support::{
    AppId, Backend, Config, Order, Rows, Timestamp, WithMetadata, created_at, created_by,
    updated_at, updated_by,
};
use jazz_server::JazzServer;

fn done() -> TodoUpdate {
    TodoUpdate {
        done: Some(true),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_read_with_their_metadata() {
    let jazz = bindings::open(Config::new(AppId::random())).await.unwrap();
    let milk = jazz.insert(NewTodo::new("Buy milk", false)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let bread = jazz.insert(NewTodo::new("Buy bread", false)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    jazz.update(milk.id, done()).await.unwrap();

    // Oldest first; the row reads through `Deref`.
    let rows: Vec<WithMetadata<Todo>> = jazz
        .all(
            todos::query()
                .order_by(created_at(), Order::Asc)
                .with_metadata(),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.title.as_str())
            .collect::<Vec<_>>(),
        ["Buy milk", "Buy bread"]
    );
    let (milk_row, bread_row) = (&rows[0], &rows[1]);
    assert_eq!(milk_row.row, Todo { done: true, ..milk });
    assert_eq!(bread_row.clone().into_row(), bread);

    let now = Timestamp::now();
    assert!(milk_row.metadata.created_at < bread_row.metadata.created_at);
    assert!(bread_row.metadata.created_at <= now);
    // Updating milk moved its `updated_at`, not its `created_at`.
    assert!(milk_row.metadata.updated_at > bread_row.metadata.created_at);
    assert_eq!(bread_row.metadata.updated_at, bread_row.metadata.created_at);
    // One writer did it all.
    let me = &milk_row.metadata.created_by;
    assert_eq!(&milk_row.metadata.updated_by, me);
    assert_eq!(&bread_row.metadata.created_by, me);

    // Filter and order on the times.
    let updated_since = jazz
        .all(
            todos::query()
                .filter(updated_at().gt(bread_row.metadata.created_at))
                .with_metadata(),
        )
        .await
        .unwrap();
    assert_eq!(updated_since, vec![milk_row.clone()]);
    let latest_update = jazz
        .one(todos::query().order_by(updated_at(), Order::Desc))
        .await
        .unwrap();
    assert_eq!(latest_update.map(|t| t.id), Some(milk.id));

    // Filter on the author.
    let mine = jazz
        .all(todos::query().filter(created_by().eq(me.account)))
        .await
        .unwrap();
    assert_eq!(mine.len(), 2);
    let theirs = jazz
        .all(todos::query().filter(updated_by().ne(me.account)))
        .await
        .unwrap();
    assert!(theirs.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_with_select_and_include() {
    let jazz = bindings::open(Config::new(AppId::random())).await.unwrap();
    let home = jazz
        .insert(NewProject {
            name: "Home".into(),
        })
        .await
        .unwrap();
    let milk = jazz
        .insert(NewTodo {
            project: Some(home.id),
            ..NewTodo::new("Buy milk", false)
        })
        .await
        .unwrap();

    // A partial row keeps its values, in order.
    let partial = jazz
        .one(
            todos::query()
                .select((todos::title(), todos::done()))
                .with_metadata(),
        )
        .await
        .unwrap()
        .expect("milk");
    assert_eq!(partial.id, milk.id);
    assert_eq!(partial.values, ("Buy milk".to_owned(), false));

    // Included rows come after the row, and the metadata is the row's.
    let with_project = jazz
        .one(
            todos::query()
                .include(todos::project_relation())
                .with_metadata(),
        )
        .await
        .unwrap()
        .expect("milk");
    let (todo, project) = &with_project.row;
    assert_eq!(todo, &milk);
    assert_eq!(project.as_ref(), Some(&home));
    assert_eq!(
        with_project.metadata,
        jazz.one(todos::query().with_metadata())
            .await
            .unwrap()
            .unwrap()
            .metadata
    );
    // The rows a hop reaches, with theirs.
    let reached = jazz
        .all(
            todos::query()
                .hop_to(todos::project_relation())
                .with_metadata(),
        )
        .await
        .unwrap();
    assert_eq!(reached.len(), 1);
    assert_eq!(reached[0].row, home);
    assert!(reached[0].metadata.created_at <= with_project.metadata.created_at);
    // And an include of rows with theirs.
    let (project, todos) = jazz
        .one(
            projects::query()
                .include(projects::todos_via_project().with(todos::query().with_metadata())),
        )
        .await
        .unwrap()
        .expect("home");
    assert_eq!(project, home);
    assert_eq!(todos.len(), 1);
    assert_eq!(todos[0].row, milk);
    assert_eq!(todos[0].metadata, with_project.metadata);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscriptions_deliver_metadata() {
    let jazz = bindings::open(Config::new(AppId::random())).await.unwrap();
    let milk = jazz.insert(NewTodo::new("Buy milk", false)).await.unwrap();
    let mut changes = jazz
        .subscribe(todos::query().with_metadata())
        .await
        .unwrap();
    let next = async |changes: &mut jazz_app_support::Subscription<WithMetadata<Todo>>| {
        tokio::time::timeout(Duration::from_secs(5), changes.next())
            .await
            .expect("a delta")
            .expect("an open stream")
            .expect("a typed delta")
    };
    let mut rows = Rows::default();
    rows.apply(next(&mut changes).await);
    let created = rows.as_slice()[0].metadata.clone();
    assert_eq!(created.updated_at, created.created_at);

    tokio::time::sleep(Duration::from_millis(5)).await;
    jazz.update(milk.id, done()).await.unwrap();
    while !rows.as_slice()[0].done {
        rows.apply(next(&mut changes).await);
    }
    let updated = &rows.as_slice()[0].metadata;
    assert_eq!(updated.created_at, created.created_at);
    assert!(updated.updated_at > created.updated_at);
}

/// Two users on a server: who created a row and who last updated it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authors_of_rows_on_a_server() {
    let app_id = AppId::random();
    let server = JazzServer::builder()
        .with_app_id(app_id)
        .start()
        .await
        .expect("start a Jazz server");
    let permissions = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/todos/jazz.permissions.json"
    ))
    .unwrap();
    let open = |user: &str| {
        bindings::open(
            Config::new(app_id).server(server.base_url()).backend(
                Backend::new(server.backend_secret(), server.admin_secret(), user)
                    .permissions(permissions.clone()),
            ),
        )
    };
    let alice = open("alice").await.unwrap();
    let bob = open("bob").await.unwrap();
    let (alice_account, bob_account) = (alice.account().unwrap(), bob.account().unwrap());
    assert_ne!(alice_account, bob_account);

    let durable = jazz_app_support::DurabilityTier::GlobalServer;
    let milk = alice
        .durable(durable)
        .insert(NewTodo::new("Buy milk", false))
        .await
        .unwrap();
    alice
        .durable(durable)
        .insert(NewTodo::new("Buy bread", false))
        .await
        .unwrap();
    bob.get::<Todo>(milk.id)
        .await
        .unwrap()
        .expect("bob reads milk");
    bob.durable(durable).update(milk.id, done()).await.unwrap();

    let milk = alice
        .one(todos::query().id(milk.id).with_metadata())
        .await
        .unwrap()
        .expect("milk");
    let creator = &milk.metadata.created_by;
    let updater = &milk.metadata.updated_by;
    assert_eq!(creator.account, alice_account);
    assert_eq!(updater.account, bob_account);
    let identity = creator.identity.as_ref().expect("a backend sign-in");
    assert_eq!(identity.subject, "alice");
    assert_eq!(
        updater.identity.as_ref().map(|i| i.subject.as_str()),
        Some("bob")
    );

    let titles = |rows: Vec<Todo>| {
        let mut titles: Vec<String> = rows.into_iter().map(|t| t.title).collect();
        titles.sort();
        titles
    };
    let by = |condition| {
        let alice = alice.clone();
        async move { titles(alice.all(todos::query().filter(condition)).await.unwrap()) }
    };
    assert_eq!(
        by(created_by().eq(alice_account)).await,
        ["Buy bread", "Buy milk"]
    );
    assert!(by(created_by().eq(bob_account)).await.is_empty());
    assert_eq!(by(updated_by().eq(bob_account)).await, ["Buy milk"]);
    assert_eq!(by(updated_by().ne(bob_account)).await, ["Buy bread"]);
    assert_eq!(
        by(updated_by().is_in([alice_account, bob_account])).await,
        ["Buy bread", "Buy milk"]
    );
    assert_eq!(
        by(created_by().identity_eq(identity)).await,
        ["Buy bread", "Buy milk"]
    );
    assert!(
        by(updated_by()
            .identity_eq(identity)
            .and(updated_by().eq(bob_account)))
        .await
        .is_empty()
    );
}
