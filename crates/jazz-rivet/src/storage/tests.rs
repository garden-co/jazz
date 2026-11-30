use super::ActorSql;
use jazz::{
    db::{Db, DbConfig, DbIdentity, ReadOpts, ReadTier, duplex},
    host::{HostTable, HostTables, StoreFile},
    ids::{AuthorSubject, NodeUuid},
    query::Query,
    records::Value,
    schema::JazzSchema,
    storage::Storage,
    tools::{ColumnType, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder},
};
use rivetkit::{Actor, Ctx, Registry, Request, Response, ServeConfig, prelude::Result};
use std::{collections::BTreeMap, net::TcpListener, process::Command, sync::Arc, time::Duration};
use tokio::runtime::Handle;

fn config(node: u8, author: AuthorSubject) -> DbConfig {
    let notes = TableSchemaBuilder::new("notes")
        .column("title", ColumnType::Text)
        .policies(
            TablePolicies::new()
                .with_select(PolicyExpr::True)
                .with_insert(PolicyExpr::True)
                .with_update(Some(PolicyExpr::True), PolicyExpr::True)
                .with_delete(PolicyExpr::True),
        );
    let schema = SchemaBuilder::new().table(notes).build();
    DbConfig::new(
        JazzSchema::new(&schema).unwrap(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn title(s: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("title".into(), Value::String(s.into()))])
}

async fn titles(db: &Db<impl jazz::storage::SqlConnection + Send>) -> Vec<String> {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    let mut titles: Vec<_> = db
        .all(&query, ReadOpts::for_read_tier(ReadTier::LocalOnly))
        .await
        .unwrap()
        .into_iter()
        .map(|row| match row.cell("title").unwrap() {
            Value::String(s) => s,
            other => panic!("expected text, got {other:?}"),
        })
        .collect();
    titles.sort();
    titles
}

async fn exercise(sql: ActorSql) {
    // Exercise the same cached prefix read as the native host, including stopping
    // at the first nonmatching key in Rivet's buffered result.
    {
        let store = StoreFile::from_storage(Storage::from_connection(sql.connect()))
            .await
            .unwrap();
        let table = HostTable::new("notes_index");
        let entries = [
            (b"alice:1".to_vec(), b"first".to_vec()),
            (b"alice:2".to_vec(), b"second".to_vec()),
            (b"bob:1".to_vec(), b"other".to_vec()),
        ];
        store.host_put_many(table, &entries).await.unwrap();
        assert_eq!(
            store.host_prefix(table, b"alice:").await.unwrap(),
            entries[..2]
        );
    }

    let core = Db::open_storage(
        config(1, AuthorSubject::SYSTEM),
        Storage::from_connection(sql.connect()),
    )
    .await
    .unwrap();
    let row = core
        .insert("notes", title("draft"), Default::default())
        .await
        .unwrap()
        .row_uuid();
    assert_eq!(titles(&core).await, ["draft"]);
    core.update("notes", row, title("published"), Default::default())
        .await
        .unwrap();
    assert_eq!(titles(&core).await, ["published"]);
    core.delete("notes", row, Default::default()).await.unwrap();
    assert!(titles(&core).await.is_empty());

    // Clients stage transactions locally and send the finished commit to the managed core.
    let alice = AuthorSubject::for_test_bytes([2; 16]);
    let client = Db::open(config(2, alice)).await.unwrap();
    let (upstream, downstream) = duplex();
    client.connect_upstream(upstream).await;
    core.accept_subscriber(downstream, alice).await.unwrap();
    {
        let aborted = client.mergeable_tx().await.unwrap();
        aborted
            .insert("notes", title("discarded"), Default::default())
            .await
            .unwrap();
        // Dropping an uncommitted Jazz transaction rolls it back.
    }
    let tx = client.mergeable_tx().await.unwrap();
    tx.insert("notes", title("first"), Default::default())
        .await
        .unwrap();
    tx.insert("notes", title("second"), Default::default())
        .await
        .unwrap();
    assert!(titles(&core).await.is_empty());
    tx.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            client.tick().await.unwrap();
            core.tick().await.unwrap();
            let rows = titles(&core).await;
            if !rows.is_empty() {
                assert_eq!(rows, ["first", "second"]);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("transaction reached the Rivet core");
    drop(core);
    let reopened = Db::open_storage(
        config(1, AuthorSubject::SYSTEM),
        Storage::from_connection(sql.connect()),
    )
    .await
    .unwrap();
    assert_eq!(titles(&reopened).await, ["first", "second"]);
}

struct TestActor;
#[async_trait::async_trait]
impl Actor for TestActor {
    type Input = ();
    type Actions = ();
    type Events = ();
    type ConnParams = ();
    type Action = rivetkit::action::Raw;
    async fn create(_: &Ctx<Self>) -> Result<Self> {
        Ok(Self)
    }

    async fn on_fetch(self: Arc<Self>, ctx: Ctx<Self>, _: Request) -> Result<Response> {
        let runtime = Handle::current();
        let sql = ActorSql::new(ctx.sql().clone(), runtime.clone(), move |reason| {
            let _ = ctx.stop_with_error(reason);
        });
        // As in production, the Db runs on a thread with an explicit stack:
        // tokio's blocking threads are 2 MiB whatever RUST_MIN_STACK says.
        let (done, finished) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("jazz-rivet-test-db".into())
            .stack_size(super::DB_THREAD_STACK)
            .spawn(move || {
                runtime.block_on(exercise(sql));
                let _ = done.send(());
            })?;
        finished
            .await
            .map_err(|_| rivetkit::prelude::anyhow!("the Db thread panicked"))?;
        Response::from_parts(200, Default::default(), vec![])
    }
}

/// Alice commits two rows and discards another. The actor's Db supports ordinary
/// CRUD and a reopened Db reads exactly the committed rows from actor SQLite.
/// Alice → commit → Rivet actor → reopen → read.
#[test]
fn jazz_db_operations_on_actor_sqlite() {
    // RivetKit takes its storage directory from the process environment. Set it
    // only for this subprocess so parallel tests and local runners stay isolated.
    const CHILD: &str = "JAZZ_RIVET_DB_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let binary = std::env::var_os("RIVET_ENGINE_BINARY_PATH").unwrap_or_else(|| {
            let output = Command::new("node")
                .args(["-p", "require('@rivetkit/engine-cli').getEnginePath()"])
                .current_dir(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../packages/jazz-tools"
                ))
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "install workspace dependencies or set RIVET_ENGINE_BINARY_PATH: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap().trim().into()
        });
        // A port found free can be taken before the engine binds it. Only
        // that is retried, on fresh ports; any other failure is reported
        // with the engine's logs.
        const ATTEMPTS: usize = 3;
        for attempt in 1..=ATTEMPTS {
            let temp = tempfile::tempdir().unwrap();
            let port = free_engine_port();
            let status = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage::tests::jazz_db_operations_on_actor_sqlite",
                    "--nocapture",
                ])
                .env_clear()
                .env("PATH", std::env::var_os("PATH").unwrap())
                .env(CHILD, "1")
                .env("RIVETKIT_STORAGE_PATH", temp.path())
                .env("RIVET_ENGINE_BINARY_PATH", &binary)
                .env("RIVET_RUN_ENGINE_PORT", port.to_string())
                .current_dir(temp.path())
                .status()
                .unwrap();
            if status.success() {
                return;
            }
            let logs = engine_logs(temp.path());
            if attempt < ATTEMPTS && engine_port_taken(&logs) {
                eprintln!("the engine's ports from {port} were taken; retrying on fresh ones");
                continue;
            }
            panic!("the actor test failed ({status}); engine logs:\n{logs}");
        }
        unreachable!();
    }
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let mut registry = Registry::new();
        registry.register_actor::<TestActor>("db-test");
        let config = ServeConfig::from_env().unwrap();
        let client = rivetkit::client::Client::new(
            rivetkit::client::ClientConfig::new(&config.endpoint)
                .token("default")
                .namespace("default")
                .pool_name("default"),
        );
        let shutdown = tokio_util::sync::CancellationToken::new();
        let mut serving = tokio::spawn(registry.serve_with_config(config, shutdown.clone()));
        let result = tokio::time::timeout(Duration::from_secs(90), async {
            let handle = client
                .get_or_create("db-test", vec!["db".into()], Default::default())
                .unwrap();
            let actor = loop {
                if let Ok(actor) = handle.resolve_handle().await {
                    break actor;
                }
                if serving.is_finished() {
                    let exit = (&mut serving).await;
                    panic!("Rivet registry exited during startup: {exit:?}");
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            };
            actor
                .fetch("/", "GET".parse().unwrap(), Default::default(), None)
                .await
        })
        .await;
        shutdown.cancel();
        serving.await.unwrap().unwrap();
        let response = result.unwrap().unwrap();
        assert!(
            response.status().is_success(),
            "{}",
            response.text().await.unwrap()
        );
    });
}

/// The ports a local engine binds for `RIVET_RUN_ENGINE_PORT=port`: its
/// guard, its peer API (`port + 1`) and its metrics (`port + 10`), as
/// rivetkit-engine-process derives them.
fn engine_ports(port: u16) -> Option<[u16; 3]> {
    Some([port, port.checked_add(1)?, port.checked_add(10)?])
}

/// A port whose engine ports are all free now.
fn free_engine_port() -> u16 {
    loop {
        let first = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = first.local_addr().unwrap().port();
        let Some([_, peer, metrics]) = engine_ports(port) else {
            continue;
        };
        if TcpListener::bind(("127.0.0.1", peer)).is_ok()
            && TcpListener::bind(("127.0.0.1", metrics)).is_ok()
        {
            return port;
        }
    }
}

/// The engine's stdout and stderr logs under a storage path.
fn engine_logs(storage: &std::path::Path) -> String {
    let dir = storage.join(".rivetkit/var/logs/rivet-engine");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .map(|entries| entries.filter_map(|e| e.ok()).map(|e| e.path()).collect())
        .unwrap_or_default();
    files.sort();
    if files.is_empty() {
        return format!("(none in {})", dir.display());
    }
    files
        .iter()
        .map(|file| {
            let text = std::fs::read_to_string(file).unwrap_or_default();
            let tail: String = text
                .lines()
                .rev()
                .take(40)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect::<Vec<_>>()
                .join("\n");
            format!("== {}\n{tail}", file.display())
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Whether the engine stopped because one of its ports was taken: it
/// exits with "Address in use" (Linux) or "Address already in use".
fn engine_port_taken(logs: &str) -> bool {
    let logs = logs.to_ascii_lowercase();
    logs.contains("address in use") || logs.contains("address already in use")
}

/// Only the engine's own "port taken" exit counts as one: the line it
/// writes to stderr on Linux and macOS, not any other startup failure.
#[test]
fn only_a_taken_port_is_retried() {
    assert!(engine_port_taken(
        "== stderr.log\nError: Address in use (os error 98)"
    ));
    assert!(engine_port_taken(
        "Error: Address already in use (os error 48)"
    ));
    assert!(!engine_port_taken("Error: depot failed to open its log"));
    assert!(engine_ports(65530).is_none());
    assert_eq!(engine_ports(6420), Some([6420, 6421, 6430]));
}
