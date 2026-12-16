//! Thin clients' one-shot queries on a persistent store's read workers: a
//! query held on a worker holds up neither the store thread nor other
//! sessions; a session's answers keep its order and see its own writes;
//! the workers answer as the store thread would (shadow mode); a pool that
//! cannot open the store fails its reads in tests, and otherwise falls
//! back to the store thread, loudly.
//!
//! Interleavings are fixed with the pool's pinned hook (a worker waits
//! there, its snapshot pinned, until the test lets it go), never with
//! timing.

use super::*;

use jazz::thin::{ThinBody, ThinOp};

/// A persistent store running the docs schema with `workers` read
/// workers.
fn pooled(workers: usize) -> (tempfile::TempDir, AppStore, ServerRuntimeHandle) {
    let dir = tempfile::tempdir().unwrap();
    let store = AppStore::open(
        &StorageConfig::data_dir(dir.path()).with_read_workers(ReadWorkers::Count(workers)),
    )
    .unwrap();
    let runtime = store.start_runtime(docs(), NodeRole::Core, false).unwrap();
    (dir, store, runtime)
}

/// Holds the first read a worker pins until released; later reads pass.
struct Hold {
    pinned: std_mpsc::Receiver<()>,
    release: std_mpsc::Sender<()>,
}

async fn hold_first(runtime: &ServerRuntimeHandle) -> Hold {
    let (pinned_tx, pinned) = std_mpsc::channel();
    let (release, release_rx) = std_mpsc::channel::<()>();
    let first = Mutex::new(Some((pinned_tx, release_rx)));
    let hook: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        let held = first.lock().unwrap().take();
        if let Some((pinned, release)) = held {
            pinned.send(()).unwrap();
            let _ = release.recv();
        }
    });
    on_reads(runtime, move |reads| {
        reads.pool.set_pinned_hook_for_test(Some(hook));
    })
    .await;
    Hold { pinned, release }
}

/// Run `f` on the runtime's read workers, on the store thread.
async fn on_reads<T: Send + 'static>(
    runtime: &ServerRuntimeHandle,
    f: impl FnOnce(&mut read_workers::Reads) -> T + Send + 'static,
) -> T {
    runtime
        .run(move |owner| {
            Ok(f(owner
                .reads
                .as_mut()
                .expect("the runtime runs read workers")))
        })
        .await
        .unwrap()
}

fn insert_doc(body: &str) -> ThinOp {
    let descriptor =
        jazz::records::RecordDescriptor::new([("body", jazz::records::ValueType::Bytes)]);
    let record = jazz::records::OwnedRecord::new(
        descriptor
            .create(&[jazz::records::Value::Bytes(body.as_bytes().to_vec())])
            .unwrap(),
        descriptor,
    );
    ThinOp::Insert {
        table: "docs".to_owned(),
        cells: jazz::binding_codec::encode_named_cells(&record).unwrap(),
        options: Vec::new(),
        transaction: None,
    }
}

/// The bodies a thin query's rows hold, sorted.
fn bodies(body: ThinBody) -> Vec<String> {
    let ThinBody::Rows { rows, .. } = body else {
        panic!("expected rows, got {body:?}");
    };
    let mut bodies: Vec<String> = jazz::binding_codec::decode_rows(&rows)
        .unwrap()
        .into_iter()
        .flat_map(|batch| batch.rows)
        .map(|row| match row.cells.get("body") {
            Some(jazz::records::Value::Bytes(bytes)) => String::from_utf8(bytes.clone()).unwrap(),
            other => panic!("expected a body, got {other:?}"),
        })
        .collect();
    bodies.sort();
    bodies
}

/// The next answer, which must be to request `id`.
async fn answer(stream: &mut ServerRuntimeFrameStream, id: u64) -> ThinBody {
    let (answered, body) = next_thin(stream, Duration::from_secs(20))
        .await
        .expect("answered");
    assert_eq!(answered, id, "answered in order");
    assert!(
        !matches!(body, ThinBody::Error { .. }),
        "request {id} failed: {body:?}"
    );
    body
}

/// alice's query is held on one worker, its snapshot pinned. Meanwhile
/// bob writes and reads on the other worker, and the store thread serves
/// runtime work. Released, alice's query answers as of its snapshot,
/// before bob's write.
///
/// ```text
/// worker 0: alice ──pin─────────── held ───────────── release ──► [a]
/// store   :            bob inserts b ─┐
/// worker 1:                           └─ bob ──► [a, b]
/// ```
#[test]
fn a_held_thin_query_holds_up_neither_writes_nor_other_sessions() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dir, store, runtime) = pooled(2);
    rt.block_on(async {
        let (alice, mut alice_stream) = thin_docs_session(&runtime).await;
        let (bob, mut bob_stream) = thin_docs_session(&runtime).await;
        send_thin(&runtime, alice, 1, insert_doc("a")).await;
        answer(&mut alice_stream, 1).await;

        let hold = hold_first(&runtime).await;
        send_thin(&runtime, alice, 2, thin_query(None)).await;
        hold.pinned.recv().unwrap();

        send_thin(&runtime, bob, 1, insert_doc("b")).await;
        answer(&mut bob_stream, 1).await;
        send_thin(&runtime, bob, 2, thin_query(None)).await;
        assert_eq!(bodies(answer(&mut bob_stream, 2).await), ["a", "b"]);
        store_thread_is_free(&runtime).await;

        hold.release.send(()).unwrap();
        assert_eq!(bodies(answer(&mut alice_stream, 2).await), ["a"]);
    });
    assert_eq!(
        store.read_workers(),
        Some(ReadWorkersState {
            workers: 2,
            fault: None,
            fallbacks: 0,
        })
    );
    let answered = rt.block_on(on_reads(&runtime, |reads| reads.pool.stats().answered));
    assert!(
        answered >= 2,
        "the workers answered both queries: {answered}"
    );
    store.close().unwrap();
}

/// A session's requests behind a held query wait for it and are answered
/// in order; each query sees every write the session made before it, and
/// none after. In shadow mode the store thread answers each query too
/// (nothing committed since it was handed over), and the answers match.
#[test]
fn a_session_reads_its_own_writes_in_order() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dir, store, runtime) = pooled(2);
    rt.block_on(async {
        on_reads(&runtime, |reads| reads.shadow = true).await;
        let (session, mut stream) = thin_docs_session(&runtime).await;
        let hold = hold_first(&runtime).await;
        send_thin(&runtime, session, 1, thin_query(None)).await;
        hold.pinned.recv().unwrap();
        send_thin(&runtime, session, 2, insert_doc("a")).await;
        send_thin(&runtime, session, 3, thin_query(None)).await;
        hold.release.send(()).unwrap();
        assert!(bodies(answer(&mut stream, 1).await).is_empty());
        answer(&mut stream, 2).await;
        assert_eq!(bodies(answer(&mut stream, 3).await), ["a"]);

        // Back to back, without waiting for answers.
        let mut expected = vec!["a".to_owned()];
        let mut id = 3;
        for n in 0..8 {
            let body = format!("i{n}");
            send_thin(&runtime, session, id + 1, insert_doc(&body)).await;
            send_thin(&runtime, session, id + 2, thin_query(None)).await;
            expected.push(body);
            id += 2;
        }
        let mut id = 3;
        for n in 0..8 {
            answer(&mut stream, id + 1).await;
            assert_eq!(bodies(answer(&mut stream, id + 2).await), expected[..n + 2]);
            id += 2;
        }
        let (checked, answered) = on_reads(&runtime, |reads| {
            (reads.shadow_checks(), reads.pool.stats().answered)
        })
        .await;
        assert_eq!(answered, 10, "the workers answered every query");
        assert!(checked > 0, "shadow mode checked answers");
    });
    store.close().unwrap();
}

/// A pool that cannot open the store fails its reads in tests (and shows
/// why in `/health`). Outside tests the store thread answers them instead,
/// counted; once the workers open again, they answer and the fault clears.
#[test]
fn a_broken_pool_fails_reads_in_tests_and_otherwise_falls_back() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dir, store, runtime) = pooled(1);
    let broken = rt
        .block_on(
            runtime.run(|owner| Ok(Arc::clone(&owner.reader_setup.as_ref().unwrap().fail_open))),
        )
        .unwrap();
    broken.store(true, Ordering::Release);
    rt.block_on(async {
        let (session, mut stream) = thin_docs_session(&runtime).await;
        send_thin(&runtime, session, 1, insert_doc("a")).await;
        answer(&mut stream, 1).await;

        send_thin(&runtime, session, 2, thin_query(None)).await;
        let (id, body) = next_thin(&mut stream, Duration::from_secs(20))
            .await
            .unwrap();
        assert_eq!(id, 2);
        assert!(
            matches!(&body, ThinBody::Error { message, .. } if message.contains("broke the read workers")),
            "{body:?}"
        );
        let state = store.read_workers().unwrap();
        assert!(state.fault.is_some(), "{state:?}");
        assert_eq!(state.fallbacks, 0);

        on_reads(&runtime, |reads| reads.fail_hard = false).await;
        send_thin(&runtime, session, 3, thin_query(None)).await;
        assert_eq!(bodies(answer(&mut stream, 3).await), ["a"]);
        assert_eq!(store.read_workers().unwrap().fallbacks, 1);

        broken.store(false, Ordering::Release);
        send_thin(&runtime, session, 4, thin_query(None)).await;
        assert_eq!(bodies(answer(&mut stream, 4).await), ["a"]);
        let state = store.read_workers().unwrap();
        assert_eq!(state.fault, None, "the workers serve again");
        assert_eq!(state.fallbacks, 1);
    });
    store.close().unwrap();
}

/// A query inside a transaction runs on the store thread, which holds the
/// transaction's staged writes.
#[test]
fn transaction_reads_stay_on_the_store_thread() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dir, store, runtime) = pooled(1);
    rt.block_on(async {
        let (session, mut stream) = thin_docs_session(&runtime).await;
        let transaction = "0190f3e4000070008000000000000007";
        send_thin(
            &runtime,
            session,
            1,
            ThinOp::Begin {
                transaction: transaction.to_owned(),
                kind: "serializable".to_owned(),
            },
        )
        .await;
        answer(&mut stream, 1).await;
        send_thin(&runtime, session, 2, thin_query(Some(transaction))).await;
        assert!(bodies(answer(&mut stream, 2).await).is_empty());
        let submitted = on_reads(&runtime, |reads| reads.pool.stats().submitted).await;
        assert_eq!(submitted, 0);
    });
    store.close().unwrap();
}
