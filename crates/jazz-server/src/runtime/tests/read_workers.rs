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
/// counted, and while the pool is faulted only one read per probe interval
/// goes to it; once the workers open again, they answer and the fault
/// clears.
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

        on_reads(&runtime, |reads| {
            reads.fail_hard = false;
            reads.probe_every = Duration::from_secs(3600);
        })
        .await;

        let before = submitted(&runtime).await;
        // The probe: handed to the pool, back unrun, run on the store.
        send_thin(&runtime, session, 3, thin_query(None)).await;
        assert_eq!(bodies(answer(&mut stream, 3).await), ["a"]);
        assert_eq!(store.read_workers().unwrap().fallbacks, 1);
        assert_eq!(submitted(&runtime).await, before + 1);
        // Within the probe interval: straight to the store thread.
        send_thin(&runtime, session, 4, thin_query(None)).await;
        assert_eq!(bodies(answer(&mut stream, 4).await), ["a"]);
        assert_eq!(store.read_workers().unwrap().fallbacks, 2);
        assert_eq!(submitted(&runtime).await, before + 1);

        broken.store(false, Ordering::Release);
        on_reads(&runtime, |reads| reads.probe_every = Duration::ZERO).await;
        send_thin(&runtime, session, 5, thin_query(None)).await;
        assert_eq!(bodies(answer(&mut stream, 5).await), ["a"]);
        let state = store.read_workers().unwrap();
        assert_eq!(state.fault, None, "the workers serve again");
        assert_eq!(state.fallbacks, 2);
        assert_eq!(submitted(&runtime).await, before + 2);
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

// ---- permissions on a worker ----

/// Notes their owner reads, and everyone on their team (by a claim).
fn notes_source() -> jazz::tools::public_schema::Schema {
    use jazz::tools::{PolicyExpr, TablePolicies};
    SchemaBuilder::new()
        .table(
            TableSchema::builder("notes")
                .column("owner", ColumnType::Text)
                .column("team", ColumnType::Text)
                .column("title", ColumnType::Text)
                .policies(
                    TablePolicies::new()
                        .with_select(PolicyExpr::Or(vec![
                            PolicyExpr::eq_session(
                                "owner",
                                vec!["identity".into(), "subject".into()],
                            ),
                            PolicyExpr::eq_session("team", vec!["claims".into(), "team".into()]),
                        ]))
                        .with_insert(PolicyExpr::True),
                ),
        )
        .build()
}

/// Deploy the notes schema with its policies as a bundle.
async fn deploy_notes(runtime: &ServerRuntimeHandle) -> jazz::catalogue::BundleId {
    use jazz::tools::TablePolicies;
    let source = notes_source();
    let mut structural = source.clone();
    for table in structural.values_mut() {
        table.policies = TablePolicies::default();
    }
    let hash = jazz::tools::public_schema::SchemaHash::compute(&structural).to_string();
    let request = crate::portable::deployment::DeployRequest {
        target_schema_hash: hash.clone(),
        schemas: vec![crate::portable::deployment::DeploySchema {
            hash,
            schema: structural,
        }],
        migrations: Vec::new(),
        permissions: source
            .iter()
            .map(|(name, table)| (*name, table.policies.clone()))
            .collect(),
        allow_dropping_history: false,
    };
    let rows = runtime.catalogue().await.unwrap();
    let index = crate::portable::catalogue::CatalogueIndex::from_rows(&rows, None);
    let deployment = crate::portable::deployment::prepare(&index, request, 1_000)
        .unwrap_or_else(|error| panic!("deploy refused: {}", error.body));
    if deployment.staged.response.changed {
        let change = deployment.catalogue_change(&rows).unwrap();
        runtime
            .apply_catalogue(change, deployment.staged.new_bundle())
            .await
            .unwrap();
    }
    jazz::catalogue::BundleId::from_hex(&deployment.staged.response.bundle).unwrap()
}

/// A thin session on the notes schema: `who`, with `claims`, pinned to
/// `bundle` (a user's session) or trusted (the backend's, with none).
async fn notes_session(
    runtime: &ServerRuntimeHandle,
    who: AuthorSubject,
    claims: BTreeMap<String, jazz::records::Value>,
    bundle: Option<jazz::catalogue::BundleId>,
) -> (ServerSession, ServerRuntimeFrameStream) {
    let trust = if bundle.is_some() {
        CommitUnitTrust::Session
    } else {
        CommitUnitTrust::TrustedBackend
    };
    let session = runtime
        .open_thin_session(who, claims, bundle, trust)
        .await
        .unwrap();
    let mut stream = runtime.open_wire_stream(session).unwrap();
    send_thin(
        runtime,
        session,
        0,
        ThinOp::Schema {
            schema: serde_json::to_vec(&notes_source()).unwrap(),
        },
    )
    .await;
    assert_eq!(answer(&mut stream, 0).await, ThinBody::Ok);
    (session, stream)
}

fn insert_note(owner: &str, team: &str, title: &str) -> ThinOp {
    use jazz::records::{OwnedRecord, RecordDescriptor, Value, ValueType};
    let descriptor = RecordDescriptor::new([
        ("owner", ValueType::String),
        ("team", ValueType::String),
        ("title", ValueType::String),
    ]);
    let record = OwnedRecord::new(
        descriptor
            .create(&[
                Value::String(owner.into()),
                Value::String(team.into()),
                Value::String(title.into()),
            ])
            .unwrap(),
        descriptor,
    );
    ThinOp::Insert {
        table: "notes".to_owned(),
        cells: jazz::binding_codec::encode_named_cells(&record).unwrap(),
        options: Vec::new(),
        transaction: None,
    }
}

fn titles(body: ThinBody) -> Vec<String> {
    let ThinBody::Rows { rows, .. } = body else {
        panic!("expected rows, got {body:?}");
    };
    let mut titles: Vec<String> = jazz::binding_codec::decode_rows(&rows)
        .unwrap()
        .into_iter()
        .flat_map(|batch| batch.rows)
        .map(|row| match row.cells.get("title") {
            Some(jazz::records::Value::String(title)) => title.clone(),
            other => panic!("expected a title, got {other:?}"),
        })
        .collect();
    titles.sort();
    titles
}

/// What alice (team red) and carol (team blue), each pinned to the
/// deployed bundle, read of the notes, with `workers` read workers (0:
/// none); with workers, how many reads they answered and how many shadow
/// checks matched.
fn notes_read_by_users(workers: usize) -> (Vec<Vec<String>>, Option<(u64, u64)>) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let store = AppStore::open(&StorageConfig::data_dir(dir.path()).with_read_workers(
        if workers == 0 {
            ReadWorkers::Off
        } else {
            ReadWorkers::Count(workers)
        },
    ))
    .unwrap();
    let runtime = store
        .start_runtime(
            JazzSchema::new(&notes_source()).unwrap(),
            NodeRole::Core,
            false,
        )
        .unwrap();
    let user = |name: &str| AuthorSubject::authenticated("https://idp.example", name).unwrap();
    let team = |team: &str| {
        BTreeMap::from([(
            jazz::query::provider_claim_key("team"),
            jazz::records::Value::String(team.into()),
        )])
    };
    let read = rt.block_on(async {
        if workers > 0 {
            on_reads(&runtime, |reads| reads.shadow = true).await;
        }
        let bundle = deploy_notes(&runtime).await;
        let (backend, mut backend_stream) =
            notes_session(&runtime, AuthorSubject::SYSTEM, BTreeMap::new(), None).await;
        let alice = user("alice").principal_parts().1;
        for (id, (owner, team, title)) in [
            (alice.as_str(), "none", "alice-own"),
            ("bob", "red", "bob-red"),
            ("bob", "blue", "bob-blue"),
        ]
        .into_iter()
        .enumerate()
        {
            let id = id as u64 + 1;
            send_thin(&runtime, backend, id, insert_note(owner, team, title)).await;
            answer(&mut backend_stream, id).await;
        }
        let mut read = Vec::new();
        for (who, claims) in [(user("alice"), team("red")), (user("carol"), team("blue"))] {
            let (session, mut stream) = notes_session(&runtime, who, claims, Some(bundle)).await;
            send_thin(&runtime, session, 1, thin_query_on("notes")).await;
            read.push(titles(answer(&mut stream, 1).await));
        }
        read
    });
    let pooled = (workers > 0).then(|| {
        rt.block_on(on_reads(&runtime, |reads| {
            (reads.pool.stats().answered, reads.shadow_checks())
        }))
    });
    store.close().unwrap();
    (read, pooled)
}

fn thin_query_on(table: &str) -> ThinOp {
    ThinOp::Query {
        query: postcard::to_allocvec(&jazz::query::Query::from(table)).unwrap(),
        options: Vec::new(),
        transaction: None,
    }
}

/// A user's session reads on a worker under its own identity, claims and
/// pinned bundle, as on the store thread: alice (team red) reads her own
/// note and the red one, carol (team blue) only the blue one, and the
/// store thread answers each the same (shadow mode).
#[test]
fn a_users_policies_claims_and_bundle_govern_a_read_on_a_worker() {
    let (on_writer, _) = notes_read_by_users(0);
    assert_eq!(
        on_writer,
        [vec!["alice-own", "bob-red"], vec!["bob-blue"]],
        "the store thread"
    );
    let (on_worker, pooled) = notes_read_by_users(2);
    assert_eq!(on_worker, on_writer);
    let (answered, checked) = pooled.unwrap();
    assert!(answered >= 2, "the workers answered both reads: {answered}");
    assert!(checked >= 2, "the store thread checked both: {checked}");
}

/// A pipelined burst of a session's queries is read in parallel: each goes
/// to a worker as it arrives, though the first is held, and the answers
/// keep the session's order.
#[test]
fn a_sessions_pipelined_queries_are_read_in_parallel() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dir, store, runtime) = pooled(2);
    rt.block_on(async {
        let (session, mut stream) = thin_docs_session(&runtime).await;
        send_thin(&runtime, session, 1, insert_doc("a")).await;
        answer(&mut stream, 1).await;
        let hold = hold_first(&runtime).await;
        for id in 2..5 {
            send_thin(&runtime, session, id, thin_query(None)).await;
        }
        hold.pinned.recv().unwrap();
        let submitted = on_reads(&runtime, |reads| reads.pool.stats().submitted).await;
        assert_eq!(submitted, 3, "all three went to the workers");
        hold.release.send(()).unwrap();
        for id in 2..5 {
            assert_eq!(bodies(answer(&mut stream, id).await), ["a"]);
        }
    });
    store.close().unwrap();
}

/// A session's pipelined burst takes at most
/// [`read_workers::SESSION_READS_IN_FLIGHT`] workers at once: the rest wait
/// in its queue, and every answer still comes in order.
#[test]
fn a_session_has_at_most_four_reads_on_workers_at_once() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dir, store, runtime) = pooled(2);
    rt.block_on(async {
        let (session, mut stream) = thin_docs_session(&runtime).await;
        send_thin(&runtime, session, 1, insert_doc("a")).await;
        answer(&mut stream, 1).await;
        let hold = hold_first(&runtime).await;
        let burst = read_workers::SESSION_READS_IN_FLIGHT as u64 + 2;
        // Hold the burst's first query, sent alone: in one go, a later one
        // may pin first and be held instead, and the first is answered and
        // leaves the queue.
        send_thin(&runtime, session, 2, thin_query(None)).await;
        hold.pinned.recv().unwrap();
        for id in 3..2 + burst {
            send_thin(&runtime, session, id, thin_query(None)).await;
        }
        // Every query of the burst has reached the session's queue.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let queued = runtime
                .run(move |owner| Ok(owner.thin.get(&session).map_or(0, |thin| thin.queued())))
                .await
                .unwrap();
            if queued as u64 == burst {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{queued} of {burst} queued"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            submitted(&runtime).await,
            read_workers::SESSION_READS_IN_FLIGHT as u64,
            "the rest wait for a worker"
        );
        hold.release.send(()).unwrap();
        for id in 2..2 + burst {
            assert_eq!(bodies(answer(&mut stream, id).await), ["a"]);
        }
    });
    store.close().unwrap();
}

/// A finished read wakes the store thread at once (not at its idle
/// tick), and a write queued behind it that commits then reaches other
/// sessions' live queries at once too: the wake that collects the read
/// runs a tick when it ran writer work.
#[test]
fn a_write_behind_a_pooled_read_reaches_live_queries_at_once() {
    // Well under the store thread's idle tick, which would also deliver.
    const PROMPT: Duration = Duration::from_millis(600);
    assert!(PROMPT < IDLE_TICK);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dir, store, runtime) = pooled(2);
    rt.block_on(async {
        let (watcher, mut watching) = thin_docs_session(&runtime).await;
        send_thin(
            &runtime,
            watcher,
            1,
            ThinOp::Subscribe {
                query: postcard::to_allocvec(&jazz::query::Query::from("docs")).unwrap(),
                options: Vec::new(),
            },
        )
        .await;
        let (session, mut stream) = thin_docs_session(&runtime).await;
        send_thin(&runtime, session, 1, insert_doc("a")).await;
        answer(&mut stream, 1).await;
        // Everything the watcher was sent so far (updates may come
        // batched, several in one receive).
        while thin_ids(&mut watching, Duration::from_millis(300))
            .await
            .is_some()
        {}
        let hold = hold_first(&runtime).await;
        send_thin(&runtime, session, 2, thin_query(None)).await;
        hold.pinned.recv().unwrap();
        send_thin(&runtime, session, 3, insert_doc("b")).await;
        // Let the store thread go idle, the write parked behind the read.
        tokio::time::sleep(Duration::from_millis(50)).await;
        hold.release.send(()).unwrap();
        let read = tokio::time::timeout(PROMPT, answer(&mut stream, 2))
            .await
            .expect("the finished read is answered at once");
        assert_eq!(bodies(read), ["a"]);
        tokio::time::timeout(PROMPT, answer(&mut stream, 3))
            .await
            .expect("the write behind it runs at once");
        let ids = thin_ids(&mut watching, PROMPT)
            .await
            .expect("the watcher sees the write at once");
        assert!(ids.iter().all(|&id| id == 1), "{ids:?}");
    });
    store.close().unwrap();
}

/// The ids of the thin answers in the next receive within `wait` (one or
/// a batch of several), or `None`.
async fn thin_ids(stream: &mut ServerRuntimeFrameStream, wait: Duration) -> Option<Vec<u64>> {
    let frames = tokio::time::timeout(wait, stream.recv())
        .await
        .ok()?
        .expect("open")
        .expect("frames");
    Some(
        frames
            .iter()
            .map(|frame| match jazz::wire::decode_frame(frame).unwrap() {
                jazz::wire::WireFrame::ThinResponse(response) => response.id,
                other => panic!("expected a thin response, got {other:?}"),
            })
            .collect(),
    )
}

/// Reads handed to the runtime's workers so far.
async fn submitted(runtime: &ServerRuntimeHandle) -> u64 {
    on_reads(runtime, |reads| reads.pool.stats().submitted).await
}

/// `JAZZ_READ_WORKERS` and `--read-workers` take `auto`, `off` or a count;
/// `auto` runs 1 to 4, and a count is capped. Unset, there are none.
#[test]
fn read_worker_settings_parse_and_size() {
    assert_eq!(ReadWorkers::parse("auto"), Some(ReadWorkers::Auto));
    assert_eq!(ReadWorkers::parse(" off "), Some(ReadWorkers::Off));
    assert_eq!(ReadWorkers::parse("3"), Some(ReadWorkers::Count(3)));
    assert_eq!(ReadWorkers::parse("many"), None);
    // An off switch in any spelling turns them off; so does a setting that
    // is not one (logged), never on.
    for off in ["OFF", "Off", "false", "none", "no", "0"] {
        assert_eq!(ReadWorkers::from_setting(off).count(), 0, "{off}");
    }
    for refused in ["-1", "many", "", "1.5"] {
        assert_eq!(
            ReadWorkers::from_setting(refused),
            ReadWorkers::Off,
            "{refused}"
        );
    }
    assert_eq!(ReadWorkers::from_setting("AUTO"), ReadWorkers::Auto);
    assert_eq!(ReadWorkers::default(), ReadWorkers::Off, "opt-in");
    assert_eq!(ReadWorkers::Off.count(), 0);
    assert_eq!(ReadWorkers::Count(0).count(), 0);
    assert!((2..=4).contains(&ReadWorkers::Auto.count()), "governed");
    assert_eq!(ReadWorkers::Auto.count_without_governor(), 1);
    assert_eq!(ReadWorkers::Count(3).count_without_governor(), 3);
    assert_eq!(ReadWorkers::Off.count_without_governor(), 0);
    assert_eq!(
        ReadWorkers::Count(10_000).count(),
        super::read_workers::MAX_READ_WORKERS
    );
}

/// `/health` shows a fixed message for workers that did not start or cannot
/// serve, never the error (the endpoint is unauthenticated).
#[test]
fn health_shows_why_workers_do_not_serve_without_the_error() {
    let status = read_workers::ReadWorkersStatus::default();
    assert_eq!(status.get(), None);
    status.not_started(3);
    assert_eq!(
        serde_json::to_value(status.get().unwrap()).unwrap(),
        serde_json::json!({
            "workers": 3,
            "fault": "read workers did not start; reads run on the store thread",
            "fallbacks": 0,
        })
    );
    assert_eq!(status.usage(), None, "no pool runs");
}

/// A pool that can't open the store shows a fixed message in `/health`,
/// never the error itself (logged instead), which could name paths.
#[test]
fn health_shows_a_fixed_fault_not_the_open_error() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dir, store, runtime) = pooled(1);
    rt.block_on(async {
        let broken = runtime
            .run(|owner| Ok(Arc::clone(&owner.reader_setup.as_ref().unwrap().fail_open)))
            .await
            .unwrap();
        broken.store(true, Ordering::Release);
        let (session, mut stream) = thin_docs_session(&runtime).await;
        send_thin(&runtime, session, 1, thin_query(None)).await;
        let (_, body) = next_thin(&mut stream, Duration::from_secs(20))
            .await
            .unwrap();
        assert!(
            matches!(&body, ThinBody::Error { message, .. } if message.contains("broke the read workers")),
            "{body:?}"
        );
    });
    let state = store.read_workers().unwrap();
    assert_eq!(state.fault.as_deref(), Some(read_workers::UNAVAILABLE));
    store.close().unwrap();
}

/// A store with `workers` read workers, set up by `config`.
fn pooled_with(
    workers: usize,
    config: impl FnOnce(StorageConfig) -> StorageConfig,
) -> (tempfile::TempDir, AppStore, ServerRuntimeHandle) {
    let dir = tempfile::tempdir().unwrap();
    let store = AppStore::open(&config(
        StorageConfig::data_dir(dir.path()).with_read_workers(ReadWorkers::Count(workers)),
    ))
    .unwrap();
    let runtime = store.start_runtime(docs(), NodeRole::Core, false).unwrap();
    (dir, store, runtime)
}

/// Wait (up to 5 s) until the store's read workers look as `wanted` says.
fn workers_reach(store: &AppStore, wanted: impl Fn(&ReadWorkersUsage) -> bool) -> ReadWorkersUsage {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let usage = store.read_worker_usage().expect("workers run");
        if wanted(&usage) {
            return usage;
        }
        assert!(std::time::Instant::now() < deadline, "{usage:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A worker that answered holds its connection and shows the SQLite
/// memory it holds; idle for the idle-close time, it closes it, and its
/// next read reopens it and answers as before.
#[test]
fn an_idle_worker_closes_its_connection_and_reopens_for_the_next_read() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dir, store, runtime) = pooled_with(1, |config| {
        config.with_read_worker_idle_close(Duration::from_millis(200))
    });
    let usage = store.read_worker_usage().unwrap();
    assert_eq!(
        (usage.open, usage.allowed, usage.cache_bytes),
        (0, 1, vec![0])
    );
    rt.block_on(async {
        let (session, mut stream) = thin_docs_session(&runtime).await;
        send_thin(&runtime, session, 1, insert_doc("a")).await;
        answer(&mut stream, 1).await;
        send_thin(&runtime, session, 2, thin_query(None)).await;
        assert_eq!(bodies(answer(&mut stream, 2).await), ["a"]);
        let open = store.read_worker_usage().unwrap();
        assert_eq!(open.open, 1);
        assert!(open.cache_bytes[0] > 0, "{open:?}");
        let closed = workers_reach(&store, |usage| usage.open == 0);
        assert_eq!(closed.cache_bytes, [0], "its memory went with it");
        send_thin(&runtime, session, 3, insert_doc("b")).await;
        answer(&mut stream, 3).await;
        send_thin(&runtime, session, 4, thin_query(None)).await;
        assert_eq!(bodies(answer(&mut stream, 4).await), ["a", "b"]);
    });
    assert_eq!(store.read_worker_usage().unwrap().open, 1, "reopened");
    let (answered, opened) = rt.block_on(on_reads(&runtime, |reads| {
        let stats = reads.pool.stats();
        (stats.answered, stats.opened)
    }));
    assert_eq!((answered, opened), (2, 2));
    store.close().unwrap();
}

/// A steady trickle of reads, each well within the idle-close time of the
/// last but not of every worker's, goes to the worker that read last: it
/// stays open, and no read pays for an open after the first.
#[test]
fn a_trickle_of_reads_keeps_one_worker_warm() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_dir, store, runtime) = pooled_with(4, |config| {
        config.with_read_worker_idle_close(Duration::from_millis(300))
    });
    rt.block_on(async {
        let (session, mut stream) = thin_docs_session(&runtime).await;
        send_thin(&runtime, session, 1, insert_doc("a")).await;
        answer(&mut stream, 1).await;
        for id in 2..14 {
            send_thin(&runtime, session, id, thin_query(None)).await;
            assert_eq!(bodies(answer(&mut stream, id).await), ["a"]);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    let opened = rt.block_on(on_reads(&runtime, |reads| reads.pool.stats().opened));
    assert_eq!(opened, 1, "one worker served the trickle");
    assert_eq!(store.read_worker_usage().unwrap().open, 1);
    store.close().unwrap();
}

/// The memory governor's allowance: at 0 every worker closes its
/// connection and reads run on the store thread (counted), answering as
/// before; at 1 only one worker opens again.
#[test]
fn shed_workers_close_and_their_reads_run_on_the_store_thread() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let allowance = Arc::new(AtomicUsize::new(usize::MAX));
    let (_dir, store, runtime) = pooled_with(2, |config| {
        config.with_read_worker_allowance(Arc::clone(&allowance))
    });
    rt.block_on(async {
        let (session, mut stream) = thin_docs_session(&runtime).await;
        send_thin(&runtime, session, 1, insert_doc("a")).await;
        answer(&mut stream, 1).await;
        // Both workers open: two reads at once.
        let hold = hold_first(&runtime).await;
        send_thin(&runtime, session, 2, thin_query(None)).await;
        hold.pinned.recv().unwrap();
        let (other, mut other_stream) = thin_docs_session(&runtime).await;
        send_thin(&runtime, other, 1, thin_query(None)).await;
        assert_eq!(bodies(answer(&mut other_stream, 1).await), ["a"]);
        hold.release.send(()).unwrap();
        assert_eq!(bodies(answer(&mut stream, 2).await), ["a"]);
        assert_eq!(store.read_worker_usage().unwrap().open, 2);

        allowance.store(0, Ordering::Relaxed);
        let shed = workers_reach(&store, |usage| usage.open == 0);
        assert_eq!((shed.allowed, shed.cache_bytes.clone()), (0, vec![0, 0]));
        let before = submitted(&runtime).await;
        send_thin(&runtime, session, 3, insert_doc("b")).await;
        answer(&mut stream, 3).await;
        for id in 4..7 {
            send_thin(&runtime, session, id, thin_query(None)).await;
            assert_eq!(bodies(answer(&mut stream, id).await), ["a", "b"]);
        }
        assert_eq!(submitted(&runtime).await, before, "the store thread read");
        let usage = store.read_worker_usage().unwrap();
        assert_eq!((usage.open, usage.shed_reads), (0, 3));

        allowance.store(1, Ordering::Relaxed);
        for id in 7..10 {
            send_thin(&runtime, session, id, thin_query(None)).await;
            assert_eq!(bodies(answer(&mut stream, id).await), ["a", "b"]);
        }
        assert_eq!(
            submitted(&runtime).await,
            before + 3,
            "a worker reads again"
        );
        let usage = store.read_worker_usage().unwrap();
        assert_eq!((usage.open, usage.allowed), (1, 1));
        assert!(
            usage.cache_bytes[0] > 0 && usage.cache_bytes[1] == 0,
            "{usage:?}"
        );
    });
    store.close().unwrap();
}

#[test]
fn frozen_thin_reads_see_the_authoritys_close_and_hold() {
    use jazz::db::shard::CommitRef;
    use jazz::protocol::{ReadViewSourceSpec, ReadViewSpec};
    let (_dir, store, runtime) = pooled(1);
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let (session, mut stream) = thin_docs_session(&runtime).await;
        runtime
            .run(move |owner| {
                owner.set_session_features(session, jazz::wire::FEATURE_EXACT_SNAPSHOTS);
                Ok(())
            })
            .await
            .unwrap();
        // No commit persists this position for the worker.
        send_thin(
            &runtime,
            session,
            1,
            ThinOp::CloseSnapshot {
                at: 1,
                transaction: None,
            },
        )
        .await;
        assert_eq!(answer(&mut stream, 1).await, ThinBody::Ok);
        let base = runtime
            .run(|owner| Ok(jazz::db::block_on(owner.db.capture_snapshot()).unwrap()))
            .await
            .unwrap();
        let frozen = |at| {
            let mut snapshot = base.clone();
            snapshot.global_base = jazz::time::GlobalTime(at);
            let view = ReadViewSpec {
                source: ReadViewSourceSpec::Snapshot { snapshot },
                include_deleted: false,
            };
            let mut op = thin_query(None);
            let ThinOp::Query { options, .. } = &mut op else {
                unreachable!()
            };
            *options = serde_json::to_vec(&serde_json::json!({"read_view": view})).unwrap();
            op
        };
        send_thin(&runtime, session, 2, frozen(1)).await;
        assert!(bodies(answer(&mut stream, 2).await).is_empty());

        // The worker sees the next commit on disk, but only the owner knows the hold.
        let part = CommitRef {
            node: [9; 16],
            tx: 1,
        };
        runtime
            .run(move |owner| {
                jazz::db::block_on(owner.db.shard().hold(part, &[], b"part")).unwrap();
                Ok(())
            })
            .await
            .unwrap();
        send_thin(&runtime, session, 3, insert_doc("later")).await;
        let ThinBody::Written { seq, .. } = answer(&mut stream, 3).await else {
            panic!("expected a write")
        };
        send_thin(&runtime, session, 4, frozen(seq)).await;
        assert!(matches!(
            next_thin(&mut stream, Duration::from_secs(5)).await,
            Some((4, ThinBody::Error { .. }))
        ));
        runtime
            .run(move |owner| {
                jazz::db::block_on(owner.db.shard().release(part)).unwrap();
                Ok(())
            })
            .await
            .unwrap();
        send_thin(&runtime, session, 5, frozen(seq)).await;
        assert_eq!(bodies(answer(&mut stream, 5).await), ["later"]);
        assert_eq!(
            on_reads(&runtime, |reads| reads.pool.stats().submitted).await,
            0
        );
    });
    store.close().unwrap();
}
