//! The shared binding layer, driven the way a JavaScript host drives it:
//! options objects (JSON here), binding-codec cells, postcard queries, and
//! sync frames the host carries between two bindings.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::binding_host::{self, Binding, EventChunk, HostError, Link};
use jazz::db::{Db, DbConfig, DbIdentity, ErrorCode, ReadOpts, ReadTier, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{ArraySubquery, Query};
use jazz::records::{OwnedRecord, RecordDescriptor, Value, ValueType};
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};
use serde_json::json;

use common::{allow_all_policies, compile_schema};

fn schema() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .table(
                TableSchemaBuilder::new("comments")
                    .column("note", ColumnType::Uuid)
                    .column("body", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn identity(node: u8) -> DbIdentity {
    DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author: AuthorSubject::for_test_bytes([node; 16]),
    }
}

fn open(node: u8) -> Binding {
    let identity = identity(node);
    let db = block_on(Db::open(DbConfig::new(schema(), identity))).unwrap();
    jazz::db::block_on(Binding::new(db, identity, false)).unwrap()
}

fn authority() -> Binding {
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([0xee; 16]),
        author: AuthorSubject::SYSTEM,
    };
    let db = block_on(Db::open_history_complete(DbConfig::new(schema(), identity))).unwrap();
    jazz::db::block_on(Binding::new(db, identity, true)).unwrap()
}

fn title(value: &str) -> Vec<u8> {
    let descriptor = RecordDescriptor::new([("title", ValueType::String)]);
    let record = OwnedRecord::new(
        descriptor
            .create(&[Value::String(value.to_owned())])
            .unwrap(),
        descriptor,
    );
    jazz::binding_codec::encode_named_cells(&record).unwrap()
}

fn titles(binding: &Binding) -> Vec<String> {
    let prepared = binding.db.prepare_query(&Query::from("notes")).unwrap();
    let opts = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    };
    let mut titles: Vec<String> = block_on(binding.db.all(&prepared, opts))
        .unwrap()
        .iter()
        .map(|row| match row.cells().find(|(name, _)| *name == "title") {
            Some((_, Some(Value::String(title)))) => title.clone(),
            other => panic!("unexpected title {other:?}"),
        })
        .collect();
    titles.sort();
    titles
}

fn none() -> serde_json::Value {
    serde_json::Value::Null
}

fn argument(result: Result<impl std::fmt::Debug, HostError>) -> String {
    match result {
        Err(HostError::Argument(message)) => message,
        other => panic!("expected an argument error, got {other:?}"),
    }
}

/// The host carrier: move frames both ways and tick both sides.
fn pump(links: &[(&Link, &Link)]) {
    for _ in 0..8 {
        for (client, server) in links {
            server.receive(client.take_outbound());
            client.receive(server.take_outbound());
            block_on(client.binding().tick()).unwrap();
            block_on(server.binding().tick()).unwrap();
        }
    }
}

fn drive<T>(links: &[(&Link, &Link)], future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..50 {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        pump(links);
    }
    panic!("did not complete");
}

#[test]
fn options_objects_decode_as_the_typescript_runtime_sends_them() {
    let row = [7u8; 16];
    let insert = binding_host::insert_options(&json!({
        "rowId": row,
        "updatedAtMs": 1_704_067_200_123u64,
        "branch": null,
    }))
    .unwrap();
    assert_eq!(insert.row_id, Some(RowUuid::from_bytes(row)));
    assert_eq!(insert.updated_at_ms, Some(1_704_067_200_123));
    assert!(
        argument(binding_host::insert_options(&json!({
            "author": ([1u8; 16]),
            "attribution": ([2u8; 16]),
        })))
        .contains("both author and attribution")
    );
    assert!(
        argument(binding_host::insert_options(&json!({ "updatedAtMs": 1.5 })))
            .contains("updatedAtMs")
    );
    // A removed field is refused by presence, even as null.
    assert!(
        argument(binding_host::upsert_options(&json!({ "branch": null }))).contains("`branch`")
    );
    assert!(
        argument(binding_host::update_options(&json!({ "base": { "x": 1 } }))).contains("head")
    );

    let read = binding_host::read_opts(&json!({
        "tier": "local-only",
        "include_deleted": true,
        "first_load_remote_wait_ms": 250,
    }))
    .unwrap();
    assert_eq!(read.tier, ReadTier::LocalOnly);
    assert!(read.read_view.include_deleted);
    // Only a local-first read waits for its first remote load.
    assert_eq!(read.first_load, jazz::db::FirstLoad::Deliver);
    assert!(
        argument(binding_host::read_opts(
            &json!({ "first_load_remote_wait_ms": -1 })
        ))
        .contains("non-negative")
    );
    assert_eq!(
        binding_host::read_opts(&none()).unwrap(),
        ReadOpts::default()
    );
    // A read of the past names a time in Unix ms. An exact position is
    // Rust's alone: a binding or thin client naming one is refused.
    assert_eq!(
        binding_host::read_opts(&json!({ "as_of_ms": 1_793_523_600_000u64 }))
            .unwrap()
            .as_of,
        Some(jazz::db::AsOf::Time(1_793_523_600_000))
    );
    assert!(
        argument(binding_host::read_opts(&json!({ "as_of_position": 300 }))).contains("as_of_ms")
    );
    for bad in [json!(-1), json!(1.5), json!("1")] {
        assert!(
            argument(binding_host::read_opts(&json!({ "as_of_ms": bad }))).contains("as_of_ms")
        );
    }
}

#[test]
fn writes_transactions_and_attribution_go_through_one_binding() {
    let db = open(0xa1);
    let first = db.insert("notes", &title("one"), &json!({})).unwrap();
    db.update("notes", &first.row_id.to_bytes(), &title("uno"), &none())
        .unwrap();
    assert_eq!(titles(&db), ["uno"]);

    // Attributed writes are a backend's alone.
    assert!(
        argument(db.insert("notes", &title("x"), &json!({ "attribution": (AuthorSubject::for_test_bytes([9; 16]).canonical().as_bytes()) })))
            .contains("backend")
    );

    let tx = &OpenTransactionId::new().to_string();
    db.begin_transaction(tx, "serializable", None, None)
        .unwrap();
    db.insert_in_transaction(tx, "notes", &title("two"), &none())
        .unwrap();
    assert_eq!(titles(&db), ["uno"], "staged writes wait for the commit");
    let commit = db.commit_transaction(tx, Some("serializable")).unwrap();
    assert_eq!(titles(&db), ["two", "uno"]);
    assert_eq!(commit.row_id, RowUuid::from_bytes([0; 16]));

    let tx = &OpenTransactionId::new().to_string();
    db.begin_transaction(tx, "mergeable", None, None).unwrap();
    db.delete_in_transaction(tx, "notes", &first.row_id.to_bytes(), &none())
        .unwrap();
    db.rollback_transaction(tx).unwrap();
    assert_eq!(titles(&db), ["two", "uno"]);

    // A staged restore brings a deleted row back at commit.
    db.delete("notes", &first.row_id.to_bytes(), &none())
        .unwrap();
    let tx = &OpenTransactionId::new().to_string();
    db.begin_transaction(tx, "mergeable", None, None).unwrap();
    db.restore_in_transaction(
        tx,
        "notes",
        &first.row_id.to_bytes(),
        Some(&title("back")),
        &none(),
    )
    .unwrap();
    assert_eq!(titles(&db), ["two"]);
    db.commit_transaction(tx, None).unwrap();
    assert_eq!(titles(&db), ["back", "two"]);
    assert!(
        argument(db.begin_transaction(tx, "optimistic", None, None))
            .contains("unknown transaction kind")
    );
}

/// A backend stages alice's inserts into one transaction the way the
/// JavaScript host does: it repeats her claims before each write and lets
/// the binding draw each row id. Neither undoes the transaction's applied
/// overlay, so no stage replays the writes staged before it and staging N
/// inserts costs N applies, not N²/2 (R41). Counted through the replay
/// hook rather than timed, so the test is exact and not flaky; a read
/// outside the transaction does undo the overlay, and the next stage then
/// replays the batch once.
///
/// ```text
/// backend ──claims(alice)──insert──claims(alice)──insert── … ──commit
///              (overlay stays applied between stages)
/// ```
#[test]
fn staging_many_inserts_replays_no_earlier_write() {
    let db = authority();
    let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
    let alice_bytes = alice.canonical();
    let tx = &OpenTransactionId::new().to_string();
    db.begin_transaction(tx, "mergeable", Some(alice_bytes.as_bytes()), None)
        .unwrap();
    const N: usize = 200;
    for n in 0..N {
        db.set_identity_claims(alice_bytes.as_bytes(), json!({ "role": "member" }))
            .unwrap();
        db.insert_in_transaction(tx, "notes", &title(&format!("note {n}")), &none())
            .unwrap();
    }
    assert_eq!(db.db.overlay_replays_for_test(), 0);

    // Another use of the store undoes the overlay: the next stage replays
    // the batch once, then stays incremental.
    assert!(titles(&db).is_empty(), "staged writes wait for the commit");
    for n in 0..N {
        db.insert_in_transaction(tx, "notes", &title(&format!("more {n}")), &none())
            .unwrap();
    }
    assert_eq!(db.db.overlay_replays_for_test(), N);

    assert!(db.commit_transaction(tx, None).unwrap().rejected.is_none());
    assert_eq!(titles(&db).len(), 2 * N);
    assert_eq!(db.db.evidence_copies_for_test(), 0);
}

/// What a transaction handle leaves open between its calls, seen through
/// `Db::held_for_test`. From outside the store the overlay is invisible:
/// any other use of the store undoes it first. The handle itself stays
/// open (and its writes staged) until commit or rollback.
///
/// ```text
/// begin ── insert ──────── read ───────── insert ──── commit
///   batch   batch+overlay   batch          batch+overlay  nothing
/// ```
#[test]
fn held_for_test_sees_what_a_transaction_handle_keeps_between_calls() {
    let db = authority();
    assert!(db.db.held_for_test().is_nothing());
    let tx = &OpenTransactionId::new().to_string();
    db.begin_transaction(tx, "mergeable", None, None).unwrap();
    let held = db.db.held_for_test();
    assert_eq!(held.open_batches, 1);
    assert!(!held.overlay && !held.sqlite_transaction);

    db.insert_in_transaction(tx, "notes", &title("staged"), &none())
        .unwrap();
    let held = db.db.held_for_test();
    assert!(held.overlay, "staging leaves the overlay applied");
    assert!(held.sqlite_transaction, "in its savepoint");

    assert!(titles(&db).is_empty());
    let held = db.db.held_for_test();
    assert!(
        !held.overlay && !held.sqlite_transaction,
        "a read undoes it"
    );
    assert_eq!(held.open_batches, 1);

    db.insert_in_transaction(tx, "notes", &title("more"), &none())
        .unwrap();
    assert!(db.db.held_for_test().overlay);
    assert!(db.commit_transaction(tx, None).unwrap().rejected.is_none());
    assert!(db.db.held_for_test().is_nothing());
    assert_eq!(titles(&db).len(), 2);
}

/// The backend's own writes (no session) are checked by no policy, so
/// their rows are trusted. Staging many of them in one transaction neither
/// replays earlier writes nor copies the batch's written-row set for each
/// stage's check: either would make N inserts cost O(N²) (R41).
#[test]
fn staging_many_unchecked_inserts_copies_nothing_per_stage() {
    let db = authority();
    let tx = &OpenTransactionId::new().to_string();
    db.begin_transaction(tx, "mergeable", None, None).unwrap();
    const N: usize = 200;
    for n in 0..N {
        db.insert_in_transaction(tx, "notes", &title(&format!("note {n}")), &none())
            .unwrap();
    }
    assert_eq!(db.db.overlay_replays_for_test(), 0);
    assert_eq!(db.db.evidence_copies_for_test(), 0);
    assert!(db.commit_transaction(tx, None).unwrap().rejected.is_none());
    assert_eq!(titles(&db).len(), N);
}

/// Each staged insert adds its row to the batch's fresh-insert set, which
/// the next stage's check (`InsertedByThisTransaction`) reads. The check
/// shares that set with the batch; merging the write's own insert into it
/// would copy the whole set on every stage, so N inserts would cost O(N²).
/// The backend's own writes are checked by no policy, so nothing reads the
/// set at all.
#[test]
fn staging_many_unchecked_inserts_copies_no_inserted_set() {
    let db = authority();
    let tx = &OpenTransactionId::new().to_string();
    db.begin_transaction(tx, "mergeable", None, None).unwrap();
    const N: usize = 200;
    for n in 0..N {
        db.insert_in_transaction(tx, "notes", &title(&format!("note {n}")), &none())
            .unwrap();
    }
    assert_eq!(db.db.inserted_copies_for_test(), 0);
    assert!(db.commit_transaction(tx, None).unwrap().rejected.is_none());
    assert_eq!(titles(&db).len(), N);
}

/// The same for a session's inserts, which each stage checks against the
/// batch's earlier writes: the check reads the batch's fresh-insert set and
/// its own write's inserts side by side, so neither is copied.
#[test]
fn staging_many_checked_inserts_copies_no_inserted_set() {
    let db = authority();
    let alice = AuthorSubject::for_test_bytes([0xa1; 16]);
    let alice_bytes = alice.canonical();
    let tx = &OpenTransactionId::new().to_string();
    db.begin_transaction(tx, "mergeable", Some(alice_bytes.as_bytes()), None)
        .unwrap();
    const N: usize = 200;
    for n in 0..N {
        db.set_identity_claims(alice_bytes.as_bytes(), json!({ "role": "member" }))
            .unwrap();
        db.insert_in_transaction(tx, "notes", &title(&format!("note {n}")), &none())
            .unwrap();
    }
    assert_eq!(db.db.inserted_copies_for_test(), 0);
    assert!(db.commit_transaction(tx, None).unwrap().rejected.is_none());
    assert_eq!(titles(&db).len(), N);
}

#[test]
fn a_staged_write_refused_for_its_rows_state_rejects_the_commit() {
    let db = open(0xa2);
    let row = RowUuid::from_bytes([0x42; 16]);
    for kind in ["mergeable", "serializable"] {
        let tx = &OpenTransactionId::new().to_string();
        db.begin_transaction(tx, kind, None, None).unwrap();
        // Patching nothing is fine for a stored row but cannot create one:
        // the call stages, and the commit carries the refusal.
        db.upsert_in_transaction(tx, "notes", &row.to_bytes(), &empty_cells(), &none())
            .unwrap();
        db.insert_in_transaction(tx, "notes", &title("kept out"), &none())
            .unwrap();
        let commit = db.commit_transaction(tx, Some(kind)).unwrap();
        let refusal = commit.rejected.expect("the commit is rejected");
        assert!(refusal.is_apply_time_rejection(), "{refusal:?}");
        assert!(refusal.message.contains("missing required field `title`"));
        assert!(titles(&db).is_empty(), "no staged write applies");
        assert!(
            db.commit_transaction(tx, Some(kind)).is_err(),
            "the transaction is closed"
        );
    }

    // A rolled back transaction forgets its refusal.
    let tx = &OpenTransactionId::new().to_string();
    db.begin_transaction(tx, "mergeable", None, None).unwrap();
    db.upsert_in_transaction(tx, "notes", &row.to_bytes(), &empty_cells(), &none())
        .unwrap();
    db.rollback_transaction(tx).unwrap();
    db.begin_transaction(tx, "mergeable", None, None).unwrap();
    db.insert_in_transaction(tx, "notes", &title("after"), &none())
        .unwrap();
    assert!(db.commit_transaction(tx, None).unwrap().rejected.is_none());
    assert_eq!(titles(&db), ["after"]);
}

#[test]
fn restoring_a_live_row_is_rejected_through_its_receipt() {
    let db = open(0xa3);
    let live = db.insert("notes", &title("live"), &none()).unwrap();
    let receipt = db
        .restore(
            "notes",
            &live.row_id.to_bytes(),
            Some(&title("again")),
            &none(),
        )
        .unwrap();
    let refusal = receipt.rejected.expect("the restore is rejected");
    assert!(refusal.is_apply_time_rejection(), "{refusal:?}");
    assert_eq!(
        refusal.message,
        format!("row not deleted: {}", live.row_id.0)
    );
    assert_eq!(titles(&db), ["live"]);
}

#[test]
fn a_row_changed_after_a_serializable_read_rejects_the_commit() {
    let db = open(0xa4);
    let read = db.insert("notes", &title("read"), &none()).unwrap();
    let other = db.insert("notes", &title("other"), &none()).unwrap();
    let tx = &OpenTransactionId::new().to_string();
    db.begin_transaction(tx, "serializable", None, None)
        .unwrap();
    let query = postcard::to_allocvec(&Query::from("notes").filter(jazz::query::eq(
        jazz::query::col("id"),
        jazz::query::lit(Value::Uuid(read.row_id.0)),
    )))
    .unwrap();
    block_on(db.all(query, &none(), Some(tx), None, None).unwrap()).unwrap();
    db.update("notes", &read.row_id.to_bytes(), &title("changed"), &none())
        .unwrap();
    db.update_in_transaction(
        tx,
        "notes",
        &other.row_id.to_bytes(),
        &title("staged"),
        &none(),
    )
    .unwrap();
    let commit = db.commit_transaction(tx, Some("serializable")).unwrap();
    let conflict = commit.rejected.expect("the commit is rejected");
    assert_eq!(
        conflict.code,
        ErrorCode::TransactionConflict,
        "{conflict:?}"
    );
    assert_eq!(
        titles(&db),
        ["changed", "other"],
        "the staged write is not applied"
    );
}

#[test]
fn two_bindings_sync_over_frames_the_host_carries() {
    let server = authority();
    let client = open(0xa1);
    let upstream = client.connect_upstream();
    let subscriber = server
        .accept_subscriber(client.author(), Default::default())
        .unwrap();
    let links = [(&upstream, &subscriber)];

    let write = client.insert("notes", &title("hello"), &none()).unwrap();
    drive(&links, client.wait_for(write.seq, "global").unwrap()).unwrap();
    assert_eq!(titles(&server), ["hello"]);

    // A subscription sees the authority's later write.
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let mut stream = client.subscribe(&query, &none(), None, None).unwrap();
    let opening = binding_host::event_chunk(drive(&links, client.next_event(&mut stream))).unwrap();
    assert!(matches!(opening, EventChunk::Delta { reset: true, .. }));
    server
        .insert("notes", &title("from the server"), &none())
        .unwrap();
    let delta = binding_host::event_chunk(drive(&links, client.next_event(&mut stream))).unwrap();
    let EventChunk::Delta {
        delta,
        reset: false,
        ..
    } = delta
    else {
        panic!("expected an incremental delta, got {delta:?}");
    };
    let (added, _) = jazz::binding_codec::decode_subscription_delta_rows(&delta).unwrap();
    assert_eq!(
        added[0].rows[0].cells["title"],
        Value::String("from the server".to_owned())
    );

    // Reads, advice and snapshots resolve through the same progress.
    let read = client
        .all(query, &json!({ "tier": "remote" }), None, None, None)
        .unwrap();
    let rows = jazz::binding_codec::decode_rows(&drive(&links, read).unwrap()).unwrap();
    let mut read_titles = rows
        .iter()
        .flat_map(|batch| &batch.rows)
        .map(|row| row.cells["title"].clone())
        .collect::<Vec<_>>();
    read_titles.sort_by_key(|title| format!("{title:?}"));
    assert_eq!(
        read_titles,
        [
            Value::String("from the server".to_owned()),
            Value::String("hello".to_owned())
        ]
    );
    let (_, advice) = client
        .request_permission_advice(
            binding_host::advice::insert("notes".to_owned(), &title("may I")).unwrap(),
            None,
            None,
        )
        .unwrap();
    assert_eq!(drive(&links, advice).unwrap(), "allowed");
    let snapshot = drive(&links, client.capture_snapshot()).unwrap();
    assert!(
        jazz::protocol::SnapshotRef::from_persisted(std::str::from_utf8(&snapshot).unwrap())
            .is_ok()
    );
    drive(&links, client.wait_for_pending_writes_global()).unwrap();

    let mut upstream = upstream;
    assert!(upstream.close());
    assert!(!upstream.close());
}

/// Whether a task's waker was woken.
#[derive(Default)]
struct Woken(std::sync::atomic::AtomicBool);

impl std::task::Wake for Woken {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// A host keeps a parked wait until it settles (Node's promise queue,
/// the browser's executor). Closing the runtime settles every wait still
/// parked: it fails "database is closed", its task is woken to see that,
/// and it lets go of the database. So the closed database is dropped
/// with its last handle, not with the host's queue at thread exit.
///
/// ```
/// alice ──insert──► wait global ──► parked (no upstream)
/// alice ──close──► wait woken, fails "database is closed" ──► database dropped
/// ```
///
/// The last check is white-box (a `Weak` on the database): that a closed
/// database is released is not visible through the binding, and it is
/// what keeps a host's queue from dropping it at thread exit (jazz#6598).
#[test]
fn closing_a_runtime_rejects_its_parked_waits_and_lets_go_of_the_database() {
    let alice = open(0xa1);
    let write = alice.insert("notes", &title("offline"), &none()).unwrap();
    let mut parked = alice.wait_for(write.seq, "global").unwrap();
    let woken = std::sync::Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut context = Context::from_waker(&waker);
    assert!(parked.as_mut().poll(&mut context).is_pending());

    let db = Rc::downgrade(&alice.db);
    block_on(alice.close()).unwrap();
    assert!(
        woken.0.load(std::sync::atomic::Ordering::SeqCst),
        "close wakes the parked wait"
    );
    match parked.as_mut().poll(&mut context) {
        Poll::Ready(Err(HostError::Engine(error))) => {
            assert_eq!(error.code, ErrorCode::Closed, "{error}");
            assert!(error.to_string().contains("database is closed"), "{error}");
        }
        other => panic!("expected the closed database's error, got {other:?}"),
    }
    // A wait asked for after the close fails at its first poll.
    let mut late = alice.wait_for(write.seq, "global").unwrap();
    assert!(matches!(
        late.as_mut().poll(&mut context),
        Poll::Ready(Err(HostError::Engine(_)))
    ));
    drop(late);

    // The host still holds the settled wait; the database goes anyway.
    drop(alice);
    assert!(
        db.upgrade().is_none(),
        "a settled wait keeps the closed database alive"
    );
    drop(parked);
}

/// A binding's database dropped by a thread-local destructor at thread
/// exit, after the thread's other thread-locals are gone (a host's promise
/// queue initialized before the database first used them is torn down
/// after them). Dropping it touches no destroyed thread-local: the
/// process exits normally instead of aborting. Run in a child process,
/// since a panic in a thread-local destructor aborts. White-box (a
/// thread-local holding alice's binding stands in for the host's queue):
/// the destructor order a host's queue meets at exit has no public API.
#[test]
fn a_database_dropped_at_thread_exit_after_other_thread_locals_does_not_abort() {
    const CHILD: &str = "JAZZ_TEST_DROP_AT_THREAD_EXIT";
    if std::env::var_os(CHILD).is_some() {
        thread_local! {
            static HOST_QUEUE: std::cell::RefCell<Vec<Binding>> =
                const { std::cell::RefCell::new(Vec::new()) };
        }
        std::thread::spawn(|| {
            // First on this thread: its destructor runs last.
            HOST_QUEUE.with(|queue| queue.borrow_mut().clear());
            let alice = open(0xa1);
            alice.insert("notes", &title("x"), &none()).unwrap();
            assert_eq!(titles(&alice), ["x"]);
            HOST_QUEUE.with(|queue| queue.borrow_mut().push(alice));
        })
        .join()
        .unwrap();
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "binding_host::a_database_dropped_at_thread_exit_after_other_thread_locals_does_not_abort",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "the child aborted: {stderr}");
    assert!(!stderr.contains("Thread Local Storage"), "{stderr}");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "the child ran the test"
    );
}

#[test]
fn a_write_made_before_the_upstream_connects_uploads_once_it_does() {
    let server = authority();
    let client = open(0xa1);
    let write = client.insert("notes", &title("offline"), &none()).unwrap();
    let upstream = client.connect_upstream();
    let subscriber = server
        .accept_subscriber(client.author(), Default::default())
        .unwrap();
    let links = [(&upstream, &subscriber)];
    drive(&links, client.wait_for(write.seq, "global").unwrap()).unwrap();
    assert_eq!(titles(&server), ["offline"]);
}

#[test]
fn a_streamed_value_publishes_as_one_write() {
    let db = open(0xa1);
    let row = [3u8; 16];
    let mut streaming = db
        .begin_streaming_mutation(
            "notes".to_owned(),
            &row,
            &empty_cells(),
            "title".to_owned(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
    let text = "x".repeat(200 * 1024);
    for chunk in text.as_bytes().chunks(64 * 1024) {
        streaming.push(chunk).unwrap();
    }
    let write = streaming.finish().unwrap();
    assert_eq!(write.row_id, RowUuid::from_bytes(row));
    assert_eq!(titles(&db), [text]);
    assert!(argument(streaming.push(b"late")).contains("closed"));
    assert!(!streaming.abort().unwrap());
}

fn empty_cells() -> Vec<u8> {
    let descriptor = RecordDescriptor::new(Vec::<(String, ValueType)>::new());
    jazz::binding_codec::encode_named_cells(&OwnedRecord::new(
        descriptor.create(&[]).unwrap(),
        descriptor,
    ))
    .unwrap()
}

fn comment(note: RowUuid, body: &str) -> Vec<u8> {
    let descriptor =
        RecordDescriptor::new([("note", ValueType::Uuid), ("body", ValueType::String)]);
    let record = OwnedRecord::new(
        descriptor
            .create(&[Value::Uuid(note.0), Value::String(body.to_owned())])
            .unwrap(),
        descriptor,
    );
    jazz::binding_codec::encode_named_cells(&record).unwrap()
}

/// An optional relation's filter and order are checked when the read is
/// prepared, as a required one's are, not only when a parent row is read
/// (which a read with no parent rows never does). A client reading through
/// the binding gets the refusal at once, with no rows needed.
///
/// ```text
/// client ──all(notes + comments filtered on `nope`)──► binding ──✗ prepare
/// ```
#[test]
fn an_optional_relations_filter_and_order_are_checked_at_prepare() {
    let db = open(0xa2);
    let read = |subquery: ArraySubquery| {
        let query = Query::from("notes").array_subquery(subquery);
        db.all(
            postcard::to_allocvec(&query).unwrap(),
            &json!({ "tier": "local-only" }),
            None,
            None,
            None,
        )
        .and_then(block_on)
        .map(|_| ())
    };
    let comments = || ArraySubquery::new("comments", "comments", "note", "id");
    for refused in [
        read(comments().filter(jazz::query::eq(
            jazz::query::col("nope"),
            jazz::query::lit(jazz::records::Value::String("x".into())),
        ))),
        read(comments().order_by("nope", jazz::query::OrderDirection::Asc)),
    ] {
        match refused {
            Err(HostError::Engine(error)) => assert_eq!(error.code, ErrorCode::Query, "{error}"),
            other => panic!("expected a query refusal at prepare, got {other:?}"),
        }
    }
    assert!(read(comments().order_by("body", jazz::query::OrderDirection::Asc)).is_ok());
}

#[test]
fn a_relation_read_nests_each_relation_in_its_parents_cells() {
    let db = open(0xa1);
    let note = db
        .insert("notes", &title("with comments"), &none())
        .unwrap();
    db.insert("notes", &title("without"), &none()).unwrap();
    for body in ["first", "second"] {
        db.insert("comments", &comment(note.row_id, body), &none())
            .unwrap();
    }

    let query = Query::from("notes")
        .array_subquery(ArraySubquery::new("comments", "comments", "note", "id"));
    let read = db
        .all(
            postcard::to_allocvec(&query).unwrap(),
            &json!({ "tier": "local-only" }),
            None,
            None,
            None,
        )
        .unwrap();
    let (root_count, batches) =
        jazz::binding_codec::decode_relation_snapshot(&block_on(read).unwrap()).unwrap();
    let roots = batches
        .iter()
        .flat_map(|batch| &batch.rows)
        .collect::<Vec<_>>();
    assert_eq!((root_count, roots.len()), (2, 2));

    let mut bodies = Vec::new();
    for root in roots {
        let Value::Array(children) = &root.cells["comments"] else {
            panic!(
                "expected a comments array, got {:?}",
                root.cells["comments"]
            );
        };
        let mut row_bodies = Vec::new();
        for child in children {
            let Value::Record(record) = child else {
                panic!("expected a nested record, got {child:?}");
            };
            let names = record
                .descriptor()
                .fields()
                .iter()
                .map(|field| field.name.clone().unwrap())
                .collect::<Vec<_>>();
            let values = record.to_values().unwrap();
            assert_eq!(names[0], "row_uuid");
            let cell = |name: &str| values[names.iter().position(|n| n == name).unwrap()].clone();
            assert_eq!(cell("note"), Value::Uuid(note.row_id.0));
            row_bodies.push(cell("body"));
        }
        row_bodies.sort_by_key(|body| format!("{body:?}"));
        bodies.push((root.cells["title"].clone(), row_bodies));
    }
    bodies.sort_by_key(|(title, _)| format!("{title:?}"));
    assert_eq!(
        bodies,
        [
            (
                Value::String("with comments".to_owned()),
                vec![
                    Value::String("first".to_owned()),
                    Value::String("second".to_owned())
                ]
            ),
            (Value::String("without".to_owned()), vec![]),
        ]
    );
}

/// A device account's proof for app `app`, and the canonical author it
/// proves.
fn local_first_proof(seed: u8, app: &str) -> (String, String) {
    use jazz::identity::{DEVICE_ACCOUNT_ISSUER, derive_user_id, mint_jazz_self_signed_token};
    let seed = [seed; 32];
    let token = mint_jazz_self_signed_token(&seed, DEVICE_ACCOUNT_ISSUER, app, 600).unwrap();
    let user = derive_user_id(&seed).to_string();
    let app = jazz::app_id::AppId::from_name(app);
    let author = AuthorSubject::reserved(DEVICE_ACCOUNT_ISSUER, &user)
        .unwrap()
        .with_account(jazz::account_registry::device_account_id(
            *app.uuid(),
            &user,
        ));
    (token, author.canonical().to_owned())
}

#[test]
fn a_backend_writes_as_a_local_first_account_only_once_admitted() {
    let backend = authority();
    let (token, author) = local_first_proof(7, "app");
    let as_account = json!({ "author": author.as_bytes() });

    // Raw author bytes never name a Jazz-reserved identity on their own.
    argument(backend.insert("notes", &title("before"), &as_account));

    backend
        .admit_device_account_session(&token, "app", &author)
        .unwrap();
    let write = backend
        .insert("notes", &title("after"), &as_account)
        .unwrap();
    assert!(write.rejected.is_none());
    assert_eq!(titles(&backend), ["after"]);

    // Only a backend admits, and only the author its proof derives.
    let (other_token, other_author) = local_first_proof(8, "app");
    argument(open(1).admit_device_account_session(&other_token, "app", &other_author));
    argument(backend.admit_device_account_session(&other_token, "app", &author));
    argument(backend.admit_device_account_session(&token, "other-app", &author));
}

/// A browser's device account: its proof is for the endpoint, its account
/// founded under the app's id. A backend admits it with that founding, and
/// only the account the founding derives.
#[test]
fn a_backend_admits_a_device_account_founded_under_another_namespace() {
    use jazz::identity::{DEVICE_ACCOUNT_ISSUER, derive_user_id, mint_jazz_self_signed_token};
    let backend = authority();
    let endpoint = "https://app.example.com/jazz";
    let seed = [9; 32];
    let token = mint_jazz_self_signed_token(&seed, DEVICE_ACCOUNT_ISSUER, endpoint, 600).unwrap();
    let user = derive_user_id(&seed).to_string();
    let author_in = |namespace: &str| {
        AuthorSubject::reserved(DEVICE_ACCOUNT_ISSUER, &user)
            .unwrap()
            .with_account(jazz::account_registry::device_account_id(
                *jazz::app_id::AppId::from_name(namespace).uuid(),
                &user,
            ))
            .canonical()
            .to_owned()
    };
    let founded = author_in("app");
    argument(backend.admit_device_account_session(&token, endpoint, &founded));
    argument(backend.admit_founded_device_account_session(
        &token,
        endpoint,
        Some("app"),
        &author_in(endpoint),
    ));
    backend
        .admit_founded_device_account_session(&token, endpoint, Some("app"), &founded)
        .unwrap();
    let write = backend
        .insert(
            "notes",
            &title("founded"),
            &json!({ "author": founded.as_bytes() }),
        )
        .unwrap();
    assert!(write.rejected.is_none());
    assert_eq!(
        binding_host::verify_self_signed_founded(&token, endpoint, Some("app"), &founded)
            .unwrap()
            .canonical(),
        founded
    );
}

/// A device account's proof for app `app` that expires `seconds` from
/// now, and the canonical author it proves.
fn local_first_proof_expiring(seed: u8, app: &str, seconds: u64) -> (String, String) {
    use jazz::identity::{DEVICE_ACCOUNT_ISSUER, mint_jazz_self_signed_token_at};
    let (_, author) = local_first_proof(seed, app);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // Issued in the past, so a short remaining lifetime needs no long ttl.
    let token = mint_jazz_self_signed_token_at(
        &[seed; 32],
        DEVICE_ACCOUNT_ISSUER,
        app,
        600,
        now + seconds - 600,
    )
    .unwrap();
    (token, author)
}

/// A backend admits each device account a request names
/// (`sessionFor(request, { deviceAccounts: true })`), so
/// its admissions must not pile up: an admission drops the ones whose proof
/// has expired. Reads the admission count through a testing-only accessor,
/// since an expired admission is otherwise indistinguishable from a dropped
/// one (both refuse the author).
///
/// ```
/// alice (2 s proof) ──admit──► backend   admitted: {alice}
///                     … alice's proof expires …
/// bob (600 s proof) ──admit──► backend   admitted: {bob}
/// ```
#[test]
fn a_backend_drops_local_first_admissions_whose_proof_expired() {
    let backend = authority();
    let (alice_token, alice) = local_first_proof_expiring(7, "app", 2);
    backend
        .admit_device_account_session(&alice_token, "app", &alice)
        .unwrap();
    assert_eq!(backend.admitted_device_accounts(), 1);
    std::thread::sleep(std::time::Duration::from_secs(3));

    let (bob_token, bob) = local_first_proof(8, "app");
    backend
        .admit_device_account_session(&bob_token, "app", &bob)
        .unwrap();
    assert_eq!(backend.admitted_device_accounts(), 1);
    let as_alice = json!({ "author": alice.as_bytes() });
    argument(backend.insert("notes", &title("alice, expired"), &as_alice));
    let as_bob = json!({ "author": bob.as_bytes() });
    assert!(
        backend
            .insert("notes", &title("bob"), &as_bob)
            .unwrap()
            .rejected
            .is_none()
    );
}

/// Two requests of one device account each admit it; the second's proof may
/// expire sooner. A db the first request opened still writes as the account
/// until the first proof expires: an admission keeps the longer-lived proof.
///
/// ```
/// alice req 1 (600 s proof) ──admit──► backend
/// alice req 2 (2 s proof)   ──admit──► backend   (keeps the 600 s proof)
///                     … 2 s pass …
/// alice req 1's db ──insert──► accepted
/// ```
#[test]
fn a_later_admission_never_shortens_a_local_first_account_s_admission() {
    let backend = authority();
    let (long_token, alice) = local_first_proof(7, "app");
    let (short_token, same_alice) = local_first_proof_expiring(7, "app", 2);
    assert_eq!(alice, same_alice);
    backend
        .admit_device_account_session(&long_token, "app", &alice)
        .unwrap();
    backend
        .admit_device_account_session(&short_token, "app", &alice)
        .unwrap();
    std::thread::sleep(std::time::Duration::from_secs(3));
    let as_alice = json!({ "author": alice.as_bytes() });
    let write = backend
        .insert("notes", &title("still alice"), &as_alice)
        .unwrap();
    assert!(write.rejected.is_none());
    assert_eq!(titles(&backend), ["still alice"]);
}

#[test]
fn a_message_larger_than_one_wire_frame_travels_in_parts() {
    use jazz::db::{FrameJoiner, Image, SyncCell, SyncMessage, encode_frames};
    let image = |n: u8| Image {
        written: None,
        floor: None,
        purged: false,
        table: "todos".into(),
        id: [n; 16],
        key: Vec::new(),
        at: jazz::db::Pos::at(1),
        deleted: false,
        content: true,
        cells: vec![("title".into(), SyncCell::Text(vec![b'x'; 300 * 1024]))],
    };
    let images: Vec<Image> = (0..20).map(image).collect();
    let frames = encode_frames(SyncMessage::Rows {
        images: images.clone(),
        tx_ids: Vec::new(),
        merges: Vec::new(),
        fates: Vec::new(),
    })
    .unwrap();
    assert!(frames.len() > 1);
    let limit = jazz::protocol_limits::MAX_WIRE_FRAME_BYTES;
    // Every frame is a part of the one encoding, marked as leading or
    // last; only the last yields the whole message.
    let last = frames.len() - 1;
    let mut joiner = FrameJoiner::default();
    for (i, frame) in frames.iter().enumerate() {
        assert!(frame.len() < limit);
        assert_eq!(frame[0], if i == last { 0xFE } else { 0xFF });
        match joiner.push(frame).unwrap() {
            None => assert!(i < last),
            Some(SyncMessage::Rows { images: joined, .. }) => {
                assert_eq!(i, last);
                assert_eq!(joined, images);
            }
            Some(other) => panic!("expected rows, got {other:?}"),
        }
    }
    // A message that fits stays one frame: its plain encoding.
    let small = SyncMessage::Rows {
        images: vec![image(1)],
        tx_ids: Vec::new(),
        merges: Vec::new(),
        fates: Vec::new(),
    };
    assert_eq!(
        encode_frames(small.clone()).unwrap(),
        [postcard::to_allocvec(&small).unwrap()]
    );
}

/// A browser tab over its worker: the worker is a replica whose own
/// identity the tab connects as.
fn tab_over(worker: &Binding, tab: Binding) -> (Binding, Link, Link) {
    jazz::db::block_on(tab.set_non_durable_client());
    tab.set_remote_link_hint("live").unwrap();
    let up = tab.connect_upstream();
    let down = worker
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    (tab, up, down)
}

#[test]
fn a_worker_refuses_a_tab_of_another_identity() {
    // A worker relays its tabs' writes as its own identity: serving
    // another user's tab would attribute that user's writes to it.
    let worker = open(0xb1);
    let other = open(0xb2);
    match block_on(worker.accept_subscriber(other.author(), Default::default())) {
        Err(HostError::Engine(error)) => {
            assert_eq!(error.code, ErrorCode::Protocol);
            assert_eq!(error.reason, Some(jazz::db::Reason::IdentityMismatch));
        }
        Err(other) => panic!("expected an identity mismatch, got {other:?}"),
        Ok(_) => panic!("the worker served a tab of another identity"),
    }
    assert_eq!(worker.db.open_subscribers(), 0);
    // Its own identity's tabs are served, and the authority serves anyone.
    let (_tab, _up, _down) = tab_over(&worker, open(0xb3));
    assert_eq!(worker.db.open_subscribers(), 1);
    assert!(
        authority()
            .accept_subscriber(other.author(), Default::default())
            .is_ok()
    );
}

#[test]
fn a_frame_is_one_message_and_a_split_message_ends_with_its_last_part() {
    use jazz::db::{FrameJoiner, SyncMessage, decode_message, encode_frames};
    let [frame] =
        <[Vec<u8>; 1]>::try_from(encode_frames(SyncMessage::Unsubscribe { id: 7 }).unwrap())
            .unwrap();
    assert!(matches!(
        decode_message(&frame),
        Ok(SyncMessage::Unsubscribe { id: 7 })
    ));
    // Postcard alone reads a valid prefix and ignores the rest.
    let trailing = [frame.as_slice(), &[0]].concat();
    assert!(postcard::from_bytes::<SyncMessage>(&trailing).is_ok());
    assert!(decode_message(&trailing).is_err());
    assert!(FrameJoiner::default().push(&trailing).is_err());
    // A message split in two joins from its parts.
    let (head, tail) = frame.split_at(1);
    let mut joiner = FrameJoiner::default();
    assert!(joiner.push(&[&[0xFF], head].concat()).unwrap().is_none());
    assert!(matches!(
        joiner.push(&[&[0xFE], tail].concat()),
        Ok(Some(SyncMessage::Unsubscribe { id: 7 }))
    ));
    // Parts followed by a whole message, or a last part with nothing
    // before it, are the peer's error.
    let mut joiner = FrameJoiner::default();
    assert!(joiner.push(&[&[0xFF], head].concat()).unwrap().is_none());
    assert!(joiner.push(&frame).is_err());
    assert!(
        FrameJoiner::default()
            .push(&[&[0xFE], tail].concat())
            .is_err()
    );
}

/// A frame no sync message decodes from.
const MALFORMED: [u8; 2] = [0xc8, 0x01];

#[test]
fn a_server_disconnects_a_client_whose_frame_does_not_decode() {
    let worker = open(0xe0);
    let (tab, up, down) = tab_over(&worker, open(0xe1));
    pump(&[(&up, &down)]);
    assert_eq!(worker.db.open_subscribers(), 1);
    down.receive([MALFORMED.to_vec()]);
    block_on(worker.tick()).unwrap();
    assert_eq!(worker.db.open_subscribers(), 0);
    // Nothing more reaches the tab over the closed session.
    worker.insert("notes", &title("after"), &none()).unwrap();
    block_on(worker.tick()).unwrap();
    assert!(down.take_outbound().is_empty());
    drop(tab);
}

#[test]
fn a_client_detaches_from_an_upstream_whose_frame_does_not_decode() {
    let worker = open(0xe2);
    let (tab, up, down) = tab_over(&worker, open(0xe3));
    pump(&[(&up, &down)]);
    // A frame with bytes after its message is as malformed as any.
    let [frame] = <[Vec<u8>; 1]>::try_from(
        jazz::db::encode_frames(jazz::db::SyncMessage::Unsubscribe { id: 1 }).unwrap(),
    )
    .unwrap();
    up.receive([[frame.as_slice(), &[0]].concat()]);
    block_on(tab.tick()).unwrap();
    // Detached, the tab's writes queue instead of going upstream.
    tab.insert("notes", &title("offline"), &none()).unwrap();
    block_on(tab.tick()).unwrap();
    assert!(up.take_outbound().is_empty());
    assert_eq!(titles(&tab), ["offline"]);
}

/// A tab's one-shot read that asks the server returns every row the server
/// holds, though its worker hears that the read is settled before it hears
/// the connection's new position (a slow socket delivers them apart). The
/// worker used to answer as of its old position, and the tab hid the rows it
/// had just been sent.
///
/// ```text
/// server ──rows, read settled──► worker ──rows, read settled──► tab reads
///        ──connection settled──► worker        (only now, too late for it)
/// ```
#[test]
fn a_tabs_one_shot_read_misses_no_row_when_messages_arrive_one_by_one() {
    for options in [
        json!({ "tier": "remote" }),
        json!({ "tier": "local-first", "first_load_remote_wait_ms": 60_000 }),
    ] {
        let server = authority();
        let worker = open(0xc0);
        worker.set_remote_link_hint("live").unwrap();
        let up = worker.connect_upstream();
        let down = server
            .accept_subscriber(worker.author(), Default::default())
            .unwrap();
        let (tab, tab_up, tab_down) = tab_over(&worker, open(0xc1));
        pump(&[(&up, &down), (&tab_up, &tab_down)]);

        let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
        for held in 1..=3 {
            server
                .insert("notes", &title(&format!("note {held}")), &none())
                .unwrap();
            let mut read = pin!(tab.all(query.clone(), &options, None, None, None).unwrap());
            let mut context = Context::from_waker(Waker::noop());
            // Polled once, the read asks.
            assert!(read.as_mut().poll(&mut context).is_pending());
            let mut answer = None;
            for _ in 0..50 {
                block_on(tab.tick()).unwrap();
                tab_down.receive(tab_up.take_outbound());
                block_on(worker.tick()).unwrap();
                down.receive(up.take_outbound());
                block_on(server.tick()).unwrap();
                // The worker serves the tab after each message, and the tab
                // reads as soon as it is answered.
                for frame in down.take_outbound() {
                    up.receive([frame]);
                    block_on(worker.tick()).unwrap();
                    tab_up.receive(tab_down.take_outbound());
                    block_on(tab.tick()).unwrap();
                    if answer.is_none()
                        && let Poll::Ready(rows) = read.as_mut().poll(&mut context)
                    {
                        answer = Some(rows.unwrap());
                    }
                }
                if answer.is_some() {
                    break;
                }
            }
            let rows = jazz::binding_codec::decode_rows(&answer.expect("the read answers"))
                .unwrap()
                .iter()
                .map(|batch| batch.rows.len())
                .sum::<usize>();
            assert_eq!(rows, held, "{options}");
        }
    }
}

/// The opening's rows of a fresh subscription on `binding`.
fn opening_rows(links: &[(&Link, &Link)], binding: &Binding) -> usize {
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let mut stream = binding.subscribe(&query, &none(), None, None).unwrap();
    let opening = binding_host::event_chunk(drive(links, binding.next_event(&mut stream))).unwrap();
    let EventChunk::Delta {
        delta, reset: true, ..
    } = opening
    else {
        panic!("expected an opening, got {opening:?}");
    };
    let (added, _) = jazz::binding_codec::decode_subscription_delta_rows(&delta).unwrap();
    added.iter().map(|batch| batch.rows.len()).sum()
}

#[test]
fn a_worker_serves_its_own_tabs_as_it_reads_itself() {
    // No permissions: a session would be denied everything, but the tabs
    // are the worker's own foregrounds, not sessions it must police.
    let bare = compile_schema(
        &SchemaBuilder::new()
            .table(TableSchemaBuilder::new("notes").column("title", ColumnType::Text))
            .build(),
    );
    let open = |node: u8| {
        let identity = identity(node);
        let db = block_on(Db::open(DbConfig::new(bare.clone(), identity))).unwrap();
        jazz::db::block_on(Binding::new(db, identity, false)).unwrap()
    };
    let worker = open(0xb0);
    let (tab, up, down) = tab_over(&worker, open(0xb1));
    let links = [(&up, &down)];
    tab.insert("notes", &title("local"), &none()).unwrap();
    assert_eq!(opening_rows(&links, &tab), 1);
    assert_eq!(titles(&worker), ["local"]);
}

#[test]
fn a_tab_reads_and_writes_through_its_worker_to_the_server() {
    let server = authority();
    let worker = open(0xc0);
    worker.set_remote_link_hint("live").unwrap();
    let up = worker.connect_upstream();
    let down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    let (tab, tab_up, tab_down) = tab_over(&worker, open(0xc1));
    let links = [(&up, &down), (&tab_up, &tab_down)];

    // A global wait resolves once the server, not the worker, has the row.
    let write = tab.insert("notes", &title("from tab"), &none()).unwrap();
    drive(&links, tab.wait_for(write.seq, "global").unwrap()).unwrap();
    assert_eq!(titles(&server), ["from tab"]);

    // A Remote read asks the server through the worker, so it sees a row
    // the worker does not hold yet.
    server
        .insert("notes", &title("from server"), &none())
        .unwrap();
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let read = tab
        .all(query, &json!({ "tier": "remote" }), None, None, None)
        .unwrap();
    let rows = jazz::binding_codec::decode_rows(&drive(&links, read).unwrap()).unwrap();
    assert_eq!(rows.iter().map(|batch| batch.rows.len()).sum::<usize>(), 2);
    assert_eq!(opening_rows(&links, &tab), 2);
}

/// The host as a browser runs it: a binding ticks only when it asks
/// (receiving frames asks), never on a timer.
fn drive_on_demand<T>(links: &[(&Link, &Link)], future: impl Future<Output = T>) -> T {
    let mut bindings: Vec<(&Binding, Rc<Cell<bool>>)> = Vec::new();
    for link in links.iter().flat_map(|(client, server)| [client, server]) {
        let binding = link.binding();
        if bindings
            .iter()
            .any(|(seen, _)| Rc::ptr_eq(&seen.db, &binding.db))
        {
            continue;
        }
        let asked = Rc::new(Cell::new(false));
        let flag = Rc::clone(&asked);
        *binding.hooks.schedule_tick.borrow_mut() = Some(Box::new(move || flag.set(true)));
        bindings.push((binding, asked));
    }
    let mut future = pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..50 {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        for (client, server) in links {
            // An empty delivery is no delivery.
            let up = client.take_outbound();
            if !up.is_empty() {
                server.receive(up);
            }
            let down = server.take_outbound();
            if !down.is_empty() {
                client.receive(down);
            }
        }
        for (binding, asked) in &bindings {
            if asked.replace(false) {
                block_on(binding.tick()).unwrap();
            }
        }
    }
    panic!("did not complete");
}

#[test]
fn a_tab_read_asks_for_the_tick_that_fetches_its_large_values() {
    // A reloaded tab holds nothing: its read gets the row from the worker
    // and then the value's chunks, which only a tick sends for. Nothing else
    // is in flight to tick it.
    let worker = open(0xd0);
    let large = "q".repeat(300 * 1024);
    worker.insert("notes", &title(&large), &none()).unwrap();
    let (tab, up, down) = tab_over(&worker, open(0xd1));
    let links = [(&up, &down)];
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let read = tab.all(query, &none(), None, None, None).unwrap();
    let rows = jazz::binding_codec::decode_rows(&drive_on_demand(&links, read).unwrap()).unwrap();
    assert_eq!(rows.iter().map(|batch| batch.rows.len()).sum::<usize>(), 1);
    assert_eq!(titles(&tab), [large]);
}

#[test]
fn a_tab_asks_for_the_tick_that_sends_the_next_read_of_its_serializable_transaction() {
    // The first read of a serializable transaction goes out with the tick its
    // call asks for. The next is asked once the first one's answer is
    // applied, inside that tick, after the tick's send: nothing else is in
    // flight to tick the tab, so it must ask for one itself.
    let server = authority();
    server.insert("notes", &title("one"), &none()).unwrap();
    server
        .insert(
            "comments",
            &comment(RowUuid(uuid::Uuid::from_bytes([7; 16])), "two"),
            &none(),
        )
        .unwrap();
    let worker = open(0xd4);
    worker.set_remote_link_hint("live").unwrap();
    let up = worker.connect_upstream();
    let down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    let (tab, tab_up, tab_down) = tab_over(&worker, open(0xd5));
    let links = [(&up, &down), (&tab_up, &tab_down)];
    let tx = &OpenTransactionId::new().to_string();
    tab.begin_transaction(tx, "serializable", None, None)
        .unwrap();
    let read = |table: &str| {
        let query = postcard::to_allocvec(&Query::from(table)).unwrap();
        tab.all(query, &none(), Some(tx), None, None).unwrap()
    };
    // Both asked now; the transaction runs them one after the other.
    let (notes, comments) = (read("notes"), read("comments"));
    let (notes, comments) = drive_on_demand(&links, futures::future::join(notes, comments));
    let count = |bytes: Vec<u8>| {
        jazz::binding_codec::decode_rows(&bytes)
            .unwrap()
            .iter()
            .map(|batch| batch.rows.len())
            .sum::<usize>()
    };
    assert_eq!(count(notes.unwrap()), 1);
    assert_eq!(count(comments.unwrap()), 1);
}

#[test]
fn a_tab_reads_a_large_value_its_worker_relays_from_the_server() {
    // The worker holds the row once the server answers, and fetches its
    // chunks before it serves the tab's read.
    let server = authority();
    let large = "r".repeat(300 * 1024);
    server.insert("notes", &title(&large), &none()).unwrap();
    let worker = open(0xd2);
    worker.set_remote_link_hint("live").unwrap();
    let up = worker.connect_upstream();
    let down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    let (tab, tab_up, tab_down) = tab_over(&worker, open(0xd3));
    let links = [(&up, &down), (&tab_up, &tab_down)];
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let read = tab
        .all(query, &json!({ "tier": "remote" }), None, None, None)
        .unwrap();
    let rows = jazz::binding_codec::decode_rows(&drive_on_demand(&links, read).unwrap()).unwrap();
    assert_eq!(rows.iter().map(|batch| batch.rows.len()).sum::<usize>(), 1);
    assert_eq!(titles(&tab), [large]);
}

#[test]
fn a_tab_subscription_opens_with_a_large_value_its_worker_relays_from_the_server() {
    // A fresh tab and worker: the opening delta carries the value once the
    // worker has its chunks.
    let server = authority();
    let large = "s".repeat(300 * 1024);
    server.insert("notes", &title(&large), &none()).unwrap();
    let worker = open(0xd4);
    worker.set_remote_link_hint("live").unwrap();
    let up = worker.connect_upstream();
    let down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    let (tab, tab_up, tab_down) = tab_over(&worker, open(0xd5));
    let links = [(&up, &down), (&tab_up, &tab_down)];
    let query = postcard::to_allocvec(&Query::from("notes").select(["title"])).unwrap();
    let mut stream = tab.subscribe(&query, &none(), None, None).unwrap();
    let mut seen = Vec::new();
    for _ in 0..4 {
        let event = binding_host::event_chunk(drive(&links, tab.next_event(&mut stream))).unwrap();
        if let EventChunk::Delta { delta, .. } = event {
            let (added, _) = jazz::binding_codec::decode_subscription_delta_rows(&delta).unwrap();
            seen.extend(
                added
                    .iter()
                    .flat_map(|batch| &batch.rows)
                    .map(|row| row.cells["title"].clone()),
            );
        }
        if !seen.is_empty() {
            break;
        }
    }
    assert_eq!(seen, [Value::String(large)]);
}

#[test]
fn a_tab_sees_another_workers_tab_write_live() {
    let server = authority();
    let connect = |node: u8| {
        let worker = open(node);
        worker.set_remote_link_hint("live").unwrap();
        let up = worker.connect_upstream();
        let down = server
            .accept_subscriber(worker.author(), Default::default())
            .unwrap();
        let (tab, tab_up, tab_down) = tab_over(&worker, open(node + 1));
        (worker, tab, up, down, tab_up, tab_down)
    };
    let (_worker_a, tab_a, a_up, a_down, a_tab_up, a_tab_down) = connect(0xd0);
    let (_worker_b, tab_b, b_up, b_down, b_tab_up, b_tab_down) = connect(0xd2);
    let links = [
        (&a_up, &a_down),
        (&a_tab_up, &a_tab_down),
        (&b_up, &b_down),
        (&b_tab_up, &b_tab_down),
    ];

    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let mut stream = tab_b.subscribe(&query, &none(), None, None).unwrap();
    let opening = binding_host::event_chunk(drive(&links, tab_b.next_event(&mut stream))).unwrap();
    assert!(matches!(opening, EventChunk::Delta { reset: true, .. }));

    tab_a.insert("notes", &title("from a"), &none()).unwrap();
    let delta = binding_host::event_chunk(drive(&links, tab_b.next_event(&mut stream))).unwrap();
    let EventChunk::Delta { delta, .. } = delta else {
        panic!("expected a delta, got {delta:?}");
    };
    let (added, _) = jazz::binding_codec::decode_subscription_delta_rows(&delta).unwrap();
    assert_eq!(
        added[0].rows[0].cells["title"],
        Value::String("from a".to_owned())
    );
    assert_eq!(titles(&server), ["from a"]);
}

#[test]
fn a_tabs_large_value_reaches_the_server_through_its_worker() {
    let server = authority();
    let worker = open(0xe0);
    worker.set_remote_link_hint("live").unwrap();
    let up = worker.connect_upstream();
    let down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    let (tab, tab_up, tab_down) = tab_over(&worker, open(0xe1));
    let links = [(&up, &down), (&tab_up, &tab_down)];

    // The worker pushes on the chunks the tab pushed it, ahead of the
    // commit that names them.
    let text = "x".repeat(300 * 1024);
    let write = tab.insert("notes", &title(&text), &none()).unwrap();
    drive(&links, tab.wait_for(write.seq, "global").unwrap()).unwrap();
    assert_eq!(titles(&server), [text]);
}

#[test]
fn a_tab_whose_write_the_server_refuses_reverts_to_the_servers_row() {
    // Notes may be inserted and read, never changed.
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(
                        jazz::tools::TablePolicies::new()
                            .with_select(jazz::tools::PolicyExpr::True)
                            .with_insert(jazz::tools::PolicyExpr::True),
                    ),
            )
            .build(),
    );
    let open = |node: u8| {
        let identity = identity(node);
        let db = block_on(Db::open(DbConfig::new(schema.clone(), identity))).unwrap();
        jazz::db::block_on(Binding::new(db, identity, false)).unwrap()
    };
    let server = {
        let identity = DbIdentity {
            node: NodeUuid::from_bytes([0xee; 16]),
            author: AuthorSubject::SYSTEM,
        };
        let db = block_on(Db::open_history_complete(DbConfig::new(
            schema.clone(),
            identity,
        )))
        .unwrap();
        jazz::db::block_on(Binding::new(db, identity, true)).unwrap()
    };
    let worker = open(0xf0);
    worker.set_remote_link_hint("live").unwrap();
    let up = worker.connect_upstream();
    let down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    let (tab, tab_up, tab_down) = tab_over(&worker, open(0xf1));
    let links = [(&up, &down), (&tab_up, &tab_down)];

    let write = tab.insert("notes", &title("kept"), &none()).unwrap();
    drive(&links, tab.wait_for(write.seq, "global").unwrap()).unwrap();
    let row = *write.row_id.0.as_bytes();

    let update = tab
        .update("notes", &row, &title("changed"), &none())
        .unwrap();
    assert!(drive(&links, tab.wait_for(update.seq, "global").unwrap()).is_err());
    pump(&links);
    assert_eq!(titles(&worker), ["kept"]);
    assert_eq!(titles(&tab), ["kept"]);

    let delete = tab.delete("notes", &row, &none()).unwrap();
    assert!(drive(&links, tab.wait_for(delete.seq, "global").unwrap()).is_err());
    pump(&links);
    assert_eq!(titles(&worker), ["kept"]);
    assert_eq!(titles(&tab), ["kept"]);
}

#[test]
fn a_refusal_for_a_closed_tabs_write_names_the_tabs_transaction() {
    // Notes may be inserted and read, never changed.
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(
                        jazz::tools::TablePolicies::new()
                            .with_select(jazz::tools::PolicyExpr::True)
                            .with_insert(jazz::tools::PolicyExpr::True),
                    ),
            )
            .build(),
    );
    let open = |node: u8| {
        let identity = identity(node);
        let db = block_on(Db::open(DbConfig::new(schema.clone(), identity))).unwrap();
        jazz::db::block_on(Binding::new(db, identity, false)).unwrap()
    };
    let server = {
        let identity = DbIdentity {
            node: NodeUuid::from_bytes([0xed; 16]),
            author: AuthorSubject::SYSTEM,
        };
        let db = block_on(Db::open_history_complete(DbConfig::new(
            schema.clone(),
            identity,
        )))
        .unwrap();
        jazz::db::block_on(Binding::new(db, identity, true)).unwrap()
    };
    let worker = open(0xe0);
    let refused = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let seen = std::rc::Rc::clone(&refused);
    *worker.hooks.rejected.borrow_mut() = Some(Box::new(move |tx_id, _, _, _| {
        seen.borrow_mut().push(*tx_id);
        true
    }));
    worker.set_remote_link_hint("live").unwrap();
    let mut up = worker.connect_upstream();
    let down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    let (tab, tab_up, mut tab_down) = tab_over(&worker, open(0xe1));
    let links = [(&up, &down), (&tab_up, &tab_down)];
    let write = tab.insert("notes", &title("kept"), &none()).unwrap();
    drive(&links, tab.wait_for(write.seq, "global").unwrap()).unwrap();
    let row = *write.row_id.0.as_bytes();

    // Changed offline through the worker by a tab that then goes away.
    up.close();
    let update = tab
        .update("notes", &row, &title("changed"), &none())
        .unwrap();
    pump(&[(&tab_up, &tab_down)]);
    assert_eq!(titles(&worker), ["changed"]);
    tab_down.close();

    // The worker uploads it once it is back, and the server refuses it.
    let up = worker.connect_upstream();
    let down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    pump(&[(&up, &down)]);
    assert_eq!(titles(&worker), ["kept"]);
    assert_eq!(*refused.borrow(), [update.tx_id]);
    // Neither the relay nor the authority keeps the tab's refused payload
    // (INV-TX-9): only the store that made a write retries it.
    assert!(worker.db.rejected_transactions().unwrap().is_empty());
    assert!(server.db.rejected_transactions().unwrap().is_empty());
}

/// A refusal no listener took stays in the retry store (INV-TX-9): the
/// store's payload is let go only once the refusal reached the
/// application, here when a listener arrives and asks for it again.
#[test]
fn a_refusal_nobody_heard_is_kept_until_a_listener_takes_it() {
    // Notes may be inserted and read, never changed.
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(
                        jazz::tools::TablePolicies::new()
                            .with_select(jazz::tools::PolicyExpr::True)
                            .with_insert(jazz::tools::PolicyExpr::True),
                    ),
            )
            .build(),
    );
    let server = {
        let identity = DbIdentity {
            node: NodeUuid::from_bytes([0xed; 16]),
            author: AuthorSubject::SYSTEM,
        };
        let db = block_on(Db::open_history_complete(DbConfig::new(
            schema.clone(),
            identity,
        )))
        .unwrap();
        jazz::db::block_on(Binding::new(db, identity, true)).unwrap()
    };
    let identity = identity(0xe2);
    let client = jazz::db::block_on(Binding::new(
        block_on(Db::open(DbConfig::new(schema, identity))).unwrap(),
        identity,
        false,
    ))
    .unwrap();
    let listening = std::rc::Rc::new(std::cell::Cell::new(false));
    let heard = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let (on, seen) = (std::rc::Rc::clone(&listening), std::rc::Rc::clone(&heard));
    *client.hooks.rejected.borrow_mut() = Some(Box::new(move |tx_id, _, _, _| {
        if on.get() {
            seen.borrow_mut().push(*tx_id);
        }
        on.get()
    }));
    client.set_remote_link_hint("live").unwrap();
    let up = client.connect_upstream();
    let down = server
        .accept_subscriber(client.author(), Default::default())
        .unwrap();
    let links = [(&up, &down)];
    let write = client.insert("notes", &title("kept"), &none()).unwrap();
    drive(&links, client.wait_for(write.seq, "global").unwrap()).unwrap();
    let row = *write.row_id.0.as_bytes();

    let update = client
        .update("notes", &row, &title("changed"), &none())
        .unwrap();
    pump(&links);
    assert!(heard.borrow().is_empty());
    assert_eq!(
        client
            .db
            .rejected_transactions()
            .unwrap()
            .iter()
            .map(|r| r.seq)
            .collect::<Vec<_>>(),
        [update.seq],
        "nobody heard it: the payload stays"
    );

    listening.set(true);
    client.redeliver_rejections();
    pump(&links);
    assert_eq!(*heard.borrow(), [update.tx_id]);
    assert!(client.db.rejected_transactions().unwrap().is_empty());
}

/// A refused upload's report names the rows the refused commit wrote and
/// says what the policy check said, both when it arrives and when it is
/// reported again from the retry store (from the stored payload).
///
/// ```text
/// client ──update notes/row──► server ──✗ no UPDATE policy
///    └── rejection hook: rows [notes/row], detail "UPDATE policy … in `notes`"
/// ```
#[test]
fn a_refusal_report_names_its_rows_and_its_policy_detail() {
    // Notes may be inserted and read, never changed.
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(
                        jazz::tools::TablePolicies::new()
                            .with_select(jazz::tools::PolicyExpr::True)
                            .with_insert(jazz::tools::PolicyExpr::True),
                    ),
            )
            .build(),
    );
    let server = {
        let identity = DbIdentity {
            node: NodeUuid::from_bytes([0xee; 16]),
            author: AuthorSubject::SYSTEM,
        };
        let db = block_on(Db::open_history_complete(DbConfig::new(
            schema.clone(),
            identity,
        )))
        .unwrap();
        jazz::db::block_on(Binding::new(db, identity, true)).unwrap()
    };
    let identity = identity(0xe3);
    let client = jazz::db::block_on(Binding::new(
        block_on(Db::open(DbConfig::new(schema, identity))).unwrap(),
        identity,
        false,
    ))
    .unwrap();
    type Heard = (Vec<(String, jazz::ids::RowUuid)>, Option<String>, bool);
    let listening = std::rc::Rc::new(std::cell::Cell::new(false));
    let heard = std::rc::Rc::new(std::cell::RefCell::new(Vec::<Heard>::new()));
    let (on, seen) = (std::rc::Rc::clone(&listening), std::rc::Rc::clone(&heard));
    *client.hooks.rejection.borrow_mut() = Some(Box::new(move |report| {
        seen.borrow_mut().push((
            report
                .rows
                .iter()
                .map(|row| (row.table.clone(), row.row))
                .collect(),
            jazz::binding_host::mutation_error_detail(report.error),
            report.handled,
        ));
        on.get()
    }));
    client.set_remote_link_hint("live").unwrap();
    let up = client.connect_upstream();
    let down = server
        .accept_subscriber(client.author(), Default::default())
        .unwrap();
    let links = [(&up, &down)];
    let write = client.insert("notes", &title("kept"), &none()).unwrap();
    drive(&links, client.wait_for(write.seq, "global").unwrap()).unwrap();
    let row = *write.row_id.0.as_bytes();

    client
        .update("notes", &row, &title("changed"), &none())
        .unwrap();
    pump(&links);
    listening.set(true);
    client.redeliver_rejections();
    pump(&links);

    let expected: Heard = (
        vec![("notes".to_owned(), write.row_id)],
        Some("UPDATE policy (USING) denied the target row in `notes`".to_owned()),
        false,
    );
    // Once as it arrived (nobody listened), once again from the retry store.
    assert_eq!(*heard.borrow(), [expected.clone(), expected]);
}

#[test]
fn a_tab_subscribed_while_its_worker_is_offline_hears_the_server_once_it_is_back() {
    let server = authority();
    server.insert("notes", &title("server's"), &none()).unwrap();
    let worker = open(0xac);
    let up = worker.connect_upstream();
    worker.set_remote_link_hint("failed").unwrap();
    let down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    let (tab, tab_up, tab_down) = tab_over(&worker, open(0xad));
    let tab_links = [(&tab_up, &tab_down)];

    // Served from the worker's store at once: it holds nothing yet.
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let mut stream = tab.subscribe(&query, &none(), None, None).unwrap();
    let opening =
        binding_host::event_chunk(drive(&tab_links, tab.next_event(&mut stream))).unwrap();
    let EventChunk::Delta { delta, .. } = opening else {
        panic!("expected an opening, got {opening:?}");
    };
    let (added, _) = jazz::binding_codec::decode_subscription_delta_rows(&delta).unwrap();
    assert_eq!(added.iter().map(|batch| batch.rows.len()).sum::<usize>(), 0);

    // The link comes back: the server's row reaches the tab.
    worker.set_remote_link_hint("live").unwrap();
    let links = [(&up, &down), (&tab_up, &tab_down)];
    let change = binding_host::event_chunk(drive(&links, tab.next_event(&mut stream))).unwrap();
    let EventChunk::Delta { delta, .. } = change else {
        panic!("expected a change, got {change:?}");
    };
    let (added, _) = jazz::binding_codec::decode_subscription_delta_rows(&delta).unwrap();
    assert_eq!(added.iter().map(|batch| batch.rows.len()).sum::<usize>(), 1);
}

#[test]
fn tabs_changing_one_row_at_once_converge_on_the_later_write_without_a_server() {
    // A worker with no server settles nothing: each tab's commit stays
    // pending, and pending versions order last-writer-wins by their
    // commits' clocks (the writer's node breaking a tie), so the worker
    // and both tabs show the same write until a server orders them.
    let worker = open(0xc0);
    worker.set_remote_link_hint("none").unwrap();
    let (a, a_up, a_down) = tab_over(&worker, open(0xc1));
    let (b, b_up, b_down) = tab_over(&worker, open(0xc2));
    a.set_remote_link_hint("none").unwrap();
    b.set_remote_link_hint("none").unwrap();
    let links = [(&a_up, &a_down), (&b_up, &b_down)];
    let write = a.insert("notes", &title("before"), &none()).unwrap();
    pump(&links);
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let mut streams = [&a, &b].map(|tab| tab.subscribe(&query, &none(), None, None).unwrap());
    for (tab, stream) in [&a, &b].into_iter().zip(&mut streams) {
        binding_host::event_chunk(drive(&links, tab.next_event(stream))).unwrap();
    }
    let row = *write.row_id.0.as_bytes();

    // b writes after a (or in the same millisecond, from the larger node).
    a.update("notes", &row, &title("from a"), &none()).unwrap();
    b.update("notes", &row, &title("from b"), &none()).unwrap();
    pump(&links);
    assert_eq!(titles(&worker), ["from b"]);
    assert_eq!(titles(&a), ["from b"]);
    assert_eq!(titles(&b), ["from b"]);
}

#[test]
fn a_tabs_local_reads_are_its_workers_store() {
    let server = authority();
    let worker = open(0xa8);
    worker.set_remote_link_hint("live").unwrap();
    let up = worker.connect_upstream();
    let down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    let (tab, tab_up, tab_down) = tab_over(&worker, open(0xa9));
    let links = [(&up, &down), (&tab_up, &tab_down)];
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let read = |tier: &str| {
        let read = tab
            .all(query.clone(), &json!({ "tier": tier }), None, None, None)
            .unwrap();
        let rows = jazz::binding_codec::decode_rows(&drive(&links, read).unwrap()).unwrap();
        rows.iter().map(|batch| batch.rows.len()).sum::<usize>()
    };

    // The worker's own row: a tab's local-only read is served there.
    worker.insert("notes", &title("worker's"), &none()).unwrap();
    assert_eq!(read("local-only"), 1);

    // A row only the server holds: a local-first read answers from the
    // worker's store at once and refreshes it, so the next one sees it.
    server.insert("notes", &title("server's"), &none()).unwrap();
    assert_eq!(read("local-only"), 1);
    read("local-first");
    pump(&links);
    assert_eq!(read("local-only"), 2);
}

#[test]
fn a_tab_reads_its_workers_store_when_the_worker_has_no_server() {
    let worker = open(0xaa);
    let tab_binding = open(0xab);
    let (tab, up, down) = tab_over(&worker, tab_binding);
    // The tab hears the worker's own path to the server: there is none.
    tab.set_remote_link_hint("none").unwrap();
    let links = [(&up, &down)];
    worker.insert("notes", &title("worker's"), &none()).unwrap();

    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    for tier in ["local-only", "local-first"] {
        let read = tab
            .all(query.clone(), &json!({ "tier": tier }), None, None, None)
            .unwrap();
        let rows = jazz::binding_codec::decode_rows(&drive(&links, read).unwrap()).unwrap();
        assert_eq!(
            rows.iter().map(|batch| batch.rows.len()).sum::<usize>(),
            1,
            "{tier}"
        );

        let mut stream = tab
            .subscribe(&query, &json!({ "tier": tier }), None, None)
            .unwrap();
        let opening =
            binding_host::event_chunk(drive(&links, tab.next_event(&mut stream))).unwrap();
        let EventChunk::Delta { delta, .. } = opening else {
            panic!("expected an opening, got {opening:?}");
        };
        let (added, _) = jazz::binding_codec::decode_subscription_delta_rows(&delta).unwrap();
        assert_eq!(
            added.iter().map(|batch| batch.rows.len()).sum::<usize>(),
            1,
            "{tier}"
        );
    }
}

/// `future` is still waiting after `links` moved every frame they could.
fn still_pending<F: Future + ?Sized>(links: &[(&Link, &Link)], future: std::pin::Pin<&mut F>) {
    let mut future = future;
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..20 {
        assert!(
            future.as_mut().poll(&mut context).is_pending(),
            "resolved without an authority's answer"
        );
        pump(links);
    }
}

fn rows_in(bytes: &[u8]) -> usize {
    let rows = jazz::binding_codec::decode_rows(bytes).unwrap();
    rows.iter().map(|batch| batch.rows.len()).sum()
}

fn delta_rows(chunk: EventChunk) -> usize {
    let EventChunk::Delta { delta, .. } = chunk else {
        panic!("expected a delta, got {chunk:?}");
    };
    let (added, _) = jazz::binding_codec::decode_subscription_delta_rows(&delta).unwrap();
    added.iter().map(|batch| batch.rows.len()).sum()
}

/// Only the authority confirms a remote result or makes a write `Global`
/// (INV-API-32): a worker with no server orders its tabs' writes, but
/// their strict remote reads and Global waits stay pending, while their
/// local-first reads answer from its store.
#[test]
fn a_tabs_remote_reads_and_global_waits_stay_pending_when_its_worker_has_no_server() {
    let worker = open(0xb0);
    worker.set_remote_link_hint("none").unwrap();
    let (tab, up, down) = tab_over(&worker, open(0xb1));
    tab.set_remote_link_hint("none").unwrap();
    let links = [(&up, &down)];
    worker.insert("notes", &title("worker's"), &none()).unwrap();
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let remote = json!({ "tier": "remote" });

    let mut read = tab.all(query.clone(), &remote, None, None, None).unwrap();
    still_pending(&links, read.as_mut());
    let mut stream = tab.subscribe(&query, &remote, None, None).unwrap();
    still_pending(&links, pin!(tab.next_event(&mut stream)));
    let write = tab.insert("notes", &title("tab's"), &none()).unwrap();
    let mut global = tab.wait_for_write(&write, "global", None).unwrap();
    still_pending(&links, global.as_mut());

    let local = tab
        .all(query, &json!({ "tier": "local-first" }), None, None, None)
        .unwrap();
    assert_eq!(rows_in(&drive(&links, local).unwrap()), 2);
}

/// A strict remote read waits while its path to the server is down, and
/// is answered by the server once it is back: a tab's through its worker,
/// and a client's of its own.
#[test]
fn a_remote_read_waits_for_the_server_while_offline() {
    let server = authority();
    server.insert("notes", &title("server's"), &none()).unwrap();
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let remote = json!({ "tier": "remote" });

    // A tab, its worker's link down.
    let worker = open(0xb2);
    let up = worker.connect_upstream();
    let down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    worker.set_remote_link_hint("failed").unwrap();
    let (tab, tab_up, tab_down) = tab_over(&worker, open(0xb3));
    let tab_links = [(&tab_up, &tab_down)];
    let mut read = tab.all(query.clone(), &remote, None, None, None).unwrap();
    still_pending(&tab_links, read.as_mut());
    let mut stream = tab.subscribe(&query, &remote, None, None).unwrap();
    {
        let opening = tab.next_event(&mut stream);
        still_pending(&tab_links, pin!(opening));
    }
    worker.set_remote_link_hint("live").unwrap();
    let links = [(&up, &down), (&tab_up, &tab_down)];
    assert_eq!(rows_in(&drive(&links, read).unwrap()), 1);
    let opening = binding_host::event_chunk(drive(&links, tab.next_event(&mut stream))).unwrap();
    assert_eq!(delta_rows(opening), 1);

    // A client of its own, its link down.
    let client = open(0xb4);
    let up = client.connect_upstream();
    let down = server
        .accept_subscriber(client.author(), Default::default())
        .unwrap();
    client.set_remote_link_hint("failed").unwrap();
    let mut read = client.all(query, &remote, None, None, None).unwrap();
    still_pending(&[], read.as_mut());
    client.set_remote_link_hint("live").unwrap();
    assert_eq!(rows_in(&drive(&[(&up, &down)], read).unwrap()), 1);
}

/// A tab's `firstLoadRemoteWaitMs` reaches its worker: while the server
/// has not answered, the opening waits that long, then shows the worker's
/// store.
#[test]
fn a_tabs_first_load_wait_reaches_its_worker() {
    let server = authority();
    let worker = open(0xb5);
    worker.set_remote_link_hint("live").unwrap();
    // Connected, but the server never answers: its frames are never carried.
    let _up = worker.connect_upstream();
    let _down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    worker.insert("notes", &title("worker's"), &none()).unwrap();
    let (tab, tab_up, tab_down) = tab_over(&worker, open(0xb6));
    let links = [(&tab_up, &tab_down)];
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let wait = json!({ "tier": "local-first", "first_load_remote_wait_ms": 300 });

    let mut stream = tab.subscribe(&query, &wait, None, None).unwrap();
    let mut read = tab.all(query, &wait, None, None, None).unwrap();
    {
        let opening = tab.next_event(&mut stream);
        let mut opening = pin!(opening);
        let mut context = Context::from_waker(Waker::noop());
        assert!(read.as_mut().poll(&mut context).is_pending());
        pump(&links);
        assert!(
            opening.as_mut().poll(&mut context).is_pending(),
            "the opening waits for the server first"
        );
        assert!(
            read.as_mut().poll(&mut context).is_pending(),
            "the read waits for the server first"
        );
        std::thread::sleep(std::time::Duration::from_millis(350));
        assert_eq!(
            delta_rows(binding_host::event_chunk(drive(&links, opening)).unwrap()),
            1
        );
    }
    assert_eq!(rows_in(&drive(&links, read).unwrap()), 1);
}

/// Whether a subscription event is ready now, without moving any frames.
fn event_ready(binding: &Binding, stream: &mut jazz::db::SubscriptionStream) -> bool {
    let mut context = Context::from_waker(Waker::noop());
    pin!(binding.next_event(stream))
        .poll(&mut context)
        .is_ready()
}

/// A strict remote subscription lists what the server lists, without
/// pending local versions (INV-API-32): a row written while the server
/// has not accepted it appears only once it has, and a settled row changed
/// meanwhile stays listed as it was settled. A local-first one shows both
/// at once.
#[test]
fn a_remote_subscription_never_lists_pending_local_versions() {
    let server = authority();
    let row = *server
        .insert("notes", &title("settled"), &none())
        .unwrap()
        .row_id
        .0
        .as_bytes();
    let client = open(0xb7);
    let up = client.connect_upstream();
    let down = server
        .accept_subscriber(client.author(), Default::default())
        .unwrap();
    let links = [(&up, &down)];
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let mut remote = client
        .subscribe(&query, &json!({ "tier": "remote" }), None, None)
        .unwrap();
    let opening = binding_host::event_chunk(drive(&links, client.next_event(&mut remote))).unwrap();
    assert_eq!(delta_rows(opening), 1);
    let mut local = client
        .subscribe(&query, &json!({ "tier": "local-first" }), None, None)
        .unwrap();
    drive(&links, client.next_event(&mut local));

    // Written while the server has not seen them: no frames move.
    client.insert("notes", &title("pending"), &none()).unwrap();
    client
        .update("notes", &row, &title("changed"), &none())
        .unwrap();
    block_on(client.db.tick()).unwrap();
    assert!(
        event_ready(&client, &mut local),
        "local-first shows pending writes"
    );
    assert!(
        !event_ready(&client, &mut remote),
        "a remote subscription listed a pending local version"
    );
    let read = client
        .all(
            query.clone(),
            &json!({ "tier": "local-only" }),
            None,
            None,
            None,
        )
        .unwrap();
    assert_eq!(rows_in(&drive(&links, read).unwrap()), 2);

    // The server accepts them: now they are listed.
    let change = binding_host::event_chunk(drive(&links, client.next_event(&mut remote))).unwrap();
    assert!(delta_rows(change) >= 1);
    let read = client
        .all(query, &json!({ "tier": "remote" }), None, None, None)
        .unwrap();
    assert_eq!(rows_in(&drive(&links, read).unwrap()), 2);
    assert_eq!(titles(&server), ["changed", "pending"]);
}

/// The React Native relay's shape: a non-durable foreground served by the
/// relay's own durable store, which syncs with the server; every binding's
/// host ticks only when asked, and is listening before anything opens.
fn device_chain_subscribes_to_a_large_value(file: Option<&std::path::Path>) {
    let server = authority();
    let large = "w".repeat(300 * 1024);
    server.insert("notes", &title(&large), &none()).unwrap();
    let node = 0xd8;
    let relay = match file {
        Some(path) => {
            let db = block_on(Db::open_at(
                DbConfig::new(schema(), identity(node)),
                path,
                jazz::db::FileOptions::default(),
            ))
            .unwrap();
            jazz::db::block_on(Binding::new(db, identity(node), false)).unwrap()
        }
        None => open(node),
    };
    let tab = open(0xd9);
    let flags: Vec<(&Binding, Rc<Cell<bool>>)> = [&relay, &tab, &server]
        .into_iter()
        .map(|binding| {
            let asked = Rc::new(Cell::new(false));
            let flag = Rc::clone(&asked);
            *binding.hooks.schedule_tick.borrow_mut() = Some(Box::new(move || flag.set(true)));
            (binding, asked)
        })
        .collect();
    relay.set_remote_link_hint("live").unwrap();
    let up = relay.connect_upstream();
    let down = server
        .accept_subscriber(relay.author(), Default::default())
        .unwrap();
    jazz::db::block_on(tab.set_non_durable_client());
    let tab_up = tab.connect_upstream();
    let tab_down = relay
        .accept_subscriber(relay.author(), Default::default())
        .unwrap();
    let links = [(&up, &down), (&tab_up, &tab_down)];
    let query = postcard::to_allocvec(&Query::from("notes").select(["title"])).unwrap();
    let mut stream = tab
        .subscribe(&query, &json!({ "tier": "local-first" }), None, None)
        .unwrap();
    for (binding, asked) in &flags {
        if asked.replace(false) {
            block_on(binding.tick()).unwrap();
        }
    }
    let mut seen = Vec::new();
    for _ in 0..6 {
        let event = binding_host::event_chunk(drive_on_demand(&links, tab.next_event(&mut stream)))
            .unwrap();
        if let EventChunk::Delta { delta, .. } = event {
            let (added, _) = jazz::binding_codec::decode_subscription_delta_rows(&delta).unwrap();
            seen.extend(
                added
                    .iter()
                    .flat_map(|batch| &batch.rows)
                    .map(|row| row.cells["title"].clone()),
            );
        }
        if !seen.is_empty() {
            break;
        }
    }
    assert_eq!(seen, [Value::String(large)]);
}

/// A foreground subscribed through an in-memory relay receives a row whose
/// large value the relay fetches from the server, when every host ticks
/// only when asked (#4829).
#[test]
fn a_foreground_over_a_memory_relay_subscribes_to_a_large_value_on_demand() {
    device_chain_subscribes_to_a_large_value(None);
}

/// The same through a SQLite file relay, as React Native's relay stores it.
#[test]
fn a_foreground_over_a_file_relay_subscribes_to_a_large_value_on_demand() {
    let dir = tempfile::tempdir().unwrap();
    device_chain_subscribes_to_a_large_value(Some(&dir.path().join("relay.sqlite")));
}

/// A tab's `local` wait still open when its worker refuses the write
/// fails with the refusal and claims it, so a listener the binding tells
/// later (on its next task, unless claimed by then) hears it once, from
/// the wait. The tab builds a second update on its first while the worker
/// already knows the server refused the first: the worker refuses the
/// second before storing it. The first, whose local wait resolved, stays
/// unclaimed for the listener.
#[test]
fn a_tabs_local_wait_the_worker_refuses_claims_the_refusal() {
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    // Notes may be inserted and read, never changed.
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(
                        jazz::tools::TablePolicies::new()
                            .with_select(jazz::tools::PolicyExpr::True)
                            .with_insert(jazz::tools::PolicyExpr::True),
                    ),
            )
            .build(),
    );
    let open = |node: u8| {
        let identity = identity(node);
        let db = block_on(Db::open(DbConfig::new(schema.clone(), identity))).unwrap();
        jazz::db::block_on(Binding::new(db, identity, false)).unwrap()
    };
    let server = {
        let identity = DbIdentity {
            node: NodeUuid::from_bytes([0xed; 16]),
            author: AuthorSubject::SYSTEM,
        };
        let db = block_on(Db::open_history_complete(DbConfig::new(
            schema.clone(),
            identity,
        )))
        .unwrap();
        jazz::db::block_on(Binding::new(db, identity, true)).unwrap()
    };
    let worker = open(0xe0);
    worker.set_remote_link_hint("live").unwrap();
    let up = worker.connect_upstream();
    let down = server
        .accept_subscriber(worker.author(), Default::default())
        .unwrap();
    let (tab, tab_up, tab_down) = tab_over(&worker, open(0xe1));
    let told = Rc::new(RefCell::new(Vec::new()));
    let heard = Rc::clone(&told);
    *tab.hooks.rejected.borrow_mut() = Some(Box::new(move |tx_id, _, _, claim| {
        heard
            .borrow_mut()
            .push((*tx_id, claim.map(|claim| claim.get())));
        true
    }));
    let server_link = [(&up, &down)];
    let tab_link = [(&tab_up, &tab_down)];
    let links = [(&up, &down), (&tab_up, &tab_down)];

    let write = tab.insert("notes", &title("kept"), &none()).unwrap();
    drive(&links, tab.wait_for(write.seq, "global").unwrap()).unwrap();
    let row = *write.row_id.0.as_bytes();

    // The first update reaches the worker: its local wait resolves.
    let first = tab.update("notes", &row, &title("first"), &none()).unwrap();
    let first_claim = Rc::new(Cell::new(false));
    tab.hooks.track(&first, &first_claim);
    let wait = tab
        .wait_for_write(&first, "local", Some(Rc::clone(&first_claim)))
        .unwrap();
    drive(&tab_link, wait).unwrap();
    // The second is built on it, its local wait open.
    let second = tab
        .update("notes", &row, &title("second"), &none())
        .unwrap();
    let second_claim = Rc::new(Cell::new(false));
    tab.hooks.track(&second, &second_claim);
    let mut wait = tab
        .wait_for_write(&second, "local", Some(Rc::clone(&second_claim)))
        .unwrap();
    // The server refuses the first; only the worker hears it.
    pump(&server_link);
    // The worker refuses the second, and tells the tab of both.
    let error = drive(&tab_link, wait.as_mut()).unwrap_err();
    pump(&links);

    assert!(
        format!("{error:?}").contains("built on a write"),
        "{error:?}"
    );
    assert!(
        second_claim.get(),
        "the wait that failed with the refusal claims it"
    );
    assert!(
        !first_claim.get(),
        "the refusal of the write whose wait resolved is the listener's"
    );
    let told = told.borrow();
    assert!(told.iter().any(|(id, _)| *id == first.tx_id), "{told:?}");
    assert_eq!(titles(&tab), ["kept"]);
}

/// Alice's bounded local-first read falls back while Bob stays silent. The
/// existing SDK polls pending reads between event-loop turns, so no unrelated
/// network progress or new scheduler hook is needed to finish this read.
#[test]
fn a_quiet_bounded_read_finishes_under_the_existing_polling_contract() {
    let server = authority();
    let client = open(0xd2);
    client.set_remote_link_hint("live").unwrap();
    let up = client.connect_upstream();
    let down = server
        .accept_subscriber(client.author(), Default::default())
        .unwrap();
    pump(&[(&up, &down)]);
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let mut read = client
        .all(
            query,
            &json!({"tier":"local-first", "first_load_remote_wait_ms":25}),
            None,
            None,
            None,
        )
        .unwrap();
    let mut context = Context::from_waker(Waker::noop());
    assert!(read.as_mut().poll(&mut context).is_pending());
    block_on(client.tick()).unwrap();
    let started = std::time::Instant::now();
    loop {
        if let Poll::Ready(result) = read.as_mut().poll(&mut context) {
            let rows = jazz::binding_codec::decode_rows(&result.unwrap()).unwrap();
            assert_eq!(rows.iter().map(|batch| batch.rows.len()).sum::<usize>(), 0);
            break;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "bounded read outlived its polling driver"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

/// Client bindings open stores without a chunk store, so a client tick never
/// runs chunk-store I/O, whose failures a later tick retries. No error a
/// client tick returns is retryable by design, and the JavaScript
/// runtime treats every one as terminal (`core_tick_failed`). A binding that adds a
/// chunk store must first give the host a way to tell those apart. The native
/// relay pins the same for its stores (`relay_configs_have_no_chunk_store`).
#[test]
fn binding_configs_have_no_chunk_store() {
    let identity = identity(1);
    let config = binding_host::OpenConfig {
        identity: binding_host::OpenIdentity {
            node: identity.node,
            author: identity.author,
        },
        row_id_seed: Some(7),
        history_complete: false,
        initial_sync_flush_every: None,
        migrations: None,
        system_node: None,
    };
    let db_config = binding_host::db_config(schema(), &config, identity);
    assert!(db_config.chunk_store.is_none());
    assert!(!db_config.host_chunk_io);
}

/// Bindings over a table branched by `branch_id`.
fn branched(node: u8, authority: bool) -> Binding {
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("todos")
                    .column("branch_id", ColumnType::Uuid)
                    .column("title", ColumnType::Text)
                    .branch_by("branch_id")
                    .policies(allow_all_policies()),
            )
            .build(),
    );
    let identity = if authority {
        DbIdentity {
            node: NodeUuid::from_bytes([0xee; 16]),
            author: AuthorSubject::SYSTEM,
        }
    } else {
        identity(node)
    };
    let config = DbConfig::new(schema, identity);
    let db = if authority {
        block_on(Db::open_history_complete(config))
    } else {
        block_on(Db::open(config))
    }
    .unwrap();
    jazz::db::block_on(Binding::new(db, identity, authority)).unwrap()
}

fn branch(byte: u8) -> jazz::protocol::BranchSelector {
    jazz::protocol::BranchSelector::new([(
        "branch_id",
        Value::Uuid(uuid::Uuid::from_bytes([byte; 16])),
    )])
}

/// On the host's links (postcard frames, as napi and wasm carry them),
/// Alice's serializable transaction reads her draft over main and inserts
/// into the draft; then she commits and waits for the server's verdict.
fn commit_a_draft_read(features: Option<jazz::wire::WireFeatures>) -> Result<(), jazz::db::Error> {
    let server = branched(0, true);
    let client = branched(0xa1, false);
    let upstream = client.connect_upstream();
    if let Some(features) = features {
        upstream.set_features(features);
    }
    let subscriber = server
        .accept_subscriber(client.author(), Default::default())
        .unwrap();
    let links = [(&upstream, &subscriber)];
    let put = |db: &Db, on: jazz::protocol::BranchSelector, title: &str| {
        block_on(db.insert(
            "todos",
            std::collections::BTreeMap::from([(
                "title".to_owned(),
                Value::String(title.to_owned()),
            )]),
            jazz::db::InsertOptions {
                target: jazz::db::ExactWriteTarget::Branch(on),
                ..Default::default()
            },
        ))
        .unwrap();
    };
    put(&server.db, branch(1), "Intro");
    // Another branch's row: a root read would list it, the draft's view not.
    put(&server.db, branch(3), "Elsewhere");
    let tx = OpenTransactionId::new();
    drive(&links, client.db.begin_serializable(tx)).unwrap();
    let view = ReadOpts::default().branch_view(
        branch(2),
        Some(jazz::protocol::BranchViewBase::current(branch(1))),
    );
    let query = postcard::to_allocvec(&Query::from("todos")).unwrap();
    let read = drive(
        &links,
        client
            .db
            .all_serialized_query(&query, view, Some(tx), None, None),
    )
    .unwrap();
    assert!(matches!(read, jazz::db::SerializedReadResult::Rows(rows) if rows.len() == 1));
    drive(
        &links,
        client.db.tx_ref(tx).insert(
            "todos",
            std::collections::BTreeMap::from([(
                "title".to_owned(),
                Value::String("Notes".to_owned()),
            )]),
            jazz::db::InsertOptions {
                target: jazz::db::ExactWriteTarget::Branch(branch(2)),
                ..Default::default()
            },
        ),
    )
    .unwrap();
    let receipt = drive(&links, client.db.commit_serializable_handle(tx))?;
    drive(
        &links,
        client
            .db
            .wait_for_transaction(receipt.0, jazz::tx::DurabilityTier::Global),
    )
    .map(drop)
}

/// The host hands an upstream link what its `Hello` negotiated
/// (`connectUpstreamWithSession` does): with the feature, a serializable
/// commit that read through a branch view crosses real frames and the
/// server validates it through the view (jazz#5806).
#[test]
fn a_link_given_its_features_commits_a_serializable_branch_read() {
    commit_a_draft_read(Some(jazz::wire::current_wire_features())).unwrap();
}

/// A link the host never told its features (`connectUpstream` without a
/// session) reports none: the commit is refused rather than sent to a
/// server that would check the read as a root read.
#[test]
fn a_link_without_features_refuses_a_serializable_branch_read() {
    let error = commit_a_draft_read(None).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("not supported yet by this server"),
        "{error}"
    );
}

/// A host-carried link whose host never reported its features
/// ([`Link::set_features`]) does not read as an upstream that predates the
/// encryption stage: after its `Welcome` the store still cannot tell
/// (`None`), so neither a client nor a relay acts as if told `accept`.
/// Once the host reports them, the store can tell either way.
#[test]
fn a_link_whose_host_never_reported_its_features_does_not_read_as_older() {
    let server = authority();
    let client = open(0xa1);
    let upstream = client.connect_upstream();
    let subscriber = server
        .accept_subscriber(client.author(), Default::default())
        .unwrap();
    pump(&[(&upstream, &subscriber)]);
    assert_eq!(client.db.upstream_sends_encryption_stage(), None);

    upstream.set_features(jazz::wire::FEATURE_NONE);
    assert_eq!(client.db.upstream_sends_encryption_stage(), Some(false));
    upstream.set_features(jazz::wire::current_wire_features());
    assert_eq!(client.db.upstream_sends_encryption_stage(), Some(true));
}

/// A backend connecting its server, with a subscription told to wait for it
/// and a host that ticks only when asked.
struct WaitingBackend {
    backend: Binding,
    stream: jazz::db::SubscriptionStream,
    /// Whether it asked for a tick now.
    asked: Rc<Cell<bool>>,
    /// The delays (ms) it asked for a later tick after.
    later: Rc<RefCell<Vec<u64>>>,
}

fn waiting_backend(node: u8) -> WaitingBackend {
    waiting(open(node))
}

fn waiting(backend: Binding) -> WaitingBackend {
    let asked = Rc::new(Cell::new(false));
    let later = Rc::new(RefCell::new(Vec::new()));
    let flag = Rc::clone(&asked);
    *backend.hooks.schedule_tick.borrow_mut() = Some(Box::new(move || flag.set(true)));
    let delays = Rc::clone(&later);
    *backend.hooks.schedule_tick_after.borrow_mut() =
        Some(Box::new(move |ms| delays.borrow_mut().push(ms)));
    backend.set_upstream_connecting(true);
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let wait = json!({ "tier": "local-first", "first_load_remote_wait_ms": 600_000 });
    let mut stream = backend.subscribe(&query, &wait, None, None).unwrap();
    while asked.replace(false) {
        block_on(backend.tick()).unwrap();
    }
    assert!(stream.try_next_event().is_none(), "the opening is withheld");
    WaitingBackend {
        backend,
        stream,
        asked,
        later,
    }
}

/// A subscription's held opening is released by a tick, so a host that says
/// its connection failed is asked for one: no other read is there to ask.
#[test]
fn a_failed_server_connection_asks_for_the_tick_that_opens_a_subscription() {
    let WaitingBackend {
        backend,
        mut stream,
        asked,
        ..
    } = waiting_backend(0xb1);
    backend.set_upstream_connecting(false);
    assert!(asked.replace(false), "the host is asked for a tick");
    block_on(backend.tick()).unwrap();
    assert!(stream.try_next_event().is_some(), "the opening is released");
}

/// With nothing else to tick it, the host is asked back when the attempt's
/// window ends, not when the read's own longer wait does.
#[test]
fn a_waiting_subscription_asks_for_a_tick_when_the_attempts_window_ends() {
    let waiting = waiting_backend(0xb2);
    let later = &waiting.later;
    let window = jazz::db::REMOTE_LINK_ATTEMPT_WINDOW.as_millis() as u64;
    let soonest = later.borrow().iter().copied().min();
    assert!(
        soonest.is_some_and(|ms| ms <= window),
        "asked back after {later:?} ms"
    );
}

/// A window that ended while a live link holds the wait asks for nothing:
/// the wait is no longer the attempt's, and asking again on every tick would
/// spin the host.
#[test]
fn an_attempts_ended_window_does_not_spin_the_host_of_a_live_link() {
    let WaitingBackend {
        backend,
        mut stream,
        asked,
        ..
    } = waiting_backend(0xb3);
    let _upstream = backend.connect_upstream();
    backend.set_upstream_connecting(true);
    std::thread::sleep(jazz::db::REMOTE_LINK_ATTEMPT_WINDOW + std::time::Duration::from_millis(50));
    for _ in 0..8 {
        asked.set(false);
        block_on(backend.tick()).unwrap();
        assert!(stream.try_next_event().is_none(), "the live link holds it");
    }
    assert!(!asked.get(), "still asking for ticks: it spins");
}

/// The same for a subscription made while the last link, about to be
/// replaced, is still attached: it asks for that tick itself, and doesn't
/// rely on the one the link's detach asks for.
#[test]
fn a_subscription_made_before_the_old_link_detaches_asks_for_that_tick_too() {
    let backend = open(0xb4);
    let _old = backend.connect_upstream();
    let waiting = waiting(backend);
    let window = jazz::db::REMOTE_LINK_ATTEMPT_WINDOW.as_millis() as u64;
    let soonest = waiting.later.borrow().iter().copied().min();
    assert!(
        soonest.is_some_and(|ms| ms <= window),
        "asked back after {:?} ms",
        waiting.later
    );
}

/// A subscription told to wait for the server on a live link opens on local
/// data once that link closes, on a host that ticks only when asked: the
/// close asks for the tick. While the link stands, the opening stays held.
#[test]
fn a_dropped_live_link_asks_for_the_tick_that_opens_a_subscription() {
    let client = open(0xb5);
    let mut upstream = client.connect_upstream();
    let asked = Rc::new(Cell::new(false));
    let flag = Rc::clone(&asked);
    *client.hooks.schedule_tick.borrow_mut() = Some(Box::new(move || flag.set(true)));
    let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
    let wait = json!({ "tier": "local-first", "first_load_remote_wait_ms": 600_000 });
    let mut stream = client.subscribe(&query, &wait, None, None).unwrap();
    for _ in 0..8 {
        asked.set(false);
        block_on(client.tick()).unwrap();
        assert!(stream.try_next_event().is_none(), "the live link holds it");
    }
    assert!(!asked.get(), "nothing else asks for a tick");

    assert!(upstream.close());
    assert!(asked.replace(false), "the host is asked for a tick");
    block_on(client.tick()).unwrap();
    assert!(stream.try_next_event().is_some(), "the opening is released");
    assert!(
        !upstream.close() && !asked.get(),
        "a closed link asks no more"
    );
}
