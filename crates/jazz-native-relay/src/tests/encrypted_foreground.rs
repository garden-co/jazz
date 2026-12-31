use super::*;
use crate::ForegroundDbCommandRequest as Request;
use crate::ForegroundDbCommandResponse as Response;
use crate::JazzNativeRelayStatus as Status;
use jazz::db::block_on;
use jazz::ids::RowUuid;
use jazz::tools::deployment::artifact::AppDefinition;
use jazz_e2ee_client::MemoryStore;
use jazz_e2ee_client::host::bridge::{Handler, serve};
use serde_json::json;
use std::rc::Rc;
use std::thread;
use std::time::{Duration, Instant};

const APP_ID: &str = "07070707-0707-4707-8707-070707070707";
const ALICE_ACCOUNT_ID: &str = "08080808-0808-4808-8808-080808080808";

/// Alice publishes her recovery root after her private store replies on a
/// later task. Only actual store and wire traffic drives the foreground.
///
/// Alice ──store reply──► foreground ──recovery root──► authority
///
/// The test blocks on the two events that move it: a store wake and frames
/// queued for the authority. It has no time budget, so a loaded machine only
/// makes it slower; a quiet minute means verification stalled.
#[test]
fn delayed_store_replies_wake_account_verification() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;

    enum Event {
        StoreRequest,
        Outbound,
    }

    struct Release<'a> {
        done: &'a AtomicBool,
        queued: &'a tokio::sync::Notify,
    }

    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.done.store(true, Ordering::Release);
            self.queued.notify_one();
        }
    }

    unsafe extern "C" fn wake(context: *mut c_void, _: u64, kind: u8, _: u64) {
        if kind == FOREGROUND_WAKE_IMMEDIATE {
            let sender = unsafe { &*context.cast::<mpsc::Sender<Event>>() };
            let _ = sender.send(Event::StoreRequest);
        }
    }

    let root = tempfile::tempdir().unwrap();
    let (app, schema) = encrypted_schema();
    let (author, request) = device_account_request([0x43; 32]);
    let store = delayed_store();
    let (events, wakes) = mpsc::channel::<Event>();
    let outbound = events.clone();
    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let foreground = open_account_foreground(
            &*lease,
            root.path().to_str().unwrap().as_bytes(),
            &serde_json::to_vec(&request).unwrap(),
            &schema,
        );
        let execute = |command| leased_execute(&*lease, foreground, command).unwrap();
        finish_store_open(&execute, &store);
        let events = Box::into_raw(Box::new(events));
        assert_eq!(
            jazz_native_relay_host_lease_set_foreground_wake_callback(
                lease,
                foreground,
                Some(wake),
                events.cast(),
            ),
            Status::Ok
        );
        let relay = foreground_relay(&*lease, foreground);
        let (pump, server) = connect_authority(&relay, &app, author, true);
        let query = server
            .db
            .prepare_query(&jazz::query::Query::from("__e2ee_recovery_roots"))
            .unwrap();
        let queued = relay.wire().unwrap().outbound_ready();
        let done = AtomicBool::new(false);
        let replies = thread::scope(|scope| {
            scope.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    block_on(queued.notified());
                    if outbound.send(Event::Outbound).is_err() {
                        break;
                    }
                }
            });
            // Release the helper on every exit, a panic included: the scope
            // joins it before the panic can leave the test.
            let _release = Release {
                done: &done,
                queued: &queued,
            };
            let mut replies = 0;
            loop {
                // Carry whatever the relay queued for the authority, and its
                // answers back, until the wire is quiet.
                while pump() {
                    relay.pump().unwrap();
                }
                if !block_on(server.db.all(&query, Default::default()))
                    .unwrap()
                    .is_empty()
                {
                    break;
                }
                match wakes.recv_timeout(Duration::from_secs(60)) {
                    Ok(Event::StoreRequest) => replies += answer_store(&execute, &store),
                    Ok(Event::Outbound) => {}
                    Err(_) => panic!(
                        "recovery registration stalled after {replies} delayed store replies"
                    ),
                }
            }
            replies
        });
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
        drop(Box::from_raw(events));
        assert!(replies > 0, "verification never got to the private store");
    }
}

/// Alice creates a project and locally settles its first encrypted note
/// while offline. Her private store answers the key work on later tasks. The
/// relay, which has no keys, holds the note until the project's key is
/// accepted, and then sends it.
#[test]
fn an_offline_foreground_settles_its_first_encrypted_write() {
    use jazz::records::{OwnedRecord, RecordDescriptor, ValueType};

    let root = tempfile::tempdir().unwrap();
    let (app, schema) = app_schema(MIXED_APP.as_bytes());
    let author = AuthorSubject::authenticated("https://issuer.example", "alice")
        .unwrap()
        .with_account(jazz::account_registry::AccountId(
            ALICE_ACCOUNT_ID.parse().unwrap(),
        ));
    let store = delayed_store();
    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let foreground = open_account_foreground(
            &*lease,
            root.path().to_str().unwrap().as_bytes(),
            &alice_request(),
            &schema,
        );
        let execute = |command| leased_execute(&*lease, foreground, command).unwrap();
        finish_store_open(&execute, &store);
        let relay = foreground_relay(&*lease, foreground);
        let (pump, server) = connect_authority(&relay, &app, author, true);
        assert_eq!(
            settle(&execute, execute(start_ready(10_000)), || {
                pump();
                answer_store(&execute, &store);
            }),
            Response::EncryptionResult {
                json: "\"active\"".to_owned()
            }
        );
        relay.set_remote_link_hint(RemoteLinkHint::Failed).unwrap();
        let run = |command| {
            settle(&execute, execute(command), || {
                answer_store(&execute, &store);
            })
        };
        let call = |op: &str, args: serde_json::Value| {
            run(Request::EncryptionCall {
                op: op.to_owned(),
                args_json: args.to_string(),
            })
        };
        assert_eq!(
            call("setOnline", json!({"online": false})),
            Response::EncryptionResult {
                json: "null".to_owned()
            }
        );

        let project = RowUuid::from_bytes([0x92; 16]);
        let Response::EncryptionResult { json } = call(
            "spaceRow",
            json!({"table": "projects", "id": project.0.to_string()}),
        ) else {
            panic!("Alice needs the space address for her member row");
        };
        let address: serde_json::Value = serde_json::from_str(&json).unwrap();
        let uuid = |field: &str| Value::Uuid(address[field].as_str().unwrap().parse().unwrap());
        let account = || Value::Uuid(ALICE_ACCOUNT_ID.parse().unwrap());
        let cells = |fields: &[(&str, ValueType)], values: &[Value]| {
            let descriptor = RecordDescriptor::new(fields.iter().cloned());
            let raw = descriptor.create(values).unwrap();
            jazz::binding_codec::encode_named_cells(&OwnedRecord::new(raw, descriptor)).unwrap()
        };
        let begin = || {
            let Response::TransactionOpened { transaction } = run(Request::BeginTransaction {
                kind: ForegroundTransactionKind::Mergeable,
            }) else {
                panic!("Alice opens a transaction");
            };
            transaction
        };
        let insert = |transaction, table: &str, row_id, cells| {
            run(Request::Insert {
                transaction,
                table: table.to_owned(),
                row_id,
                cells,
            })
        };
        let transaction = begin();
        let inserted = insert(
            transaction,
            "projects",
            Some(*project.as_bytes()),
            cells(
                &[("name", ValueType::String)],
                &[Value::String("offline".into())],
            ),
        );
        assert!(
            matches!(inserted, Response::Inserted { .. }),
            "{inserted:?}"
        );
        let member = insert(
            transaction,
            "__e2ee_members",
            None,
            cells(
                &[
                    ("scopeId", ValueType::Uuid),
                    ("identifier", ValueType::Uuid),
                    ("accountId", ValueType::Uuid),
                ],
                &[uuid("scopeId"), uuid("identifier"), account()],
            ),
        );
        assert!(matches!(member, Response::Inserted { .. }), "{member:?}");
        let committed = run(Request::CommitTransaction { transaction });
        assert!(
            matches!(committed, Response::TransactionCommitted { .. }),
            "{committed:?}"
        );
        let note = note_cells(NodeUuid(project.0), "first");
        let started = Instant::now();
        let started_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis();
        let mut retry = false;
        let tx_id = loop {
            let transaction = begin();
            let inserted = insert(transaction, "notes", None, note.clone());
            let result = if matches!(inserted, Response::Inserted { .. }) {
                run(Request::CommitTransaction { transaction })
            } else {
                run(Request::RollbackTransaction { transaction });
                inserted
            };
            match result {
                Response::TransactionCommitted { tx_id } => break tx_id,
                Response::KeyRefusal {
                    scope_id,
                    identifier,
                    ..
                } => {
                    let response = call(
                        "retryWrite",
                        json!({"scopeId": scope_id, "identifier": identifier, "startedAt": started_at, "repeated": retry}),
                    );
                    assert_eq!(
                        response,
                        Response::EncryptionResult {
                            json: "\"retry\"".to_owned()
                        }
                    );
                    retry = true;
                }
                other => panic!("the encrypted note must commit: {other:?}"),
            }
        };
        let settled = run(Request::WaitForTransaction {
            tx_id,
            tier: "local".to_owned(),
            observe_only: false,
        });
        assert_eq!(settled, Response::TransactionSettled { tx_id });
        assert!(started.elapsed() < Duration::from_secs(5));

        let step = || {
            relay.pump().unwrap();
            answer_store(&execute, &store);
        };
        let waiting = Instant::now();
        while relay.held_uploads() == 0 {
            step();
            assert!(waiting.elapsed() < Duration::from_secs(30), "none waits");
        }
        relay.set_remote_link_hint(RemoteLinkHint::Live).unwrap();
        call("setOnline", json!({"online": true}));
        // A server read shows the note, which goes up once its key may.
        let read = execute(Request::All {
            query: postcard::to_allocvec(&jazz::query::Query::from("notes")).unwrap(),
            options_json: r#"{"tier": "remote"}"#.to_owned(),
            transaction: None,
        });
        let read = settle(&execute, read, || {
            pump();
            step();
        });
        let Response::Rows { rows } = read else {
            panic!("the read answers: {read:?}");
        };
        let rows = jazz::binding_codec::decode_rows(&rows).unwrap();
        assert_eq!(rows.iter().map(|batch| batch.rows.len()).sum::<usize>(), 1);
        let notes = server
            .db
            .prepare_query(&jazz::query::Query::from("notes"))
            .unwrap();
        while block_on(server.db.all(&notes, Default::default()))
            .unwrap()
            .is_empty()
        {
            pump();
            step();
            assert!(waiting.elapsed() < Duration::from_secs(60), "never stored");
        }
        let roots = server
            .db
            .prepare_query(&jazz::query::Query::from("__e2ee_spaces"))
            .unwrap();
        let roots = block_on(server.db.all(&roots, Default::default())).unwrap();
        assert_eq!(roots.len(), 1);
        while relay.held_uploads() != 0 {
            pump();
            step();
            assert!(waiting.elapsed() < Duration::from_secs(60), "still waits");
        }
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
    }
}

/// Alice opens an encrypted app through the account-owned C ABI used by RN.
/// Its foreground cannot do database work until her private store has
/// answered. The foreground keeps the same node and reads its encryption
/// settings after setup. The persistent relay can start without these keys.
///
/// Alice ──admit──► keyless relay ──store requests/replies──► Alice ──open──► device
#[test]
fn a_leased_foreground_opens_with_the_apps_async_private_store() {
    let root = tempfile::tempdir().unwrap();
    let root_bytes = root.path().to_str().unwrap().as_bytes();
    let (app, schema) = encrypted_schema();
    let request = alice_request();
    let store = serve(Rc::new(MemoryStore::new()));

    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let foreground = open_account_foreground(&*lease, root_bytes, &request, &schema);
        let execute = |command| leased_execute(&*lease, foreground, command).unwrap();
        let before = execute(Request::NativeSessionMetadata);
        assert_eq!(
            execute(Request::EncryptionOpen),
            Response::EncryptionOpen { ready: false }
        );
        assert!(matches!(
            execute(Request::BeginTransaction {
                kind: ForegroundTransactionKind::Mergeable
            }),
            Response::OperationError { .. },
        ));
        finish_store_open(&execute, &store);
        assert_eq!(execute(Request::NativeSessionMetadata), before);
        let Response::EncryptionResult { json } = execute(Request::EncryptionCall {
            op: "spaces".to_owned(),
            args_json: "{}".to_owned(),
        }) else {
            panic!("the leased foreground must have a device runtime");
        };
        assert!(
            !serde_json::from_str::<serde_json::Value>(&json)
                .unwrap()
                .as_object()
                .unwrap()
                .is_empty()
        );
        for (op, args_json) in [
            ("state", "{}"),
            (
                "useSpace",
                r#"{"open":true,"table":"projects","id":"alice"}"#,
            ),
            ("setOnline", r#"{"online":true}"#),
        ] {
            assert!(
                matches!(
                    execute(Request::EncryptionCall {
                        op: op.to_owned(),
                        args_json: args_json.to_owned(),
                    }),
                    Response::EncryptionResult { .. },
                ),
                "{op} is handled by the encryption runtime"
            );
        }
        let relay = foreground_relay(&*lease, foreground);
        let sibling_lease = jazz_native_relay_host_retain(host, 2);
        let mut sibling_request: serde_json::Value = serde_json::from_slice(&request).unwrap();
        sibling_request["subject"] = json!("bob");
        sibling_request["account_id"] = json!("09090909-0909-0909-0909-090909090909");
        sibling_request["bearer"] = json!("bob-session");
        let sibling = open_account_foreground(
            &*sibling_lease,
            root_bytes,
            &serde_json::to_vec(&sibling_request).unwrap(),
            br#"{"tables":{}}"#,
        );
        let expired =
            readiness_while_sibling_holds_the_host(&*lease, foreground, &*sibling_lease, sibling);
        ready_expires_while_owner_is_busy(&relay, execute);
        readiness_reads_the_authority_again(&relay, execute, &app, &store);
        let Response::Pending { operation: retired } =
            leased_execute(&*sibling_lease, sibling, start_ready(2000)).unwrap()
        else {
            panic!("Bob's foreground should be live before invalidation");
        };
        assert_eq!(
            jazz_native_relay_host_lease_invalidate_foreground_runtime(sibling_lease),
            Status::Ok
        );
        for command in [
            start_ready(20),
            Request::Poll { operation: retired },
            Request::Cancel { operation: retired },
        ] {
            assert_eq!(
                leased_execute(&*sibling_lease, sibling, command),
                Err(Status::InvalidHandle)
            );
        }
        assert_eq!(execute(Request::NativeSessionMetadata), before);
        assert_eq!(execute(Request::Close), Response::Closed { closed: true });
        for command in [
            start_ready(20),
            Request::Poll { operation: expired },
            Request::Cancel { operation: expired },
        ] {
            assert_eq!(
                leased_execute(&*lease, foreground, command),
                Err(Status::InvalidHandle)
            );
        }
        jazz_native_relay_host_lease_free(sibling_lease);
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
    }
}

/// Alice's foreground can read state and finish subscription and network
/// notifications after its encryption runtime shuts down.
#[test]
fn foreground_state_and_notifications_after_encryption_shutdown() {
    let root = tempfile::tempdir().unwrap();
    let (_, schema) = encrypted_schema();
    let store = serve(Rc::new(MemoryStore::new()));
    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let foreground = open_account_foreground(
            &*lease,
            root.path().to_str().unwrap().as_bytes(),
            &alice_request(),
            &schema,
        );
        let execute = |command| leased_execute(&*lease, foreground, command).unwrap();
        finish_store_open(&execute, &store);
        let call = |op: &str, args: serde_json::Value| {
            settle(
                &execute,
                execute(Request::EncryptionCall {
                    op: op.to_owned(),
                    args_json: args.to_string(),
                }),
                || {
                    answer_store(&execute, &store);
                },
            )
        };
        let spaces = call("spaces", json!({}));
        let null = Response::EncryptionResult {
            json: "null".into(),
        };
        assert_eq!(call("shutdown", json!({})), null);
        assert!(
            matches!(call("deviceId", json!({})), Response::OperationError { reason } if reason.starts_with("closed"))
        );
        assert_eq!(call("spaces", json!({})), spaces);
        assert!(
            matches!(call("state", json!({})), Response::EncryptionResult { json } if serde_json::from_str::<serde_json::Value>(&json).unwrap()["readable"].is_boolean())
        );
        assert_eq!(
            call(
                "useSpace",
                json!({"open": false, "table": "projects", "id": "alice"})
            ),
            null
        );
        assert_eq!(call("setOnline", json!({"online": false})), null);
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
    }
}

/// Alice's relay admits her encrypted foreground. A peer attached to the
/// same relay without a device runtime receives the keyless write refusal.
#[test]
fn a_keyless_peer_refuses_an_encrypted_write() {
    use jazz::records::{OwnedRecord, RecordDescriptor, ValueType};

    let root = tempfile::tempdir().unwrap();
    let (_, schema) = encrypted_schema();
    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let foreground = open_account_foreground(
            &*lease,
            root.path().to_str().unwrap().as_bytes(),
            &alice_request(),
            &schema,
        );
        let relay = foreground_relay(&*lease, foreground);
        let author = AuthorSubject::authenticated("https://issuer.example", "alice")
            .unwrap()
            .with_account(jazz::account_registry::AccountId(
                ALICE_ACCOUNT_ID.parse().unwrap(),
            ));
        let peer = relay
            .attach_client(fresh_client_identity(author).unwrap(), BTreeMap::new())
            .unwrap();
        let Response::TransactionOpened { transaction } = peer
            .execute(Request::BeginTransaction {
                kind: ForegroundTransactionKind::Mergeable,
            })
            .unwrap()
        else {
            panic!("the keyless peer could not open a transaction")
        };
        let descriptor =
            RecordDescriptor::new([("name", ValueType::String), ("ownerId", ValueType::Uuid)]);
        let raw = descriptor
            .create(&[
                Value::String("plans".into()),
                Value::Uuid(ALICE_ACCOUNT_ID.parse().unwrap()),
            ])
            .unwrap();
        let response = peer
            .execute(Request::Insert {
                transaction,
                table: "projects".to_owned(),
                row_id: None,
                cells: jazz::binding_codec::encode_named_cells(&OwnedRecord::new(raw, descriptor))
                    .unwrap(),
            })
            .unwrap();
        let response = match response {
            Response::Inserted { .. } => peer
                .execute(Request::CommitTransaction { transaction })
                .unwrap(),
            other => other,
        };
        assert!(
            matches!(&response, Response::CodedOperationError { reason, .. }
            if reason.contains("holds no encryption keys") && reason.contains("projects.name")),
            "expected the keyless write refusal, got {response:?}"
        );
        peer.close().unwrap();
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
    }
}

/// Alice's laptop founds her account, but the authority refuses its recovery root.
/// Her fresh phone has the account secret, but each readiness deadline must
/// report awaiting approval once the phone has verified that the root is absent.
#[test]
fn a_leased_phone_preserves_missing_recovery_evidence_at_its_deadline() {
    let root = tempfile::tempdir().unwrap();
    let root_bytes = root.path().to_str().unwrap().as_bytes();
    let (app, schema) = encrypted_schema();
    let (author, request) = device_account_request([0x42; 32]);
    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let open = |request: &serde_json::Value| {
            open_account_foreground(
                &*lease,
                root_bytes,
                &serde_json::to_vec(request).unwrap(),
                &schema,
            )
        };
        let laptop = open(&request);
        let relay = foreground_relay(&*lease, laptop);
        let (pump, _) = connect_authority(&relay, &app, author, false);
        let ready = |foreground, store: &Handler, timeout| {
            let execute = |cmd| leased_execute(&*lease, foreground, cmd).unwrap();
            settle(&execute, execute(start_ready(timeout)), || {
                pump();
                answer_store(&execute, store);
            })
        };
        let open_store = |foreground| {
            let store = serve(Rc::new(MemoryStore::new()));
            finish_store_open(
                &|cmd| leased_execute(&*lease, foreground, cmd).unwrap(),
                &store,
            );
            store
        };
        let refused = ready(laptop, &open_store(laptop), 10_000);
        assert!(
            matches!(&refused, Response::OperationError { reason }
            if reason.contains("authorization_denied") && reason.contains("__e2ee_recovery_roots")),
            "the authority must refuse the founder's recovery registration: {refused:?}"
        );
        let phone = open(&request);
        let store = open_store(phone);
        let awaiting = Response::EncryptionResult {
            json: json!("awaiting-approval").to_string(),
        };
        let first_pass = Instant::now() + Duration::from_secs(60);
        loop {
            match ready(phone, &store, 2000) {
                Response::OperationError { reason }
                    if reason.starts_with("timeout:") && Instant::now() < first_pass =>
                {
                    continue;
                }
                result => {
                    assert_eq!(result, awaiting);
                    break;
                }
            }
        }
        for _ in 0..4 {
            let started = Instant::now();
            assert_eq!(ready(phone, &store, 1500), awaiting);
            assert!(
                started.elapsed() >= Duration::from_millis(1500),
                "the phone must wait for recovery until its deadline"
            );
        }
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
    }
}

/// Alice's device account opens its first encrypted foreground: the native
/// host hands her account secret to that foreground's runtime, which wipes
/// it once its recovery at start is done, and keeps no copy of its own for
/// the rest of the session (as `devices-and-recovery.mdx` says).
///
/// Alice ──admit (secret)──► host ──first foreground──► runtime
///                            │
///                            └── holds no secret afterwards
///
/// White-box: what the host holds is not observable through its C ABI, so
/// the test reads the session's owner, and puts the secret there itself
/// rather than minting a device account whose proof the admission checks.
#[test]
fn the_host_keeps_no_account_secret_once_a_foreground_attached() {
    let root = tempfile::tempdir().unwrap();
    let root_bytes = root.path().to_str().unwrap().as_bytes();
    let (_, schema) = encrypted_schema();
    let request = alice_request();

    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let admitted = admit_account(&*lease, root_bytes, &request, &schema);
        let capability = AdmissionCapability(admitted.as_slice().try_into().unwrap());
        let secret = || {
            (*host).lock().unwrap().account_session_owners[&capability]
                .device_account_secret
                .is_some()
        };
        (*host)
            .lock()
            .unwrap()
            .account_session_owners
            .get_mut(&capability)
            .unwrap()
            .device_account_secret =
            Some(jazz::identity::DeviceAccountSecret::from_bytes([0x42; 32]));
        assert!(secret());

        let foreground = open_admitted_foreground(&*lease, &admitted);
        assert!(!secret(), "the host must not keep the account secret");

        assert_eq!(
            leased_execute(&*lease, foreground, Request::Close).unwrap(),
            Response::Closed { closed: true }
        );
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
    }
}

/// An app with a plain table beside an encrypted one, as the deleted
/// direct-attach relay tests used.
const MIXED_APP: &str = r#"{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
    "tables": {
        "projects": { "columns": { "name": "string" } },
        "notes": {
            "columns": { "projectId": "uuid", "title": "string", "body": "bytes" },
            "relations": { "project": { "rel": "projects", "column": "projectId" } },
            "encryption": { "space": "projectId", "scope": "projects",
                "columns": { "body": "string" } }
        }
    } }"#;

/// Alice's encrypted foreground on a relay with no authority yet: her
/// device runtime has neither the catalogue identities nor a space key,
/// so a write to an encrypted column is refused before it reaches the
/// relay's store, and none of its plaintext is written to disk.
///
/// ```text
/// Alice (device runtime, no key) ──notes.body ✗──► keyless relay store
///                                                   └── holds no plaintext
/// ```
#[test]
fn a_device_write_to_an_encrypted_column_is_refused_without_a_key() {
    const PLAINTEXT: &str = "PLAINTEXT-NOBODY-MAY-STORE";
    let root = tempfile::tempdir().unwrap();
    let (_, schema) = app_schema(MIXED_APP.as_bytes());
    let store = serve(Rc::new(MemoryStore::new()));
    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let foreground = open_account_foreground(
            &*lease,
            root.path().to_str().unwrap().as_bytes(),
            &alice_request(),
            &schema,
        );
        let execute = |command| leased_execute(&*lease, foreground, command).unwrap();
        finish_store_open(&execute, &store);
        let refused = device_insert(
            &execute,
            &store,
            "notes",
            note_cells(NodeUuid::from_bytes([0x09; 16]), PLAINTEXT),
        );
        assert!(
            matches!(&refused, Response::OperationError { reason }
                | Response::CodedOperationError { reason, .. }
                if reason.contains("encrypted tables cannot be read or written")),
            "the device's hooks refuse the write until it has the keys: {refused:?}"
        );
        assert_eq!(execute(Request::Close), Response::Closed { closed: true });
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
    }
    assert!(
        !directory_contains(root.path(), PLAINTEXT.as_bytes()),
        "the refused plaintext reached the relay's files"
    );
}

/// Alice's encrypted foreground inserts a project, the space of her
/// encrypted notes, on a relay with no authority yet. Her device adds her
/// as the project's first member, which names the space table's catalogue
/// identity, so the insert is refused until the catalogue arrives, and
/// nothing is written.
///
/// ```text
/// Alice (device runtime, no catalogue) ──projects + creator member ✗──► relay
/// ```
#[test]
fn a_space_row_waits_for_the_catalogue_without_an_authority() {
    use jazz::records::{OwnedRecord, RecordDescriptor, ValueType};

    let root = tempfile::tempdir().unwrap();
    let (_, schema) = app_schema(MIXED_APP.as_bytes());
    let store = serve(Rc::new(MemoryStore::new()));
    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let foreground = open_account_foreground(
            &*lease,
            root.path().to_str().unwrap().as_bytes(),
            &alice_request(),
            &schema,
        );
        let execute = |command| leased_execute(&*lease, foreground, command).unwrap();
        finish_store_open(&execute, &store);
        let descriptor = RecordDescriptor::new([("name", ValueType::String)]);
        let raw = descriptor.create(&[Value::String("plans".into())]).unwrap();
        let refused = device_insert(
            &execute,
            &store,
            "projects",
            jazz::binding_codec::encode_named_cells(&OwnedRecord::new(raw, descriptor)).unwrap(),
        );
        assert!(
            matches!(&refused, Response::OperationError { reason }
                | Response::CodedOperationError { reason, .. }
                if reason.contains("has not received its authority's catalogue")),
            "the creator's member row needs the catalogue: {refused:?}"
        );
        for table in ["projects", jazz::schema::MEMBERS_TABLE] {
            assert_eq!(
                local_rows(&execute, &store, table),
                0,
                "the refused insert wrote nothing to {table}"
            );
        }
        assert_eq!(execute(Request::Close), Response::Closed { closed: true });
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
    }
}

/// Alice's encrypted foreground writes a row of a plain table. Her device
/// hooks let plain data through, and the relay serves it to a peer attached
/// without a device runtime, which holds no keys.
///
/// ```text
/// Alice (device runtime) ──projects (plain) ✓──► relay ──► keyless peer reads it
/// ```
#[test]
fn a_plain_row_relays_from_a_device_to_a_keyless_peer() {
    use jazz::records::{OwnedRecord, RecordDescriptor, ValueType};

    let root = tempfile::tempdir().unwrap();
    let (_, schema) = app_schema(MIXED_APP.as_bytes());
    // This relay has no authority and therefore no catalogue table identity:
    // without the opt-out, the space insert waits for it
    // (`a_space_row_waits_for_the_catalogue_without_an_authority`).
    let mut schema: serde_json::Value = serde_json::from_slice(&schema).unwrap();
    schema["addCreatorAsMember"] = json!(false);
    let schema = serde_json::to_vec(&schema).unwrap();
    let store = serve(Rc::new(MemoryStore::new()));
    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let foreground = open_account_foreground(
            &*lease,
            root.path().to_str().unwrap().as_bytes(),
            &alice_request(),
            &schema,
        );
        let execute = |command| leased_execute(&*lease, foreground, command).unwrap();
        finish_store_open(&execute, &store);
        let relay = foreground_relay(&*lease, foreground);
        let author = AuthorSubject::authenticated("https://issuer.example", "alice")
            .unwrap()
            .with_account(jazz::account_registry::AccountId(
                ALICE_ACCOUNT_ID.parse().unwrap(),
            ));
        let peer = relay
            .attach_client(fresh_client_identity(author).unwrap(), BTreeMap::new())
            .unwrap();

        let descriptor = RecordDescriptor::new([("name", ValueType::String)]);
        let raw = descriptor.create(&[Value::String("plans".into())]).unwrap();
        let committed = device_insert(
            &execute,
            &store,
            "projects",
            jazz::binding_codec::encode_named_cells(&OwnedRecord::new(raw, descriptor)).unwrap(),
        );
        assert!(
            matches!(committed, Response::TransactionCommitted { .. }),
            "a plain table works on a device: {committed:?}"
        );
        assert_eq!(
            plain_rows(&relay, &peer, "projects"),
            1,
            "the plain row relayed to the keyless peer"
        );
        peer.close().unwrap();
        assert_eq!(execute(Request::Close), Response::Closed { closed: true });
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
    }
}

/// Alice's laptop founds her device account and registers its recovery
/// root with the authority. Her fresh phone holds only the account secret:
/// it recovers the account from it and becomes active.
///
/// ```text
/// laptop ──found + recovery root──► authority
/// phone (secret only) ──recover──► authority ──► active
/// ```
#[test]
fn a_fresh_leased_phone_recovers_from_its_account_secret() {
    let root = tempfile::tempdir().unwrap();
    let root_bytes = root.path().to_str().unwrap().as_bytes();
    let (app, schema) = encrypted_schema();
    let (author, request) = device_account_request([0x42; 32]);
    let active = Response::EncryptionResult {
        json: json!("active").to_string(),
    };
    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let open = || {
            open_account_foreground(
                &*lease,
                root_bytes,
                &serde_json::to_vec(&request).unwrap(),
                &schema,
            )
        };
        let laptop = open();
        let relay = foreground_relay(&*lease, laptop);
        let (pump, _) = connect_authority(&relay, &app, author, true);
        let ready = |foreground| {
            let execute = |cmd| leased_execute(&*lease, foreground, cmd).unwrap();
            let store = serve(Rc::new(MemoryStore::new()));
            finish_store_open(&execute, &store);
            settle(&execute, execute(start_ready(10_000)), || {
                pump();
                answer_store(&execute, &store);
            })
        };
        assert_eq!(ready(laptop), active, "the laptop founds the account");
        assert_eq!(
            ready(open()),
            active,
            "the phone recovers the account from its secret"
        );
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
    }
}

/// A relay upstream the host carries has unknown features until the host
/// reports them: until the authority's stage arrives the relay tells its
/// foregrounds none, rather than `accept` at the authority's `Welcome`.
/// Once the hosts report what they negotiated, the stage arrives.
///
/// ```text
/// relay ──host-carried upstream, features unreported──► authority: no stage
/// host ──SetRelayFeatures──► relay ──► authority's stage
/// ```
#[test]
fn a_host_carried_upstream_tells_no_stage_until_the_host_reports_features() {
    let root = tempfile::tempdir().unwrap();
    let (app, schema) = encrypted_schema();
    let (author, request) = device_account_request([0x43; 32]);
    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let foreground = open_account_foreground(
            &*lease,
            root.path().to_str().unwrap().as_bytes(),
            &serde_json::to_vec(&request).unwrap(),
            &schema,
        );
        let relay = foreground_relay(&*lease, foreground);
        let (pump, _, report) = connect_authority_unreported(&relay, &app, author, true);
        let carry = || {
            for _ in 0..20 {
                relay.pump().unwrap();
                pump();
            }
            relay.pump().unwrap();
        };
        let stage = || relay.encryption_stage_heard();
        carry();
        // Welcomed, with the stage not here yet: the relay tells nothing,
        // where reading the link as one that predates the stage would tell
        // its foregrounds `accept`.
        assert_eq!(stage(), (None, false), "unreported features tell nothing");

        report();
        carry();
        assert_eq!(stage(), (Some(true), true), "the authority's stage arrives");
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
    }
}

/// A host that reports its upstream negotiated no features has the relay
/// tell its foregrounds `accept`, as a core that predates the stage means,
/// with no frame from the authority needed after the report.
///
/// ```text
/// relay ──host-carried upstream, features unreported──► authority: foreground holds no stage
/// host ──SetRelayFeatures(none)──► relay ──accept──► foreground
/// ```
#[test]
fn a_host_reporting_no_features_has_its_foregrounds_told_accept() {
    let root = tempfile::tempdir().unwrap();
    let (app, schema) = encrypted_schema();
    let (author, request) = device_account_request([0x44; 32]);
    unsafe {
        let host = jazz_native_relay_host_new();
        let lease = jazz_native_relay_host_retain(host, 1);
        let foreground = open_account_foreground(
            &*lease,
            root.path().to_str().unwrap().as_bytes(),
            &serde_json::to_vec(&request).unwrap(),
            &schema,
        );
        let execute = |command| leased_execute(&*lease, foreground, command).unwrap();
        finish_store_open(&execute, &serve(Rc::new(MemoryStore::new())));
        let relay = foreground_relay(&*lease, foreground);
        let (pump, _, _report) = connect_authority_unreported(&relay, &app, author, true);
        for _ in 0..20 {
            relay.pump().unwrap();
            pump();
        }
        relay.pump().unwrap();
        assert_eq!(relay.foreground_stages(), vec![None], "nothing told yet");

        relay
            .set_upstream_features(jazz::wire::FEATURE_NONE)
            .unwrap();
        for _ in 0..3 {
            relay.pump().unwrap();
        }
        assert_eq!(
            relay.foreground_stages(),
            vec![Some(jazz::db::EncryptionStage::Accept)],
            "the foreground is told accept"
        );
        jazz_native_relay_host_lease_free(lease);
        jazz_native_relay_host_free(host);
    }
}

/// A device account derived from `seed`: its author, and the admission
/// request that hands its secret to the host.
fn device_account_request(seed: [u8; 32]) -> (AuthorSubject, serde_json::Value) {
    use jazz::tools::identity::{
        DEVICE_ACCOUNT_ISSUER, derive_user_id, mint_jazz_self_signed_token,
    };
    let subject = derive_user_id(&seed).to_string();
    let account = jazz::account_registry::device_account_id(APP_ID.parse().unwrap(), &subject);
    let author = AuthorSubject::reserved(DEVICE_ACCOUNT_ISSUER, &subject)
        .unwrap()
        .with_account(account);
    let request = json!({
        "registry": format!("https://edge.example/apps/{APP_ID}/accounts"),
        "app_id": APP_ID, "env": "test", "account_id": account.0.to_string(),
        "issuer": DEVICE_ACCOUNT_ISSUER, "subject": subject,
        "jwt": mint_jazz_self_signed_token(&seed, DEVICE_ACCOUNT_ISSUER, APP_ID, 3600).unwrap(),
        "device_account_secret": jazz::identity::DeviceAccountSecret::from_bytes(seed).format().as_str(), "server_url": null,
    });
    (author, request)
}

fn note_cells(project: NodeUuid, body: &str) -> Vec<u8> {
    use jazz::records::{OwnedRecord, RecordDescriptor, ValueType};
    let descriptor = RecordDescriptor::new([
        ("projectId", ValueType::Uuid),
        ("title", ValueType::String),
        ("body", ValueType::String),
    ]);
    let raw = descriptor
        .create(&[
            Value::Uuid(project.0),
            Value::String("title".into()),
            Value::String(body.into()),
        ])
        .unwrap();
    jazz::binding_codec::encode_named_cells(&OwnedRecord::new(raw, descriptor)).unwrap()
}

/// Inserts `cells` into `table` through a foreground in its own transaction
/// and commits it, answering the device's store meanwhile: the first
/// refusal, or the commit's answer.
fn device_insert(
    execute: &impl Fn(Request) -> Response,
    store: &Handler,
    table: &str,
    cells: Vec<u8>,
) -> Response {
    let run = |command| {
        settle(execute, execute(command), || {
            answer_store(execute, store);
        })
    };
    let Response::TransactionOpened { transaction } = run(Request::BeginTransaction {
        kind: ForegroundTransactionKind::Mergeable,
    }) else {
        panic!("the device could not open a transaction");
    };
    match run(Request::Insert {
        transaction,
        table: table.to_owned(),
        row_id: None,
        cells,
    }) {
        Response::Inserted { .. } => run(Request::CommitTransaction { transaction }),
        refused => refused,
    }
}

/// How many rows of `table` the device's own store holds.
fn local_rows(execute: &impl Fn(Request) -> Response, store: &Handler, table: &str) -> usize {
    let all = Request::All {
        query: postcard::to_allocvec(&jazz::query::Query::from(table)).unwrap(),
        options_json: "{}".into(),
        transaction: None,
    };
    match settle(execute, execute(all), || {
        answer_store(execute, store);
    }) {
        Response::Rows { rows } => jazz::binding_codec::decode_rows(&rows)
            .unwrap()
            .iter()
            .map(|batch| batch.rows.len())
            .sum(),
        other => panic!("the device could not read {table}: {other:?}"),
    }
}

/// How many rows of `table` `peer` reads, polling while the relay serves
/// the read.
fn plain_rows(relay: &NativeRelay, peer: &NativeRelayClient, table: &str) -> usize {
    let all = || Request::All {
        query: postcard::to_allocvec(&jazz::query::Query::from(table)).unwrap(),
        options_json: "{}".into(),
        transaction: None,
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut response = peer.execute(all()).unwrap();
    loop {
        relay.pump().unwrap();
        if let Response::Rows { rows } = &response {
            let count = jazz::binding_codec::decode_rows(rows)
                .unwrap()
                .iter()
                .map(|batch| batch.rows.len())
                .sum::<usize>();
            if count > 0 {
                return count;
            }
        }
        assert!(
            Instant::now() < deadline,
            "no row of {table} reached the peer: {response:?}"
        );
        thread::sleep(Duration::from_millis(2));
        response = match response {
            Response::Pending { operation } => peer.execute(Request::Poll { operation }).unwrap(),
            _ => peer.execute(all()).unwrap(),
        };
    }
}

/// Whether any file under `directory` holds `needle`.
fn directory_contains(directory: &std::path::Path, needle: &[u8]) -> bool {
    std::fs::read_dir(directory).unwrap().any(|entry| {
        let path = entry.unwrap().path();
        if path.is_dir() {
            directory_contains(&path, needle)
        } else {
            std::fs::read(&path)
                .unwrap()
                .windows(needle.len())
                .any(|window| window == needle)
        }
    })
}

fn encrypted_schema() -> (AppDefinition, Vec<u8>) {
    app_schema(include_bytes!(
        "../../../jazz-codegen/tests/apps/encrypted/jazz.app.json"
    ))
}

/// `app_file` loaded, and its current schema as a foreground attaches it:
/// with its encryption bindings, and its plain tables open to every peer,
/// as the app's permissions would make them.
fn app_schema(app_file: &[u8]) -> (AppDefinition, Vec<u8>) {
    use jazz::tools::{PolicyExpr, TablePolicies};
    let app = jazz::tools::deployment::artifact::load_app(app_file).unwrap();
    let declared = app
        .encryption()
        .entries(&app.current_hash().to_string())
        .unwrap()
        .clone();
    let mut public = app.current_schema().clone();
    for (name, table) in public.iter_mut() {
        if !declared.contains_key(name.as_str()) && !name.as_str().starts_with("__") {
            let allow = PolicyExpr::True;
            table.policies = TablePolicies::new()
                .with_select(allow.clone())
                .with_insert(allow.clone())
                .with_update(Some(allow.clone()), allow.clone())
                .with_delete(allow);
        }
    }
    let mut schema = serde_json::to_value(&public).unwrap();
    let bindings = json!({
        "schema": {
            "current": app.current_hash(),
            "schemas": [{ "hash": app.current_hash(), "schema": schema }],
            "migrations": [],
            "encryption": app.encryption(),
        },
        "relations": {},
    });
    schema["encryptionBindings"] = json!(bindings.to_string());
    let schema = serde_json::to_vec(&schema).unwrap();
    (app, schema)
}

fn alice_request() -> Vec<u8> {
    serde_json::to_vec(&json!({
        "registry": format!("https://edge.example/apps/{APP_ID}/accounts"),
        "app_id": APP_ID,
        "env": "test",
        "account_id": ALICE_ACCOUNT_ID,
        "issuer": "https://issuer.example",
        "subject": "alice",
        "bearer": "alice-session",
        "server_url": null,
    }))
    .unwrap()
}

fn foreground_relay(lease: &JazzNativeRelayHostLease, foreground: u64) -> NativeRelay {
    let host = lease.lock_foreground(foreground).unwrap();
    host.relays[&host.foregrounds[&foreground].relay]
        .relay
        .clone()
}

fn answer_store(execute: &impl Fn(Request) -> Response, store: &Handler) -> usize {
    let Response::StoreRequests { requests } = execute(Request::TakeStoreRequests) else {
        panic!("the foreground must expose store requests");
    };
    let count = requests.len();
    for request in requests {
        let value: serde_json::Value = serde_json::from_str(&request).unwrap();
        let id = value["id"].as_str().unwrap().to_owned();
        let (ok, payload) = block_on(store(request));
        assert_eq!(
            execute(Request::ReplyStore { id, ok, payload }),
            Response::StoreReply { accepted: true }
        );
    }
    count
}

fn delayed_store() -> Handler {
    let store = serve(Rc::new(MemoryStore::new()));
    Rc::new(move |request| {
        let answer = store(request);
        let (send, task) = futures::channel::oneshot::channel();
        thread::spawn(move || {
            let _ = send.send(());
        });
        Box::pin(async move {
            task.await.unwrap();
            answer.await
        })
    })
}

fn finish_store_open(execute: &impl Fn(Request) -> Response, store: &Handler) {
    let mut answered = 0;
    for _ in 0..32 {
        answered += answer_store(execute, store);
        match execute(Request::EncryptionOpen) {
            Response::EncryptionOpen { ready: true } => {
                assert!(answered > 0, "the runtime used the device's private store");
                return;
            }
            Response::EncryptionOpen { ready: false } => {}
            error => panic!("cannot attach device: {error:?}"),
        }
    }
    panic!("the encrypted foreground did not open");
}

/// [`connect_authority_unreported`] with the hosts at both ends reporting
/// the features they negotiated, as hosts carrying a link do.
fn connect_authority(
    relay: &NativeRelay,
    app: &AppDefinition,
    author: AuthorSubject,
    allow_registration: bool,
) -> (impl Fn() -> bool, jazz::binding_host::Binding) {
    let (pump, server, report) =
        connect_authority_unreported(relay, app, author, allow_registration);
    report();
    (pump, server)
}

/// An authority for `app` that `relay`'s host-carried upstream reaches, a
/// pump that carries one round of frames both ways (true if the authority
/// answered), and a call that reports the features the hosts at both ends
/// negotiated. Until it is called neither end knows the other's: the
/// authority tells no stage, and the relay's upstream reads as unknown.
fn connect_authority_unreported(
    relay: &NativeRelay,
    app: &AppDefinition,
    author: AuthorSubject,
    allow_registration: bool,
) -> (impl Fn() -> bool, jazz::binding_host::Binding, impl Fn()) {
    use jazz::binding_host::Binding;
    use jazz::db::{Db, DbConfig};
    use jazz::tools::deployment::artifact::system_tables;

    let mut schema = app.current_schema().clone();
    let declarations = app.encryption();
    let current = app.current_hash().to_string();
    let tables = declarations.entries(&current).unwrap();
    for (table, policies) in
        system_tables::derive_e2ee_policies(&schema, tables, &declarations.settings).unwrap()
    {
        schema.get_mut(&table).unwrap().policies = policies;
    }
    use jazz::tools::public_schema::{OperationPolicy, PolicyExpr, TableName};
    // Anyone may read and write the app's own tables.
    for table in ["projects", "notes"] {
        if let Some(table) = schema.get_mut(&TableName::new(table)) {
            table.policies.select = OperationPolicy::using(PolicyExpr::True);
            table.policies.insert = OperationPolicy::with_check(PolicyExpr::True);
            table.policies.update = OperationPolicy::using(PolicyExpr::True);
        }
    }
    if !allow_registration {
        schema
            .get_mut(&TableName::new(system_tables::RECOVERY_ROOTS))
            .unwrap()
            .policies
            .insert = OperationPolicy::with_check(PolicyExpr::False);
    }
    let root = DbIdentity {
        node: NodeUuid::from_bytes([0x42; 16]),
        author: AuthorSubject::SYSTEM,
    };
    let db = block_on(Db::open_history_complete(DbConfig::new(
        JazzSchema::new(&schema).unwrap(),
        root,
    )))
    .unwrap();
    jazz::db::block_on(db.set_authority()).unwrap();
    let server = block_on(Binding::new(db, root, true)).unwrap();
    let link = Rc::new(block_on(server.accept_subscriber(author, Default::default())).unwrap());
    let wire = relay.wire().unwrap();
    let (reported, reporting) = (link.clone(), relay.clone());
    let report = move || {
        reported.set_features(jazz::wire::current_wire_features());
        reporting
            .set_upstream_features(jazz::wire::current_wire_features())
            .unwrap();
    };
    relay.set_remote_link_hint(RemoteLinkHint::Live).unwrap();
    let authority = server.clone();
    (
        move || {
            link.receive(wire.take_outbound_encoded().unwrap());
            block_on(server.tick()).unwrap();
            let frames = link.take_outbound();
            let received = !frames.is_empty();
            for frame in frames {
                wire.push_inbound_encoded(&frame).unwrap();
            }
            received
        },
        authority,
        report,
    )
}

fn open_account_foreground(
    lease: &JazzNativeRelayHostLease,
    root: &[u8],
    request: &[u8],
    schema: &[u8],
) -> u64 {
    let admitted = admit_account(lease, root, request, schema);
    open_admitted_foreground(lease, &admitted)
}

/// Begins the account session and attaches its schema: the admitted
/// scope's capability.
fn admit_account(
    lease: &JazzNativeRelayHostLease,
    root: &[u8],
    request: &[u8],
    schema: &[u8],
) -> Vec<u8> {
    let lease = std::ptr::from_ref(lease).cast_mut();
    let mut out = JazzNativeRelayBytes::EMPTY;
    unsafe {
        assert_eq!(
            jazz_native_relay_host_lease_begin_account_session_json(
                lease,
                request.as_ptr(),
                request.len(),
                root.as_ptr(),
                root.len(),
                &mut out,
            ),
            Status::Ok
        );
        let pending = std::slice::from_raw_parts(out.data, out.len).to_vec();
        jazz_native_relay_bytes_free(&mut out);
        assert_eq!(
            jazz_native_relay_host_lease_attach_account_schema_json(
                lease,
                pending.as_ptr(),
                pending.len(),
                schema.as_ptr(),
                schema.len(),
                &mut out,
            ),
            Status::Ok
        );
        let admitted = std::slice::from_raw_parts(out.data, out.len).to_vec();
        jazz_native_relay_bytes_free(&mut out);
        admitted
    }
}

fn open_admitted_foreground(lease: &JazzNativeRelayHostLease, admitted: &[u8]) -> u64 {
    let lease = std::ptr::from_ref(lease).cast_mut();
    unsafe {
        let mut foreground = 0;
        assert_eq!(
            jazz_native_relay_host_lease_open_attached_foreground(
                lease,
                admitted.as_ptr(),
                admitted.len(),
                &mut foreground,
            ),
            Status::Ok
        );
        foreground
    }
}

fn leased_execute(
    lease: &JazzNativeRelayHostLease,
    foreground: u64,
    command: Request,
) -> Result<Response, Status> {
    let encoded = postcard::to_allocvec(&command).unwrap();
    let mut answer = JazzNativeRelayBytes::EMPTY;
    unsafe {
        let status = jazz_native_relay_host_lease_execute_foreground(
            std::ptr::from_ref(lease).cast_mut(),
            foreground,
            encoded.as_ptr(),
            encoded.len(),
            &mut answer,
        );
        if status != Status::Ok {
            return Err(status);
        }
        let result =
            postcard::from_bytes(std::slice::from_raw_parts(answer.data, answer.len)).unwrap();
        jazz_native_relay_bytes_free(&mut answer);
        Ok(result)
    }
}

fn start_ready(timeout: u64) -> Request {
    Request::EncryptionCall {
        op: "ready".to_owned(),
        args_json: json!({ "timeoutMs": timeout }).to_string(),
    }
}

/// Bob holds the shared lifecycle lock at the same boundary as a blocked
/// SQLite open. Alice's existing and new receipts must still reach their
/// deadline, and Bob cannot use or cancel them with his own lease.
fn readiness_while_sibling_holds_the_host(
    alice: &JazzNativeRelayHostLease,
    foreground: u64,
    bob: &JazzNativeRelayHostLease,
    sibling: u64,
) -> u64 {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    let Response::Pending {
        operation: existing,
    } = leased_execute(alice, foreground, start_ready(20)).unwrap()
    else {
        panic!("Alice's readiness must yield its receipt before host contention");
    };
    let (entered, busy) = mpsc::channel();
    let (release, blocked) = mpsc::channel();
    let new = thread::scope(|scope| {
        let hold = scope.spawn(move || {
            let _host = bob.lock_foreground(sibling).unwrap();
            entered.send(()).unwrap();
            blocked.recv_timeout(Duration::from_secs(2)).is_ok()
        });
        busy.recv_timeout(Duration::from_secs(2)).unwrap();
        let started = leased_execute(alice, foreground, start_ready(20));
        let new = match started {
            Ok(Response::Pending { operation }) => operation,
            error => panic!("the sibling delayed Alice's readiness submission: {error:?}"),
        };
        thread::sleep(Duration::from_millis(30));
        for operation in [existing, new] {
            assert!(
                matches!(leased_execute(alice, foreground, Request::Poll { operation }),
                Ok(Response::OperationError { reason }) if reason.starts_with("timeout:"))
            );
            assert_eq!(
                leased_execute(alice, foreground, Request::Cancel { operation }),
                Ok(Response::Cancelled { cancelled: false })
            );
        }
        for command in [
            start_ready(20),
            Request::Poll { operation: new },
            Request::Cancel { operation: new },
        ] {
            assert_eq!(
                leased_execute(bob, foreground, command),
                Err(Status::InvalidHandle)
            );
        }
        let _ = release.send(());
        assert!(
            hold.join().unwrap(),
            "readiness waited for the sibling's host lock"
        );
        new
    });
    let mut plain = leased_execute(bob, sibling, start_ready(2000)).unwrap();
    while let Response::Pending { operation } = plain {
        thread::sleep(Duration::from_millis(2));
        plain = leased_execute(bob, sibling, Request::Poll { operation }).unwrap();
    }
    assert_eq!(
        plain,
        Response::OperationError {
            reason: "the app does not declare encryption".to_owned()
        }
    );
    new
}

fn settle(
    execute: &impl Fn(Request) -> Response,
    mut response: Response,
    pump: impl Fn(),
) -> Response {
    let deadline = Instant::now() + Duration::from_secs(15);
    while let Response::Pending { operation } = response {
        assert!(
            Instant::now() < deadline,
            "the foreground operation did not finish"
        );
        pump();
        thread::sleep(Duration::from_millis(2));
        response = execute(Request::Poll { operation });
    }
    response
}

/// After Alice changes her account by registering a recovery root, her next
/// ready cannot succeed on the previous verification while authority frames
/// are held. Once frames flow, the current account is active again.
fn readiness_reads_the_authority_again(
    relay: &NativeRelay,
    execute: impl Fn(Request) -> Response,
    app: &jazz::tools::deployment::artifact::AppDefinition,
    store: &jazz_e2ee_client::host::bridge::Handler,
) {
    let author = AuthorSubject::authenticated("https://issuer.example", "alice")
        .unwrap()
        .with_account(jazz::account_registry::AccountId(
            ALICE_ACCOUNT_ID.parse().unwrap(),
        ));
    let (pump, _) = connect_authority(relay, app, author, true);
    let call = |op: &str, args: serde_json::Value, carry: bool| {
        settle(
            &execute,
            execute(Request::EncryptionCall {
                op: op.to_owned(),
                args_json: args.to_string(),
            }),
            || {
                if carry {
                    pump();
                    answer_store(&execute, store);
                }
            },
        )
    };
    let active = Response::EncryptionResult {
        json: "\"active\"".to_owned(),
    };
    assert_eq!(call("ready", json!({ "timeoutMs": 10_000 }), true), active);
    assert!(matches!(call("resetAccount", json!({}), true),
        Response::OperationError { reason } if reason.contains("account-reset-not-allowed")));
    assert_eq!(
        call(
            "recoveryRegister",
            json!({ "secret": "42".repeat(32) }),
            true
        ),
        Response::EncryptionResult {
            json: "null".to_owned()
        }
    );
    assert!(
        matches!(
            call("ready", json!({ "timeoutMs": 150 }), false),
            Response::OperationError { .. }
        ),
        "readiness returned stale account status without contacting the authority again"
    );
    assert_eq!(call("ready", json!({ "timeoutMs": 10_000 }), true), active);
}

/// Alice's readiness start and Poll return while her relay owner's previous
/// command is still running. Once readiness expires, its handle is gone.
fn ready_expires_while_owner_is_busy(relay: &NativeRelay, execute: impl Fn(Request) -> Response) {
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    let (entered, owner_busy) = mpsc::channel();
    let (release, blocked) = mpsc::channel();
    thread::scope(|scope| {
        let hold = scope.spawn(move || {
            relay.run(move |_| {
                entered.send(()).unwrap();
                let _ = blocked.recv_timeout(Duration::from_secs(2));
                Ok(())
            })
        });
        owner_busy.recv_timeout(Duration::from_secs(2)).unwrap();
        let start = Instant::now();
        let Response::Pending { operation } = execute(Request::EncryptionCall {
            op: "ready".to_owned(),
            args_json: r#"{"timeoutMs":20}"#.to_owned(),
        }) else {
            panic!("readiness must be admitted without waiting on the owner");
        };
        thread::sleep(Duration::from_millis(30));
        let response = execute(Request::Poll { operation });
        let elapsed = start.elapsed();
        let cancelled = execute(Request::Cancel { operation });
        let _ = release.send(());
        hold.join().unwrap().unwrap();
        assert!(
            elapsed < Duration::from_secs(1),
            "Poll waited for the owner"
        );
        assert!(
            matches!(response, Response::OperationError { reason } if reason.starts_with("timeout:") && reason.contains("relay owner"))
        );
        assert_eq!(cancelled, Response::Cancelled { cancelled: false });
    });
}

/// The private ABI 7 commands and responses append to the existing postcard
/// encoding. The JavaScript wrapper copies these exact discriminants and fields.
#[test]
fn encrypted_foreground_postcard_bytes() {
    assert_eq!(
        postcard::to_allocvec(&Request::EncryptionOpen).unwrap(),
        [42]
    );
    assert_eq!(
        postcard::to_allocvec(&Request::TakeStoreRequests).unwrap(),
        [43]
    );
    assert_eq!(
        postcard::to_allocvec(&Request::ReplyStore {
            id: "2".to_owned(),
            ok: true,
            payload: "null".to_owned()
        })
        .unwrap(),
        b"\x2c\x012\x01\x04null"
    );
    assert_eq!(
        postcard::to_allocvec(&Request::EncryptionCall {
            op: "state".to_owned(),
            args_json: "{}".to_owned()
        })
        .unwrap(),
        b"\x2d\x05state\x02{}"
    );
    assert_eq!(
        postcard::to_allocvec(&Request::TakeEncryptionReports).unwrap(),
        [46]
    );
    assert_eq!(
        postcard::to_allocvec(&Response::EncryptionOpen { ready: false }).unwrap(),
        [33, 0]
    );
    assert_eq!(
        postcard::to_allocvec(&Response::StoreRequests {
            requests: vec!["one".to_owned(), "two".to_owned()]
        })
        .unwrap(),
        b"\x22\x02\x03one\x03two"
    );
    assert_eq!(
        postcard::to_allocvec(&Response::StoreReply { accepted: true }).unwrap(),
        [35, 1]
    );
    assert_eq!(
        postcard::to_allocvec(&Response::EncryptionResult {
            json: "null".to_owned()
        })
        .unwrap(),
        b"\x24\x04null"
    );
    assert_eq!(
        postcard::to_allocvec(&Response::EncryptionReports { reports: vec![] }).unwrap(),
        [37, 0]
    );
    assert_eq!(
        postcard::to_allocvec(&Response::KeyRefusal {
            code: "not_observed".into(),
            reason_name: "key-pending".into(),
            reason: "waiting".into(),
            scope_id: "a".into(),
            identifier: "b".into()
        })
        .unwrap(),
        b"\x27\x0cnot_observed\x0bkey-pending\x07waiting\x01a\x01b"
    );
}
