//! Native host receipts through the same C ABI that Kotlin, Swift and the
//! React Native bridge use. Row behaviour itself belongs to the Db suites:
//! these prove the relay topology (one SQLite owner per scope, in-memory
//! foregrounds, the upstream socket) and its lifecycle.
use super::*;
use jazz::binding_codec::{decode_rows, decode_subscription_delta_rows};
use jazz::db::{Db, DbConfig, Migrations, block_on};
use jazz::ids::{AuthorSubject, RowUuid};
use jazz::query::Query;
use jazz::records::{OwnedRecord, RecordDescriptor, ValueType};
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder};
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

fn schema() -> JazzSchema {
    let allow = PolicyExpr::True;
    let policies = TablePolicies::new()
        .with_select(allow.clone())
        .with_insert(allow.clone())
        .with_update(Some(allow.clone()), allow.clone())
        .with_delete(allow);
    JazzSchema::new(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("todos")
                    .column("title", ColumnType::Text)
                    .policies(policies),
            )
            .build(),
    )
    .unwrap()
}

fn title_cells(title: &str) -> Vec<u8> {
    let descriptor = RecordDescriptor::new([("title", ValueType::String)]);
    let raw = descriptor
        .create(&[Value::String(title.to_owned())])
        .expect("fixture title record is valid");
    jazz::binding_codec::encode_named_cells(&OwnedRecord::new(raw, descriptor))
        .expect("fixture cells encode")
}

fn todos_query() -> Vec<u8> {
    postcard::to_allocvec(&Query::from("todos")).unwrap()
}

/// The `(row id, title)` pairs of a foreground row payload.
fn titles(rows: &[u8]) -> Vec<(RowUuid, String)> {
    decode_rows(rows)
        .expect("foreground rows use the shared binding row codec")
        .into_iter()
        .flat_map(|batch| {
            assert_eq!(batch.table, "todos");
            batch.rows
        })
        .map(|row| {
            let title = match row.cells.get("title") {
                Some(Value::String(title)) => title.clone(),
                Some(Value::Nullable(Some(value))) => match value.as_ref() {
                    Value::String(title) => title.clone(),
                    other => panic!("title cell: {other:?}"),
                },
                other => panic!("title cell: {other:?}"),
            };
            (row.row_id, title)
        })
        .collect()
}

fn take_capability(output: &mut JazzNativeRelayBytes) -> [u8; 32] {
    let bytes = unsafe { std::slice::from_raw_parts(output.data, output.len) };
    assert_eq!(bytes.len(), 32, "admission returns one opaque capability");
    let mut capability = [0; 32];
    capability.copy_from_slice(bytes);
    unsafe { jazz_native_relay_bytes_free(output) };
    capability
}

/// One platform host and its retained runtime lease.
struct Fixture {
    host: *mut JazzNativeRelayHost,
    lease: *mut JazzNativeRelayHostLease,
}

impl Fixture {
    fn new() -> Self {
        let host = jazz_native_relay_host_new();
        assert!(!host.is_null());
        let lease = unsafe { jazz_native_relay_host_retain(host, 1) };
        assert!(!lease.is_null());
        Self { host, lease }
    }

    fn admit(&self, sqlite_path: &std::path::Path, auth_scope: &str, byte: u8) -> [u8; 32] {
        self.admit_app(sqlite_path, auth_scope, byte, &schema(), None)
    }

    /// The author a scope admitted with `byte` writes and syncs as.
    fn author(byte: u8) -> AuthorSubject {
        AuthorSubject::for_test_bytes([byte.wrapping_add(1); 16])
    }

    /// Admit a scope of the app with `schema` that ships `migrations`
    /// (`ClientMigrations` JSON), attached beside its tables.
    fn admit_app(
        &self,
        sqlite_path: &std::path::Path,
        auth_scope: &str,
        byte: u8,
        schema: &JazzSchema,
        migrations: Option<&serde_json::Value>,
    ) -> [u8; 32] {
        let identity = DbIdentity {
            node: NodeUuid::from_bytes([byte; 16]),
            author: Self::author(byte),
        };
        let request = serde_json::json!({
            "scope": {
                "app_namespace": "native-relay-test",
                "storage_namespace": "default",
                "auth_scope": auth_scope,
            },
            "sqlite_path": sqlite_path.display().to_string(),
            "schema_json": app_json(schema, migrations),
            "identity": serde_json::to_value(identity).unwrap(),
            "claims": {},
        });
        let request = serde_json::to_vec(&request).unwrap();
        let mut output = JazzNativeRelayBytes::EMPTY;
        assert_eq!(
            unsafe {
                jazz_native_relay_host_admit_scope_json(
                    self.host,
                    request.as_ptr(),
                    request.len(),
                    &mut output,
                )
            },
            JazzNativeRelayStatus::Ok
        );
        take_capability(&mut output)
    }

    fn revoke(&self, capability: &[u8; 32]) {
        assert_eq!(
            unsafe {
                jazz_native_relay_host_revoke_scope_capability(
                    self.host,
                    capability.as_ptr(),
                    capability.len(),
                )
            },
            JazzNativeRelayStatus::Ok
        );
    }

    fn try_open(&self, capability: &[u8; 32]) -> (JazzNativeRelayStatus, u64) {
        let mut foreground = 0;
        let status = unsafe {
            jazz_native_relay_host_lease_open_attached_foreground(
                self.lease,
                capability.as_ptr(),
                capability.len(),
                &mut foreground,
            )
        };
        (status, foreground)
    }

    fn open(&self, capability: &[u8; 32]) -> u64 {
        let (status, foreground) = self.try_open(capability);
        assert_eq!(status, JazzNativeRelayStatus::Ok);
        assert_ne!(foreground, 0);
        foreground
    }

    fn try_execute(
        &self,
        foreground: u64,
        command: &ForegroundDbCommandRequest,
    ) -> Result<ForegroundDbCommandResponse, JazzNativeRelayStatus> {
        let request = postcard::to_allocvec(command).unwrap();
        let mut output = JazzNativeRelayBytes::EMPTY;
        let status = unsafe {
            jazz_native_relay_host_lease_execute_foreground(
                self.lease,
                foreground,
                request.as_ptr(),
                request.len(),
                &mut output,
            )
        };
        if status != JazzNativeRelayStatus::Ok {
            assert!(output.data.is_null(), "a failed command returns no bytes");
            return Err(status);
        }
        let response =
            postcard::from_bytes(unsafe { std::slice::from_raw_parts(output.data, output.len) })
                .expect("one canonical foreground response");
        unsafe { jazz_native_relay_bytes_free(&mut output) };
        Ok(response)
    }

    fn execute(
        &self,
        foreground: u64,
        command: ForegroundDbCommandRequest,
    ) -> ForegroundDbCommandResponse {
        self.try_execute(foreground, &command)
            .unwrap_or_else(|status| panic!("{command:?} failed: {status:?}"))
    }

    /// Run one relay lifecycle command through the host's C ABI.
    fn relay_command(&self, command: RelayCommandRequest) -> RelayCommandResponse {
        self.try_relay_command(&command)
            .unwrap_or_else(|status| panic!("{command:?} failed: {status:?}"))
    }

    fn try_relay_command(
        &self,
        command: &RelayCommandRequest,
    ) -> Result<RelayCommandResponse, JazzNativeRelayStatus> {
        let request = postcard::to_allocvec(command).unwrap();
        let mut output = JazzNativeRelayBytes::EMPTY;
        let status = unsafe {
            jazz_native_relay_host_execute(self.host, request.as_ptr(), request.len(), &mut output)
        };
        if status != JazzNativeRelayStatus::Ok {
            return Err(status);
        }
        let response =
            postcard::from_bytes(unsafe { std::slice::from_raw_parts(output.data, output.len) })
                .expect("one canonical relay response");
        unsafe { jazz_native_relay_bytes_free(&mut output) };
        Ok(response)
    }

    /// Open the scope's relay as the host that carries its upstream frames.
    fn open_relay(&self, capability: &[u8; 32]) -> u64 {
        match self.relay_command(RelayCommandRequest::Open {
            supported_abi_minimum: NATIVE_RELAY_ABI_V1,
            supported_abi_maximum: NATIVE_RELAY_ABI_V1,
            admitted_scope: AdmissionCapability(*capability),
        }) {
            RelayCommandResponse::Opened { relay } => relay,
            response => panic!("Open: {response:?}"),
        }
    }

    /// Carry frames both ways between `relay` and `server`'s link to it, and
    /// tick both.
    fn carry(&self, relay: u64, server: &jazz::binding_host::Link) {
        let RelayCommandResponse::Frames { frames } =
            self.relay_command(RelayCommandRequest::ReceiveRelayFrames { relay })
        else {
            panic!("relay frames");
        };
        server.receive(frames);
        block_on(server.binding().tick()).unwrap();
        for frame in server.take_outbound() {
            self.relay_command(RelayCommandRequest::SendRelayFrame { relay, frame });
        }
        self.relay_command(RelayCommandRequest::Pump { relay });
    }

    fn tick_status(&self, foreground: u64) -> JazzNativeRelayStatus {
        unsafe { jazz_native_relay_host_lease_tick_attached_foreground(self.lease, foreground) }
    }

    fn tick(&self, foreground: u64) {
        assert_eq!(self.tick_status(foreground), JazzNativeRelayStatus::Ok);
    }

    fn close(&self, foreground: u64) {
        assert_eq!(
            self.execute(foreground, ForegroundDbCommandRequest::Close),
            ForegroundDbCommandResponse::Closed { closed: true }
        );
    }

    fn metadata_node(&self, foreground: u64) -> [u8; 16] {
        match self.execute(
            foreground,
            ForegroundDbCommandRequest::NativeSessionMetadata,
        ) {
            ForegroundDbCommandResponse::NativeSessionMetadata { node, .. } => node,
            response => panic!("metadata: {response:?}"),
        }
    }

    fn insert_todo(&self, foreground: u64, row_id: [u8; 16], title: &str) -> [u8; 16] {
        let ForegroundDbCommandResponse::TransactionOpened { transaction } = self.execute(
            foreground,
            ForegroundDbCommandRequest::BeginTransaction {
                kind: ForegroundTransactionKind::Mergeable,
            },
        ) else {
            panic!("transaction opens");
        };
        assert_eq!(
            self.execute(
                foreground,
                ForegroundDbCommandRequest::Insert {
                    transaction,
                    table: "todos".to_owned(),
                    cells: title_cells(title),
                    row_id: Some(row_id),
                },
            ),
            ForegroundDbCommandResponse::Inserted { row_id }
        );
        let ForegroundDbCommandResponse::TransactionCommitted { tx_id } = self.execute(
            foreground,
            ForegroundDbCommandRequest::CommitTransaction { transaction },
        ) else {
            panic!("transaction commits");
        };
        assert_ne!(tx_id, [0; 16]);
        tx_id
    }

    /// Run an operation to completion, ticking between polls.
    fn settle(
        &self,
        foreground: u64,
        command: ForegroundDbCommandRequest,
    ) -> ForegroundDbCommandResponse {
        let mut response = self.execute(foreground, command);
        for _ in 0..400 {
            let ForegroundDbCommandResponse::Pending { operation } = response else {
                return response;
            };
            self.tick(foreground);
            std::thread::sleep(Duration::from_millis(10));
            response = self.execute(foreground, ForegroundDbCommandRequest::Poll { operation });
        }
        panic!("operation did not settle: {response:?}");
    }

    fn rows(&self, foreground: u64) -> Vec<(RowUuid, String)> {
        match self.settle(
            foreground,
            ForegroundDbCommandRequest::All {
                query: todos_query(),
                options_json: "{}".into(),
                transaction: None,
            },
        ) {
            ForegroundDbCommandResponse::Rows { rows } => titles(&rows),
            response => panic!("All: {response:?}"),
        }
    }

    /// Read until `row` is visible: a sibling's write reaches this
    /// foreground through the relay, not synchronously.
    fn wait_for_row(&self, foreground: u64, row: (RowUuid, &str)) {
        for _ in 0..200 {
            let rows = self.rows(foreground);
            if rows
                .iter()
                .any(|(id, title)| *id == row.0 && title == row.1)
            {
                return;
            }
            self.tick(foreground);
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("row {row:?} never reached the foreground");
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        unsafe { jazz_native_relay_host_lease_free(self.lease) };
        unsafe { jazz_native_relay_host_free(self.host) };
    }
}

#[test]
fn abi_handshake_accepts_supported_and_rejects_incompatible_ranges() {
    assert_eq!(
        ensure_native_relay_abi_compatible(NativeRelayAbiRange {
            minimum: 0,
            maximum: NATIVE_RELAY_ABI_V1,
        })
        .unwrap(),
        NATIVE_RELAY_ABI_V1
    );
    assert!(matches!(
        ensure_native_relay_abi_compatible(NativeRelayAbiRange {
            minimum: 2,
            maximum: 1,
        }),
        Err(RelayError::InvalidAbiRange { .. })
    ));
    assert!(matches!(
        ensure_native_relay_abi_compatible(NativeRelayAbiRange {
            minimum: NATIVE_RELAY_ABI_V1 + 1,
            maximum: u16::MAX,
        }),
        Err(RelayError::IncompatibleAbi { native, .. }) if native == NATIVE_RELAY_ABI_V1
    ));
}

#[test]
fn incompatible_open_creates_no_relay_or_sqlite_store() {
    let directory = tempfile::tempdir().unwrap();
    let sqlite_path = directory.path().join("must-not-exist.sqlite");
    let registry = NativeRelayRegistry::default();
    let config = RelayOpenConfig {
        supported_abi: NativeRelayAbiRange {
            minimum: NATIVE_RELAY_ABI_V1 + 1,
            maximum: u16::MAX,
        },
        scope: RelayScope {
            app_namespace: "native-relay-test".to_owned(),
            storage_namespace: "default".to_owned(),
            auth_scope: Some("alice".to_owned()),
        },
        sqlite_path: sqlite_path.clone(),
        schema: schema(),
        migrations: Default::default(),
        identity: DbIdentity {
            node: NodeUuid::from_bytes([0xa1; 16]),
            author: AuthorSubject::for_test_bytes([0xa2; 16]),
        },
        declarations: None,
    };
    assert!(matches!(
        registry.open_admitted(config),
        Err(RelayError::IncompatibleAbi { .. })
    ));
    assert!(!sqlite_path.exists(), "the ABI check runs before SQLite");
}

#[test]
fn sibling_foregrounds_share_one_sqlite_relay() {
    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit(&directory.path().join("alice.sqlite"), "alice", 0x11);
    let a = fixture.open(&capability);
    let b = fixture.open(&capability);
    assert_ne!(
        fixture.metadata_node(a),
        fixture.metadata_node(b),
        "each foreground writes as its own node"
    );

    fixture.insert_todo(a, [0xa1; 16], "from a");
    fixture.wait_for_row(b, (RowUuid::from_bytes([0xa1; 16]), "from a"));
    fixture.insert_todo(b, [0xb1; 16], "from b");
    fixture.wait_for_row(a, (RowUuid::from_bytes([0xb1; 16]), "from b"));

    fixture.close(a);
    assert_eq!(
        fixture.tick_status(a),
        JazzNativeRelayStatus::InvalidHandle,
        "a closed foreground is gone"
    );
    fixture.tick(b);
    fixture.close(b);
}

#[test]
fn process_reopen_rehydrates_the_persisted_row() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("alice.sqlite");
    let row = RowUuid::from_bytes([0x41; 16]);
    {
        let first = Fixture::new();
        let capability = first.admit(&path, "alice", 0x41);
        let foreground = first.open(&capability);
        first.insert_todo(foreground, [0x41; 16], "survives restart");
        // The commit lands on the relay's SQLite before the foreground
        // reports it settled locally.
        let other = first.open(&capability);
        first.wait_for_row(other, (row, "survives restart"));
        first.close(foreground);
        first.close(other);
    }
    let second = Fixture::new();
    let capability = second.admit(&path, "alice", 0x41);
    let foreground = second.open(&capability);
    second.wait_for_row(foreground, (row, "survives restart"));
}

#[test]
fn scopes_are_isolated_and_revocation_retires_only_its_foregrounds() {
    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let a_capability = fixture.admit(&directory.path().join("a.sqlite"), "scope-a", 0x51);
    let b_capability = fixture.admit(&directory.path().join("b.sqlite"), "scope-b", 0x61);
    assert_eq!(
        fixture.try_open(&[0xa5; 32]),
        (JazzNativeRelayStatus::InvalidHandle, 0),
        "an unadmitted capability opens nothing"
    );
    let a = fixture.open(&a_capability);
    let b = fixture.open(&b_capability);
    fixture.insert_todo(a, [0xa1; 16], "scope-a-only");
    fixture.insert_todo(b, [0xb1; 16], "scope-b-only");
    assert_eq!(
        fixture.rows(a),
        vec![(RowUuid::from_bytes([0xa1; 16]), "scope-a-only".to_owned())]
    );
    assert_eq!(
        fixture.rows(b),
        vec![(RowUuid::from_bytes([0xb1; 16]), "scope-b-only".to_owned())]
    );

    fixture.revoke(&a_capability);
    assert_eq!(fixture.tick_status(a), JazzNativeRelayStatus::InvalidHandle);
    assert_eq!(
        fixture.try_execute(a, &ForegroundDbCommandRequest::Probe),
        Err(JazzNativeRelayStatus::InvalidHandle)
    );
    assert_eq!(
        fixture.try_open(&a_capability).0,
        JazzNativeRelayStatus::InvalidHandle
    );
    fixture.tick(b);
    assert_eq!(fixture.rows(b).len(), 1);
}

#[test]
fn a_relay_file_from_before_sqlite_is_refused_untouched() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("alice.sqlite");
    {
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE column_families (name TEXT PRIMARY KEY);
                 CREATE TABLE kv (cf INTEGER, key BLOB, value BLOB, PRIMARY KEY (cf, key));",
            )
            .unwrap();
    }
    let before = std::fs::read(&path).unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit(&path, "alice", 0x71);
    for attempt in ["first open", "second open"] {
        assert_eq!(
            fixture.try_open(&capability),
            (JazzNativeRelayStatus::UnsupportedStorageCodecs, 0),
            "{attempt}"
        );
    }
    assert_eq!(
        std::fs::read(&path).unwrap(),
        before,
        "the file is not mutated"
    );
}

#[test]
fn a_clean_handoff_reuses_the_node_above_its_high_water() {
    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit(&directory.path().join("handoff.sqlite"), "alice", 0xc1);
    let first = fixture.open(&capability);
    let node = fixture.metadata_node(first);
    assert_eq!(
        (node[6] >> 4, node[8] >> 6),
        (4, 0b10),
        "the pool mints random version-4 nodes"
    );
    let first_tx = fixture.insert_todo(first, [0xd1; 16], "first lease holder");
    fixture.close(first);

    let second = fixture.open(&capability);
    assert_eq!(
        fixture.metadata_node(second),
        node,
        "the clean lease is reused"
    );
    let second_tx = fixture.insert_todo(second, [0xd2; 16], "second lease holder");
    assert_ne!(
        first_tx, second_tx,
        "the reused node mints fresh transactions"
    );
    fixture.wait_for_row(
        second,
        (RowUuid::from_bytes([0xd1; 16]), "first lease holder"),
    );
    fixture.wait_for_row(
        second,
        (RowUuid::from_bytes([0xd2; 16]), "second lease holder"),
    );

    // A foreground whose runtime disappears without a clean close has an
    // uncertain high water: its node is retired, never reissued.
    let runtime = unsafe { jazz_native_relay_host_retain(fixture.host, 2) };
    let mut held = 0;
    assert_eq!(
        unsafe {
            jazz_native_relay_host_lease_open_attached_foreground(
                runtime,
                capability.as_ptr(),
                capability.len(),
                &mut held,
            )
        },
        JazzNativeRelayStatus::Ok
    );
    fixture.close(second);
    assert_eq!(
        unsafe { jazz_native_relay_host_lease_invalidate_foreground_runtime(runtime) },
        JazzNativeRelayStatus::Ok
    );
    unsafe { jazz_native_relay_host_lease_free(runtime) };
    let third = fixture.open(&capability);
    assert_eq!(
        fixture.metadata_node(third),
        node,
        "the clean node is reused"
    );
    let fourth = fixture.open(&capability);
    assert_ne!(fixture.metadata_node(fourth), node);
    fixture.close(third);
    fixture.close(fourth);
}

struct WakeRecorder {
    immediate: AtomicUsize,
}

unsafe extern "C" fn record_wake(context: *mut c_void, _foreground: u64, kind: u8, _delay: u64) {
    let recorder = unsafe { &*(context as *const WakeRecorder) };
    if kind == FOREGROUND_WAKE_IMMEDIATE {
        recorder.immediate.fetch_add(1, Ordering::AcqRel);
    }
}

#[test]
fn a_sibling_commit_wakes_and_reaches_a_retained_subscription() {
    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit(&directory.path().join("wake.sqlite"), "alice", 0x21);
    let writer = fixture.open(&capability);
    let reader = fixture.open(&capability);
    let recorder = Box::new(WakeRecorder {
        immediate: AtomicUsize::new(0),
    });
    let context = &*recorder as *const WakeRecorder as *mut c_void;
    assert_eq!(
        unsafe {
            jazz_native_relay_host_lease_set_foreground_wake_callback(
                fixture.lease,
                reader,
                Some(record_wake),
                context,
            )
        },
        JazzNativeRelayStatus::Ok
    );
    let ForegroundDbCommandResponse::Subscribed { subscription } = fixture.execute(
        reader,
        ForegroundDbCommandRequest::Subscribe {
            query: todos_query(),
            options_json: "{}".into(),
        },
    ) else {
        panic!("subscription opens");
    };
    fixture.insert_todo(writer, [0xe1; 16], "seen by a subscription");

    let mut seen = false;
    for _ in 0..300 {
        let woken = recorder.immediate.swap(0, Ordering::AcqRel) > 0;
        if woken {
            fixture.tick(reader);
        }
        let ForegroundDbCommandResponse::SubscriptionEvents { events } = fixture.execute(
            reader,
            ForegroundDbCommandRequest::DrainSubscription { subscription },
        ) else {
            panic!("drain answers events");
        };
        for event in events {
            let (ForegroundSubscriptionEvent::Delta { delta, .. }
            | ForegroundSubscriptionEvent::StructuredDelta { delta, .. }) = event
            else {
                panic!("unexpected event: {event:?}");
            };
            let (added, updated) = decode_subscription_delta_rows(&delta).unwrap();
            seen |= added
                .into_iter()
                .chain(updated)
                .flat_map(|batch| batch.rows)
                .any(|row| row.row_id == RowUuid::from_bytes([0xe1; 16]));
        }
        if seen {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        seen,
        "the sibling's row reaches the subscription through wakes"
    );
    fixture.close(reader);
    fixture.close(writer);
    drop(recorder);
}

/// On a replica a serializable snapshot is pinned by the transaction's
/// first read; later writes outside it stay invisible to it.
#[test]
fn a_serializable_transaction_keeps_its_pinned_snapshot() {
    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit(&directory.path().join("snapshot.sqlite"), "alice", 0x31);
    let foreground = fixture.open(&capability);
    fixture.insert_todo(foreground, [0x01; 16], "before");
    assert_eq!(fixture.rows(foreground).len(), 1);
    let ForegroundDbCommandResponse::TransactionOpened { transaction } = fixture.execute(
        foreground,
        ForegroundDbCommandRequest::BeginTransaction {
            kind: ForegroundTransactionKind::Serializable,
        },
    ) else {
        panic!("transaction opens");
    };
    let read = || match fixture.settle(
        foreground,
        ForegroundDbCommandRequest::All {
            query: todos_query(),
            options_json: "{}".into(),
            transaction: Some(transaction),
        },
    ) {
        ForegroundDbCommandResponse::Rows { rows } => titles(&rows),
        response => panic!("transaction read: {response:?}"),
    };
    let before = vec![(RowUuid::from_bytes([0x01; 16]), "before".to_owned())];
    assert_eq!(read(), before);
    fixture.insert_todo(foreground, [0x02; 16], "after");
    assert_eq!(fixture.rows(foreground).len(), 2);
    assert_eq!(read(), before, "the pinned snapshot does not advance");
}

#[test]
fn pending_upload_count_has_pinned_bytes_and_answers() {
    // Appended command and answer: existing ordinals stay fixed.
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::PendingUploadCount).unwrap(),
        vec![38]
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::PendingUploadCount { count: 300 })
            .unwrap(),
        vec![29, 172, 2]
    );

    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit(&directory.path().join("alice.sqlite"), "alice", 0x11);
    let foreground = fixture.open(&capability);
    // A relay with no server decides nothing: the commit stays pending
    // until a server is added and accepts it.
    fixture.insert_todo(foreground, [0xa1; 16], "local only");
    fixture.tick(foreground);
    assert_eq!(
        fixture.execute(foreground, ForegroundDbCommandRequest::PendingUploadCount),
        ForegroundDbCommandResponse::PendingUploadCount { count: 1 }
    );
    fixture.close(foreground);
}

#[test]
fn unreadable_delta_event_has_pinned_bytes() {
    // Appended event: ordinals 0-3 keep their bytes. The same bytes are
    // decoded in crates/jazz-rn/src/__tests__/index.test.tsx.
    let json = r#"[{"table":"t","id":"i","column":null,"code":"key-pending"}]"#;
    let mut expected = vec![
        4, // SubscriptionEvents
        1, // one event
        4, // UnreadableDelta
        1, // reset
        0, // settled
        5,
        b'L',
        b'o',
        b'c',
        b'a',
        b'l', // tier
        2,
        9,
        8, // delta
        json.len() as u8,
    ];
    expected.extend_from_slice(json.as_bytes());
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::SubscriptionEvents {
            events: vec![ForegroundSubscriptionEvent::UnreadableDelta {
                reset: true,
                settled: false,
                tier: "Local".to_owned(),
                delta: vec![9, 8],
                unreadable_json: json.to_owned(),
            }],
        })
        .unwrap(),
        expected
    );
}

#[test]
fn reported_rows_answer_has_pinned_bytes() {
    // Appended answer: existing ordinals stay fixed, and a read that left
    // no row out still answers `Rows` (ordinal 2).
    let json = r#"[{"table":"t","id":"i","column":null,"code":"key-pending"}]"#;
    let mut expected = vec![38, 2, 9, 8, json.len() as u8];
    expected.extend_from_slice(json.as_bytes());
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::ReportedRows {
            rows: vec![9, 8],
            unreadable_json: json.to_owned(),
        })
        .unwrap(),
        expected
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::Rows { rows: vec![9, 8] }).unwrap(),
        vec![2, 2, 9, 8]
    );
}

#[test]
fn a_read_names_the_rows_it_left_out_only_when_it_left_some_out() {
    use crate::relay::rows_response;
    use jazz::db::UnreadableRow;
    assert_eq!(
        rows_response(vec![9, 8], &[], None),
        ForegroundDbCommandResponse::Rows { rows: vec![9, 8] }
    );
    let left_out = UnreadableRow {
        table: "notes".to_owned(),
        id: RowUuid::from_bytes([0xab; 16]),
        column: Some("body".to_owned()),
        code: "key-unavailable",
    };
    let ForegroundDbCommandResponse::ReportedRows {
        rows,
        unreadable_json,
    } = rows_response(vec![9, 8], std::slice::from_ref(&left_out), None)
    else {
        panic!("a read that left a row out reports it");
    };
    assert_eq!(rows, vec![9, 8]);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&unreadable_json).unwrap(),
        serde_json::json!([{
            "table": "notes",
            "id": RowUuid::from_bytes([0xab; 16]).0.to_string(),
            "column": "body",
            "code": "key-unavailable",
        }])
    );
}

/// A read as of a past time names the position it was answered at,
/// ahead of its rows: tag 40, the position, the rows, the rows left out.
#[test]
fn a_read_of_the_past_names_the_position_it_was_answered_at() {
    use crate::relay::rows_response;
    let response = rows_response(vec![9, 8], &[], Some(300));
    assert_eq!(
        response,
        ForegroundDbCommandResponse::PastRows {
            answered_at: 300,
            rows: vec![9, 8],
            unreadable_json: "[]".to_owned(),
        }
    );
    assert_eq!(
        postcard::to_allocvec(&response).unwrap(),
        vec![40, 0xac, 0x02, 2, 9, 8, 2, b'[', b']']
    );
}

#[test]
fn a_delta_names_its_unreadable_rows_only_when_the_list_is_told() {
    use crate::relay::foreground_subscription_event;
    use jazz::binding_host::EventChunk;
    let chunk_with = |reset: bool, unreadable: Option<&str>| EventChunk::Delta {
        delta: vec![9, 8],
        reset,
        coalesced: false,
        settled: true,
        tier: "Local".to_owned(),
        unreadable: unreadable.map(str::to_owned),
    };
    let chunk = |unreadable: Option<&str>| chunk_with(false, unreadable);
    let json = r#"[{"table":"todos","id":"x","column":"title","code":"key-pending"}]"#;
    assert_eq!(
        foreground_subscription_event(chunk(Some(json))),
        ForegroundSubscriptionEvent::UnreadableDelta {
            reset: false,
            settled: true,
            tier: "Local".to_owned(),
            delta: vec![9, 8],
            unreadable_json: json.to_owned(),
        }
    );
    // An emptied list is still told, so the reader drops the old one.
    assert!(matches!(
        foreground_subscription_event(chunk(Some("[]"))),
        ForegroundSubscriptionEvent::UnreadableDelta { unreadable_json, .. } if unreadable_json == "[]"
    ));
    // A reset restates a non-empty list; with none left out it is a plain
    // reset, which the reader takes as an empty list (an app without
    // encryption keeps event 0).
    assert!(matches!(
        foreground_subscription_event(chunk_with(true, Some(json))),
        ForegroundSubscriptionEvent::UnreadableDelta { reset: true, .. }
    ));
    assert_eq!(
        foreground_subscription_event(chunk_with(true, Some("[]"))),
        ForegroundSubscriptionEvent::Delta {
            reset: true,
            settled: true,
            tier: "Local".to_owned(),
            delta: vec![9, 8],
        }
    );
    // Unchanged: the plain delta, with its bytes as before.
    assert_eq!(
        foreground_subscription_event(chunk(None)),
        ForegroundSubscriptionEvent::Delta {
            reset: false,
            settled: true,
            tier: "Local".to_owned(),
            delta: vec![9, 8],
        }
    );
}

#[test]
fn upload_status_has_pinned_bytes_and_answers() {
    // Appended command and answer: existing ordinals stay fixed.
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::UploadStatus).unwrap(),
        vec![39]
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::UploadStatus {
            status_json: "{}".to_owned()
        })
        .unwrap(),
        vec![30, 2, b'{', b'}']
    );

    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit(&directory.path().join("alice.sqlite"), "alice", 0x11);
    let foreground = fixture.open(&capability);
    fixture.insert_todo(foreground, [0xa1; 16], "local only");
    fixture.tick(foreground);
    let ForegroundDbCommandResponse::UploadStatus { status_json } =
        fixture.execute(foreground, ForegroundDbCommandRequest::UploadStatus)
    else {
        panic!("an upload status");
    };
    let status: serde_json::Value = serde_json::from_str(&status_json).unwrap();
    assert_eq!(status["pending"], 1);
    assert!(status["oldestPendingAt"].as_u64().is_some_and(|at| at > 0));
    assert_eq!(status["rejected"], 0);
    assert!(status["lastRejection"].is_null());
    fixture.close(foreground);
}

fn pending_upload_rows(fixture: &Fixture, foreground: u64, table: &str) -> Vec<[u8; 16]> {
    match fixture.execute(
        foreground,
        ForegroundDbCommandRequest::PendingUploadRows {
            table: table.to_owned(),
        },
    ) {
        ForegroundDbCommandResponse::PendingUploadRows { rows } => rows,
        response => panic!("PendingUploadRows: {response:?}"),
    }
}

#[test]
fn pending_upload_rows_has_pinned_bytes() {
    // Appended command and answer: existing ordinals stay fixed.
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::PendingUploadRows {
            table: "t".to_owned()
        })
        .unwrap(),
        vec![41, 1, b't']
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::PendingUploadRows {
            rows: vec![[0xab; 16]]
        })
        .unwrap(),
        [vec![32, 1], vec![0xab; 16]].concat()
    );
}

fn upload_status(fixture: &Fixture, foreground: u64) -> serde_json::Value {
    let ForegroundDbCommandResponse::UploadStatus { status_json } =
        fixture.execute(foreground, ForegroundDbCommandRequest::UploadStatus)
    else {
        panic!("an upload status");
    };
    serde_json::from_str(&status_json).unwrap()
}

#[test]
fn upload_status_counts_a_write_held_by_both_stores_once() {
    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit(&directory.path().join("alice.sqlite"), "alice", 0x12);
    let foreground = fixture.open(&capability);
    fixture.insert_todo(foreground, [0xa1; 16], "local only");
    // Before any tick the commit is the foreground's alone: an answer read
    // from the relay's store only would call it sent.
    assert_eq!(
        pending_upload_rows(&fixture, foreground, "todos"),
        [[0xa1; 16]]
    );
    assert_eq!(upload_status(&fixture, foreground)["pending"], 1);
    fixture.tick(foreground);
    // Now both stores hold it: one write, not two.
    assert_eq!(
        pending_upload_rows(&fixture, foreground, "todos"),
        [[0xa1; 16]]
    );
    assert_eq!(
        upload_status(&fixture, foreground)["pending"],
        1,
        "counted once"
    );
    assert_eq!(
        fixture.execute(foreground, ForegroundDbCommandRequest::PendingUploadCount),
        ForegroundDbCommandResponse::PendingUploadCount { count: 1 },
    );
    fixture.close(foreground);
}

/// ```text
/// process 1: foreground ──insert(t1)──► relay store ──✗ no server
/// process 2: a new foreground of the same store
///   pending: 1 (the store recovered the commit; the new foreground never
///   wrote it)
/// ```
#[test]
fn pending_uploads_count_a_write_the_store_recovered_after_a_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("alice.sqlite");
    {
        let first = Fixture::new();
        let capability = first.admit(&path, "alice", 0x13);
        let foreground = first.open(&capability);
        first.insert_todo(foreground, [0xa2; 16], "never synced");
        let other = first.open(&capability);
        first.wait_for_row(other, (RowUuid::from_bytes([0xa2; 16]), "never synced"));
        first.close(foreground);
        first.close(other);
    }
    let second = Fixture::new();
    let capability = second.admit(&path, "alice", 0x13);
    let foreground = second.open(&capability);
    second.tick(foreground);
    let status = upload_status(&second, foreground);
    assert_eq!(status["pending"], 1, "the recovered commit is counted");
    assert!(status["oldestPendingAt"].as_u64().is_some_and(|at| at > 0));
    assert_eq!(
        pending_upload_rows(&second, foreground, "todos"),
        [[0xa2; 16]],
        "the recovered commit still names its row"
    );
    assert_eq!(
        second.execute(foreground, ForegroundDbCommandRequest::PendingUploadCount),
        ForegroundDbCommandResponse::PendingUploadCount { count: 1 },
        "the count older hosts read agrees"
    );
    second.close(foreground);
}

/// ```text
/// process 1: foreground ──insert(t1)──► relay store ──✗ no server
/// process 2: a new foreground; then the server connects and accepts t1
///   before: pending 1, rows [t1]
///   after:  pending 0, rows [], and the revision moved (the only signal a
///           foreground gets: no session of its own waits for t1)
/// ```
#[test]
fn a_recovered_row_leaves_the_pending_set_when_the_server_accepts_it() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("alice.sqlite");
    let (server, head) = {
        let bundle = renamed_label_bundle();
        server_with_history(&bundle)
    };
    let bundle = renamed_label_bundle();
    {
        let first = Fixture::new();
        let capability = first.admit_app(&path, "alice", 0x14, &head, Some(&bundle));
        let foreground = first.open(&capability);
        first.insert_todo(foreground, [0xa3; 16], "written offline");
        let other = first.open(&capability);
        first.wait_for_row(other, (RowUuid::from_bytes([0xa3; 16]), "written offline"));
        first.close(foreground);
        first.close(other);
    }
    let second = Fixture::new();
    let capability = second.admit_app(&path, "alice", 0x14, &head, Some(&bundle));
    let foreground = second.open(&capability);
    second.tick(foreground);
    let before = upload_status(&second, foreground);
    assert_eq!(before["pending"], 1, "the recovered commit is counted");
    assert_eq!(
        second.execute(foreground, ForegroundDbCommandRequest::PendingUploadCount),
        ForegroundDbCommandResponse::PendingUploadCount { count: 1 },
        "the count older hosts read agrees"
    );
    assert_eq!(
        pending_upload_rows(&second, foreground, "todos"),
        [[0xa3; 16]]
    );

    let relay = second.open_relay(&capability);
    let upstream =
        block_on(server.accept_subscriber(Fixture::author(0x14), Default::default())).unwrap();
    for _ in 0..200 {
        second.carry(relay, &upstream);
        second.tick(foreground);
        if upload_status(&second, foreground)["pending"] == 0 {
            break;
        }
    }
    let after = upload_status(&second, foreground);
    assert_eq!(
        after["pending"], 0,
        "the server accepted the recovered commit"
    );
    assert!(
        pending_upload_rows(&second, foreground, "todos").is_empty(),
        "an accepted row is not pending"
    );
    assert_ne!(after["pendingRevision"], before["pendingRevision"]);
    second.close(foreground);
}

#[test]
fn slow_query_commands_have_pinned_bytes_and_answer() {
    // Appended commands and answers: existing ordinals stay fixed.
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::TakeSlowQueryReport { app: None })
            .unwrap(),
        vec![36, 0]
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::TakeSlowQueryReport {
            app: Some("a".to_owned())
        })
        .unwrap(),
        vec![36, 1, 1, b'a']
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::SetSlowQueryThresholdMs { ms: 200 })
            .unwrap(),
        vec![37, 200, 1]
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::SlowQueryReport {
            lines_json: "[]".to_owned()
        })
        .unwrap(),
        vec![27, 2, b'[', b']']
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::SlowQueryThresholdSet).unwrap(),
        vec![28]
    );

    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit(&directory.path().join("alice.sqlite"), "alice", 0x11);
    let foreground = fixture.open(&capability);
    assert_eq!(
        fixture.execute(
            foreground,
            ForegroundDbCommandRequest::SetSlowQueryThresholdMs { ms: 3_600_000 }
        ),
        ForegroundDbCommandResponse::SlowQueryThresholdSet
    );
    fixture.insert_todo(foreground, [0xa1; 16], "quick");
    fixture.tick(foreground);
    assert_eq!(
        fixture.execute(
            foreground,
            ForegroundDbCommandRequest::TakeSlowQueryReport {
                app: Some("my-app".to_owned())
            }
        ),
        ForegroundDbCommandResponse::SlowQueryReport {
            lines_json: "[]".to_owned()
        },
        "nothing ran for an hour"
    );
    fixture.close(foreground);
}

/// A relay uploads its clients' writes as its own identity, so it serves
/// clients of that identity only: one of another identity is refused
/// before its database is opened.
#[test]
fn a_relay_refuses_a_client_of_another_identity() {
    let directory = tempfile::tempdir().unwrap();
    let identity = |byte: u8| DbIdentity {
        node: NodeUuid::from_bytes([byte; 16]),
        author: AuthorSubject::for_test_bytes([0x5a; 16]),
    };
    let relay = NativeRelay::spawn(super::relay_config(
        schema(),
        directory.path().join("alice.sqlite"),
        Default::default(),
        identity(0x01),
    ))
    .unwrap();
    let other = DbIdentity {
        author: AuthorSubject::for_test_bytes([0x5b; 16]),
        ..identity(0x02)
    };
    match relay.attach_client(other, BTreeMap::new()) {
        Err(RelayError::Host(binding_host::HostError::Engine(error))) => {
            assert_eq!(error.reason, Some(jazz::db::Reason::IdentityMismatch));
        }
        Err(error) => panic!("expected an identity mismatch, got {error}"),
        Ok(_) => panic!("the relay served a client of another identity"),
    }
    relay
        .attach_client(identity(0x03), BTreeMap::new())
        .expect("the relay serves its own identity");
}

/// A server of the app in `bundle`, at its head through the lens, holding
/// one row "from the server". Returns it and the head schema.
fn server_with_history(bundle: &serde_json::Value) -> (jazz::binding_host::Binding, JazzSchema) {
    let (schemas, lenses) =
        jazz::tools::deployment::published::client_migrations(bundle.to_string().as_bytes())
            .unwrap();
    let head = JazzSchema::new(&todos_with("title")).unwrap();
    let server_identity = DbIdentity {
        node: NodeUuid::from_bytes([0xee; 16]),
        author: AuthorSubject::SYSTEM,
    };
    let server_db = block_on(Db::open_history_complete(
        DbConfig::new(head.clone(), server_identity).with_migrations(schemas, lenses),
    ))
    .unwrap();
    jazz::db::block_on(server_db.set_authority()).unwrap();
    let server = jazz::db::block_on(jazz::binding_host::Binding::new(
        server_db,
        server_identity,
        true,
    ))
    .unwrap();
    server
        .insert(
            "todos",
            &title_cells("from the server"),
            &serde_json::Value::Null,
        )
        .unwrap();
    (server, head)
}

/// The schema JSON a session attaches: `schema`'s tables, and beside them
/// the `migrations` the app ships, if any.
fn app_json(schema: &JazzSchema, migrations: Option<&serde_json::Value>) -> String {
    let mut app = serde_json::to_value(schema.public_schema()).unwrap();
    if let Some(bundle) = migrations {
        app["migrations"] = bundle.clone();
    }
    app.to_string()
}

/// `todos` with one text column named `column`, readable and writable by
/// anyone.
fn todos_with(column: &str) -> jazz::tools::Schema {
    let allow = PolicyExpr::True;
    SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("todos")
                .column(column, ColumnType::Text)
                .policies(
                    TablePolicies::new()
                        .with_select(allow.clone())
                        .with_insert(allow.clone())
                        .with_update(Some(allow.clone()), allow.clone())
                        .with_delete(allow),
                ),
        )
        .build()
}

/// The `ClientMigrations` bundle of an app that started at `todos(label)`
/// and renamed `label` to `title`, as `jazz-tools` generates it.
fn renamed_label_bundle() -> serde_json::Value {
    let (v1, v2) = (todos_with("label"), todos_with("title"));
    let hash = |schema: &jazz::tools::Schema| jazz::tools::SchemaHash::compute(schema).to_string();
    serde_json::json!({
        "schemas": [
            {"hash": hash(&v1), "schema": v1},
            {"hash": hash(&v2), "schema": v2},
        ],
        "migrations": [{
            "fromHash": hash(&v1),
            "toHash": hash(&v2),
            "forward": [{
                "table": "todos",
                "operations": [{"type": "rename", "column": "label", "value": "title"}],
            }],
        }],
    })
}

/// A relay opens its store, and each foreground's, along the app's schema
/// history, as every other client does, so a foreground reads the rows of a
/// server whose app has more than one version (#4777). Opened from the head
/// schema alone, the relay named each column after the head while the server
/// names it after the version that introduced it, and the foreground read
/// nothing.
///
/// ```text
/// server (v1 + lens → v2) ──frames──► alice's relay (v2 + bundle) ──► foreground
///   seeded "from the server"                                     reads it
/// ```
#[test]
fn a_foreground_reads_a_server_with_schema_history() {
    let bundle = renamed_label_bundle();
    let (server, head) = server_with_history(&bundle);

    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit_app(
        &directory.path().join("alice.sqlite"),
        "alice",
        0x47,
        &head,
        Some(&bundle),
    );
    let relay = fixture.open_relay(&capability);
    let upstream =
        block_on(server.accept_subscriber(Fixture::author(0x47), Default::default())).unwrap();
    let foreground = fixture.open(&capability);

    assert_eq!(
        remote_titles(&fixture, relay, &upstream, foreground),
        ["from the server"]
    );
    fixture.close(foreground);
}

/// The titles of one `remote` read of `todos`, carried to its end, sorted.
fn remote_titles(
    fixture: &Fixture,
    relay: u64,
    server: &jazz::binding_host::Link,
    foreground: u64,
) -> Vec<String> {
    let mut response = fixture.execute(
        foreground,
        ForegroundDbCommandRequest::All {
            query: todos_query(),
            options_json: r#"{"tier":"remote"}"#.into(),
            transaction: None,
        },
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while let ForegroundDbCommandResponse::Pending { operation } = response {
        assert!(
            std::time::Instant::now() < deadline,
            "the read never answered"
        );
        fixture.carry(relay, server);
        fixture.tick(foreground);
        response = fixture.execute(foreground, ForegroundDbCommandRequest::Poll { operation });
    }
    let ForegroundDbCommandResponse::Rows { rows } = response else {
        panic!("All: {response:?}");
    };
    let mut titles: Vec<_> = titles(&rows).into_iter().map(|(_, title)| title).collect();
    titles.sort();
    titles
}

/// Every `remote` read of alice's foreground returns all the server holds,
/// the first on a new store as well as one after a new row. The relay takes
/// the server's messages one by one, so it answers the foreground once the
/// read is settled and before it hears the connection's new position. It used
/// to answer as of the old position, which hid the rows it had just sent.
///
/// ```text
/// server ──rows, read settled──► relay ──rows, read settled──► alice reads
///        ──connection settled──► relay        (only now, too late for her)
/// ```
#[test]
fn a_remote_read_misses_no_row_the_server_just_sent() {
    let (server, head) = server_with_history(&renamed_label_bundle());
    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit_app(
        &directory.path().join("alice.sqlite"),
        "alice",
        0x47,
        &head,
        Some(&renamed_label_bundle()),
    );
    let relay = fixture.open_relay(&capability);
    let upstream =
        block_on(server.accept_subscriber(Fixture::author(0x47), Default::default())).unwrap();
    let alice = fixture.open(&capability);

    let mut expected = vec!["from the server".to_owned()];
    assert_eq!(
        remote_titles(&fixture, relay, &upstream, alice),
        expected,
        "the first read"
    );
    for title in ["later 1", "later 2"] {
        server
            .insert("todos", &title_cells(title), &serde_json::Value::Null)
            .unwrap();
        expected.push(title.to_owned());
        assert_eq!(
            remote_titles(&fixture, relay, &upstream, alice),
            expected,
            "after {title}"
        );
    }
    fixture.close(alice);
}

/// `startsWith` and `endsWith` reach the server through the native relay when
/// that server takes them, and are refused with a typed error when it does
/// not say it does: a foreground never hangs on them, and never takes a
/// refusal for an empty result. A server that takes them says so with
/// `FEATURE_TEXT_AFFIX_PREDICATES`; an older one lacks the bit, and a host
/// that has reported no features yet counts as lacking it. Other reads work
/// on all three.
///
/// ```text
/// alice's foreground ──startsWith("from")──► relay ──► server with the bit
///                    ◄──"from the server"───
/// alice's foreground ──startsWith("from")──► relay ──✗  server without it
///                    ◄──refused (query)─────
/// ```
#[test]
fn text_affix_predicates_are_served_or_refused_through_the_relay() {
    use jazz::query::{col, ends_with, lit, starts_with};
    use jazz::wire::{FEATURE_TEXT_AFFIX_PREDICATES, current_wire_features};

    let read = |predicate| postcard::to_allocvec(&Query::from("todos").filter(predicate)).unwrap();
    let starts = |prefix: &str| read(starts_with(col("title"), lit(prefix)));
    let ends = |suffix: &str| read(ends_with(col("title"), lit(suffix)));
    let current = current_wire_features();
    for (server_is, features, served) in [
        ("current", Some(current), true),
        (
            "older",
            Some(current & !FEATURE_TEXT_AFFIX_PREDICATES),
            false,
        ),
        ("unreported", None, false),
    ] {
        let (server, head) = server_with_history(&renamed_label_bundle());
        let directory = tempfile::tempdir().unwrap();
        let fixture = Fixture::new();
        let capability = fixture.admit_app(
            &directory.path().join("alice.sqlite"),
            "alice",
            0x47,
            &head,
            Some(&renamed_label_bundle()),
        );
        let relay = fixture.open_relay(&capability);
        let upstream =
            block_on(server.accept_subscriber(Fixture::author(0x47), Default::default())).unwrap();
        let alice = fixture.open(&capability);
        fixture.carry(relay, &upstream);
        if let Some(features) = features {
            fixture.relay_command(RelayCommandRequest::SetRelayFeatures { relay, features });
        }
        let ask = |query: Vec<u8>| {
            let mut response = fixture.execute(
                alice,
                ForegroundDbCommandRequest::All {
                    query,
                    options_json: r#"{"tier":"remote"}"#.into(),
                    transaction: None,
                },
            );
            // Bounded by time, not turns: the relay answers a read it refuses
            // itself only at its next poll (`NATIVE_RELAY_POLL_INTERVAL`),
            // however often it is pumped until then.
            let deadline = std::time::Instant::now() + Duration::from_secs(10);
            while std::time::Instant::now() < deadline {
                let ForegroundDbCommandResponse::Pending { operation } = response else {
                    return response;
                };
                fixture.carry(relay, &upstream);
                fixture.tick(alice);
                response = fixture.execute(alice, ForegroundDbCommandRequest::Poll { operation });
            }
            panic!("{server_is}: the read never ended");
        };
        let found = |query| match ask(query) {
            ForegroundDbCommandResponse::Rows { rows } => titles(&rows)
                .into_iter()
                .map(|(_, title)| title)
                .collect::<Vec<_>>(),
            response => panic!("{server_is}: {response:?}"),
        };

        // Alice reads the row before any affix read, so her replica or the
        // relay knows the server through the row's position. Positions never
        // go back and nothing else is written, so every later read is as of
        // a position that holds the row: what an affix read answers is the
        // predicate's doing alone.
        let mut rounds = 0;
        while found(todos_query()) != ["from the server"] {
            rounds += 1;
            assert!(rounds < 200, "{server_is}: the row never arrived");
        }

        if served {
            for query in [starts("from"), ends("server")] {
                assert_eq!(found(query), ["from the server"], "{server_is}");
            }
            // The same words at the other end match nothing.
            for query in [starts("server"), ends("from")] {
                assert!(found(query).is_empty(), "{server_is}");
            }
        } else {
            for query in [starts("from"), ends("server")] {
                match ask(query) {
                    ForegroundDbCommandResponse::CodedOperationError { code, reason, .. } => {
                        assert_eq!(code, "query", "{server_is}: {reason}");
                        assert!(
                            reason.contains("starts/ends-with predicate"),
                            "{server_is}: {reason}"
                        );
                    }
                    response => panic!("{server_is}: {response:?}"),
                }
            }
            // The refusal ends that read alone.
            assert_eq!(found(todos_query()), ["from the server"], "{server_is}");
        }
        fixture.close(alice);
    }
}

/// A scope's schema history is part of its configuration: admitting the
/// same scope again with another history fails, as another schema does.
#[test]
fn a_scope_readmitted_with_another_history_is_refused() {
    let head = JazzSchema::new(&todos_with("title")).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("alice.sqlite");
    let fixture = Fixture::new();
    fixture.admit_app(&path, "alice", 0x48, &head, Some(&renamed_label_bundle()));
    let request = serde_json::json!({
        "scope": {
            "app_namespace": "native-relay-test",
            "storage_namespace": "default",
            "auth_scope": "alice",
        },
        "sqlite_path": path.display().to_string(),
        "schema_json": app_json(&head, None),
        "identity": serde_json::to_value(DbIdentity {
            node: NodeUuid::from_bytes([0x48; 16]),
            author: Fixture::author(0x48),
        })
        .unwrap(),
        "claims": {},
    })
    .to_string();
    let mut output = JazzNativeRelayBytes::EMPTY;
    assert_eq!(
        unsafe {
            jazz_native_relay_host_admit_scope_json(
                fixture.host,
                request.as_ptr(),
                request.len(),
                &mut output,
            )
        },
        JazzNativeRelayStatus::LifecycleFailure
    );
    assert!(output.data.is_null());
}

/// A relay attached without the app's migrations stores the head's columns
/// under other names than its server, so its database refuses the server's
/// catalogue. The relay then stops that connection, rather than keeping a
/// link open that never syncs, as an alpha.60 relay did (#4777's symptom):
/// the host can no longer carry frames over it.
///
/// ```text
/// server (v1 + lens → v2) ──catalogue──► relay (v2 alone)
///                                          ✗ refuses: its names differ
///                         ✗──────────────  connection retired
/// ```
#[test]
fn a_relay_attached_without_the_apps_migrations_stops_its_refused_upstream() {
    let (server, head) = server_with_history(&renamed_label_bundle());
    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit_app(
        &directory.path().join("alice.sqlite"),
        "alice",
        0x49,
        &head,
        None,
    );
    let relay = fixture.open_relay(&capability);
    let upstream =
        block_on(server.accept_subscriber(Fixture::author(0x49), Default::default())).unwrap();
    let foreground = fixture.open(&capability);
    fixture.tick(foreground);
    for _ in 0..50 {
        match fixture.try_relay_command(&RelayCommandRequest::ReceiveRelayFrames { relay }) {
            Ok(RelayCommandResponse::Frames { frames }) => {
                upstream.receive(frames);
                block_on(upstream.binding().tick()).unwrap();
                for frame in upstream.take_outbound() {
                    let _ = fixture
                        .try_relay_command(&RelayCommandRequest::SendRelayFrame { relay, frame });
                }
                fixture.relay_command(RelayCommandRequest::Pump { relay });
                fixture.tick(foreground);
            }
            Ok(response) => panic!("ReceiveRelayFrames: {response:?}"),
            Err(_) => {
                fixture.close(foreground);
                return;
            }
        }
    }
    panic!("the relay kept carrying a connection its database refused");
}

/// #5145: a store an alpha.60 relay created without the app's migrations,
/// holding no unsynced writes, is rebuilt by a relay that now has them. Its
/// server refuses it by name (`store_opened_without_migrations`); the relay
/// reopens a fresh store with the migrations and reconnects, so alice's
/// foreground reads the server's rows again without the app doing anything.
///
/// Through the Rust relay handle rather than the C ABI: the test carries the
/// upstream itself, and must serve the rebuilt store's new connection with a
/// fresh server session, as a socket's reconnect would.
///
/// ```text
/// alpha.60 relay (v2 alone) ──creates──► alice.sqlite (head-only names)
/// relay (v2 + bundle) ──opens alice.sqlite──► server refuses by name
///                     ──rebuilds fresh──► reconnects ──► foreground reads
/// ```
#[test]
fn a_store_opened_without_migrations_is_rebuilt_when_nothing_is_pending() {
    let bundle = renamed_label_bundle();
    let (server, head) = server_with_history(&bundle);
    let (schemas, lenses) =
        jazz::tools::deployment::published::client_migrations(bundle.to_string().as_bytes())
            .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let author = AuthorSubject::for_test_bytes([0x4b; 16]);
    let identity = |byte: u8| DbIdentity {
        node: NodeUuid::from_bytes([byte; 16]),
        author,
    };
    let open = |migrations: Migrations| {
        NativeRelay::spawn(super::relay_config(
            head.clone(),
            directory.path().join("alice.sqlite"),
            migrations,
            identity(0x01),
        ))
        .unwrap()
    };
    // As alpha.60 did: the head schema alone.
    let older = open(Migrations::default());
    older
        .attach_client(identity(0x02), BTreeMap::new())
        .unwrap();
    older.pump().unwrap();
    drop(older);

    let relay = open(Migrations { schemas, lenses });
    let alice = relay
        .attach_client(identity(0x03), BTreeMap::new())
        .unwrap();
    let mut generation = None;
    let mut upstream = None;
    let mut connections = 0;
    for _ in 0..300 {
        let wire = relay.wire().unwrap();
        let current = relay
            .run(|worker| Ok(worker.upstream_generation()))
            .unwrap();
        if generation != current {
            // A new connection: the server serves it afresh, as on a socket.
            generation = current;
            connections += 1;
            upstream =
                Some(block_on(server.accept_subscriber(author, Default::default())).unwrap());
        }
        let server_link = upstream.as_ref().unwrap();
        if let Ok(frames) = wire.take_outbound_encoded() {
            server_link.receive(frames);
        }
        block_on(server.tick()).unwrap();
        for frame in server_link.take_outbound() {
            let _ = wire.push_inbound_encoded(&frame);
        }
        relay.pump().unwrap();
        let response = alice
            .execute(ForegroundDbCommandRequest::All {
                query: todos_query(),
                options_json: "{}".into(),
                transaction: None,
            })
            .unwrap();
        let response = match response {
            ForegroundDbCommandResponse::Pending { operation } => alice
                .execute(ForegroundDbCommandRequest::Poll { operation })
                .unwrap(),
            response => response,
        };
        if let ForegroundDbCommandResponse::Rows { rows } = response
            && titles(&rows)
                .iter()
                .any(|(_, title)| title == "from the server")
        {
            assert_eq!(
                connections, 2,
                "refused once, then served by the rebuilt store"
            );
            assert!(
                directory.path().join("alice.sqlite.rebuilt-for").exists(),
                "the store remembers the version it was rebuilt for"
            );
            return;
        }
    }
    panic!("the rebuilt store never served the server's row");
}

/// #5145: a store opened without the app's migrations that holds a write
/// the server never confirmed is not rebuilt, which would drop the write.
/// The refusal stays reported by name, so the app can choose to reset it
/// (`deleteClientStorage()`), and the write is still there meanwhile.
#[test]
fn a_store_opened_without_migrations_with_unsynced_writes_is_left_for_the_app() {
    let bundle = renamed_label_bundle();
    let (server, head) = server_with_history(&bundle);
    let (schemas, lenses) =
        jazz::tools::deployment::published::client_migrations(bundle.to_string().as_bytes())
            .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let author = AuthorSubject::for_test_bytes([0x4c; 16]);
    let identity = |byte: u8| DbIdentity {
        node: NodeUuid::from_bytes([byte; 16]),
        author,
    };
    let open = |migrations: Migrations| {
        NativeRelay::spawn(super::relay_config(
            head.clone(),
            directory.path().join("alice.sqlite"),
            migrations,
            identity(0x01),
        ))
        .unwrap()
    };
    {
        // alpha.60: alice wrote while the relay could never sync it.
        let older = open(Migrations::default());
        let writer = older
            .attach_client(identity(0x02), BTreeMap::new())
            .unwrap();
        let ForegroundDbCommandResponse::TransactionOpened { transaction } = writer
            .execute(ForegroundDbCommandRequest::BeginTransaction {
                kind: ForegroundTransactionKind::Mergeable,
            })
            .unwrap()
        else {
            panic!("transaction opens");
        };
        writer
            .execute(ForegroundDbCommandRequest::Insert {
                transaction,
                table: "todos".to_owned(),
                cells: title_cells("unsynced"),
                row_id: Some([0x4c; 16]),
            })
            .unwrap();
        writer
            .execute(ForegroundDbCommandRequest::CommitTransaction { transaction })
            .unwrap();
        for _ in 0..5 {
            older.pump().unwrap();
        }
    }

    let relay = open(Migrations { schemas, lenses });
    let _alice = relay
        .attach_client(identity(0x03), BTreeMap::new())
        .unwrap();
    let wire = relay.wire().unwrap();
    let first = relay
        .run(|worker| Ok(worker.upstream_generation()))
        .unwrap();
    let server_link = block_on(server.accept_subscriber(author, Default::default())).unwrap();
    for _ in 0..50 {
        if let Ok(frames) = wire.take_outbound_encoded() {
            server_link.receive(frames);
        }
        block_on(server.tick()).unwrap();
        for frame in server_link.take_outbound() {
            let _ = wire.push_inbound_encoded(&frame);
        }
        relay.pump().unwrap();
    }
    let refusal = relay
        .upstream_refusal()
        .unwrap()
        .expect("the refusal is reported, not acted on");
    assert_eq!(refusal.code, "store_opened_without_migrations");
    assert!(
        relay
            .run(|worker| Ok(worker.upstream_generation()))
            .unwrap()
            == first,
        "the store was not rebuilt"
    );
    let pending = relay
        .run(|worker| Ok(worker.persistent_pending_uploads()))
        .unwrap();
    assert_eq!(pending, 1, "alice's unsynced write is still there");
}

/// `deleteClientStorage()` on React Native (#5145): deleting a scope's
/// store closes its foregrounds and relay, removes its SQLite files and
/// reports the unconfirmed writes it dropped. The admission stays, so the
/// next foreground opens a fresh, empty store for the same account.
#[test]
fn deleting_a_scopes_store_drops_it_and_counts_its_unconfirmed_writes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("alice.sqlite");
    let fixture = Fixture::new();
    let capability = fixture.admit(&path, "alice", 0x4d);
    let foreground = fixture.open(&capability);
    fixture.insert_todo(foreground, [0x4d; 16], "never synced");
    let sibling = fixture.open(&capability);
    fixture.wait_for_row(sibling, (RowUuid::from_bytes([0x4d; 16]), "never synced"));
    assert!(path.exists());

    assert_eq!(
        fixture.execute(foreground, ForegroundDbCommandRequest::DeleteStore),
        ForegroundDbCommandResponse::StoreDeleted { pending_uploads: 1 },
        "the one write no server confirmed is counted"
    );
    assert!(!path.exists(), "the store's file is gone");
    assert_eq!(
        fixture.tick_status(sibling),
        JazzNativeRelayStatus::InvalidHandle,
        "every foreground of the scope is closed"
    );

    let fresh = fixture.open(&capability);
    assert_eq!(
        fixture.rows(fresh),
        [],
        "the same account opens a fresh store"
    );
    fixture.close(fresh);
}

/// The delete command and its answer keep their ABI 6 ordinals.
#[test]
fn delete_store_command_and_response_have_pinned_bytes() {
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::DeleteStore).unwrap(),
        vec![40]
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::StoreDeleted {
            pending_uploads: 300
        })
        .unwrap(),
        vec![31, 0xac, 0x02]
    );
}

/// #5145 review: a relay whose bundle still disagrees with its server is
/// refused again after its rebuild. It rebuilds once for that schema
/// version, and never again, also in a later process (a marker beside the
/// store remembers it), so a device does not delete and re-sync its store
/// on every launch. The refusal is reported instead.
#[test]
fn a_store_is_rebuilt_once_per_schema_version() {
    let (server, head) = server_with_history(&renamed_label_bundle());
    let directory = tempfile::tempdir().unwrap();
    let author = AuthorSubject::for_test_bytes([0x4e; 16]);
    let identity = |byte: u8| DbIdentity {
        node: NodeUuid::from_bytes([byte; 16]),
        author,
    };
    // Without the app's migrations, as a bundle that disagrees with the
    // server would open it: every store it makes is refused.
    let open = || {
        NativeRelay::spawn(super::relay_config(
            head.clone(),
            directory.path().join("alice.sqlite"),
            Migrations::default(),
            identity(0x01),
        ))
        .unwrap()
    };
    // Carry the upstream until it stops changing; returns how many
    // connections the relay made.
    let carry = |relay: &NativeRelay| {
        let mut generation = None;
        let mut upstream = None;
        let mut connections = 0;
        for _ in 0..100 {
            let wire = relay.wire().unwrap();
            let current = relay
                .run(|worker| Ok(worker.upstream_generation()))
                .unwrap();
            if generation != current {
                generation = current;
                connections += 1;
                upstream =
                    Some(block_on(server.accept_subscriber(author, Default::default())).unwrap());
            }
            let link = upstream.as_ref().unwrap();
            if let Ok(frames) = wire.take_outbound_encoded() {
                link.receive(frames);
            }
            block_on(server.tick()).unwrap();
            for frame in link.take_outbound() {
                let _ = wire.push_inbound_encoded(&frame);
            }
            relay.pump().unwrap();
        }
        connections
    };

    let first = open();
    let _alice = first
        .attach_client(identity(0x02), BTreeMap::new())
        .unwrap();
    let revision = |relay: &NativeRelay| {
        relay
            .run(|worker| Ok(worker.persistent_pending_revision()))
            .unwrap()
    };
    let before = revision(&first);
    assert_eq!(carry(&first), 2, "refused, rebuilt once, refused again");
    assert!(
        revision(&first) > before,
        "the rebuilt store continues the pending revision, so a status read \
         across the rebuild is never taken for an unchanged one"
    );
    assert!(first.upstream_refusal().unwrap().is_some());
    drop(first);

    let later = open();
    let _alice = later
        .attach_client(identity(0x03), BTreeMap::new())
        .unwrap();
    assert_eq!(carry(&later), 1, "a later launch does not rebuild again");
    assert_eq!(
        later
            .upstream_refusal()
            .unwrap()
            .map(|refusal| refusal.code)
            .as_deref(),
        Some("store_opened_without_migrations"),
        "the refusal is reported for the app"
    );
}

/// A foreground that stops draining its subscription holds a bounded relay
/// buffer: past it, events wait in the core, which coalesces the backlog
/// past its limit (5 rows here) into one reset. Each drain returns at most
/// the buffer's worth, refilling from the core, and the foreground ends
/// with every row.
#[test]
fn a_subscription_that_is_not_drained_buffers_a_bounded_number_of_events() {
    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit(&directory.path().join("buffer.sqlite"), "alice", 0x31);
    let alice = fixture.open(&capability);
    let ForegroundDbCommandResponse::Subscribed { subscription } = fixture.execute(
        alice,
        ForegroundDbCommandRequest::Subscribe {
            query: todos_query(),
            options_json: r#"{"backlog_rows":5}"#.into(),
        },
    ) else {
        panic!("subscription opens");
    };
    for n in 0..40u8 {
        fixture.insert_todo(alice, [0x40 + n; 16], &format!("todo {n}"));
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut resets = 0;
    for _ in 0..100 {
        let ForegroundDbCommandResponse::SubscriptionEvents { events } = fixture.execute(
            alice,
            ForegroundDbCommandRequest::DrainSubscription { subscription },
        ) else {
            panic!("drain answers events");
        };
        assert!(
            events.len() <= crate::relay::FOREGROUND_SUBSCRIPTION_BUFFER_EVENTS,
            "a drain returned {} events",
            events.len()
        );
        for event in events {
            let (ForegroundSubscriptionEvent::Delta { delta, reset, .. }
            | ForegroundSubscriptionEvent::StructuredDelta { delta, reset, .. }) = event
            else {
                panic!("unexpected event: {event:?}");
            };
            if reset {
                resets += 1;
                seen.clear();
            }
            let (added, _) = decode_subscription_delta_rows(&delta).unwrap();
            seen.extend(
                added
                    .into_iter()
                    .flat_map(|batch| batch.rows)
                    .map(|row| row.row_id),
            );
        }
        if seen.len() == 40 {
            break;
        }
    }
    assert_eq!(seen.len(), 40, "every row reaches the foreground");
    assert!(
        resets >= 2,
        "the opening, then the coalesced backlog: {resets} resets"
    );
    fixture.close(alice);
}

#[test]
fn transfer_commands_have_pinned_bytes_and_answer() {
    // Appended commands and answers: existing ordinals stay fixed.
    // `crates/jazz-rn`'s codec writes and reads these same bytes.
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::Transfers).unwrap(),
        vec![48]
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::DrainTransfers).unwrap(),
        vec![49]
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::DownloadProgress {
            table: "t".to_owned(),
            row_id: [0xab; 16],
            column: "c".to_owned(),
        })
        .unwrap(),
        [vec![50, 1, b't'], vec![0xab; 16], vec![1, b'c']].concat()
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::Transfers {
            transfers_json: "[]".to_owned()
        })
        .unwrap(),
        vec![41, 2, b'[', b']']
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::Progress {
            progress_json: "{}".to_owned()
        })
        .unwrap(),
        vec![42, 2, b'{', b'}']
    );

    let directory = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let capability = fixture.admit(&directory.path().join("alice.sqlite"), "alice", 0x13);
    let foreground = fixture.open(&capability);
    fixture.insert_todo(foreground, [0xa1; 16], "no large values");
    fixture.tick(foreground);
    for command in [
        ForegroundDbCommandRequest::Transfers,
        ForegroundDbCommandRequest::DrainTransfers,
        ForegroundDbCommandRequest::DrainTransfers,
    ] {
        assert_eq!(
            fixture.execute(foreground, command),
            ForegroundDbCommandResponse::Transfers {
                transfers_json: "[]".to_owned()
            }
        );
    }
    // A value held inline has nothing to download.
    assert_eq!(
        fixture.execute(
            foreground,
            ForegroundDbCommandRequest::DownloadProgress {
                table: "todos".to_owned(),
                row_id: [0xa1; 16],
                column: "title".to_owned(),
            }
        ),
        ForegroundDbCommandResponse::Progress {
            progress_json: "null".to_owned()
        }
    );
    fixture.close(foreground);
}

#[test]
fn keep_offline_commands_have_pinned_bytes_and_keep_in_the_persistent_store() {
    // Appended after the transfer commands; `crates/jazz-rn`'s codec writes
    // and reads these same bytes.
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::KeepOffline {
            query: vec![7],
            columns: vec!["c".to_owned()],
        })
        .unwrap(),
        vec![51, 1, 7, 1, 1, b'c']
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::ReleaseOffline { id: 3 }).unwrap(),
        vec![52, 6]
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandRequest::KeptProgress { id: 3 }).unwrap(),
        vec![53, 6]
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::KeptOffline { id: 3 }).unwrap(),
        vec![43, 6]
    );
    assert_eq!(
        postcard::to_allocvec(&ForegroundDbCommandResponse::ReleasedOffline).unwrap(),
        vec![44]
    );

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("alice.sqlite");
    let fixture = Fixture::new();
    let capability = fixture.admit(&path, "alice", 0x14);
    let foreground = fixture.open(&capability);
    fixture.insert_todo(foreground, [0xa2; 16], "kept");
    fixture.tick(foreground);
    let keep = ForegroundDbCommandRequest::KeepOffline {
        query: todos_query(),
        columns: vec!["title".to_owned()],
    };
    let ForegroundDbCommandResponse::KeptOffline { id } = fixture.execute(foreground, keep.clone())
    else {
        panic!("KeepOffline");
    };
    // An equal keep is the same keep.
    assert_eq!(
        fixture.execute(foreground, keep),
        ForegroundDbCommandResponse::KeptOffline { id }
    );
    // Written here, so it is all on this device already.
    let ForegroundDbCommandResponse::Progress { progress_json } =
        fixture.execute(foreground, ForegroundDbCommandRequest::KeptProgress { id })
    else {
        panic!("KeptProgress");
    };
    let progress: serde_json::Value = serde_json::from_str(&progress_json).unwrap();
    assert_eq!(progress["state"], "done", "{progress_json}");
    assert_eq!(
        fixture.execute(
            foreground,
            ForegroundDbCommandRequest::ReleaseOffline { id }
        ),
        ForegroundDbCommandResponse::ReleasedOffline
    );
    assert_eq!(
        fixture.execute(foreground, ForegroundDbCommandRequest::KeptProgress { id }),
        ForegroundDbCommandResponse::Progress {
            progress_json: "null".to_owned()
        }
    );
    fixture.close(foreground);
}
