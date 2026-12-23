//! One account, two sessions with different claims: each session's writes
//! are checked against its own claims, as its reads are (SPEC 7). An
//! account signed in to two organisations at once (`orgId` `a` and `b`)
//! may write only its own organisation's rows from each session, whichever
//! session opened last, in standalone writes and in transactions.

use super::*;

use jazz::records::{OwnedRecord, RecordDescriptor, Value, ValueType};
use jazz::thin::{ThinBody, ThinOp};
use jazz::tools::{PolicyExpr, TablePolicies};

/// `projects(org, name)`: a session reads and writes only the rows of the
/// organisation its `orgId` claim names.
fn projects_source() -> jazz::tools::public_schema::Schema {
    let own_org = || PolicyExpr::eq_session("org", vec!["claims".into(), "orgId".into()]);
    SchemaBuilder::new()
        .table(
            TableSchema::builder("projects")
                .column("org", ColumnType::Text)
                .column("name", ColumnType::Text)
                .policies(
                    TablePolicies::new()
                        .with_select(own_org())
                        .with_insert(own_org())
                        .with_update(Some(own_org()), own_org())
                        .with_delete(own_org()),
                ),
        )
        .build()
}

/// Deploy the projects schema with its policies as a bundle.
async fn deploy_projects(runtime: &ServerRuntimeHandle) -> jazz::catalogue::BundleId {
    let source = projects_source();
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

/// A thin session's stream, and the id of its next request.
struct Thin {
    session: ServerSession,
    stream: ServerRuntimeFrameStream,
    next: u64,
}

impl Thin {
    /// A thin session for `who` with `claims`, pinned to `bundle`, or the
    /// trusted backend's with none.
    async fn open(
        runtime: &ServerRuntimeHandle,
        who: AuthorSubject,
        claims: BTreeMap<String, Value>,
        bundle: Option<jazz::catalogue::BundleId>,
    ) -> Thin {
        let trust = if bundle.is_some() {
            CommitUnitTrust::Session
        } else {
            CommitUnitTrust::TrustedBackend
        };
        let session = runtime
            .open_thin_session(who, claims, bundle, trust)
            .await
            .unwrap();
        let stream = runtime.open_wire_stream(session).unwrap();
        let mut thin = Thin {
            session,
            stream,
            next: 0,
        };
        let schema = ThinOp::Schema {
            schema: serde_json::to_vec(&projects_source()).unwrap(),
        };
        assert_eq!(thin.send(runtime, schema).await, ThinBody::Ok);
        thin
    }

    /// Send `op` and wait for its answer.
    async fn send(&mut self, runtime: &ServerRuntimeHandle, op: ThinOp) -> ThinBody {
        let id = self.next;
        self.next += 1;
        send_thin(runtime, self.session, id, op).await;
        let (answered, body) = next_thin(&mut self.stream, Duration::from_secs(20))
            .await
            .expect("answered");
        assert_eq!(answered, id, "answered in order");
        body
    }

    /// Insert a project; the row it wrote, or the error.
    async fn insert(
        &mut self,
        runtime: &ServerRuntimeHandle,
        org: &str,
        transaction: Option<&str>,
    ) -> Result<[u8; 16], String> {
        let op = ThinOp::Insert {
            table: "projects".to_owned(),
            cells: project(org, &format!("{org} project")),
            options: Vec::new(),
            transaction: transaction.map(str::to_owned),
        };
        written(self.send(runtime, op).await)
    }

    /// Rename a project; the row, or the error.
    async fn rename(
        &mut self,
        runtime: &ServerRuntimeHandle,
        row: [u8; 16],
        transaction: Option<&str>,
    ) -> Result<[u8; 16], String> {
        let descriptor = RecordDescriptor::new([("name", ValueType::String)]);
        let record = OwnedRecord::new(
            descriptor
                .create(&[Value::String("renamed".into())])
                .unwrap(),
            descriptor,
        );
        let op = ThinOp::Update {
            table: "projects".to_owned(),
            row,
            patch: jazz::binding_codec::encode_named_cells(&record).unwrap(),
            options: Vec::new(),
            transaction: transaction.map(str::to_owned),
        };
        written(self.send(runtime, op).await)
    }

    /// Delete a project; the row, or the error.
    async fn delete(
        &mut self,
        runtime: &ServerRuntimeHandle,
        row: [u8; 16],
        transaction: Option<&str>,
    ) -> Result<[u8; 16], String> {
        let op = ThinOp::Delete {
            table: "projects".to_owned(),
            row,
            options: Vec::new(),
            transaction: transaction.map(str::to_owned),
        };
        written(self.send(runtime, op).await)
    }
}

fn project(org: &str, name: &str) -> Vec<u8> {
    let descriptor =
        RecordDescriptor::new([("org", ValueType::String), ("name", ValueType::String)]);
    let record = OwnedRecord::new(
        descriptor
            .create(&[Value::String(org.into()), Value::String(name.into())])
            .unwrap(),
        descriptor,
    );
    jazz::binding_codec::encode_named_cells(&record).unwrap()
}

/// The row a write answered with, or its error. A write staged in a
/// transaction answers `Staged` with its row.
fn written(body: ThinBody) -> Result<[u8; 16], String> {
    match body {
        ThinBody::Written { row, .. } | ThinBody::Staged { row, .. } => Ok(row),
        ThinBody::Error { code, message } => Err(format!("{code}: {message}")),
        other => panic!("expected a write's answer, got {other:?}"),
    }
}

/// `orgId` claims naming organisation `org`.
fn org(org: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([(
        jazz::query::provider_claim_key("orgId"),
        Value::String(org.into()),
    )])
}

/// Alice's sessions in organisations `a` and `b`, opened in `order`, and
/// the backend's, on a core serving the deployed projects bundle.
async fn alice_in_both(
    runtime: &ServerRuntimeHandle,
    order: [&str; 2],
) -> (BTreeMap<String, Thin>, Thin) {
    let bundle = deploy_projects(runtime).await;
    let backend = Thin::open(runtime, AuthorSubject::SYSTEM, BTreeMap::new(), None).await;
    let alice = AuthorSubject::authenticated("https://idp.example", "alice").unwrap();
    let mut sessions = BTreeMap::new();
    for name in order {
        let session = Thin::open(runtime, alice, org(name), Some(bundle)).await;
        sessions.insert(name.to_owned(), session);
    }
    (sessions, backend)
}

fn core() -> (tempfile::TempDir, AppStore, ServerRuntimeHandle) {
    let dir = tempfile::tempdir().unwrap();
    let store = AppStore::open(&StorageConfig::data_dir(dir.path())).unwrap();
    let runtime = store
        .start_runtime(
            JazzSchema::new(&projects_source()).unwrap(),
            NodeRole::Core,
            false,
        )
        .unwrap();
    (dir, store, runtime)
}

/// Alice's session in organisation `a` and her session in `b`, opened in
/// either order: each inserts, renames and deletes its own organisation's
/// projects, and is refused the other's, as standalone writes.
///
/// ```text
/// alice@a ──insert/update/delete org a──► core ✓   org b ──✗
/// alice@b ──insert/update/delete org b──► core ✓   org a ──✗
/// ```
#[test]
fn each_session_of_an_account_writes_under_its_own_claims() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    for order in [["a", "b"], ["b", "a"]] {
        let (_dir, store, runtime) = core();
        let mut failures = Vec::new();
        rt.block_on(async {
            let (mut sessions, mut backend) = alice_in_both(&runtime, order).await;
            for (own, other) in [("a", "b"), ("b", "a")] {
                let case = format!("opened {order:?}, alice@{own}");
                let session = sessions.get_mut(own).unwrap();
                if let Err(error) = session.insert(&runtime, own, None).await {
                    failures.push(format!("{case}: insert into her org refused: {error}"));
                }
                if session.insert(&runtime, other, None).await.is_ok() {
                    failures.push(format!("{case}: insert into org {other} allowed"));
                }
                let mine = backend.insert(&runtime, own, None).await.unwrap();
                let theirs = backend.insert(&runtime, other, None).await.unwrap();
                let session = sessions.get_mut(own).unwrap();
                if let Err(error) = session.rename(&runtime, mine, None).await {
                    failures.push(format!("{case}: update of her org's row refused: {error}"));
                }
                if session.rename(&runtime, theirs, None).await.is_ok() {
                    failures.push(format!("{case}: update of org {other}'s row allowed"));
                }
                if session.delete(&runtime, theirs, None).await.is_ok() {
                    failures.push(format!("{case}: delete of org {other}'s row allowed"));
                }
                if let Err(error) = session.delete(&runtime, mine, None).await {
                    failures.push(format!("{case}: delete of her org's row refused: {error}"));
                }
            }
        });
        store.close().unwrap();
        assert!(failures.is_empty(), "{failures:#?}");
    }
}

/// Alice's sessions in `a` and `b` each open a transaction and stage
/// writes to their own organisation's rows, interleaved, and commit: both
/// commit. A transaction staging a write to the other organisation's row
/// is refused, at the stage or at the commit.
///
/// ```text
/// alice@a: begin ─ insert a ───────── update a ─────── commit ✓
/// alice@b:          begin ─ insert b ─────── update b ─────── commit ✓
/// ```
#[test]
fn each_sessions_transaction_writes_under_its_own_claims() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    for order in [["a", "b"], ["b", "a"]] {
        for kind in ["mergeable", "serializable"] {
            let (_dir, store, runtime) = core();
            let mut failures = Vec::new();
            rt.block_on(async {
                let (mut sessions, mut backend) = alice_in_both(&runtime, order).await;
                let rows: BTreeMap<&str, [u8; 16]> = [
                    ("a", backend.insert(&runtime, "a", None).await.unwrap()),
                    ("b", backend.insert(&runtime, "b", None).await.unwrap()),
                ]
                .into();
                let transaction = |own: &str| match own {
                    "a" => "0190f3e4000070008000000000000a0a",
                    _ => "0190f3e4000070008000000000000b0b",
                };
                for own in ["a", "b"] {
                    let begin = ThinOp::Begin {
                        transaction: transaction(own).to_owned(),
                        kind: kind.to_owned(),
                    };
                    let session = sessions.get_mut(own).unwrap();
                    assert_eq!(session.send(&runtime, begin).await, ThinBody::Ok);
                }
                for own in ["a", "b"] {
                    let case = format!("opened {order:?}, {kind}, alice@{own}");
                    let session = sessions.get_mut(own).unwrap();
                    if let Err(error) = session.insert(&runtime, own, Some(transaction(own))).await
                    {
                        failures.push(format!("{case}: staged insert refused: {error}"));
                    }
                }
                for own in ["a", "b"] {
                    let case = format!("opened {order:?}, {kind}, alice@{own}");
                    let session = sessions.get_mut(own).unwrap();
                    if let Err(error) = session
                        .rename(&runtime, rows[own], Some(transaction(own)))
                        .await
                    {
                        failures.push(format!("{case}: staged update refused: {error}"));
                    }
                }
                for own in ["a", "b"] {
                    let case = format!("opened {order:?}, {kind}, alice@{own}");
                    let commit = ThinOp::Commit {
                        transaction: transaction(own).to_owned(),
                    };
                    let session = sessions.get_mut(own).unwrap();
                    let body = session.send(&runtime, commit).await;
                    if let ThinBody::Error { code, message } = body {
                        failures.push(format!("{case}: commit refused: {code}: {message}"));
                    }
                }

                // A transaction that stages a write to the other
                // organisation's row never commits it.
                for (own, other) in [("a", "b"), ("b", "a")] {
                    let case = format!("opened {order:?}, {kind}, alice@{own} into {other}");
                    let id = match own {
                        "a" => "0190f3e4000070008000000000000a1a",
                        _ => "0190f3e4000070008000000000000b1b",
                    };
                    let session = sessions.get_mut(own).unwrap();
                    let begin = ThinOp::Begin {
                        transaction: id.to_owned(),
                        kind: kind.to_owned(),
                    };
                    assert_eq!(session.send(&runtime, begin).await, ThinBody::Ok);
                    let staged = session.insert(&runtime, other, Some(id)).await;
                    let commit = ThinOp::Commit {
                        transaction: id.to_owned(),
                    };
                    let committed = match staged {
                        Ok(_) => {
                            !matches!(session.send(&runtime, commit).await, ThinBody::Error { .. })
                        }
                        Err(_) => false,
                    };
                    if committed {
                        failures.push(format!("{case}: committed"));
                    }
                }
            });
            store.close().unwrap();
            assert!(failures.is_empty(), "{failures:#?}");
        }
    }
}
