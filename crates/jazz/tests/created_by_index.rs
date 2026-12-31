//! A table whose policies check rows by creator account
//! (`$createdBy.account = session.user`, or `$createdBy = session.user`)
//! gets an index on its stored creator code, so a read under such a policy
//! costs the rows it returns, not the rows the table holds. The index is
//! derived from the policies the store knows (the schema's, each admitted
//! version's, and each deployed permissions bundle's). It is built by the
//! ticks after a store is created, written, or admits a version or bundle,
//! one table per tick: never by an open, and never inside a write, an
//! admission or a deploy.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

use jazz::account_registry::AccountId;
use jazz::db::{
    CatalogueSchema, Db, DbConfig, DbIdentity, ExactWriteTarget, FileOptions, InsertOptions,
    ReadOpts, SyncMessage, Transport, TransportError, WriteIdentity, block_on, decode_message,
    encode_frames,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid, SchemaVersionId};
use jazz::protocol::BranchSelector;
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::public_schema::Schema as PublicSchema;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder};

use crate::common::{
    allow_all_policies, compile_schema, exists, outer_eq, read_and_allow_all_writes, session_eq,
};

/// The name SQLite knows a table's creator index by.
fn creator_index(table: &str) -> String {
    format!("{table}__ix($createdBy)")
}

fn person(n: usize) -> AuthorSubject {
    AuthorSubject::authenticated("urn:jazz:test", &format!("person-{n}"))
        .unwrap()
        .with_account(AccountId(uuid::Uuid::from_u128(0x1000 + n as u128)))
}

fn row(n: usize) -> RowUuid {
    RowUuid::from_bytes((0x5000_0000_0000u128 + n as u128).to_be_bytes())
}

fn own() -> PolicyExpr {
    session_eq("$createdBy.account", &["user"])
}

/// `notes(body)`, readable by the account that created each row when
/// `creator_policy`, else by everyone.
fn notes(creator_policy: bool) -> PublicSchema {
    let policies = if creator_policy {
        read_and_allow_all_writes(own())
    } else {
        allow_all_policies()
    };
    SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("notes")
                .column("body", ColumnType::Text)
                .policies(policies),
        )
        .build()
}

fn open_at(schema: JazzSchema, path: &Path) -> Db {
    block_on(Db::open_at(
        DbConfig::new(
            schema,
            DbIdentity {
                node: NodeUuid::from_bytes([7; 16]),
                author: AuthorSubject::SYSTEM,
            },
        ),
        path,
        FileOptions::default(),
    ))
    .unwrap()
}

fn insert(db: &Db, table: &str, n: usize, who: &AuthorSubject, target: ExactWriteTarget) {
    block_on(db.insert(
        table,
        BTreeMap::from([("body".to_owned(), Value::String(format!("n{n}")))]),
        InsertOptions {
            row_id: Some(row(n)),
            identity: WriteIdentity::Attribution(*who),
            target,
            ..Default::default()
        },
    ))
    .unwrap();
}

/// `others` rows, each by a different account, then two by `reader`.
fn fill(db: &Db, table: &str, others: usize, reader: &AuthorSubject) {
    for n in 0..others {
        insert(db, table, n, &person(1 + n), ExactWriteTarget::Root);
    }
    for n in others..others + 2 {
        insert(db, table, n, reader, ExactWriteTarget::Root);
    }
}

/// What one read of `query` as `reader` cost: the rows it returned, the
/// SQLite steps it ran, the rows it stepped through in full scans, and its
/// plan.
struct Cost {
    rows: usize,
    steps: u64,
    scanned: u64,
    plan: String,
}

fn read_cost(db: &Db, query: Query, reader: &AuthorSubject, opts: ReadOpts) -> Cost {
    let prepared = db.prepare_query(&query).unwrap();
    // Warm the statement cache once, then measure.
    block_on(db.all_for_identity(&prepared, opts.clone(), *reader)).unwrap();
    db.set_slow_query_threshold(Some(Duration::ZERO));
    let _ = db.take_slow_queries();
    jazz::db::take_vm_steps_for_test();
    let rows = block_on(db.all_for_identity(&prepared, opts, *reader))
        .unwrap()
        .len();
    let steps = jazz::db::take_vm_steps_for_test();
    // The slow-query log keeps each statement the read ran, with its plan.
    let (shapes, _) = db.take_slow_queries();
    db.set_slow_query_threshold(None);
    Cost {
        rows,
        steps,
        scanned: shapes.iter().map(|shape| shape.scanned).sum(),
        plan: shapes
            .iter()
            .map(|shape| format!("{}\nSQL {}", shape.plan, shape.sql))
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

/// The creator indexes SQLite holds in the file at `path`.
fn creator_indexes(path: &Path) -> BTreeSet<String> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut statement = conn
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE '%__ix($createdBy)'",
        )
        .unwrap();
    statement
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// Tick `db` until it has built every creator index it lacks (one table
/// per tick).
fn tick_until_indexed(db: &Db, tables: usize) {
    for _ in 0..tables {
        block_on(db.tick()).unwrap();
    }
}

/// The schema objects the file at `path` holds, by type and name.
fn schema_objects(path: &Path) -> Vec<(String, String)> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut statement = conn
        .prepare("SELECT type, name FROM sqlite_master ORDER BY type, name")
        .unwrap();
    statement
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// alice reads her two notes from a table of 12 and of 1,002 rows, every
/// other row by a different account: the read does the same work at both
/// sizes, scans nothing, and SQLite's plan seeks the creator index.
///
/// ```
/// 10 | 1,000 accounts ──insert──► notes ◄──read (creator = alice)── alice
///                                   └── seek notes__ix($createdBy)
/// ```
#[test]
fn a_creator_policy_read_costs_its_matches_not_the_table() {
    let alice = person(0);
    let costs: Vec<Cost> = [10, 1_000]
        .into_iter()
        .map(|others| {
            let dir = tempfile::tempdir().unwrap();
            let db = open_at(
                compile_schema(&notes(true)),
                &dir.path().join("store.sqlite"),
            );
            fill(&db, "notes", others, &alice);
            tick_until_indexed(&db, 1);
            read_cost(&db, Query::from("notes"), &alice, ReadOpts::default())
        })
        .collect();
    for cost in &costs {
        assert_eq!(cost.rows, 2);
        assert_eq!(cost.scanned, 0, "{}", cost.plan);
        assert!(cost.plan.contains(&creator_index("notes")), "{}", cost.plan);
    }
    assert_eq!(costs[0].steps, costs[1].steps);
}

/// A store written before its table had a creator policy (as every store
/// of an earlier release is) is opened under one. The open adds nothing to
/// the file, nor does a tick before any write, and alice's read is right
/// but scans. The store's first write builds nothing either; the tick after
/// it builds the index, and from then on her read seeks. Reopening adds
/// nothing again.
///
/// ```
/// store (no creator policy) ──open with creator policy──► file unchanged, read scans
///                           ──tick────────────────────► file unchanged
///                           ──first write─────────────► no index, read scans
///                           ──tick────────────────────► index built, read seeks
/// ```
#[test]
fn a_store_that_predates_the_creator_index_gets_it_on_a_tick_after_its_first_write() {
    let alice = person(0);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    {
        let db = open_at(compile_schema(&notes(false)), &path);
        fill(&db, "notes", 20, &alice);
    }
    assert!(creator_indexes(&path).is_empty());
    let before = schema_objects(&path);

    let db = open_at(compile_schema(&notes(true)), &path);
    assert_eq!(schema_objects(&path), before, "opening added to the file");
    let cost = read_cost(&db, Query::from("notes"), &alice, ReadOpts::default());
    assert_eq!(cost.rows, 2);
    assert!(cost.scanned > 0, "{}", cost.plan);
    block_on(db.tick()).unwrap();
    assert_eq!(
        schema_objects(&path),
        before,
        "a tick before any write added to the file"
    );

    insert(&db, "notes", 100, &person(50), ExactWriteTarget::Root);
    assert!(
        creator_indexes(&path).is_empty(),
        "the write built an index"
    );
    let cost = read_cost(&db, Query::from("notes"), &alice, ReadOpts::default());
    assert_eq!(cost.rows, 2);
    assert!(cost.scanned > 0, "{}", cost.plan);

    block_on(db.tick()).unwrap();
    assert_eq!(
        creator_indexes(&path),
        BTreeSet::from([creator_index("notes")])
    );
    let cost = read_cost(&db, Query::from("notes"), &alice, ReadOpts::default());
    assert_eq!(cost.rows, 2);
    assert_eq!(cost.scanned, 0, "{}", cost.plan);
    drop(db);

    let after = schema_objects(&path);
    drop(open_at(compile_schema(&notes(true)), &path));
    assert_eq!(schema_objects(&path), after);
}

/// `notes` and `logs`, readable by the account that created each row when
/// `creator_policy`, else by everyone, and `plain`, readable by everyone.
fn notes_logs_plain(creator_policy: bool) -> JazzSchema {
    let policies = || {
        if creator_policy {
            read_and_allow_all_writes(own())
        } else {
            allow_all_policies()
        }
    };
    let body = |name: &str| TableSchemaBuilder::new(name).column("body", ColumnType::Text);
    compile_schema(
        &SchemaBuilder::new()
            .table(body("notes").policies(policies()))
            .table(body("logs").policies(policies()))
            .table(body("plain").policies(allow_all_policies()))
            .build(),
    )
}

/// A store written before two of its tables had a creator policy: a write
/// to a third, unrelated table builds no index, and each tick after it
/// builds one table's. alice's reads of both tables return the same rows
/// before, between and after the builds.
///
/// ```
/// store (notes, logs, plain) ──write plain──► no index
///                            ──tick────────► one table indexed
///                            ──tick────────► both indexed
/// ```
#[test]
fn a_write_builds_no_creator_index_and_each_tick_builds_one() {
    let alice = person(0);
    let schema = notes_logs_plain;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    {
        let db = open_at(schema(false), &path);
        fill(&db, "notes", 20, &alice);
        fill(&db, "logs", 20, &alice);
    }
    let db = open_at(schema(true), &path);
    let reads = |db: &Db| -> Vec<usize> {
        ["notes", "logs"]
            .map(|table| read_cost(db, Query::from(table), &alice, ReadOpts::default()).rows)
            .into()
    };
    assert_eq!(reads(&db), [2, 2]);

    insert(&db, "plain", 100, &person(50), ExactWriteTarget::Root);
    assert!(
        creator_indexes(&path).is_empty(),
        "the write built an index"
    );
    assert_eq!(reads(&db), [2, 2]);
    assert!(db.creator_index_pending());

    block_on(db.tick()).unwrap();
    assert_eq!(creator_indexes(&path).len(), 1, "a tick builds one table's");
    assert_eq!(reads(&db), [2, 2]);
    assert!(db.creator_index_pending(), "one table is still missing");

    block_on(db.tick()).unwrap();
    assert_eq!(
        creator_indexes(&path),
        ["logs", "notes"].map(creator_index).into()
    );
    // Nothing missing: an idle host is not asked for another tick.
    assert_eq!(db.creator_index_due_in_ms(), None);
    assert_eq!(reads(&db), [2, 2]);
    for table in ["notes", "logs"] {
        let cost = read_cost(&db, Query::from(table), &alice, ReadOpts::default());
        assert_eq!(cost.scanned, 0, "{}", cost.plan);
    }
}

/// SQLite's plan for alice's creator-policy read seeks the creator index on
/// an in-memory store too: the storage `Db::open` gives, which is managed
/// SQL (as a Durable Object's) under `managed-storage-emulation`, and runs
/// with Durable Object SQLite's limits under `durable-object-limits`.
#[test]
fn a_creator_policy_read_plan_seeks_the_creator_index_in_memory() {
    let alice = person(0);
    let db = block_on(Db::open(DbConfig::new(
        compile_schema(&notes(true)),
        DbIdentity {
            node: NodeUuid::from_bytes([7; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap();
    fill(&db, "notes", 20, &alice);
    let prepared = db.prepare_query(&Query::from("notes")).unwrap();
    let (_, plan) = block_on(db.explain_query_plan(&prepared, Some(alice))).unwrap();
    assert!(!plan.contains(&creator_index("notes")), "{plan}");
    tick_until_indexed(&db, 1);
    let (sql, plan) = block_on(db.explain_query_plan(&prepared, Some(alice))).unwrap();
    assert!(plan.contains(&creator_index("notes")), "{plan}\nSQL {sql}");
    assert!(!plan.contains("SCAN notes"), "{plan}\nSQL {sql}");
    let read = block_on(db.all_for_identity(&prepared, ReadOpts::default(), alice)).unwrap();
    assert_eq!(read.len(), 2);
}

/// A deploy that only adds a creator policy (a new permissions bundle for
/// the same schema), or the admission of a version that adds one, builds
/// no index as it is applied: a client applies both as it syncs, so a
/// large table's build would stall it there. It marks the table, and the
/// next tick builds the index: a creator check on the table then seeks.
///
/// ```
/// store (notes, no creator policy) ──publish bundle | admit version──► no index
///                                  ──tick──────────────────────────► index built
/// ```
#[test]
fn a_deploy_or_admission_that_adds_a_creator_policy_leaves_its_index_to_a_tick() {
    let alice = person(0);
    let account = Value::Uuid(alice.account_id().unwrap().0);
    let by_alice =
        || Query::from("notes").filter(eq(col("$createdBy.account"), lit(account.clone())));
    for admit in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.sqlite");
        let db = open_at(compile_schema(&notes(false)), &path);
        fill(&db, "notes", 20, &alice);
        tick_until_indexed(&db, 1);
        assert!(creator_indexes(&path).is_empty());

        if admit {
            // A new version (a nullable column more) with the creator policy.
            let version = SchemaBuilder::new()
                .table(
                    TableSchemaBuilder::new("notes")
                        .column("body", ColumnType::Text)
                        .nullable_column("tag", ColumnType::Text)
                        .policies(read_and_allow_all_writes(own())),
                )
                .build();
            block_on(db.admit_schema_with_lenses(compile_schema(&version), &[])).unwrap();
        } else {
            block_on(db.publish_bundle(&notes(true))).unwrap();
        }
        assert!(
            creator_indexes(&path).is_empty(),
            "built inline (admit: {admit})"
        );
        let cost = read_cost(&db, by_alice(), &AuthorSubject::SYSTEM, ReadOpts::default());
        assert_eq!(cost.rows, 2);
        assert!(cost.scanned > 0, "{}", cost.plan);

        block_on(db.tick()).unwrap();
        assert_eq!(
            creator_indexes(&path),
            BTreeSet::from([creator_index("notes")]),
            "admit: {admit}"
        );
        let cost = read_cost(&db, by_alice(), &AuthorSubject::SYSTEM, ReadOpts::default());
        assert_eq!(cost.rows, 2);
        assert!(cost.plan.contains(&creator_index("notes")), "{}", cost.plan);
    }
}

/// The policies of each schema version a replica received, by version, as
/// they came off the wire.
type Received = Rc<RefCell<BTreeMap<SchemaVersionId, Vec<TablePolicies>>>>;

/// A replica's upstream link that passes every message through the wire
/// encoding, as a real link does, and records what each catalogue version
/// it receives carries.
struct Recording {
    inner: Box<dyn Transport>,
    received: Received,
}

impl Transport for Recording {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.inner.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        let message = self.inner.try_recv()?;
        let frames = encode_frames(message).unwrap();
        assert_eq!(frames.len(), 1);
        let message = decode_message(&frames[0]).unwrap();
        if let SyncMessage::Catalogue(catalogue) | SyncMessage::Welcome { catalogue, .. } = &message
        {
            for version in &catalogue.versions {
                if let CatalogueSchema::Known(version) = &version.schema {
                    let policies = version
                        .schema
                        .public_schema()
                        .values()
                        .map(|table| table.policies.clone())
                        .collect();
                    self.received.borrow_mut().insert(version.id, policies);
                }
            }
        }
        Some(message)
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.inner.features()
    }
}

/// Sync carries schema versions without their policies (a version is
/// structural; permissions travel only in deploys), so a replica that
/// receives a version adding a creator policy gains no creator check from
/// it, and mirroring it rightly marks no creator index work: the replica's
/// creator checks come from its own schema and from deploys applied to it,
/// which do (see above). This checks what arrives, so it fails if the
/// authority ever sends policies, and then mirroring must mark the work as
/// an admission does.
///
/// ```
/// replica (notes, no creator policy) ──connect──► no work
/// authority ──admit version (creator policy)──► version arrives without policies
/// replica ──tick──► still no work, no index; reads unchanged
/// ```
#[test]
fn a_version_received_through_sync_brings_no_creator_policy() {
    let alice = person(0);
    let account = Value::Uuid(alice.account_id().unwrap().0);
    let by_alice =
        || Query::from("notes").filter(eq(col("$createdBy.account"), lit(account.clone())));
    let server = block_on(Db::open(DbConfig::new(
        compile_schema(&notes(false)),
        DbIdentity {
            node: NodeUuid::from_bytes([1; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap();
    block_on(server.set_authority()).unwrap();
    fill(&server, "notes", 20, &alice);

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    drop(open_at(compile_schema(&notes(false)), &path));
    let replica = open_at(compile_schema(&notes(false)), &path);
    let received = Received::default();
    let (up, down) = jazz::db::duplex();
    let _link = block_on(replica.connect_upstream(Box::new(Recording {
        inner: up,
        received: received.clone(),
    })));
    block_on(server.accept_subscriber(down, AuthorSubject::SYSTEM)).unwrap();
    let all = replica.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(replica.subscribe(&all, ReadOpts::default())).unwrap();
    let pump = || {
        for _ in 0..8 {
            block_on(replica.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
    };
    pump();
    assert_eq!(replica.creator_index_due_in_ms(), None);

    // A new version (a nullable column more) with the creator policy.
    let version = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("body", ColumnType::Text)
                    .nullable_column("tag", ColumnType::Text)
                    .policies(read_and_allow_all_writes(own())),
            )
            .build(),
    );
    let id = version.version_id();
    block_on(server.admit_schema_with_lenses(version, &[])).unwrap();
    pump();
    assert!(
        replica.governed_view(id).is_some(),
        "the replica mirrored the version"
    );
    assert_eq!(
        received.borrow().get(&id),
        Some(&vec![TablePolicies::default()]),
        "the version arrived with policies"
    );
    assert_eq!(replica.creator_index_due_in_ms(), None);
    assert!(creator_indexes(&path).is_empty());
    let cost = read_cost(
        &replica,
        by_alice(),
        &AuthorSubject::SYSTEM,
        ReadOpts::default(),
    );
    assert_eq!(cost.rows, 2);
}

/// A catalogue entry this build cannot decode (one a newer build wrote
/// before a rollback, say) fails neither the open nor the creator index of
/// another entry: the open reads no catalogue for the index, and the tick
/// that builds it skips what it cannot decode. Here a good bundle brings
/// the creator policy, beside a junk schema, lens, permissions revision or
/// bundle.
///
/// ```
/// store + bundle (creator policy) ──plant junk entry──► reopen: ok, reads ok
///                                 ──write, tick───────► index built
/// ```
#[test]
fn an_undecodable_catalogue_entry_fails_no_open_and_no_other_entrys_index() {
    let alice = person(0);
    let plants = [
        "INSERT INTO _jazz_schemas (hash, n, published_at, def) \
         VALUES (randomblob(32), NULL, 1, 'junk{')",
        "INSERT INTO _jazz_lenses (source, target, published_at, def) \
         SELECT hash, randomblob(32), 1, 'junk{' FROM _jazz_schemas LIMIT 1",
        "INSERT INTO _jazz_permissions (revision, hash, published_at, activated_seq, def) \
         SELECT 1000, hash, 1, NULL, 'junk{' FROM _jazz_schemas LIMIT 1",
        "INSERT INTO _jazz_bundles (id, hash, published_at, def) \
         SELECT randomblob(32), hash, published_at, 'junk{' FROM _jazz_bundles LIMIT 1",
        // Definitions that are not text at all.
        "INSERT INTO _jazz_permissions (revision, hash, published_at, activated_seq, def) \
         SELECT 1000, hash, 1, NULL, X'00FF' FROM _jazz_schemas LIMIT 1",
        "INSERT INTO _jazz_bundles (id, hash, published_at, def) \
         SELECT randomblob(32), hash, published_at, 7 FROM _jazz_bundles LIMIT 1",
    ];
    for plant in plants {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.sqlite");
        {
            let db = open_at(compile_schema(&notes(false)), &path);
            fill(&db, "notes", 20, &alice);
            block_on(db.publish_bundle(&notes(true))).unwrap();
        }
        assert!(creator_indexes(&path).is_empty());
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute(plant, [])
            .unwrap();

        let db = block_on(Db::open_at(
            DbConfig::new(
                compile_schema(&notes(false)),
                DbIdentity {
                    node: NodeUuid::from_bytes([7; 16]),
                    author: AuthorSubject::SYSTEM,
                },
            ),
            &path,
            FileOptions::default(),
        ))
        .unwrap_or_else(|error| panic!("open after {plant}: {error}"));
        let account = Value::Uuid(alice.account_id().unwrap().0);
        let by_alice = Query::from("notes").filter(eq(col("$createdBy.account"), lit(account)));
        let cost = read_cost(
            &db,
            by_alice.clone(),
            &AuthorSubject::SYSTEM,
            ReadOpts::default(),
        );
        assert_eq!(cost.rows, 2, "{plant}");
        insert(&db, "notes", 100, &person(50), ExactWriteTarget::Root);
        block_on(db.tick()).unwrap_or_else(|error| panic!("tick after {plant}: {error}"));
        assert_eq!(
            creator_indexes(&path),
            BTreeSet::from([creator_index("notes")]),
            "{plant}"
        );
        let cost = read_cost(&db, by_alice, &AuthorSubject::SYSTEM, ReadOpts::default());
        assert_eq!(cost.rows, 2, "{plant}");
        assert!(cost.plan.contains(&creator_index("notes")), "{}", cost.plan);
    }
}

/// A failed recomputation of the missing creator indexes does not fail
/// the tick, and holds up none of its work: settled leaves of a large value
/// still move to the chunk store. It is retried when its retry is due (a
/// second after a first failure, doubling after each further one), and
/// that tick builds the index.
///
/// ```
/// T0     tick (creator refresh fails) ──► ok, leaves moved
/// T0     tick ─────────────────────────► ok, backing off
/// T0+1s  tick ─────────────────────────► index built
/// ```
#[test]
fn a_failed_creator_refresh_holds_up_no_other_tick_work() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    let chunks = dir.path().join("chunks");
    let store: std::sync::Arc<dyn jazz::chunk_store::ChunkStore> =
        std::sync::Arc::new(jazz::chunk_store::FileChunkStore::new(&chunks).unwrap());
    let db = block_on(Db::open_at(
        DbConfig::new(
            compile_schema(&notes(true)),
            DbIdentity {
                node: NodeUuid::from_bytes([7; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )
        .with_chunk_store(store),
        &path,
        FileOptions::default(),
    ))
    .unwrap();
    // 300 KiB without repeats: many content-defined leaves.
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let large: String = (0..300 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (b'a' + (state % 26) as u8) as char
        })
        .collect();
    block_on(db.insert(
        "notes",
        BTreeMap::from([("body".to_owned(), Value::String(large))]),
        InsertOptions::default(),
    ))
    .unwrap();
    assert_eq!(std::fs::read_dir(&chunks).unwrap().count(), 0);

    db.set_clock_for_test(Some(T0));
    jazz::db::fail_creator_refreshes_for_test(1);
    // Logged, not returned: a client stops on a storage error from a tick.
    block_on(db.tick()).unwrap();
    assert!(
        std::fs::read_dir(&chunks).unwrap().count() > 0,
        "no leaf moved"
    );
    assert!(creator_indexes(&path).is_empty());
    // Retried when its retry is due, not at the next tick.
    assert_eq!(db.creator_index_due_in_ms(), Some(1_000));
    assert!(!db.creator_index_pending());
    block_on(db.tick()).unwrap();
    assert!(creator_indexes(&path).is_empty());

    db.set_clock_for_test(Some(T0 + 1_000));
    assert!(db.creator_index_pending());
    block_on(db.tick()).unwrap();
    assert_eq!(
        creator_indexes(&path),
        BTreeSet::from([creator_index("notes")])
    );
    assert_eq!(db.creator_index_due_in_ms(), None);
}

/// A wall clock for the tests that step it (Unix ms).
const T0: i64 = 1_800_000_000_000;

/// A store that predates its creator indexes and is opened, read and
/// ticked but never written has no creator work: a host that ticks on
/// demand is never asked for a tick for it, and its file is kept.
#[test]
fn an_opened_store_that_is_not_written_has_no_creator_work() {
    let alice = person(0);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    {
        let db = open_at(notes_logs_plain(false), &path);
        fill(&db, "notes", 20, &alice);
    }
    let db = open_at(notes_logs_plain(true), &path);
    assert_eq!(db.creator_index_due_in_ms(), None);
    assert!(!db.creator_index_pending());
    read_cost(&db, Query::from("notes"), &alice, ReadOpts::default());
    block_on(db.tick()).unwrap();
    assert_eq!(db.creator_index_due_in_ms(), None);
    assert!(creator_indexes(&path).is_empty());
}

/// Each creator step in a row that does not complete doubles the wait
/// before the next (1s, 2s, ...), and one that completes resets it: a
/// later failure waits the first interval again.
///
/// ```
/// T0     tick: refresh ✗ ──► due in 1s
/// T0+1s  tick: refresh ✗ ──► due in 2s
/// T0+3s  tick ✓ notes indexed ──► due now
/// T0+3s  tick fails early ──► due in 1s (reset), not 4s
/// T0+4s  tick ✓ logs indexed ──► nothing due
/// ```
#[test]
fn a_creator_step_backs_off_doubling_and_resets_once_one_completes() {
    let alice = person(0);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    {
        let db = open_at(notes_logs_plain(false), &path);
        fill(&db, "notes", 20, &alice);
        fill(&db, "logs", 20, &alice);
    }
    let db = open_at(notes_logs_plain(true), &path);
    db.set_clock_for_test(Some(T0));
    insert(&db, "plain", 100, &person(50), ExactWriteTarget::Root);
    jazz::db::fail_creator_refreshes_for_test(2);

    block_on(db.tick()).unwrap();
    assert_eq!(db.creator_index_due_in_ms(), Some(1_000));
    db.set_clock_for_test(Some(T0 + 1_000));
    block_on(db.tick()).unwrap();
    assert_eq!(
        db.creator_index_due_in_ms(),
        Some(2_000),
        "the wait doubles"
    );
    assert!(creator_indexes(&path).is_empty());

    db.set_clock_for_test(Some(T0 + 3_000));
    block_on(db.tick()).unwrap();
    assert_eq!(creator_indexes(&path).len(), 1);
    assert_eq!(db.creator_index_due_in_ms(), Some(0));

    db.fail_next_ticks_for_test([jazz::db::ErrorCode::Storage]);
    block_on(db.tick()).unwrap_err();
    assert_eq!(
        db.creator_index_due_in_ms(),
        Some(1_000),
        "a completed step resets the wait"
    );
    db.set_clock_for_test(Some(T0 + 4_000));
    block_on(db.tick()).unwrap();
    assert_eq!(
        creator_indexes(&path),
        ["logs", "notes"].map(creator_index).into()
    );
    assert_eq!(db.creator_index_due_in_ms(), None);
}

/// A client host ticks its binding only when the binding asks (the
/// browser's and Node's tick scheduler): a store with two tables to index
/// asks for the ticks that build both, with no tick from anything else.
/// A failed step asks for a tick when its retry is due, not at once.
///
/// ```
/// write ──tick ✗──► asks for a tick in 1s
/// 1s later ──tick──► notes indexed, asks again ──tick──► logs indexed, asks nothing
/// ```
#[test]
fn a_binding_asks_for_the_ticks_that_build_its_creator_indexes() {
    use jazz::binding_host::Binding;
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;

    let alice = person(0);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    {
        let db = open_at(notes_logs_plain(false), &path);
        fill(&db, "notes", 20, &alice);
        fill(&db, "logs", 20, &alice);
    }
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([7; 16]),
        author: AuthorSubject::SYSTEM,
    };
    let binding = block_on(Binding::new(
        open_at(notes_logs_plain(true), &path),
        identity,
        false,
    ))
    .unwrap();
    binding.db.set_clock_for_test(Some(T0));
    let asked = Rc::new(Cell::new(false));
    let later = Rc::new(RefCell::new(Vec::new()));
    {
        let asked = Rc::clone(&asked);
        *binding.hooks.schedule_tick.borrow_mut() = Some(Box::new(move || asked.set(true)));
        let later = Rc::clone(&later);
        *binding.hooks.schedule_tick_after.borrow_mut() =
            Some(Box::new(move |ms| later.borrow_mut().push(ms)));
    }
    // The host ticks while the binding asks.
    let host = || {
        let mut ticks = 0;
        while asked.replace(false) {
            assert!(ticks < 8, "still asking after {ticks} ticks: it spins");
            block_on(binding.tick()).unwrap();
            ticks += 1;
        }
    };

    insert(
        &binding.db,
        "plain",
        100,
        &person(50),
        ExactWriteTarget::Root,
    );
    jazz::db::fail_creator_refreshes_for_test(1);
    // The write's own request.
    asked.set(true);
    host();
    assert!(creator_indexes(&path).is_empty());
    assert_eq!(*later.borrow(), [1_000]);

    // The host's timer fires.
    binding.db.set_clock_for_test(Some(T0 + 1_000));
    asked.set(true);
    host();
    assert_eq!(
        creator_indexes(&path),
        ["logs", "notes"].map(creator_index).into()
    );
    assert_eq!(*later.borrow(), [1_000]);
}

/// A creator index that cannot be built (here a table already holds its
/// name; a storage quota would do the same) is logged and given up: the
/// tick succeeds, the next table's index is still built, and creator
/// checks on the first table read the same rows by scanning.
///
/// ```
/// store (notes, logs; "logs__ix($createdBy)" taken) ──write, tick──► ok, logs skipped
///                                                   ──tick─────────► ok, notes indexed
/// ```
#[test]
fn a_creator_index_that_cannot_be_built_holds_up_nothing() {
    let alice = person(0);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    {
        let db = open_at(notes_logs_plain(false), &path);
        fill(&db, "notes", 20, &alice);
        fill(&db, "logs", 20, &alice);
    }
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            &format!("CREATE TABLE \"{}\" (x)", creator_index("logs")),
            [],
        )
        .unwrap();
    let db = open_at(notes_logs_plain(true), &path);
    insert(&db, "plain", 100, &person(50), ExactWriteTarget::Root);
    for _ in 0..3 {
        block_on(db.tick()).unwrap();
    }
    assert_eq!(
        creator_indexes(&path),
        BTreeSet::from([creator_index("notes")])
    );
    for table in ["notes", "logs"] {
        let cost = read_cost(&db, Query::from(table), &alice, ReadOpts::default());
        assert_eq!(cost.rows, 2, "{table}");
    }
}

/// Only tables whose rows a policy checks by creator get the index: the
/// table's own read, update or delete policy, the whole `$createdBy` record
/// against `session.user`, or another table's `EXISTS` into it, in any of
/// its policies. A check on the row being written (an insert's
/// `with_check`) reads no stored rows, so gets none. Nor does a creator
/// check under `NOT` (`not_by_account`), which no read can seek; one beside
/// it in an `AND` still does (`and_not`). (A `NOT EXISTS` is not supported
/// in core schemas yet, so no creator check reaches another table under
/// `NOT`.) A table with
/// none pays no extra index entry per write.
#[test]
fn only_tables_checked_by_creator_get_the_creator_index() {
    let body = |name: &str| TableSchemaBuilder::new(name).column("body", ColumnType::Text);
    let schema = SchemaBuilder::new()
        .table(body("by_account").policies(read_and_allow_all_writes(own())))
        .table(
            body("by_record").policies(read_and_allow_all_writes(session_eq(
                "$createdBy",
                &["user"],
            ))),
        )
        .table(body("deleted_by_owner").policies(allow_all_policies().with_delete(own())))
        .table(body("plain").policies(allow_all_policies()))
        .table(body("not_by_account").policies(read_and_allow_all_writes(PolicyExpr::not(own()))))
        .table(
            body("and_not").policies(read_and_allow_all_writes(PolicyExpr::And(vec![
                own(),
                PolicyExpr::not(own()),
            ]))),
        )
        .table(body("insert_checked").policies(allow_all_policies().with_insert(own())))
        .table(body("vetted").policies(allow_all_policies()))
        .table(
            TableSchemaBuilder::new("vetted_children")
                .fk_column("parent", "vetted")
                .policies(
                    allow_all_policies()
                        .with_insert(exists("vetted", vec![outer_eq("id", "parent"), own()])),
                ),
        )
        .table(
            body("by_identity").policies(read_and_allow_all_writes(session_eq(
                "$createdBy.identity.subject",
                &["identity", "subject"],
            ))),
        )
        .table(
            body("update_checked")
                .policies(allow_all_policies().with_update(Some(PolicyExpr::True), own())),
        )
        .table(body("moved_to").policies(allow_all_policies()))
        .table(
            TableSchemaBuilder::new("moved")
                .fk_column("target", "moved_to")
                .policies(allow_all_policies().with_update(
                    Some(PolicyExpr::True),
                    exists("moved_to", vec![outer_eq("id", "target"), own()]),
                )),
        )
        .table(body("parents").policies(allow_all_policies()))
        .table(
            TableSchemaBuilder::new("children")
                .fk_column("parent", "parents")
                .policies(read_and_allow_all_writes(exists(
                    "parents",
                    vec![outer_eq("id", "parent"), own()],
                ))),
        )
        .build();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    let db = open_at(compile_schema(&schema), &path);
    tick_until_indexed(&db, 7);
    assert_eq!(
        creator_indexes(&path),
        [
            "and_not",
            "by_account",
            "by_record",
            "deleted_by_owner",
            "moved_to",
            "parents",
            "vetted"
        ]
        .map(creator_index)
        .into(),
    );
}

/// A branched table's index leads with the branch: alice's read through a
/// branch view seeks it too, and scans nothing.
#[test]
fn a_branched_table_seeks_by_creator_within_a_branch() {
    let alice = person(0);
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("notes")
                .column("branch_id", ColumnType::Uuid)
                .column("body", ColumnType::Text)
                .branch_by("branch_id")
                .policies(read_and_allow_all_writes(own())),
        )
        .build();
    let branch = BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([9; 16])))]);
    let dir = tempfile::tempdir().unwrap();
    let db = open_at(compile_schema(&schema), &dir.path().join("store.sqlite"));
    for n in 0..52 {
        let who = if n < 2 { alice } else { person(n) };
        insert(
            &db,
            "notes",
            n,
            &who,
            ExactWriteTarget::Branch(branch.clone()),
        );
    }
    tick_until_indexed(&db, 1);
    let opts = ReadOpts::default().branch_view(branch, None);
    let cost = read_cost(&db, Query::from("notes"), &alice, opts);
    assert_eq!(cost.rows, 2);
    assert_eq!(cost.scanned, 0, "{}", cost.plan);
    assert!(cost.plan.contains(&creator_index("notes")), "{}", cost.plan);
}

/// Not a check: prints what a creator-policy read costs at 12, 1,002 and
/// 10,002 rows, for the record. Run with `--ignored --nocapture`.
#[test]
#[ignore = "#1787: measurement only, not a check; run with --ignored --nocapture"]
fn measure_creator_policy_read_cost() {
    let alice = person(0);
    for others in [10, 1_000, 10_000] {
        let dir = tempfile::tempdir().unwrap();
        let db = open_at(
            compile_schema(&notes(true)),
            &dir.path().join("store.sqlite"),
        );
        fill(&db, "notes", others, &alice);
        tick_until_indexed(&db, 1);
        let cost = read_cost(&db, Query::from("notes"), &alice, ReadOpts::default());
        println!(
            "MEASURE rows={} returned={} vm_steps={} scanned={}\n  PLAN {}",
            others + 2,
            cost.rows,
            cost.steps,
            cost.scanned,
            cost.plan.replace('\n', " | ")
        );
    }
}
