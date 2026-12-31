//! Writes made before the server can take them are never silently lost:
//! a store that writes before it first connects, and a client writing
//! under a schema version its server has not admitted yet, either upload
//! those writes once they can, or are refused with a typed error.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use jazz::db::{
    Db, DbConfig, DbIdentity, Error, FileOptions, InsertOptions, ReadOpts, ReadTier, Reason,
    RemoteLinkHint, SubscriptionEvent, SyncMessage, Transport, TransportError, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{MigrationLens, TableLens};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};
use jazz::tx::DurabilityTier;

use common::{allow_all_policies, compile_schema};

/// `notes(title: text)`.
fn v1() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

/// v1 plus `tag: text?`.
fn v2() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .nullable_column("tag", ColumnType::Text)
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

fn lens() -> MigrationLens {
    MigrationLens::new(
        v1().version_id(),
        v2().version_id(),
        vec![TableLens {
            source_table: "notes".into(),
            target_table: "notes".into(),
            ops: vec![],
        }],
    )
    .unwrap()
}

fn open_at(schema: JazzSchema, node: u8, path: &Path) -> Db {
    block_on(Db::open_at(
        DbConfig::new(
            schema,
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author: AuthorSubject::SYSTEM,
            },
        ),
        path,
        FileOptions::default(),
    ))
    .unwrap()
}

fn config(schema: JazzSchema, node: u8) -> DbConfig {
    DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )
}

fn authority_at(schema: JazzSchema, path: &Path) -> Db {
    let db = open_at(schema, 0, path);
    jazz::db::block_on(db.set_authority()).unwrap();
    db
}

struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

/// `client` connected to `server`, which serves it as SYSTEM.
fn link(client: &Db, server: &Db) -> jazz::db::Upstream {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let link = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
    })));
    server
        .accept_subscriber(
            Box::new(Pipe {
                out: down,
                inbound: up,
            }),
            AuthorSubject::SYSTEM,
        )
        .unwrap();
    link
}

fn pump(server: &Db, clients: &[&Db]) {
    for _ in 0..8 {
        for client in clients {
            block_on(client.tick()).unwrap();
        }
        block_on(server.tick()).unwrap();
    }
    for client in clients {
        block_on(client.tick()).unwrap();
    }
}

/// Insert row `n`; the transaction it committed.
fn insert(db: &Db, n: u8, cells: &[(&str, &str)]) -> u64 {
    block_on(
        db.insert(
            "notes",
            cells
                .iter()
                .map(|(column, value)| ((*column).to_owned(), Value::String((*value).to_owned())))
                .collect::<BTreeMap<_, _>>(),
            InsertOptions {
                row_id: Some(RowUuid::from_bytes([n; 16])),
                ..Default::default()
            },
        ),
    )
    .unwrap()
    .mergeable_tx_id()
}

/// The row bytes of every note `db` reads, sorted.
fn ids(db: &Db) -> Vec<u8> {
    let prepared = db.prepare_query(&Query::from("notes")).unwrap();
    let mut ids: Vec<u8> = block_on(db.all(&prepared, ReadOpts::default()))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid().as_bytes()[0])
        .collect();
    ids.sort();
    ids
}

/// Row `n`'s `tag` as `db` reads it.
fn tag(db: &Db, n: u8) -> Option<Value> {
    let prepared = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.all(&prepared, ReadOpts::default()))
        .unwrap()
        .iter()
        .find(|row| row.row_uuid().as_bytes()[0] == n)
        .and_then(|row| {
            row.cells()
                .find(|(name, _)| *name == "tag")
                .and_then(|(_, value)| value.cloned())
        })
}

fn some(value: &str) -> Option<Value> {
    Some(Value::Nullable(Some(Box::new(Value::String(
        value.to_owned(),
    )))))
}

/// The reason the first `Rejected` event `stream` holds gives, if any.
fn rejection(stream: &mut jazz::db::SubscriptionStream) -> Option<String> {
    let mut rejected = None;
    while let Some(event) = stream.try_next_event() {
        if let SubscriptionEvent::Rejected { reason, .. } = event {
            rejected.get_or_insert(reason);
        }
    }
    rejected
}

/// #4443: a store that committed writes before it became a replica keeps
/// them and refuses its upstream, saying why on its remote reads: the
/// upstream's rows would otherwise overwrite them, and they never upload.
/// It stays so across a reopen.
#[test]
fn a_store_that_wrote_before_becoming_a_replica_refuses_its_upstream() {
    for server_rows in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let server = authority_at(v1(), &dir.path().join("server.sqlite"));
        if server_rows {
            insert(&server, 1, &[("title", "on the server")]);
        }
        let client_path = dir.path().join("client.sqlite");
        let client = open_at(v1(), 1, &client_path);
        insert(&client, 2, &[("title", "written standalone")]);
        let on_server = if server_rows { vec![1] } else { vec![] };

        for _ in 0..2 {
            let _link = link(&client, &server);
            let q = client.prepare_query(&Query::from("notes")).unwrap();
            let mut stream = block_on(client.subscribe(&q, ReadOpts::default())).unwrap();
            pump(&server, &[&client]);
            let reason = rejection(&mut stream).expect("the remote read says why");
            assert!(reason.contains("before it became a replica"), "{reason}");
            assert_eq!(ids(&client), vec![2]);
            assert_eq!(ids(&server), on_server);
        }
        drop(client);
        let client = open_at(v1(), 1, &client_path);
        let _link = link(&client, &server);
        let q = client.prepare_query(&Query::from("notes")).unwrap();
        let mut stream = block_on(client.subscribe(&q, ReadOpts::default())).unwrap();
        pump(&server, &[&client]);
        assert!(rejection(&mut stream).is_some());
        assert_eq!(ids(&client), vec![2]);
        assert_eq!(ids(&server), on_server);
    }
}

/// A store that becomes a replica before it writes uploads what it wrote
/// offline on its first connect, beside the rows the server holds.
#[test]
fn a_store_that_became_a_replica_before_writing_uploads_on_first_connect() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(v1(), &dir.path().join("server.sqlite"));
    insert(&server, 1, &[("title", "on the server")]);
    let client = open_at(v1(), 1, &dir.path().join("client.sqlite"));
    jazz::db::block_on(client.become_replica()).unwrap();
    insert(&client, 2, &[("title", "written offline")]);

    let _link = link(&client, &server);
    let q = client.prepare_query(&Query::from("notes")).unwrap();
    let mut stream = block_on(client.subscribe(&q, ReadOpts::default())).unwrap();
    pump(&server, &[&client]);

    assert_eq!(rejection(&mut stream), None);
    assert_eq!(ids(&server), vec![1, 2]);
    assert_eq!(ids(&client), vec![1, 2]);
}

/// A store that is a replica from the start and has written nothing yet
/// connects as any replica does.
#[test]
fn an_empty_store_connects_whenever_it_becomes_a_replica() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(v1(), &dir.path().join("server.sqlite"));
    insert(&server, 1, &[("title", "on the server")]);
    let client = open_at(v1(), 1, &dir.path().join("client.sqlite"));
    let _link = link(&client, &server);
    let q = client.prepare_query(&Query::from("notes")).unwrap();
    let mut stream = block_on(client.subscribe(&q, ReadOpts::default())).unwrap();
    pump(&server, &[&client]);
    insert(&client, 2, &[("title", "online")]);
    pump(&server, &[&client]);

    assert_eq!(rejection(&mut stream), None);
    assert_eq!(ids(&server), vec![1, 2]);
    assert_eq!(ids(&client), vec![1, 2]);
}

/// #4450: an offline client on v1 admits v2 ahead of its server and
/// writes through a v2 view. The write stays pending, its v2 column
/// included; once the server has v2 when the client syncs, it uploads.
#[test]
fn an_offline_view_write_uploads_once_the_server_has_its_version() {
    let dir = tempfile::tempdir().unwrap();
    let server_path = dir.path().join("server.sqlite");
    let server = authority_at(v1(), &server_path);
    insert(&server, 1, &[("title", "on the server")]);
    let client = open_at(v1(), 1, &dir.path().join("client.sqlite"));
    jazz::db::block_on(client.become_replica()).unwrap();
    block_on(client.admit_schema_with_lenses(v2(), &[lens()])).unwrap();
    let ahead = block_on(client.register_schema_view(v2())).unwrap();
    insert(&ahead, 2, &[("title", "ahead"), ("tag", "new")]);
    assert_eq!(tag(&ahead, 2), some("new"));

    let server = common::reinstall(server, &server_path, config(v2(), 0), vec![lens()]);
    let _link = link(&client, &server);
    let q = client.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(client.subscribe(&q, ReadOpts::default())).unwrap();
    pump(&server, &[&client]);

    assert_eq!(ids(&server), vec![1, 2]);
    assert_eq!(tag(&server, 2), some("new"));
    assert_eq!(ids(&client), vec![1, 2]);
    assert_eq!(tag(&ahead, 2), some("new"));
}

/// #4450: a write through a v2 view syncs to a server that still lacks
/// v2. The server refuses it loudly, with a typed reason (the app was
/// released ahead of its schema); the client drops it, and the session
/// goes on: reads are answered and writes after it upload.
#[test]
fn a_view_write_the_server_lacks_at_sync_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(v1(), &dir.path().join("server.sqlite"));
    insert(&server, 1, &[("title", "on the server")]);
    let client = open_at(v1(), 1, &dir.path().join("client.sqlite"));
    jazz::db::block_on(client.become_replica()).unwrap();
    block_on(client.admit_schema_with_lenses(v2(), &[lens()])).unwrap();
    let ahead = block_on(client.register_schema_view(v2())).unwrap();
    let refused = insert(&ahead, 2, &[("title", "ahead"), ("tag", "new")]);
    let after = insert(&client, 3, &[("title", "a plain v1 write after it")]);

    let _link = link(&client, &server);
    let q = client.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(client.subscribe(&q, ReadOpts::default())).unwrap();
    let error = fate(&server, &client, refused).expect_err("refused by the server");
    assert_eq!(
        error.reason,
        Some(Reason::SchemaVersionNotDeployed),
        "{error:?}"
    );
    fate(&server, &client, after).expect("uploads");
    insert(&server, 4, &[("title", "meanwhile")]);
    pump(&server, &[&client]);

    assert_eq!(ids(&server), vec![1, 3, 4]);
    assert_eq!(ids(&client), vec![1, 3, 4]);
    assert_eq!(remote_read(&server, &client), Some(Ok(vec![1, 3, 4])));
}

/// #4450: a client opened on v2 while its server knows only v1: a write
/// it syncs then is refused with a typed reason, never kept in silence.
#[test]
fn a_write_from_a_client_opened_ahead_of_its_server_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(v1(), &dir.path().join("server.sqlite"));
    insert(&server, 1, &[("title", "on the server")]);
    let client = open_at(v2(), 1, &dir.path().join("client.sqlite"));
    let _link = link(&client, &server);
    let q = client.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(client.subscribe(&q, ReadOpts::default())).unwrap();
    pump(&server, &[&client]);
    let tx = insert(&client, 2, &[("title", "ahead"), ("tag", "new")]);
    let error = fate(&server, &client, tx).expect_err("refused by the server");
    assert_eq!(
        error.reason,
        Some(Reason::SchemaVersionNotDeployed),
        "{error:?}"
    );
    assert_eq!(ids(&server), vec![1]);
    assert!(!ids(&client).contains(&2));
}

/// A client opened on v2 that writes offline uploads on its first sync
/// once its server has v2.
#[test]
fn a_client_opened_ahead_uploads_once_its_server_has_the_version() {
    let dir = tempfile::tempdir().unwrap();
    let server_path = dir.path().join("server.sqlite");
    let server = authority_at(v1(), &server_path);
    insert(&server, 1, &[("title", "on the server")]);
    // The app ships its versions and lenses, so the client names v2's
    // columns as its server will (SPEC 10.7).
    let client = block_on(Db::open_at(
        DbConfig::new(
            v2(),
            DbIdentity {
                node: NodeUuid::from_bytes([1; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )
        .with_migrations(vec![v1(), v2()], vec![lens()]),
        &dir.path().join("client.sqlite"),
        FileOptions::default(),
    ))
    .unwrap();
    jazz::db::block_on(client.become_replica()).unwrap();
    insert(&client, 2, &[("title", "ahead"), ("tag", "new")]);
    let server = common::reinstall(server, &server_path, config(v2(), 0), vec![lens()]);
    let _link = link(&client, &server);
    let q = client.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(client.subscribe(&q, ReadOpts::default())).unwrap();
    pump(&server, &[&client]);

    assert_eq!(ids(&server), vec![1, 2]);
    assert_eq!(tag(&server, 2), some("new"));
    assert_eq!(ids(&client), vec![1, 2]);
}

/// A commit names tables and columns by stored names, so one transaction
/// may write through views of different versions: a replica uploads it as
/// one commit, which lands whole once the server deploys the versions.
#[test]
fn a_replica_uploads_a_transaction_through_views_of_different_versions() {
    let dir = tempfile::tempdir().unwrap();
    let server_path = dir.path().join("server.sqlite");
    let server = authority_at(v1(), &server_path);
    let client = open_at(v1(), 1, &dir.path().join("client.sqlite"));
    let _link = link(&client, &server);
    pump(&server, &[&client]);
    block_on(client.admit_schema_with_lenses(v2(), &[lens()])).unwrap();
    let ahead = block_on(client.register_schema_view(v2())).unwrap();
    let cells = |cells: &[(&str, &str)]| {
        cells
            .iter()
            .map(|(column, value)| ((*column).to_owned(), Value::String((*value).to_owned())))
            .collect::<BTreeMap<_, _>>()
    };
    let row = |n: u8| InsertOptions {
        row_id: Some(RowUuid::from_bytes([n; 16])),
        ..Default::default()
    };

    let mixed = OpenTransactionId::new();
    block_on(client.begin_mergeable(mixed)).unwrap();
    block_on(
        client
            .tx_ref(mixed)
            .insert("notes", cells(&[("title", "v1")]), row(4)),
    )
    .unwrap();
    block_on(ahead.tx_ref(mixed).insert(
        "notes",
        cells(&[("title", "v2"), ("tag", "new")]),
        row(5),
    ))
    .unwrap();
    let tx = block_on(client.commit_mergeable_handle(mixed)).unwrap().0;
    assert_eq!(ids(&client), vec![4, 5]);
    // The server is redeployed at v2; a new transport replaces the old one.
    let server = common::reinstall(server, &server_path, config(v2(), 0), vec![lens()]);
    let _link = link(&client, &server);
    fate(&server, &client, tx).expect("the mixed transaction lands whole");
    assert_eq!(ids(&server), vec![4, 5]);
    assert_eq!(tag(&server, 5), some("new"));
}

fn cells(cells: &[(&str, &str)]) -> BTreeMap<String, Value> {
    cells
        .iter()
        .map(|(column, value)| ((*column).to_owned(), Value::String((*value).to_owned())))
        .collect()
}

fn row(n: u8) -> InsertOptions {
    InsertOptions {
        row_id: Some(RowUuid::from_bytes([n; 16])),
        ..Default::default()
    }
}

/// A `Remote` one-shot read of `notes` on `client`, pumping between
/// polls: the row bytes it answers, or why it failed; `None` while it
/// still waits.
fn remote_read(server: &Db, client: &Db) -> Option<Result<Vec<u8>, String>> {
    let prepared = client.prepare_query(&Query::from("notes")).unwrap();
    let opts = ReadOpts {
        tier: ReadTier::Remote,
        ..Default::default()
    };
    let mut read = pin!(client.all(&prepared, opts));
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    for _ in 0..20 {
        if let Poll::Ready(result) = read.as_mut().poll(&mut cx) {
            return Some(
                result
                    .map(|rows| rows.iter().map(|r| r.row_uuid().as_bytes()[0]).collect())
                    .map_err(|e| e.message),
            );
        }
        pump(server, &[client]);
    }
    None
}

/// Transaction `tx`'s fate at the server, pumping `client` and `server`
/// until it is known.
fn fate(server: &Db, client: &Db, tx: u64) -> Result<(), Error> {
    fate_by(client, tx, || pump(server, &[client]))
}

/// Transaction `tx`'s fate at the authority, calling `pump` until it is
/// known.
fn fate_by(client: &Db, tx: u64, mut pump: impl FnMut()) -> Result<(), Error> {
    let mut wait = pin!(client.wait_for_transaction(tx, DurabilityTier::Global));
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    for _ in 0..20 {
        if let Poll::Ready(result) = wait.as_mut().poll(&mut cx) {
            return result.map(drop);
        }
        pump();
    }
    panic!("transaction {tx} has no fate yet");
}

/// A `transaction` opened on the owner whose writes go through a view
/// uploads them by stored names, as does one mixing versions.
#[test]
fn a_transaction_uploads_under_the_version_its_writes_name() {
    let dir = tempfile::tempdir().unwrap();
    let server_path = dir.path().join("server.sqlite");
    let server = authority_at(v1(), &server_path);
    let client = open_at(v1(), 1, &dir.path().join("client.sqlite"));
    let _link = link(&client, &server);
    pump(&server, &[&client]);
    block_on(client.admit_schema_with_lenses(v2(), &[lens()])).unwrap();
    let ahead = block_on(client.register_schema_view(v2())).unwrap();

    let mixed = OpenTransactionId::new();
    block_on(client.begin_mergeable(mixed)).unwrap();
    block_on(
        client
            .tx_ref(mixed)
            .insert("notes", cells(&[("title", "v1")]), row(4)),
    )
    .unwrap();
    block_on(ahead.tx_ref(mixed).insert(
        "notes",
        cells(&[("title", "v2"), ("tag", "new")]),
        row(5),
    ))
    .unwrap();
    block_on(client.commit_mergeable_handle(mixed)).unwrap();
    assert_eq!(ids(&client), vec![4, 5]);

    let view_only = OpenTransactionId::new();
    block_on(client.begin_mergeable(view_only)).unwrap();
    block_on(ahead.tx_ref(view_only).insert(
        "notes",
        cells(&[("title", "v2"), ("tag", "new")]),
        row(6),
    ))
    .unwrap();
    block_on(client.commit_mergeable_handle(view_only)).unwrap();
    // The server is redeployed at v2; a new transport replaces the old one.
    let server = common::reinstall(server, &server_path, config(v2(), 0), vec![lens()]);
    let _link = link(&client, &server);
    pump(&server, &[&client]);
    assert_eq!(ids(&client), vec![4, 5, 6]);
    assert_eq!(ids(&server), vec![4, 5, 6]);
    assert_eq!(tag(&server, 5), some("new"));
    assert_eq!(tag(&server, 6), some("new"));
}

/// A stranded store answers no `Remote` read: its rows were never the
/// server's to confirm.
#[test]
fn a_stranded_store_refuses_remote_reads() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(v1(), &dir.path().join("server.sqlite"));
    insert(&server, 1, &[("title", "on the server")]);
    let client = open_at(v1(), 1, &dir.path().join("client.sqlite"));
    insert(&client, 2, &[("title", "standalone")]);
    let _link = link(&client, &server);
    pump(&server, &[&client]);
    let read = remote_read(&server, &client);
    assert!(
        matches!(&read, Some(Err(m)) if m.contains("before it became a replica")),
        "{read:?}"
    );
}

/// A reopened stranded store reads every row it holds: none of its own
/// versions is past a position it reads as of.
#[test]
fn a_reopened_stranded_store_reads_all_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(v1(), &dir.path().join("server.sqlite"));
    let path = dir.path().join("client.sqlite");
    {
        let client = open_at(v1(), 1, &path);
        insert(&client, 2, &[("title", "standalone")]);
        let _link = link(&client, &server);
        pump(&server, &[&client]);
        insert(&client, 3, &[("title", "after")]);
    }
    let client = open_at(v1(), 1, &path);
    assert_eq!(ids(&client), vec![2, 3]);
}

/// Schema work before a store becomes a replica writes no rows: the
/// store is not stranded.
#[test]
fn schema_work_before_becoming_a_replica_does_not_strand_a_store() {
    let dir = tempfile::tempdir().unwrap();
    let server_path = dir.path().join("server.sqlite");
    let server = authority_at(v1(), &server_path);
    insert(&server, 1, &[("title", "on the server")]);
    let client_path = dir.path().join("client.sqlite");
    let client = open_at(v1(), 1, &client_path);
    block_on(client.admit_schema_with_lenses(v2(), &[lens()])).unwrap();
    let client = common::reinstall(client, &client_path, config(v2(), 1), vec![lens()]);
    let server = common::reinstall(server, &server_path, config(v2(), 0), vec![lens()]);
    let _link = link(&client, &server);
    let q = client.prepare_query(&Query::from("notes")).unwrap();
    let mut stream = block_on(client.subscribe(&q, ReadOpts::default())).unwrap();
    pump(&server, &[&client]);
    assert_eq!(rejection(&mut stream), None);
    assert_eq!(remote_read(&server, &client), Some(Ok(vec![1])));
}

/// An offline write through a v2 view survives a reopen under v1
/// (without the view), and lands once the server has v2, `tag` included.
#[test]
fn a_pending_view_write_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let server_path = dir.path().join("server.sqlite");
    let server = authority_at(v1(), &server_path);
    insert(&server, 1, &[("title", "on the server")]);
    let path = dir.path().join("client.sqlite");
    {
        let client = open_at(v1(), 1, &path);
        jazz::db::block_on(client.become_replica()).unwrap();
        block_on(client.admit_schema_with_lenses(v2(), &[lens()])).unwrap();
        let ahead = block_on(client.register_schema_view(v2())).unwrap();
        insert(&ahead, 2, &[("title", "ahead"), ("tag", "new")]);
    }
    let client = open_at(v1(), 1, &path);
    let server = common::reinstall(server, &server_path, config(v2(), 0), vec![lens()]);
    let _link = link(&client, &server);
    let q = client.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(client.subscribe(&q, ReadOpts::default())).unwrap();
    pump(&server, &[&client]);
    assert_eq!(ids(&server), vec![1, 2]);
    assert_eq!(tag(&server, 2), some("new"));
    assert_eq!(ids(&client), vec![1, 2]);
}

/// Offline commits under v1, v2, v1, v2 upload in order on the first
/// connect to a server that admitted v2.
#[test]
fn interleaved_versions_upload_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let server_path = dir.path().join("server.sqlite");
    let server = authority_at(v1(), &server_path);
    let client = open_at(v1(), 1, &dir.path().join("client.sqlite"));
    jazz::db::block_on(client.become_replica()).unwrap();
    block_on(client.admit_schema_with_lenses(v2(), &[lens()])).unwrap();
    let ahead = block_on(client.register_schema_view(v2())).unwrap();
    insert(&client, 1, &[("title", "a")]);
    insert(&ahead, 2, &[("title", "b"), ("tag", "t2")]);
    insert(&client, 3, &[("title", "c")]);
    insert(&ahead, 4, &[("title", "d"), ("tag", "t4")]);
    let server = common::reinstall(server, &server_path, config(v2(), 0), vec![lens()]);
    let _link = link(&client, &server);
    let q = client.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(client.subscribe(&q, ReadOpts::default())).unwrap();
    pump(&server, &[&client]);
    assert_eq!(ids(&server), vec![1, 2, 3, 4]);
    assert_eq!(tag(&server, 2), some("t2"));
    assert_eq!(tag(&server, 4), some("t4"));
}

/// A write a stranded store makes after it became a replica never
/// uploads: a durable wait on it says why rather than hanging.
#[test]
fn a_stranded_store_fails_durable_waits() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(v1(), &dir.path().join("server.sqlite"));
    let client = open_at(v1(), 1, &dir.path().join("client.sqlite"));
    insert(&client, 2, &[("title", "standalone")]);
    let _link = link(&client, &server);
    pump(&server, &[&client]);
    let tx = insert(&client, 3, &[("title", "after")]);
    let error = fate(&server, &client, tx).expect_err("never uploads");
    assert!(
        error.message.contains("before it became a replica"),
        "{error:?}"
    );
}

/// A v1 write still pending when the client reopens under v2 (renaming
/// `title`) uploads under v1, the version it was written under.
#[test]
fn a_pending_write_uploads_under_its_version_after_an_upgrade() {
    use jazz::protocol::LensOp;
    let renamed = || {
        compile_schema(
            &SchemaBuilder::new()
                .table(
                    TableSchemaBuilder::new("notes")
                        .column("heading", ColumnType::Text)
                        .policies(allow_all_policies()),
                )
                .build(),
        )
    };
    let rename = MigrationLens::new(
        v1().version_id(),
        renamed().version_id(),
        vec![TableLens {
            source_table: "notes".into(),
            target_table: "notes".into(),
            ops: vec![LensOp::RenameColumn {
                from: "title".into(),
                to: "heading".into(),
            }],
        }],
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(v1(), &dir.path().join("server.sqlite"));
    block_on(server.admit_schema_with_lenses(renamed(), std::slice::from_ref(&rename))).unwrap();
    let client_path = dir.path().join("client.sqlite");
    let client = open_at(v1(), 1, &client_path);
    jazz::db::block_on(client.become_replica()).unwrap();
    let tx = insert(&client, 7, &[("title", "offline v1 write")]);
    let client = common::reinstall(client, &client_path, config(renamed(), 1), vec![rename]);
    let _link = link(&client, &server);
    fate(&server, &client, tx).expect("uploads under v1");
    assert_eq!(ids(&server), vec![7]);
    assert_eq!(ids(&client), vec![7]);
}

fn open_mem(schema: JazzSchema, node: u8) -> Db {
    block_on(Db::open(DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap()
}

/// Tick tab, worker and core in turn.
fn pump3(core: &Db, worker: &Db, tab: &Db) {
    for _ in 0..6 {
        block_on(tab.tick()).unwrap();
        block_on(worker.tick()).unwrap();
        block_on(core.tick()).unwrap();
        block_on(worker.tick()).unwrap();
        block_on(tab.tick()).unwrap();
    }
}

/// A tab on v1 relayed by `worker`, with a v2 view.
fn tab_on(worker: &Db) -> (Db, Db, jazz::db::Upstream) {
    let tab = open_mem(v1(), 0xa1);
    jazz::db::block_on(tab.set_non_durable_client());
    jazz::db::block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
    let link = link(&tab, worker);
    block_on(tab.admit_schema_with_lenses(v2(), &[lens()])).unwrap();
    let ahead = block_on(tab.register_schema_view(v2())).unwrap();
    (tab, ahead, link)
}

/// A worker that mirrored v2 in an earlier page load and reopens under v1
/// holds v2 again from its upstream: a tab's write through a v2 view
/// lands, and so does the plain write after it.
#[test]
fn a_reopened_worker_relays_a_view_write_its_core_has() {
    for reopened in [false, true] {
        relay_view_write(reopened);
    }
}

fn relay_view_write(reopened: bool) {
    let dir = tempfile::tempdir().unwrap();
    let core = authority_at(v1(), &dir.path().join("core.sqlite"));
    block_on(core.admit_schema_with_lenses(v2(), &[lens()])).unwrap();
    insert(&core, 1, &[("title", "core")]);
    let path = dir.path().join("worker.sqlite");
    if reopened {
        let worker = open_at(v1(), 0xa0, &path);
        let _link = link(&worker, &core);
        jazz::db::block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
        let q = worker.prepare_query(&Query::from("notes")).unwrap();
        let _sub = block_on(worker.subscribe(&q, ReadOpts::default())).unwrap();
        pump(&core, &[&worker]);
    }
    let worker = open_at(v1(), 0xa0, &path);
    let _link = link(&worker, &core);
    jazz::db::block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
    let (tab, ahead, _tab_link) = tab_on(&worker);
    let q = tab.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(tab.subscribe(&q, ReadOpts::default())).unwrap();
    pump3(&core, &worker, &tab);
    let view_write = insert(&ahead, 2, &[("title", "a"), ("tag", "t")]);
    let plain = insert(&tab, 3, &[("title", "b")]);
    fate_by(&tab, view_write, || pump3(&core, &worker, &tab)).expect("lands");
    fate_by(&tab, plain, || pump3(&core, &worker, &tab)).expect("lands");
    assert_eq!(ids(&core), vec![1, 2, 3]);
    let core_v2 = block_on(core.register_schema_view(v2())).unwrap();
    assert_eq!(tag(&core_v2, 2), some("t"), "reopened: {reopened}");
}

/// A tab's write through a v2 view, relayed by a worker whose core lacks
/// v2, is refused with the typed reason once the worker has its core's
/// catalogue; the plain write after it lands.
#[test]
fn a_relayed_view_write_its_core_lacks_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let core = authority_at(v1(), &dir.path().join("core.sqlite"));
    insert(&core, 1, &[("title", "core")]);
    let worker = open_at(v1(), 0xa0, &dir.path().join("worker.sqlite"));
    let _link = link(&worker, &core);
    jazz::db::block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
    let (tab, ahead, _tab_link) = tab_on(&worker);
    let q = tab.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(tab.subscribe(&q, ReadOpts::default())).unwrap();
    let view_write = insert(&ahead, 2, &[("title", "a"), ("tag", "t")]);
    let plain = insert(&tab, 3, &[("title", "b")]);
    let error = fate_by(&tab, view_write, || pump3(&core, &worker, &tab)).expect_err("refused");
    assert_eq!(
        error.reason,
        Some(Reason::SchemaVersionNotDeployed),
        "{error:?}"
    );
    fate_by(&tab, plain, || pump3(&core, &worker, &tab)).expect("lands");
    assert_eq!(ids(&core), vec![1, 3]);
    assert_eq!(ids(&tab), vec![1, 3]);
}

/// A worker that learned its core's catalogue, then went offline, does
/// not refuse a tab's write through a version the core deployed meanwhile:
/// it stays pending, and lands once the worker reconnects.
#[test]
fn an_offline_worker_keeps_a_view_write_pending() {
    let dir = tempfile::tempdir().unwrap();
    let core_path = dir.path().join("core.sqlite");
    let core = authority_at(v1(), &core_path);
    let worker = open_at(v1(), 0xa0, &dir.path().join("worker.sqlite"));
    jazz::db::block_on(worker.become_replica()).unwrap();
    let up = link(&worker, &core);
    jazz::db::block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
    let (tab, ahead, _tab_link) = tab_on(&worker);
    let q = tab.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(tab.subscribe(&q, ReadOpts::default())).unwrap();
    pump3(&core, &worker, &tab);
    assert!(worker.detach_connection(&up));
    // While the worker is offline, the core is redeployed at v2.
    let core = common::reinstall(core, &core_path, config(v2(), 0), vec![lens()]);
    let tx = insert(&ahead, 2, &[("title", "a"), ("tag", "t")]);
    {
        let mut wait = pin!(tab.wait_for_transaction(tx, DurabilityTier::Global));
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        for _ in 0..5 {
            assert!(wait.as_mut().poll(&mut cx).is_pending(), "decided offline");
            pump3(&core, &worker, &tab);
        }
    }
    let _up = link(&worker, &core);
    fate_by(&tab, tx, || pump3(&core, &worker, &tab)).expect("lands");
    assert_eq!(ids(&core), vec![2]);
    assert_eq!(tag(&core, 2), some("t"));
}

/// v1 with `title` defaulting to "untitled": a version that changes only
/// a default, adding no stored column.
fn v1_defaulted() -> JazzSchema {
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column_with_default(
                        "title",
                        ColumnType::Text,
                        jazz::tools::Value::Text("untitled".into()),
                    )
                    .policies(allow_all_policies()),
            )
            .build(),
    )
}

/// SPEC 8.9: a write through a view of a version the server lacks, from a
/// session on a deployed one, that names only stored columns the server
/// holds says all it means by them: the server validates it under its
/// current schema and applies it, its writer's default included.
#[test]
fn a_view_write_naming_only_stored_columns_the_server_holds_applies() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(v1(), &dir.path().join("server.sqlite"));
    let client = open_at(v1(), 1, &dir.path().join("client.sqlite"));
    let _link = link(&client, &server);
    pump(&server, &[&client]);
    let to_defaulted = MigrationLens::new(
        v1().version_id(),
        v1_defaulted().version_id(),
        vec![TableLens {
            source_table: "notes".into(),
            target_table: "notes".into(),
            ops: vec![],
        }],
    )
    .unwrap();
    block_on(client.admit_schema_with_lenses(v1_defaulted(), &[to_defaulted])).unwrap();
    let defaulted = block_on(client.register_schema_view(v1_defaulted())).unwrap();
    let tx = insert(&defaulted, 2, &[]);
    fate(&server, &client, tx).expect("applied under the server's current schema");
    assert_eq!(ids(&server), vec![2]);
    let prepared = server.prepare_query(&Query::from("notes")).unwrap();
    let titles: Vec<_> = block_on(server.all(&prepared, ReadOpts::default()))
        .unwrap()
        .iter()
        .flat_map(|row| {
            row.cells()
                .filter(|(name, _)| *name == "title")
                .filter_map(|(_, value)| value.cloned())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(titles, vec![Value::String("untitled".into())]);
}

// ---- a store opened without tables ----------------------------------------

/// A [`Pipe`] between two of this build that counts the commits it takes.
/// `merges`: whether the link merges encrypted text.
struct Wire {
    pipe: Pipe,
    commits: Rc<RefCell<usize>>,
    merges: bool,
}

impl Transport for Wire {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if matches!(message, SyncMessage::Commit { .. }) {
            *self.commits.borrow_mut() += 1;
        }
        self.pipe.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.pipe.try_recv()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        let all = jazz::wire::current_wire_features();
        if self.merges {
            all
        } else {
            all & !jazz::wire::FEATURE_ENCRYPTED_TEXT_MERGE
        }
    }

    fn features_known(&self) -> bool {
        true
    }
}

/// `client` connected to `server` by a [`Wire`], and the commits it sent.
fn wire(client: &Db, server: &Db, merges: bool) -> (jazz::db::Upstream, Rc<RefCell<usize>>) {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let commits = Rc::new(RefCell::new(0));
    let end = |out: &Rc<RefCell<VecDeque<SyncMessage>>>, inbound: &Rc<RefCell<_>>| {
        Box::new(Wire {
            pipe: Pipe {
                out: out.clone(),
                inbound: inbound.clone(),
            },
            commits: commits.clone(),
            merges,
        })
    };
    let link = block_on(client.connect_upstream(end(&up, &down)));
    server
        .accept_subscriber(end(&down, &up), AuthorSubject::SYSTEM)
        .unwrap();
    (link, commits)
}

/// The client's store at `path`, opened by a host that doesn't know its
/// app's schema.
fn open_without_tables(path: &Path) -> Db {
    let client = open_at(compile_schema(&SchemaBuilder::new().build()), 1, path);
    block_on(client.become_replica()).unwrap();
    client
}

/// A client's closed store with one unsent note of v1 and, after the app's
/// migration, one of v2. `synced`: it synced with `server` before.
fn unsent_of_two_versions(path: &Path, server: &Db, synced: bool) {
    let client = open_at(v1(), 1, path);
    block_on(client.become_replica()).unwrap();
    if synced {
        let _link = link(&client, server);
        pump(server, &[&client]);
    }
    insert(&client, 2, &[("title", "of v1")]);
    let client = common::reinstall(client, path, config(v2(), 1), vec![lens()]);
    block_on(client.become_replica()).unwrap();
    insert(&client, 3, &[("title", "of v2"), ("tag", "new")]);
    assert_eq!(client.pending_upload_count(), 2);
}

/// A store opened without tables uploads what it holds of every version its
/// server has, also one the app never opened, and the app then opens it as
/// before.
#[test]
fn a_store_opened_without_tables_uploads_what_it_holds() {
    for synced in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (server_path, path) = (dir.path().join("server"), dir.path().join("client"));
        let server = authority_at(v1(), &server_path);
        insert(&server, 1, &[("title", "on the server")]);
        unsent_of_two_versions(&path, &server, synced);
        let server = common::reinstall(server, &server_path, config(v2(), 0), vec![lens()]);

        let client = open_without_tables(&path);
        assert_eq!(client.pending_upload_count(), 2);
        let (_link, commits) = wire(&client, &server, true);
        pump(&server, &[&client]);
        assert_eq!(client.pending_upload_count(), 0);
        assert_eq!(client.upload_status().rejected, 0);
        assert_eq!(*commits.borrow(), 2);
        assert_eq!(ids(&server), [1, 2, 3]);
        assert_eq!(tag(&server, 3), some("new"));

        drop((_link, client));
        let client = open_at(v2(), 1, &path);
        assert!(ids(&client).ends_with(&[2, 3]));
        assert_eq!(tag(&client, 3), some("new"));
    }
}

/// A store that holds a version its server lacks sends nothing while it is
/// open without tables, so nothing is refused. It uploads once the server has
/// that version.
#[test]
fn a_store_opened_without_tables_waits_for_a_version_its_server_lacks() {
    for synced in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (server_path, path) = (dir.path().join("server"), dir.path().join("client"));
        let server = authority_at(v1(), &server_path);
        unsent_of_two_versions(&path, &server, synced);

        let client = open_without_tables(&path);
        let (up, commits) = wire(&client, &server, true);
        pump(&server, &[&client]);
        assert_eq!(*commits.borrow(), 0);
        assert_eq!(client.pending_upload_count(), 2);
        assert_eq!(client.upload_status().rejected, 0);
        drop((up, client));

        let server = common::reinstall(server, &server_path, config(v2(), 0), vec![lens()]);
        let client = open_without_tables(&path);
        let _link = wire(&client, &server, true);
        pump(&server, &[&client]);
        assert_eq!(client.pending_upload_count(), 0);
        assert_eq!(client.upload_status().rejected, 0);
        assert_eq!(ids(&server), [2, 3]);
    }
}

/// No schema says which columns are encrypted: on a link that merges no
/// encrypted text, the server would refuse such a column's write for good.
#[test]
fn a_store_opened_without_tables_waits_for_a_link_that_merges_encrypted_text() {
    let dir = tempfile::tempdir().unwrap();
    let (server_path, path) = (dir.path().join("server"), dir.path().join("client"));
    let server = authority_at(v1(), &server_path);
    unsent_of_two_versions(&path, &server, true);
    let server = common::reinstall(server, &server_path, config(v2(), 0), vec![lens()]);
    let client = open_without_tables(&path);
    let (link, commits) = wire(&client, &server, false);
    pump(&server, &[&client]);
    assert_eq!((*commits.borrow(), client.pending_upload_count()), (0, 2));
    drop(link);
    let _link = wire(&client, &server, true);
    pump(&server, &[&client]);
    assert_eq!(client.pending_upload_count(), 0);
    assert_eq!(ids(&server), [2, 3]);
}

/// v1 as an encrypted app has it, with one of Jazz's system tables.
fn encrypted_v1() -> JazzSchema {
    let table = |name: &str, column: &str| {
        TableSchemaBuilder::new(name)
            .column(column, ColumnType::Text)
            .policies(allow_all_policies())
    };
    compile_schema(
        &SchemaBuilder::new()
            .table(table("notes", "title"))
            .table(table("__e2ee_spaces", "space"))
            .build(),
    )
}

/// Only an encrypted app's own client can tell which of its writes must wait
/// for their key: its store sends none while it is open without tables, and
/// all of them once the app opens it.
#[test]
fn a_store_opened_without_tables_keeps_an_encrypted_apps_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("client");
    let server = authority_at(encrypted_v1(), &dir.path().join("server"));
    let client = open_at(encrypted_v1(), 1, &path);
    block_on(client.become_replica()).unwrap();
    insert(&client, 2, &[("title", "unsent")]);
    drop(client);

    let client = open_without_tables(&path);
    let (link, commits) = wire(&client, &server, true);
    pump(&server, &[&client]);
    assert_eq!((*commits.borrow(), client.pending_upload_count()), (0, 1));
    drop((link, client));

    let client = open_at(encrypted_v1(), 1, &path);
    block_on(client.become_replica()).unwrap();
    let _link = wire(&client, &server, true);
    pump(&server, &[&client]);
    assert_eq!(client.pending_upload_count(), 0);
    assert_eq!(ids(&server), [2]);
}

/// A write made before the app had encryption was never sealed: it uploads
/// although the server's version is an encrypted one by now. Where the store
/// doesn't record which version made it, it waits.
#[test]
fn a_store_opened_without_tables_uploads_writes_from_before_encryption() {
    for recorded in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let (server_path, path) = (dir.path().join("server"), dir.path().join("client"));
        let server = authority_at(v1(), &server_path);
        let client = open_at(v1(), 1, &path);
        block_on(client.become_replica()).unwrap();
        insert(&client, 2, &[("title", "unsent")]);
        drop(client);
        if !recorded {
            let forget = "DELETE FROM _jazz_meta WHERE k = 'pending_versions.v1'";
            let store = rusqlite::Connection::open(&path).unwrap();
            assert_eq!(store.execute(forget, []).unwrap(), 1);
        }
        let lens = MigrationLens::new(
            v1().version_id(),
            encrypted_v1().version_id(),
            vec![TableLens {
                source_table: "notes".into(),
                target_table: "notes".into(),
                ops: vec![],
            }],
        )
        .unwrap();
        let server = common::reinstall(server, &server_path, config(encrypted_v1(), 0), vec![lens]);

        let client = open_without_tables(&path);
        let (_link, commits) = wire(&client, &server, true);
        pump(&server, &[&client]);
        assert_eq!(*commits.borrow(), usize::from(recorded));
        assert_eq!(client.pending_upload_count(), usize::from(!recorded));
        let uploaded: &[u8] = if recorded { &[2] } else { &[] };
        assert_eq!(ids(&server), uploaded);
    }
}

/// A new store opened without tables has nothing to send, and the app opens
/// it as a new one afterwards.
#[test]
fn an_empty_store_opened_without_tables_stays_usable() {
    let dir = tempfile::tempdir().unwrap();
    let server = authority_at(v1(), &dir.path().join("server"));
    insert(&server, 1, &[("title", "on the server")]);
    let path = dir.path().join("client");
    let client = open_without_tables(&path);
    let (up, commits) = wire(&client, &server, true);
    pump(&server, &[&client]);
    assert_eq!((*commits.borrow(), client.pending_upload_count()), (0, 0));
    drop((up, client));

    let client = open_at(v1(), 1, &path);
    let _link = link(&client, &server);
    let q = client.prepare_query(&Query::from("notes")).unwrap();
    let _sub = block_on(client.subscribe(&q, ReadOpts::default())).unwrap();
    insert(&client, 2, &[("title", "mine")]);
    pump(&server, &[&client]);
    assert_eq!(ids(&client), [1, 2]);
    assert_eq!(ids(&server), [1, 2]);
}
