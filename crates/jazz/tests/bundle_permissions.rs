//! Sessions pinned to a published permissions bundle are governed by its
//! policies, whatever the store's own schema allows: two deployments of an
//! app serve their own sessions side by side, and a rollback is publishing
//! the older bundle again.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use crate::common::duplex_transport;

use std::collections::BTreeMap;

use duplex_transport::duplex;
use jazz::catalogue::BundleId;
use jazz::db::{Db, DbConfig, DbIdentity, FileOptions, ReadOpts, ReadTier, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::public_schema::Schema as PublicSchema;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TableSchemaBuilder};

use common::{compile_schema, read_and_allow_all_writes};

fn users(read: PolicyExpr) -> PublicSchema {
    SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("users")
                .column("name", ColumnType::Text)
                .policies(read_and_allow_all_writes(read)),
        )
        .build()
}

fn config(node: u8, author: AuthorSubject, read: PolicyExpr) -> DbConfig {
    DbConfig::new(
        compile_schema(&users(read)),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

/// An authority whose own schema reads everything, with one seeded row.
fn server_with_row(db: Db) -> (Db, RowUuid) {
    jazz::db::block_on(db.set_authority()).unwrap();
    let row = RowUuid::from_bytes([7; 16]);
    jazz::db::block_on(db.insert(
        "users",
        BTreeMap::from([("name".to_owned(), Value::String("ada".into()))]),
        jazz::db::InsertOptions {
            row_id: Some(row),
            identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
            ..Default::default()
        },
    ))
    .unwrap();
    (db, row)
}

fn client(node: u8, author: AuthorSubject) -> Db {
    block_on(Db::open(config(node, author, PolicyExpr::True))).unwrap()
}

fn local(db: &Db) -> Vec<RowUuid> {
    let prepared = db.prepare_query(&Query::from("users")).unwrap();
    let opts = ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    };
    block_on(db.all(&prepared, opts))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect()
}

fn pump(server: &Db, clients: &[&Db]) {
    for _ in 0..4 {
        for client in clients {
            block_on(client.tick()).unwrap();
        }
        block_on(server.tick()).unwrap();
    }
    for client in clients {
        block_on(client.tick()).unwrap();
    }
}

/// A client of `server` as `author`, pinned to `bundle`, subscribed to
/// every user.
fn pinned(server: &Db, node: u8, author: AuthorSubject, bundle: BundleId) -> (Db, impl Sized) {
    let db = client(node, author);
    let (client_side, server_side) = duplex();
    let upstream = block_on(db.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, author, None, Some(bundle))
        .unwrap();
    let prepared = db.prepare_query(&Query::from("users")).unwrap();
    let stream = block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap();
    (db, (upstream, stream))
}

#[test]
fn two_bundles_govern_their_own_sessions_side_by_side() {
    let (server, row) = server_with_row(
        block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap(),
    );
    let open = block_on(server.publish_bundle(&users(PolicyExpr::True))).unwrap();
    let closed = block_on(server.publish_bundle(&users(PolicyExpr::False))).unwrap();
    assert_ne!(open, closed, "different policies are different bundles");

    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let bob = AuthorSubject::for_test_bytes([0x66; 16]);
    let (on_open, _a) = pinned(&server, 1, alice, open);
    let (on_closed, _b) = pinned(&server, 2, bob, closed);
    pump(&server, &[&on_open, &on_closed]);
    assert_eq!(local(&on_open), [row], "the open bundle reads the row");
    assert_eq!(local(&on_closed), [], "the closed bundle does not");

    // Publishing another bundle activates nothing: both keep their own.
    let _later = block_on(server.publish_bundle(&users(PolicyExpr::eq_session(
        "name",
        vec!["user".to_owned()],
    ))))
    .unwrap();
    pump(&server, &[&on_open, &on_closed]);
    assert_eq!(local(&on_open), [row]);
    assert_eq!(local(&on_closed), []);
}

#[test]
fn rolling_back_publishes_the_same_bundle_again() {
    let (server, row) = server_with_row(
        block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap(),
    );
    let first = block_on(server.publish_bundle(&users(PolicyExpr::True))).unwrap();
    let _second = block_on(server.publish_bundle(&users(PolicyExpr::False))).unwrap();
    let again = block_on(server.publish_bundle(&users(PolicyExpr::True))).unwrap();
    assert_eq!(again, first, "a bundle is addressed by its content");
    assert_eq!(server.catalogue().unwrap().bundles.len(), 2);

    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let (db, _keep) = pinned(&server, 1, alice, again);
    pump(&server, &[&db]);
    assert_eq!(local(&db), [row]);
}

#[test]
fn a_bundle_this_store_never_published_is_refused() {
    let server = block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap();
    jazz::db::block_on(server.set_authority()).unwrap();
    let (_client_side, server_side) = duplex();
    let error = server
        .accept_pinned_subscriber(
            server_side,
            AuthorSubject::for_test_bytes([0x55; 16]),
            None,
            Some(BundleId([9; 32])),
        )
        .unwrap_err();
    assert!(error.to_string().contains("not published"), "{error}");
}

#[test]
fn a_bundle_whose_write_schema_was_never_admitted_is_refused() {
    let server = block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap();
    jazz::db::block_on(server.set_authority()).unwrap();
    // Its schema has a column the store never admitted.
    let unadmitted = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("users")
                .column("name", ColumnType::Text)
                .column("nickname", ColumnType::Text)
                .policies(read_and_allow_all_writes(PolicyExpr::True)),
        )
        .build();
    let bundle = block_on(server.publish_bundle(&unadmitted)).unwrap();
    let (_client_side, server_side) = duplex();
    let error = server
        .accept_pinned_subscriber(
            server_side,
            AuthorSubject::for_test_bytes([0x55; 16]),
            None,
            Some(bundle),
        )
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("never admitted its write schema"),
        "{error}"
    );
}

#[test]
fn a_store_that_serves_bundles_refuses_unpinned_policy_sessions() {
    let (server, _row) = server_with_row(
        block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap(),
    );
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    // Before any bundle, an unpinned session still opens under the
    // current permissions.
    let (_client_side, server_side) = duplex();
    server
        .accept_pinned_subscriber(server_side, alice, None, None)
        .unwrap();

    block_on(server.publish_bundle(&users(PolicyExpr::True))).unwrap();
    let (_client_side, server_side) = duplex();
    let error = server
        .accept_pinned_subscriber(server_side, alice, None, None)
        .unwrap_err();
    assert!(
        error.to_string().contains("served through createJazz"),
        "{error}"
    );

    // The trusted backend's own sessions need no pin.
    let (_client_side, server_side) = duplex();
    server
        .accept_pinned_subscriber(server_side, AuthorSubject::SYSTEM, None, None)
        .unwrap();
}

#[test]
fn bundles_govern_sessions_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    let open = |read| {
        block_on(Db::open_at(
            config(0, AuthorSubject::SYSTEM, read),
            &path,
            FileOptions::default(),
        ))
        .unwrap()
    };
    let closed = {
        let (server, _) = server_with_row(open(PolicyExpr::True));
        block_on(server.publish_bundle(&users(PolicyExpr::False))).unwrap()
    };
    // Reopened with a schema that reads everything: the pinned session
    // still reads by its bundle.
    let server = open(PolicyExpr::True);
    jazz::db::block_on(server.set_authority()).unwrap();
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let (db, _keep) = pinned(&server, 1, alice, closed);
    pump(&server, &[&db]);
    assert_eq!(local(&db), []);
}

#[test]
fn a_pinned_session_writes_by_its_bundle() {
    let server = block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap();
    jazz::db::block_on(server.set_authority()).unwrap();
    let mut no_inserts = users(PolicyExpr::True);
    for table in no_inserts.values_mut() {
        table.policies.insert.with_check = Some(PolicyExpr::False);
    }
    let bundle = block_on(server.publish_bundle(&no_inserts)).unwrap();
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let (db, _keep) = pinned(&server, 1, alice, bundle);
    let written = block_on(db.insert(
        "users",
        BTreeMap::from([("name".to_owned(), Value::String("eve".into()))]),
        Default::default(),
    ));
    pump(&server, &[&db]);
    let _ = written;
    assert_eq!(
        server.catalogue().unwrap().bundles.len(),
        1,
        "nothing else was published"
    );
    let prepared = server.prepare_query(&Query::from("users")).unwrap();
    let rows = block_on(server.all(&prepared, ReadOpts::default())).unwrap();
    assert!(rows.is_empty(), "the bundle refused alice's insert");
}

/// Poll `future`, pumping `server` and `clients` between polls.
fn drive<T>(server: &Db, clients: &[&Db], future: impl std::future::Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    for _ in 0..64 {
        if let std::task::Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        pump(server, clients);
    }
    panic!("operation did not complete");
}

/// The authority validates a pinned session's serializable reads by the
/// session's bundle: a store whose own schema reads nothing must not see
/// the bundle-readable rows the session read as changed.
#[test]
fn a_pinned_sessions_serializable_reads_validate_by_its_bundle() {
    let (server, row) = server_with_row(
        block_on(Db::open(config(
            0,
            AuthorSubject::SYSTEM,
            PolicyExpr::False,
        )))
        .unwrap(),
    );
    let bundle = block_on(server.publish_bundle(&users(PolicyExpr::True))).unwrap();
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let (db, _keep) = pinned(&server, 1, alice, bundle);
    pump(&server, &[&db]);
    assert_eq!(local(&db), [row], "the bundle reads the row");

    let open = jazz::tools::OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let everyone = db.prepare_query(&Query::from("users")).unwrap();
    let read = drive(&server, &[&db], db.tx_ref(open).all_prepared(&everyone)).unwrap();
    assert_eq!(read.len(), 1);
    drive(
        &server,
        &[&db],
        db.tx_ref(open).insert(
            "users",
            BTreeMap::from([("name".to_owned(), Value::String("bea".into()))]),
            Default::default(),
        ),
    )
    .unwrap();
    let receipt = drive(&server, &[&db], db.commit_serializable_handle(open)).unwrap();
    drive(
        &server,
        &[&db],
        db.wait_for_transaction(receipt.0, jazz::tx::DurabilityTier::Global),
    )
    .expect("its reads still hold under its bundle");
}

/// A duplex that counts the row images the server ships.
struct CountingPipe {
    out: std::rc::Rc<std::cell::RefCell<std::collections::VecDeque<jazz::db::SyncMessage>>>,
    inbound: std::rc::Rc<std::cell::RefCell<std::collections::VecDeque<jazz::db::SyncMessage>>>,
    shipped: Option<std::rc::Rc<std::cell::Cell<usize>>>,
}

impl jazz::db::Transport for CountingPipe {
    fn send(&mut self, message: jazz::db::SyncMessage) -> Result<(), jazz::db::TransportError> {
        if let (Some(count), jazz::db::SyncMessage::Rows { images, .. }) = (&self.shipped, &message)
        {
            count.set(count.get() + images.len());
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<jazz::db::SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

/// (client side, server side, rows the server side shipped).
/// Client side, server side, and the count of messages sent through.
type CountingPipeEnds = (
    Box<dyn jazz::db::Transport>,
    Box<dyn jazz::db::Transport>,
    std::rc::Rc<std::cell::Cell<usize>>,
);

fn counting_pipe() -> CountingPipeEnds {
    let up = std::rc::Rc::default();
    let down = std::rc::Rc::default();
    let shipped = std::rc::Rc::new(std::cell::Cell::new(0));
    (
        Box::new(CountingPipe {
            out: std::rc::Rc::clone(&up),
            inbound: std::rc::Rc::clone(&down),
            shipped: None,
        }),
        Box::new(CountingPipe {
            out: down,
            inbound: up,
            shipped: Some(std::rc::Rc::clone(&shipped)),
        }),
        shipped,
    )
}

/// An authority with `rows` users and two published bundles: one that
/// reads every user and one that reads none.
fn server_with_users(rows: u8) -> (Db, BundleId, BundleId) {
    let server = block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap();
    jazz::db::block_on(server.set_authority()).unwrap();
    for n in 0..rows {
        jazz::db::block_on(server.insert(
            "users",
            BTreeMap::from([("name".to_owned(), Value::String(format!("user {n}")))]),
            jazz::db::InsertOptions {
                row_id: Some(RowUuid::from_bytes([n + 1; 16])),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    let open = block_on(server.publish_bundle(&users(PolicyExpr::True))).unwrap();
    let closed = block_on(server.publish_bundle(&users(PolicyExpr::False))).unwrap();
    (server, open, closed)
}

/// Reconnect `db`'s upstream to `server`, pinned to `bundle`: the rows
/// the server shipped while `pump` ran.
fn reconnect_pinned(
    server: &Db,
    db: &Db,
    author: AuthorSubject,
    bundle: BundleId,
    upstream: &jazz::db::Upstream,
) -> (usize, jazz::db::Upstream) {
    reconnect_with(server, db, author, None, bundle, upstream)
}

/// Reconnect `db`'s upstream to `server` with `claims`, pinned to
/// `bundle`: the rows the server shipped while `pump` ran.
fn reconnect_with(
    server: &Db,
    db: &Db,
    author: AuthorSubject,
    claims: Option<BTreeMap<String, Value>>,
    bundle: BundleId,
    upstream: &jazz::db::Upstream,
) -> (usize, jazz::db::Upstream) {
    assert!(db.detach_connection(upstream));
    let (client_side, server_side, shipped) = counting_pipe();
    let upstream = block_on(db.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, author, claims, Some(bundle))
        .unwrap();
    pump(server, &[db]);
    (shipped.get(), upstream)
}

/// A pinned session that reconnects under the bundle it settled under
/// resumes from where it settled: nothing that did not change ships again.
#[test]
fn a_pinned_session_resumes_under_the_same_bundle() {
    let (server, open, _) = server_with_users(20);
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let db = client(1, alice);
    let (client_side, server_side, shipped) = counting_pipe();
    let upstream = block_on(db.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, alice, None, Some(open))
        .unwrap();
    let prepared = db.prepare_query(&Query::from("users")).unwrap();
    let _stream = block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &[&db]);
    assert_eq!(shipped.get(), 20, "the first opening ships every row");
    assert_eq!(local(&db).len(), 20);

    let (shipped, _upstream) = reconnect_pinned(&server, &db, alice, open, &upstream);
    assert_eq!(
        shipped, 0,
        "a caught-up resume under the same bundle ships nothing"
    );
    assert_eq!(local(&db).len(), 20);
}

/// Under another bundle, a session resumes from what its old bundle
/// showed: rows the new bundle reads arrive and rows it does not are
/// dropped, though none of them changed.
#[test]
fn a_pinned_session_under_another_bundle_gains_and_drops_rows() {
    let (server, open, closed) = server_with_users(5);
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let db = client(1, alice);
    let (client_side, server_side, _) = counting_pipe();
    let upstream = block_on(db.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, alice, None, Some(closed))
        .unwrap();
    let prepared = db.prepare_query(&Query::from("users")).unwrap();
    let _stream = block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &[&db]);
    assert_eq!(local(&db), [], "the closed bundle reads no user");

    // Now under the bundle that reads every user: nothing changed since
    // the last settle, yet every row is the session's to read.
    let (shipped, upstream) = reconnect_pinned(&server, &db, alice, open, &upstream);
    assert_eq!(shipped, 5);
    assert_eq!(local(&db).len(), 5);

    // And back: the rows the closed bundle hides leave the replica.
    let (_, _upstream) = reconnect_pinned(&server, &db, alice, closed, &upstream);
    assert_eq!(local(&db), []);
}

/// Claims are part of what a session's reads are evaluated under: under
/// a bundle whose policy reads a claim, a session that reconnects with the
/// same claims resumes with the same rows, and one whose claim changed
/// opens fresh, so the rows the new claim hides leave and the rows it
/// reads arrive, though none of them changed.
#[test]
fn a_session_with_claims_resumes_only_with_the_same_claims() {
    let server = block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap();
    jazz::db::block_on(server.set_authority()).unwrap();
    let teams = ["red", "red", "red", "blue", "blue"];
    for (n, team) in teams.iter().enumerate() {
        jazz::db::block_on(server.insert(
            "users",
            BTreeMap::from([("name".to_owned(), Value::String((*team).to_owned()))]),
            jazz::db::InsertOptions {
                row_id: Some(RowUuid::from_bytes([n as u8 + 1; 16])),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    let by_team = |team: &str| -> Vec<RowUuid> {
        teams
            .iter()
            .enumerate()
            .filter(|(_, t)| **t == team)
            .map(|(n, _)| RowUuid::from_bytes([n as u8 + 1; 16]))
            .collect()
    };
    // The bundle reads the users named for the session's team claim.
    let own_team =
        block_on(server.publish_bundle(&users(common::session_eq("name", &["claims", "team"]))))
            .unwrap();
    let claims = |team: &str| {
        Some(BTreeMap::from([(
            jazz::query::provider_claim_key("team"),
            Value::String(team.to_owned()),
        )]))
    };
    let sorted = |mut rows: Vec<RowUuid>| {
        rows.sort();
        rows
    };
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let db = client(1, alice);
    let (client_side, server_side, shipped) = counting_pipe();
    let upstream = block_on(db.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, alice, claims("red"), Some(own_team))
        .unwrap();
    let prepared = db.prepare_query(&Query::from("users")).unwrap();
    let _stream = block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(&server, &[&db]);
    assert_eq!(shipped.get(), 3, "the red team's rows ship");
    assert_eq!(sorted(local(&db)), by_team("red"));

    let (shipped, upstream) =
        reconnect_with(&server, &db, alice, claims("red"), own_team, &upstream);
    assert_eq!(shipped, 0, "the same claims resume: nothing ships again");
    assert_eq!(sorted(local(&db)), by_team("red"));

    let (shipped, upstream) =
        reconnect_with(&server, &db, alice, claims("blue"), own_team, &upstream);
    assert_eq!(shipped, 2, "another team opens fresh: its rows ship");
    assert_eq!(
        sorted(local(&db)),
        by_team("blue"),
        "and the red team's rows leave"
    );

    let (_, _upstream) = reconnect_with(&server, &db, alice, claims("red"), own_team, &upstream);
    assert_eq!(sorted(local(&db)), by_team("red"), "and back again");
}

#[test]
fn a_pinned_subscription_keeps_its_bundle_when_the_schema_changes() {
    let (server, _row) = server_with_row(
        block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap(),
    );
    let closed = block_on(server.publish_bundle(&users(PolicyExpr::False))).unwrap();
    let bob = AuthorSubject::for_test_bytes([0x66; 16]);
    let (on_closed, _b) = pinned(&server, 2, bob, closed);
    pump(&server, &[&on_closed]);
    assert_eq!(
        local(&on_closed),
        [],
        "the closed bundle does not read the row"
    );

    // A new schema version re-runs every subscription. Bob's must still be
    // governed by his bundle, not by the store's own schema, which reads
    // everything.
    let v2 = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("users")
                .column("name", ColumnType::Text)
                .policies(read_and_allow_all_writes(PolicyExpr::True)),
        )
        .table(
            TableSchemaBuilder::new("notes")
                .column("body", ColumnType::Text)
                .policies(read_and_allow_all_writes(PolicyExpr::True)),
        )
        .build();
    block_on(server.admit_schema_with_lenses(compile_schema(&v2), &[])).unwrap();
    pump(&server, &[&on_closed]);
    assert_eq!(
        local(&on_closed),
        [],
        "still closed after the schema changed"
    );
}

/// A write made under one bundle and uploaded after a stricter one is
/// published is refused by the new bundle, and the refusal reaches the
/// writer as a permission refusal: it does not vanish (alpha.60 adopter
/// pass V3).
#[test]
fn an_offline_write_a_tightened_bundle_refuses_is_reported_as_denied() {
    let (server, row) = server_with_row(
        block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap(),
    );
    let open = block_on(server.publish_bundle(&users(PolicyExpr::True))).unwrap();
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let (db, keep) = pinned(&server, 1, alice, open);
    db.track_upstream_rejections();
    pump(&server, &[&db]);
    assert_eq!(local(&db), [row]);

    // Offline: the write stays local while a stricter bundle comes out.
    let written = block_on(db.update(
        "users",
        row,
        BTreeMap::from([("name".to_owned(), Value::String("eve".into()))]),
        Default::default(),
    ))
    .unwrap();
    // A second offline write builds on the first.
    let built_on = block_on(db.update(
        "users",
        row,
        BTreeMap::from([("name".to_owned(), Value::String("eve 2".into()))]),
        Default::default(),
    ))
    .unwrap();
    let mut no_updates = users(PolicyExpr::True);
    for table in no_updates.values_mut() {
        table.policies.update.using = Some(PolicyExpr::False);
    }
    let strict = block_on(server.publish_bundle(&no_updates)).unwrap();
    drop(keep);

    // Back online, on the deployment that serves the stricter bundle.
    let (client_side, server_side) = duplex();
    let _upstream = block_on(db.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, alice, None, Some(strict))
        .unwrap();
    pump(&server, &[&db]);

    let rejections = db.take_upstream_rejections();
    assert_eq!(
        rejections.iter().map(|r| r.seq).collect::<Vec<_>>(),
        [written.mergeable_tx_id(), built_on.mergeable_tx_id()],
        "both refusals reach the writer"
    );
    assert!(
        rejections[0].error.is_authorization_denied(),
        "{}",
        rejections[0].error
    );
    // The write built on the refused one says why that one was refused.
    let message = &rejections[1].error.message;
    assert!(
        message.starts_with(
            "the write was built on a write the authority rejected (permission denied: "
        ) && !message.contains("authorization_denied"),
        "{message}"
    );
    assert_eq!(local(&db), [row], "the row is back to the accepted version");
}

/// The same through a relay that holds the writer's store, as a browser
/// worker does for its tabs: the refusal reaches the tab that wrote.
#[test]
fn an_offline_write_relayed_for_a_tab_is_reported_to_the_tab() {
    let (server, row) = server_with_row(
        block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap(),
    );
    let open = block_on(server.publish_bundle(&users(PolicyExpr::True))).unwrap();
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let relay = client(5, alice);
    relay.track_upstream_rejections();
    let (relay_up, server_side) = duplex();
    let _relay_upstream = block_on(relay.connect_upstream(relay_up));
    let session = server
        .accept_pinned_subscriber(server_side, alice, None, Some(open))
        .unwrap();
    let tab = client(1, alice);
    tab.track_upstream_rejections();
    let (tab_side, relay_side) = duplex();
    let _tab_upstream = block_on(tab.connect_upstream(tab_side));
    relay.accept_subscriber(relay_side, alice).unwrap();
    let prepared = tab.prepare_query(&Query::from("users")).unwrap();
    let _stream = block_on(tab.subscribe(&prepared, ReadOpts::default())).unwrap();
    let pump_all = |server: &Db| {
        for _ in 0..6 {
            block_on(tab.tick()).unwrap();
            block_on(relay.tick()).unwrap();
            block_on(server.tick()).unwrap();
            block_on(relay.tick()).unwrap();
        }
        block_on(tab.tick()).unwrap();
    };
    pump_all(&server);
    assert_eq!(local(&tab), [row]);

    // A stricter deployment comes out, which ends the worker's session on
    // the old bundle; the tab's write reaches the worker meanwhile.
    let mut no_updates = users(PolicyExpr::True);
    for table in no_updates.values_mut() {
        table.policies.update.using = Some(PolicyExpr::False);
    }
    let strict = block_on(server.publish_bundle(&no_updates)).unwrap();
    server.disconnect_subscriber(session);
    let written = block_on(tab.update(
        "users",
        row,
        BTreeMap::from([("name".to_owned(), Value::String("eve".into()))]),
        Default::default(),
    ))
    .unwrap();
    let built_on = block_on(tab.update(
        "users",
        row,
        BTreeMap::from([("name".to_owned(), Value::String("eve 2".into()))]),
        Default::default(),
    ))
    .unwrap();
    pump_all(&server);
    let (client_side, server_side) = duplex();
    let _upstream = block_on(relay.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, alice, None, Some(strict))
        .unwrap();
    pump_all(&server);

    let at_tab = tab.take_upstream_rejections();
    let at_relay = relay.take_upstream_rejections();
    assert_eq!(
        at_tab.iter().map(|r| r.seq).collect::<Vec<_>>(),
        [written.mergeable_tx_id(), built_on.mergeable_tx_id()],
        "the refusals reach the tab (relay saw {at_relay:?})"
    );
    assert!(
        at_tab[0].error.is_authorization_denied(),
        "{}",
        at_tab[0].error
    );
    let message = &at_tab[1].error.message;
    assert!(
        message.starts_with(
            "the write was built on a write the authority rejected (permission denied: "
        ) && !message.contains("authorization_denied"),
        "{message}"
    );
}

mod executing_policy_context {
    use crate::common::{compile_schema, read_and_allow_all_writes};
    use jazz::db::{Db, DbConfig, DbIdentity, ReadOpts, ReadTier, block_on};
    use jazz::ids::{AuthorSubject, NodeUuid};
    use jazz::query::Query;
    use jazz::records::Value;
    use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TableSchemaBuilder};

    fn schema(read: bool) -> jazz::tools::public_schema::Schema {
        SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("body", ColumnType::Text)
                    .policies(read_and_allow_all_writes(if read {
                        PolicyExpr::True
                    } else {
                        PolicyExpr::False
                    })),
            )
            .build()
    }
    fn owner() -> Db {
        let db = block_on(Db::open(DbConfig::new(
            compile_schema(&schema(true)),
            DbIdentity {
                node: NodeUuid::from_bytes([19; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        block_on(db.insert(
            "notes",
            [("body".into(), Value::String("private note".into()))].into(),
            Default::default(),
        ))
        .unwrap();
        db
    }
    fn read(db: &Db, query: &jazz::db::PreparedQuery) -> usize {
        block_on(db.all_for_identity(
            query,
            ReadOpts {
                tier: ReadTier::LocalOnly,
                ..Default::default()
            },
            AuthorSubject::for_test_bytes([1; 16]),
        ))
        .unwrap()
        .len()
    }
    fn pinned(db: &Db, allow: bool) -> Db {
        let bundle = block_on(db.publish_bundle(&schema(allow))).unwrap();
        block_on(db.pinned_view(db.current_schema().version_id(), Some(&bundle)))
            .unwrap()
            .unwrap()
    }

    /// Alice executes a query prepared under Bob's open bundle through her closed
    /// bundle handle. Preparation must not grant the executing session more access.
    #[test]
    fn closed_executing_bundle_does_not_inherit_open_preparation() {
        let db = owner();
        let open = pinned(&db, true);
        let closed = pinned(&db, false);
        let open_query = open.prepare_query(&Query::from("notes")).unwrap();
        let closed_query = closed.prepare_query(&Query::from("notes")).unwrap();
        assert_eq!(read(&open, &open_query), 1);
        assert_eq!(read(&closed, &closed_query), 0);
        assert_eq!(
            read(&closed, &open_query),
            0,
            "preparation borrowed another bundle's SELECT permission"
        );
    }

    /// Alice's open bundle remains open when Bob supplies a structurally identical
    /// query prepared under a closed bundle; the executing bundle selects policy.
    #[test]
    fn open_executing_bundle_does_not_inherit_closed_preparation() {
        let db = owner();
        let open = pinned(&db, true);
        let closed = pinned(&db, false);
        let closed_query = closed.prepare_query(&Query::from("notes")).unwrap();
        assert_eq!(read(&closed, &closed_query), 0);
        assert_eq!(
            read(&open, &closed_query),
            1,
            "preparation replaced the executing bundle's policy"
        );
    }

    /// Alice's explicit-identity transaction read uses its executing bundle,
    /// even when Bob prepared the query under another bundle.
    #[test]
    fn transaction_identity_read_uses_executing_bundle() {
        use jazz::tools::OpenTransactionId;
        let db = owner();
        let open = pinned(&db, true);
        let closed = pinned(&db, false);
        for (executor, preparer, expected) in [(&closed, &open, 0), (&open, &closed, 1)] {
            let id = OpenTransactionId::new();
            block_on(executor.begin_serializable(id)).unwrap();
            let query = preparer.prepare_query(&Query::from("notes")).unwrap();
            let rows = block_on(executor.tx_ref(id).all_prepared_at(
                &query,
                false,
                Some(AuthorSubject::for_test_bytes([1; 16])),
                ReadTier::LocalOnly,
            ))
            .unwrap();
            executor.abandon_transaction_handle(id).unwrap();
            assert_eq!(rows.len(), expected);
        }
    }

    /// Alice's ordinary local read has no requested policy identity. Bundle
    /// correction must not turn the existing unfiltered cache API into a check.
    #[test]
    fn local_reads_without_policy_identity_remain_unfiltered() {
        let db = block_on(Db::open(DbConfig::new(
            compile_schema(&schema(true)),
            DbIdentity {
                node: NodeUuid::from_bytes([20; 16]),
                author: AuthorSubject::for_test_bytes([1; 16]),
            },
        )))
        .unwrap();
        block_on(db.insert(
            "notes",
            [("body".into(), Value::String("cached note".into()))].into(),
            Default::default(),
        ))
        .unwrap();
        let closed = pinned(&db, false);
        let query = closed.prepare_query(&Query::from("notes")).unwrap();
        assert_eq!(read(&closed, &query), 0);
        assert_eq!(
            block_on(closed.all(
                &query,
                ReadOpts {
                    tier: ReadTier::LocalOnly,
                    ..Default::default()
                }
            ))
            .unwrap()
            .len(),
            1
        );
    }
}

/// `users` (read by `read`) and a new `notes` table: the next schema
/// version, as a deploy that adds a table publishes it.
fn users_and_notes(read: PolicyExpr) -> PublicSchema {
    SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("users")
                .column("name", ColumnType::Text)
                .policies(read_and_allow_all_writes(read)),
        )
        .table(
            TableSchemaBuilder::new("notes")
                .column("body", ColumnType::Text)
                .policies(read_and_allow_all_writes(PolicyExpr::True)),
        )
        .build()
}

/// Users named `name`.
fn named(name: &str) -> PolicyExpr {
    PolicyExpr::Cmp {
        column: "name".into(),
        op: jazz::tools::CmpOp::Eq,
        value: jazz::tools::PolicyValue::Literal(jazz::tools::Value::Text(name.into())),
    }
}

/// A subscription of `author`'s, pinned to `bundle`, settled: the client,
/// its upstream, and the rows the opening shipped.
fn settled_pinned(
    server: &Db,
    author: AuthorSubject,
    bundle: BundleId,
) -> (Db, jazz::db::Upstream, impl Sized, usize) {
    let db = client(1, author);
    let (client_side, server_side, shipped) = counting_pipe();
    let upstream = block_on(db.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, author, None, Some(bundle))
        .unwrap();
    let prepared = db.prepare_query(&Query::from("users")).unwrap();
    let stream = block_on(db.subscribe(&prepared, ReadOpts::default())).unwrap();
    pump(server, &[&db]);
    let opened = shipped.get();
    (db, upstream, stream, opened)
}

/// A deploy of a new schema version publishes a new bundle (a bundle names
/// its schema), so a pinned session reconnects pinned to another bundle
/// than its result settled under. With the same permissions it resumes as
/// it would under its old bundle: nothing it holds ships again.
///
/// ```text
/// alice pinned to B1 (users), 20 rows ──► admit v2 (+notes), publish B2 (same permissions)
/// alice reconnects pinned to B2 ──► 0 rows ship, 20 held
/// ```
#[test]
fn a_pinned_session_resumes_under_the_bundle_a_new_schema_version_publishes() {
    let (server, open, _) = server_with_users(20);
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let (db, upstream, _stream, opened) = settled_pinned(&server, alice, open);
    assert_eq!(opened, 20, "the first opening ships every row");

    block_on(
        server.admit_schema_with_lenses(compile_schema(&users_and_notes(PolicyExpr::True)), &[]),
    )
    .unwrap();
    let next = block_on(server.publish_bundle(&users_and_notes(PolicyExpr::True))).unwrap();
    assert_ne!(next, open, "a new schema is a new bundle");

    let (shipped, _upstream) = reconnect_pinned(&server, &db, alice, next, &upstream);
    assert_eq!(
        shipped, 0,
        "the same permissions resume: nothing ships again"
    );
    assert_eq!(local(&db).len(), 20);
}

/// Across bundles whose permissions differ, a resume diffs what the old
/// bundle showed against what the new one shows, though no row changed:
/// rows only the new one reads ship, rows it no longer reads leave the
/// replica, and rows both read stay without shipping again.
///
/// ```text
/// users ada, bob, cy, dee
/// pinned to "ada or bob" ──► holds ada, bob
/// re-pinned to "bob or cy" (new schema) ──► cy ships; ada leaves; bob stays unshipped
/// ```
#[test]
fn a_pinned_session_resumes_across_bundles_with_other_permissions() {
    let server = block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap();
    jazz::db::block_on(server.set_authority()).unwrap();
    let names = ["ada", "bob", "cy", "dee"];
    let row = |name: &str| {
        RowUuid::from_bytes([names.iter().position(|n| *n == name).unwrap() as u8 + 1; 16])
    };
    for name in names {
        jazz::db::block_on(server.insert(
            "users",
            BTreeMap::from([("name".to_owned(), Value::String(name.to_owned()))]),
            jazz::db::InsertOptions {
                row_id: Some(row(name)),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    let either = |a: &str, b: &str| PolicyExpr::Or(vec![named(a), named(b)]);
    let before = block_on(server.publish_bundle(&users(either("ada", "bob")))).unwrap();
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let (db, upstream, _stream, opened) = settled_pinned(&server, alice, before);
    assert_eq!(opened, 2);
    let sorted = |mut rows: Vec<RowUuid>| {
        rows.sort();
        rows
    };
    assert_eq!(sorted(local(&db)), [row("ada"), row("bob")]);

    block_on(
        server.admit_schema_with_lenses(compile_schema(&users_and_notes(PolicyExpr::True)), &[]),
    )
    .unwrap();
    let after = block_on(server.publish_bundle(&users_and_notes(either("bob", "cy")))).unwrap();
    let (shipped, _upstream) = reconnect_pinned(&server, &db, alice, after, &upstream);
    assert_eq!(shipped, 1, "only the row the new permissions add ships");
    assert_eq!(sorted(local(&db)), [row("bob"), row("cy")]);
}

/// Every message the server side sent, as debug text.
struct RecordingPipe {
    out: std::rc::Rc<std::cell::RefCell<std::collections::VecDeque<jazz::db::SyncMessage>>>,
    inbound: std::rc::Rc<std::cell::RefCell<std::collections::VecDeque<jazz::db::SyncMessage>>>,
    sent: Option<std::rc::Rc<std::cell::RefCell<Vec<String>>>>,
}

impl jazz::db::Transport for RecordingPipe {
    fn send(&mut self, message: jazz::db::SyncMessage) -> Result<(), jazz::db::TransportError> {
        if let Some(sent) = &self.sent {
            sent.borrow_mut().push(format!("{message:?}"));
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<jazz::db::SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

/// A resume under another bundle diffs against the result the client
/// names (its read context), and a client may name any published bundle.
/// So a row deleted since then is announced as deleted only when the
/// session's own policies read it then: rows the old bundle showed and
/// the new one hides leave by the opening's listing, and nothing names
/// them.
///
/// ```text
/// alice pinned to "every user" holds 5 ──► user 3 deleted
/// re-pinned to "no user" ──► holds none; no message names user 3
/// ```
#[test]
fn a_resume_under_another_bundle_names_no_deleted_row_its_policies_hid() {
    let (server, open, closed) = server_with_users(5);
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let (db, upstream, _stream, opened) = settled_pinned(&server, alice, open);
    assert_eq!(opened, 5);
    // Not [1; 16], the client's node id, which messages also carry.
    let deleted = RowUuid::from_bytes([3; 16]);
    block_on(server.delete("users", deleted, Default::default())).unwrap();
    block_on(server.tick()).unwrap();

    assert!(db.detach_connection(&upstream));
    let up = std::rc::Rc::default();
    let down = std::rc::Rc::default();
    let sent = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let _upstream = block_on(db.connect_upstream(Box::new(RecordingPipe {
        out: std::rc::Rc::clone(&up),
        inbound: std::rc::Rc::clone(&down),
        sent: None,
    })));
    server
        .accept_pinned_subscriber(
            Box::new(RecordingPipe {
                out: down,
                inbound: up,
                sent: Some(std::rc::Rc::clone(&sent)),
            }),
            alice,
            None,
            Some(closed),
        )
        .unwrap();
    pump(&server, &[&db]);
    assert_eq!(local(&db), [], "the rows the new bundle hides leave");
    let named = [format!("{deleted:?}"), format!("{:?}", [3u8; 16])];
    assert!(
        sent.borrow()
            .iter()
            .all(|message| named.iter().all(|name| !message.contains(name))),
        "no message names the deleted row: {:?}",
        sent.borrow()
    );
}

/// A row deleted while away that the session's policies read reaches it
/// as a deletion after a resume under another bundle (one a new schema
/// version published, with the same permissions).
///
/// ```text
/// alice pinned to B1 holds 5 ──► user 3 deleted; admit v2, publish B2
/// re-pinned to B2 ──► holds 4; user 3 is gone
/// ```
#[test]
fn a_row_deleted_while_away_leaves_after_a_resume_under_a_new_bundle() {
    let (server, open, _) = server_with_users(5);
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let (db, upstream, _stream, opened) = settled_pinned(&server, alice, open);
    assert_eq!(opened, 5);
    let deleted = RowUuid::from_bytes([3; 16]);
    block_on(server.delete("users", deleted, Default::default())).unwrap();
    block_on(
        server.admit_schema_with_lenses(compile_schema(&users_and_notes(PolicyExpr::True)), &[]),
    )
    .unwrap();
    let next = block_on(server.publish_bundle(&users_and_notes(PolicyExpr::True))).unwrap();
    let (_, _upstream) = reconnect_pinned(&server, &db, alice, next, &upstream);
    let held = local(&db);
    assert_eq!(held.len(), 4);
    assert!(!held.contains(&deleted), "the deleted row leaves");
}

/// One `Remote` read of every user, as a one-shot `Read` the authority
/// answers: the rows it returns.
fn read_once(server: &Db, db: &Db) -> Vec<RowUuid> {
    let query = postcard::to_allocvec(&Query::from("users")).unwrap();
    let read = db.all_serialized_query(
        &query,
        ReadOpts::for_read_tier(ReadTier::Remote),
        None,
        None,
        None,
    );
    let jazz::db::SerializedReadResult::Rows(rows) = drive(server, &[db], read).unwrap() else {
        panic!("a read of one table answers rows");
    };
    let mut rows: Vec<_> = rows.iter().map(|row| row.row_uuid()).collect();
    rows.sort();
    rows
}

/// A session's claims, one `a` claim.
fn claim_a(value: i64) -> Option<BTreeMap<String, Value>> {
    Some(BTreeMap::from([(
        jazz::query::provider_claim_key("a"),
        Value::I64(value),
    )]))
}

/// A client of `server` as `author` with `claims`, pinned to `bundle`,
/// that read every user once: the client, its upstream, and the rows that
/// read shipped.
fn read_once_pinned(
    server: &Db,
    author: AuthorSubject,
    claims: Option<BTreeMap<String, Value>>,
    bundle: BundleId,
) -> (Db, jazz::db::Upstream, usize) {
    let db = client(1, author);
    let (client_side, server_side, shipped) = counting_pipe();
    let upstream = block_on(db.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, author, claims, Some(bundle))
        .unwrap();
    pump(server, &[&db]);
    let rows = read_once(server, &db);
    assert_eq!(rows.len(), shipped.get());
    (db, upstream, shipped.get())
}

/// Reconnects `db` as in [`reconnect_with`], then reads every user once:
/// the rows that read shipped and the rows it returned.
fn reconnect_and_read_once(
    server: &Db,
    db: &Db,
    author: AuthorSubject,
    claims: Option<BTreeMap<String, Value>>,
    bundle: BundleId,
    upstream: &jazz::db::Upstream,
) -> (usize, Vec<RowUuid>, jazz::db::Upstream) {
    assert!(db.detach_connection(upstream));
    let (client_side, server_side, shipped) = counting_pipe();
    let upstream = block_on(db.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, author, claims, Some(bundle))
        .unwrap();
    pump(server, &[db]);
    let before = shipped.get();
    let rows = read_once(server, db);
    (shipped.get() - before, rows, upstream)
}

/// A one-shot read of a session with claims resumes as a live one does:
/// reconnected with the same claims, nothing it read ships again.
///
/// ```text
/// alice {a: 1} reads 20 users once ──► reconnects {a: 1}, reads again: 0 ship, 20 read
/// ```
#[test]
fn a_one_shot_read_with_the_same_claims_resumes() {
    let (server, open, _) = server_with_users(20);
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let (db, upstream, opened) = read_once_pinned(&server, alice, claim_a(1), open);
    assert_eq!(opened, 20, "the first read ships every row");

    let (shipped, rows, _upstream) =
        reconnect_and_read_once(&server, &db, alice, claim_a(1), open, &upstream);
    assert_eq!(shipped, 0, "the same claims resume: nothing ships again");
    assert_eq!(rows.len(), 20);
}

/// A one-shot read of a session whose claims changed since it last read
/// opens fresh, under the same bundle or another: the result it resumes
/// from was read under other claims, and no published bundle names it
/// under the session's new ones, so no prior result is replayed.
///
/// ```text
/// alice {a: 1} pinned to B1 reads 20 users once
/// ──► reconnects {a: 2} pinned to B1: 20 ship (fresh)
/// ──► reconnects {a: 3} pinned to B2 (same permissions, new schema): 20 ship (fresh)
/// ──► reconnects {a: 3} pinned to B1: resumes across bundles, 0 ship
/// ```
#[test]
fn a_one_shot_read_whose_claims_changed_opens_fresh() {
    let (server, open, _) = server_with_users(20);
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let (db, upstream, opened) = read_once_pinned(&server, alice, claim_a(1), open);
    assert_eq!(opened, 20);

    let (shipped, rows, upstream) =
        reconnect_and_read_once(&server, &db, alice, claim_a(2), open, &upstream);
    assert_eq!(shipped, 20, "other claims under the same bundle open fresh");
    assert_eq!(rows.len(), 20);

    block_on(
        server.admit_schema_with_lenses(compile_schema(&users_and_notes(PolicyExpr::True)), &[]),
    )
    .unwrap();
    let next = block_on(server.publish_bundle(&users_and_notes(PolicyExpr::True))).unwrap();
    let (shipped, rows, upstream) =
        reconnect_and_read_once(&server, &db, alice, claim_a(3), next, &upstream);
    assert_eq!(shipped, 20, "other claims under another bundle open fresh");
    assert_eq!(rows.len(), 20);

    // The same claims under the bundle it did not last read by: the result
    // settled under the other bundle is replayed, and nothing ships.
    let (shipped, rows, _upstream) =
        reconnect_and_read_once(&server, &db, alice, claim_a(3), open, &upstream);
    assert_eq!(shipped, 0, "the same claims resume across bundles");
    assert_eq!(rows.len(), 20);
}

/// Every user `db` reads at a transaction's snapshot: the transaction's
/// first read (users named "nobody") pins it, then every user is read
/// there. The rows it returns.
fn snapshot_read_users(server: &Db, db: &Db) -> Vec<RowUuid> {
    use jazz::query::{col, eq, lit};
    let open = jazz::tools::OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let nobody = db
        .prepare_query(
            &Query::from("users").filter(eq(col("name"), lit(Value::String("nobody".into())))),
        )
        .unwrap();
    drive(server, &[db], db.tx_ref(open).all_prepared(&nobody)).unwrap();
    let every = db.prepare_query(&Query::from("users")).unwrap();
    let rows = drive(server, &[db], db.tx_ref(open).all_prepared(&every)).unwrap();
    db.abandon_transaction_handle(open).unwrap();
    let mut rows: Vec<_> = rows.iter().map(|row| row.row_uuid()).collect();
    rows.sort();
    rows
}

/// Reconnects `db` as `author` with `claims`, pinned to `bundle`, then
/// reads every user at a transaction's snapshot: the rows that read
/// shipped, the rows it returned and the new upstream.
fn reconnect_and_snapshot_read(
    server: &Db,
    db: &Db,
    author: AuthorSubject,
    claims: Option<BTreeMap<String, Value>>,
    bundle: BundleId,
    upstream: &jazz::db::Upstream,
) -> (usize, Vec<RowUuid>, jazz::db::Upstream) {
    assert!(db.detach_connection(upstream));
    let (client_side, server_side, shipped) = counting_pipe();
    let upstream = block_on(db.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, author, claims, Some(bundle))
        .unwrap();
    pump(server, &[db]);
    let before = shipped.get();
    let rows = snapshot_read_users(server, db);
    (shipped.get() - before, rows, upstream)
}

/// A read at a transaction's snapshot resumes only in the read context it
/// last settled in, as any other read does: the same identity, claims
/// and bundle resume; other claims, another bundle naming other claims,
/// or another identity open fresh.
///
/// ```text
/// alice {a: 1} pinned to B1 reads 20 users at a snapshot
/// ──► reconnects {a: 1} pinned to B1: 0 ship (resumes)
/// ──► reconnects {a: 2} pinned to B1: 20 ship (fresh)
/// ──► reconnects {a: 3} pinned to B2 (same permissions, new schema): 20 ship (fresh)
/// ──► reconnects {a: 3} pinned to B1: resumes across bundles, 0 ship
/// ──► the same replica reconnects as bob {a: 3} pinned to B1: 20 ship (fresh)
/// ```
#[test]
fn a_snapshot_read_resumes_only_in_the_read_context_it_settled_in() {
    let (server, open, _) = server_with_users(20);
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let bob = AuthorSubject::for_test_bytes([0x66; 16]);
    let db = client(1, alice);
    let (client_side, server_side, shipped) = counting_pipe();
    let upstream = block_on(db.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, alice, claim_a(1), Some(open))
        .unwrap();
    pump(&server, &[&db]);
    assert_eq!(snapshot_read_users(&server, &db).len(), 20);
    assert_eq!(shipped.get(), 20, "the first read ships every row");

    let (shipped, rows, upstream) =
        reconnect_and_snapshot_read(&server, &db, alice, claim_a(1), open, &upstream);
    assert_eq!(shipped, 0, "the same context resumes: nothing ships again");
    assert_eq!(rows.len(), 20);

    let (shipped, rows, upstream) =
        reconnect_and_snapshot_read(&server, &db, alice, claim_a(2), open, &upstream);
    assert_eq!(shipped, 20, "other claims under the same bundle open fresh");
    assert_eq!(rows.len(), 20);

    block_on(
        server.admit_schema_with_lenses(compile_schema(&users_and_notes(PolicyExpr::True)), &[]),
    )
    .unwrap();
    let next = block_on(server.publish_bundle(&users_and_notes(PolicyExpr::True))).unwrap();
    let (shipped, rows, upstream) =
        reconnect_and_snapshot_read(&server, &db, alice, claim_a(3), next, &upstream);
    assert_eq!(shipped, 20, "other claims under another bundle open fresh");
    assert_eq!(rows.len(), 20);

    let (shipped, rows, upstream) =
        reconnect_and_snapshot_read(&server, &db, alice, claim_a(3), open, &upstream);
    assert_eq!(shipped, 0, "the same claims resume across bundles");
    assert_eq!(rows.len(), 20);

    let (shipped, rows, _upstream) =
        reconnect_and_snapshot_read(&server, &db, bob, claim_a(3), open, &upstream);
    assert_eq!(shipped, 20, "another identity opens fresh");
    assert_eq!(rows.len(), 20);
}

/// Under a bundle whose policy reads a claim, a one-shot read whose claim
/// changed since it last read, re-pinned to another bundle with the same
/// policy, returns exactly the rows the new claim reads, and the rows the
/// new claim denies leave the replica.
///
/// ```text
/// users red ×3, blue ×2; policy "name = claims.team"
/// alice {team: red} pinned to B1 reads once: 3 red
/// ──► reconnects {team: blue} pinned to B2 (same policy, new schema): reads exactly the 2 blue,
///     and the 3 red rows leave the replica
/// ──► reconnects {team: blue} pinned to B2 again: 0 ship, the same 2 blue
/// ```
#[test]
fn a_one_shot_read_whose_claim_changed_reads_exactly_the_new_claims_rows() {
    let server = block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap();
    jazz::db::block_on(server.set_authority()).unwrap();
    let teams = ["red", "red", "red", "blue", "blue"];
    for (n, team) in teams.iter().enumerate() {
        jazz::db::block_on(server.insert(
            "users",
            BTreeMap::from([("name".to_owned(), Value::String((*team).to_owned()))]),
            jazz::db::InsertOptions {
                row_id: Some(RowUuid::from_bytes([n as u8 + 1; 16])),
                identity: jazz::db::WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    let by_team = |team: &str| -> Vec<RowUuid> {
        teams
            .iter()
            .enumerate()
            .filter(|(_, t)| **t == team)
            .map(|(n, _)| RowUuid::from_bytes([n as u8 + 1; 16]))
            .collect()
    };
    let own_team = common::session_eq("name", &["claims", "team"]);
    let before = block_on(server.publish_bundle(&users(own_team.clone()))).unwrap();
    let claims = |team: &str| {
        Some(BTreeMap::from([(
            jazz::query::provider_claim_key("team"),
            Value::String(team.to_owned()),
        )]))
    };
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let (db, upstream, opened) = read_once_pinned(&server, alice, claims("red"), before);
    assert_eq!(opened, 3);

    block_on(
        server.admit_schema_with_lenses(compile_schema(&users_and_notes(PolicyExpr::True)), &[]),
    )
    .unwrap();
    let after = block_on(server.publish_bundle(&users_and_notes(own_team))).unwrap();
    let (shipped, rows, upstream) =
        reconnect_and_read_once(&server, &db, alice, claims("blue"), after, &upstream);
    assert_eq!(rows, by_team("blue"), "exactly the new claim's rows");
    assert_eq!(shipped, 2);
    let mut held = local(&db);
    held.sort();
    assert_eq!(
        held,
        by_team("blue"),
        "the red rows the new claim denies leave the replica"
    );

    let (shipped, rows, _upstream) =
        reconnect_and_read_once(&server, &db, alice, claims("blue"), after, &upstream);
    assert_eq!(rows, by_team("blue"));
    assert_eq!(shipped, 0, "and with that claim kept, it resumes");
}

/// What a client of `server` with `claims`, as `author` and pinned to
/// `bundle`, reads on its first one-shot read of every user.
fn fresh_read(
    server: &Db,
    author: AuthorSubject,
    claims: Option<BTreeMap<String, Value>>,
    bundle: BundleId,
) -> Vec<RowUuid> {
    let db = client(9, author);
    let (client_side, server_side, _) = counting_pipe();
    let _upstream = block_on(db.connect_upstream(client_side));
    server
        .accept_pinned_subscriber(server_side, author, claims, Some(bundle))
        .unwrap();
    pump(server, &[&db]);
    read_once(server, &db)
}

/// An authority whose users are named by `names`, row `n + 1` each, and
/// written by `writers[n]`.
fn server_with_named_users(names: &[&str], writers: &[AuthorSubject]) -> Db {
    let server = block_on(Db::open(config(0, AuthorSubject::SYSTEM, PolicyExpr::True))).unwrap();
    jazz::db::block_on(server.set_authority()).unwrap();
    for (n, name) in names.iter().enumerate() {
        jazz::db::block_on(server.insert(
            "users",
            BTreeMap::from([("name".to_owned(), Value::String((*name).to_owned()))]),
            jazz::db::InsertOptions {
                row_id: Some(RowUuid::from_bytes([n as u8 + 1; 16])),
                identity: jazz::db::WriteIdentity::Attribution(writers[n]),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    server
}

/// The rows `n + 1` for each `n` that `keep` picks.
fn rows_where(count: usize, keep: impl Fn(usize) -> bool) -> Vec<RowUuid> {
    (0..count)
        .filter(|n| keep(*n))
        .map(|n| RowUuid::from_bytes([n as u8 + 1; 16]))
        .collect()
}

/// The same store reconnected as another identity, with the same claims
/// and under the same bundle, opens fresh: under a policy on who wrote a
/// row, it reads exactly the new identity's rows, and the old one's leave
/// the replica.
///
/// ```text
/// users by alice ×2, by bob ×3; policy "$createdBy.account = session.user"
/// store reads once as alice {}: alice's 2
/// ──► reconnects as bob {} (same bundle): bob's 3 ship, alice's 2 leave
/// ```
#[test]
fn a_one_shot_read_as_another_identity_opens_fresh() {
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let bob = AuthorSubject::for_test_bytes([0x66; 16]);
    let writers = [alice, bob, alice, bob, bob];
    let server = server_with_named_users(&["a", "b", "c", "d", "e"], &writers);
    let own = block_on(
        server.publish_bundle(&users(common::session_eq("$createdBy.account", &["user"]))),
    )
    .unwrap();
    let by = |who: AuthorSubject| rows_where(writers.len(), |n| writers[n] == who);
    let (db, upstream, opened) = read_once_pinned(&server, alice, Some(BTreeMap::new()), own);
    assert_eq!(opened, 2);

    let (shipped, rows, _upstream) =
        reconnect_and_read_once(&server, &db, bob, Some(BTreeMap::new()), own, &upstream);
    assert_eq!(rows, by(bob), "exactly the new identity's rows");
    assert_eq!(shipped, 3, "another identity opens fresh");
    let mut held = local(&db);
    held.sort();
    assert_eq!(held, by(bob), "the old identity's rows leave the replica");
}

/// A claim that changes under the same bundle, a policy reading it,
/// opens fresh: a one-shot read returns exactly the new claim's rows, and
/// the rows it denies leave the replica.
///
/// ```text
/// users red ×3, blue ×2; policy "name = claims.team"
/// alice {team: red} reads once: 3 red ──► {team: blue}, same bundle: exactly the 2 blue
/// ```
#[test]
fn a_one_shot_read_whose_claim_changed_under_the_same_bundle_opens_fresh() {
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let teams = ["red", "red", "red", "blue", "blue"];
    let server = server_with_named_users(&teams, &[AuthorSubject::SYSTEM; 5]);
    let own_team =
        block_on(server.publish_bundle(&users(common::session_eq("name", &["claims", "team"]))))
            .unwrap();
    let team = |team: &str| {
        Some(BTreeMap::from([(
            jazz::query::provider_claim_key("team"),
            Value::String(team.to_owned()),
        )]))
    };
    let of = |name: &str| rows_where(teams.len(), |n| teams[n] == name);
    let (db, upstream, opened) = read_once_pinned(&server, alice, team("red"), own_team);
    assert_eq!(opened, 3);

    let (shipped, rows, _upstream) =
        reconnect_and_read_once(&server, &db, alice, team("blue"), own_team, &upstream);
    assert_eq!(rows, of("blue"), "exactly the new claim's rows");
    assert_eq!(shipped, 2);
    let mut held = local(&db);
    held.sort();
    assert_eq!(
        held,
        of("blue"),
        "the rows the new claim denies leave the replica"
    );
}

/// A claim whose value keeps its text but changes its type (`1` to
/// `"1"`) is another claim: the read opens fresh and returns what a new
/// client with that claim reads, and the replica holds no other row.
///
/// ```text
/// users "1" ×2, "2" ×1; policy "name = claims.team"
/// alice {team: 1} reads once: none ──► {team: "1"}, same bundle: the 2 users named "1"
/// ```
#[test]
fn a_one_shot_read_whose_claim_changed_type_opens_fresh() {
    let alice = AuthorSubject::for_test_bytes([0x55; 16]);
    let names = ["1", "1", "2"];
    let server = server_with_named_users(&names, &[AuthorSubject::SYSTEM; 3]);
    let own_team =
        block_on(server.publish_bundle(&users(common::session_eq("name", &["claims", "team"]))))
            .unwrap();
    let team = |value: Value| {
        Some(BTreeMap::from([(
            jazz::query::provider_claim_key("team"),
            value,
        )]))
    };
    let number = team(Value::I64(1));
    let text = team(Value::String("1".to_owned()));
    let (db, upstream, opened) = read_once_pinned(&server, alice, number, own_team);
    assert_eq!(opened, 0, "the number claim reads no user named \"1\"");

    let expected = fresh_read(&server, alice, text.clone(), own_team);
    assert_eq!(expected, rows_where(names.len(), |n| names[n] == "1"));
    let (shipped, rows, _upstream) =
        reconnect_and_read_once(&server, &db, alice, text, own_team, &upstream);
    assert_eq!(
        rows, expected,
        "what a fresh read with the text claim reads"
    );
    assert_eq!(shipped, 2, "the text claim opens fresh");
    let mut held = local(&db);
    held.sort();
    assert_eq!(held, expected, "the replica holds no other row");
}
