//! What a reader gets from a search depends only on the rows it may read
//! (SPEC 20.7, `INV-IX-3`): its rows, their order, and every refusal, for
//! each kind, at and either side of each cap, one-shot and live.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::collections::BTreeMap;
use std::path::Path;
use std::task::{Context, Poll, Waker};

use jazz::db::{
    CurrentRow, Db, DbConfig, DbIdentity, FileOptions, FirstLoad, InsertOptions, ReadOpts,
    ReadTier, RemoteLinkHint, SerializedReadResult, SubscriptionEvent, SubscriptionStream,
    Upstream, block_on, duplex,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{IndexOp, MatchMode, Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnType, OpenTransactionId, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder,
    VectorMetric,
};

use crate::common::{compile_schema, exists, outer_eq, session_eq};

const ME: [&str; 2] = ["identity", "subject"];
/// The postings and candidate caps these tests run under.
const CAP: u32 = 3;
/// The prefix-expansion cap (`PREFIX_TERMS_MAX`).
const PREFIX_CAP: u32 = 1000;

fn reader() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xb0; 16])
}

fn owner() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn subject(author: AuthorSubject) -> Value {
    Value::String(author.principal_parts().1)
}

/// `docs(owner, project, body, location, embedding)` with an index of each
/// kind, readable by its owner or a user a `doc_shares` row names.
fn schema() -> JazzSchema {
    let writes = |read: PolicyExpr| {
        TablePolicies::new()
            .with_select(read)
            .with_insert(PolicyExpr::True)
            .with_update(Some(PolicyExpr::True), PolicyExpr::True)
            .with_delete(PolicyExpr::True)
    };
    compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("docs")
                    .column("owner", ColumnType::Text)
                    .column("project", ColumnType::Text)
                    .column("body", ColumnType::Text)
                    .column("location", ColumnType::Point)
                    .column("embedding", ColumnType::Vector { dimensions: 2 })
                    .index_only(["owner", "project"])
                    .policies(writes(PolicyExpr::or(vec![
                        session_eq("owner", &ME),
                        exists(
                            "doc_shares",
                            vec![outer_eq("doc", "id"), session_eq("user_id", &ME)],
                        ),
                    ])))
                    .text_index("search", [("body", 1)], "jazz-text/1:en", true)
                    .geo_index("near", "location")
                    .vector_index("similar", "embedding", VectorMetric::L2),
            )
            .table(
                TableSchemaBuilder::new("doc_shares")
                    .fk_column("doc", "docs")
                    .column("user_id", ColumnType::Text)
                    .index_only(["doc"])
                    .policies(writes(session_eq("user_id", &ME))),
            )
            .build(),
    )
}

fn config() -> DbConfig {
    config_of(1, AuthorSubject::SYSTEM)
}

fn config_of(node: u8, author: AuthorSubject) -> DbConfig {
    jazz::use_test_kinds(false);
    DbConfig::new(
        schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn open() -> Db {
    block_on(Db::open(config())).unwrap()
}

/// Lowers the postings and candidate caps to [`CAP`] while it lives.
struct Caps;

impl Caps {
    fn lowered() -> Self {
        jazz::set_postings_cap_for_test(Some(CAP as usize));
        jazz::set_vector_cap_for_test(Some(CAP as usize));
        Self
    }
}

impl Drop for Caps {
    fn drop(&mut self) {
        jazz::set_postings_cap_for_test(None);
        jazz::set_vector_cap_for_test(None);
    }
}

fn row(n: u32) -> RowUuid {
    let mut id = [0x10; 16];
    id[..4].copy_from_slice(&n.to_be_bytes());
    RowUuid::from_bytes(id)
}

fn options(id: RowUuid) -> InsertOptions {
    InsertOptions {
        row_id: Some(id),
        ..Default::default()
    }
}

fn doc(db: &Db, n: u32, who: AuthorSubject, project: &str, body: &str) {
    block_on(
        db.insert(
            "docs",
            BTreeMap::from([
                ("owner".to_owned(), subject(who)),
                ("project".to_owned(), Value::String(project.into())),
                ("body".to_owned(), Value::String(body.into())),
                (
                    "location".to_owned(),
                    Value::Bytes(
                        jazz::records::encode_point_f64le(13.4, 52.5)
                            .unwrap()
                            .to_vec(),
                    ),
                ),
                (
                    "embedding".to_owned(),
                    Value::Bytes(
                        [n as f32 * 0.01, 0.0f32]
                            .iter()
                            .flat_map(|x| x.to_le_bytes())
                            .collect(),
                    ),
                ),
            ]),
            options(row(n)),
        ),
    )
    .unwrap();
}

fn share(db: &Db, n: u32, doc: u32, with: AuthorSubject) {
    block_on(db.insert(
        "doc_shares",
        BTreeMap::from([
            ("doc".to_owned(), Value::Uuid(row(doc).0)),
            ("user_id".to_owned(), subject(with)),
        ]),
        options(row(100_000 + n)),
    ))
    .unwrap();
}

/// `count` distinct words that start with `qq`.
fn words(count: u32) -> String {
    (0..count)
        .map(|n| format!("qq{n}x"))
        .collect::<Vec<_>>()
        .join(" ")
}

fn text(words: &str) -> Query {
    Query::from("docs").search(
        "search",
        IndexOp::Match {
            text: words.into(),
            mode: MatchMode::Any,
        },
    )
}

fn nearest() -> Query {
    Query::from("docs").search(
        "similar",
        IndexOp::Nearest {
            vector: vec![0.0, 0.0],
            k: 2,
        },
    )
}

fn within() -> Query {
    Query::from("docs").search(
        "near",
        IndexOp::WithinRadius {
            lat: 52.5,
            lng: 13.4,
            meters: 1_000.0,
        },
    )
}

/// What the reader gets: rows in order, or the refusal in full.
fn outcome(db: &Db, query: &Query) -> Result<Vec<RowUuid>, (Option<&'static str>, String)> {
    let prepared = db.prepare_query(query).unwrap();
    block_on(db.all_for_identity(&prepared, ReadOpts::default(), reader()))
        .map(|rows| rows.iter().map(|row| row.row_uuid()).collect())
        .map_err(|error| (error.reason.map(|r| r.as_str()), error.message))
}

/// `queries`' outcomes hold still while rows the reader may not read come
/// and go.
fn unchanged_by_unreadable_rows(db: &Db, queries: &[Query], unreadable: &[&str]) {
    let before: Vec<_> = queries.iter().map(|q| outcome(db, q)).collect();
    for (n, body) in unreadable.iter().enumerate() {
        doc(db, 50_000 + n as u32, owner(), "home", body);
    }
    let with: Vec<_> = queries.iter().map(|q| outcome(db, q)).collect();
    assert_eq!(with, before, "after unreadable rows were added");
    for n in 0..unreadable.len() {
        block_on(db.delete("docs", row(50_000 + n as u32), Default::default())).unwrap();
    }
    let after: Vec<_> = queries.iter().map(|q| outcome(db, q)).collect();
    assert_eq!(after, before, "after they were removed");
}

/// Every kind's result and refusal is the same with or without unreadable
/// rows, with the reader one below, at and one above the postings cap
/// (text) and the candidate cap (vector).
#[test]
fn every_kinds_outcome_depends_only_on_readable_rows() {
    let _caps = Caps::lowered();
    for readable in [CAP - 1, CAP, CAP + 1] {
        let db = open();
        for n in 0..readable {
            doc(&db, n, reader(), "home", "garden");
        }
        let searches = [text("garden"), nearest(), within()];
        for (query, capped) in searches.iter().zip([true, true, false]) {
            let refused = outcome(&db, query).is_err();
            assert_eq!(refused, capped && readable > CAP, "{readable}: {query:?}");
        }
        unchanged_by_unreadable_rows(&db, &searches, &["garden"; 5]);
    }
}

/// The prefix cap counts only terms on rows the reader may read.
#[test]
fn the_prefix_caps_outcome_depends_only_on_readable_rows() {
    for readable in [PREFIX_CAP - 1, PREFIX_CAP, PREFIX_CAP + 1] {
        let db = open();
        doc(&db, 1, reader(), "home", &words(readable));
        assert_eq!(
            outcome(&db, &text("qq")).is_err(),
            readable > PREFIX_CAP,
            "{readable}"
        );
        let other = words(PREFIX_CAP + 200);
        unchanged_by_unreadable_rows(&db, &[text("qq")], &[&other, &other]);
    }
}

/// A row the policy lets the reader read counts, and stops counting when
/// it no longer does, at and either side of each cap.
#[test]
fn a_policy_change_moves_the_caps_only_by_readable_rows() {
    let _caps = Caps::lowered();
    for granted in [CAP - 1, CAP, CAP + 1] {
        let db = open();
        for n in 0..CAP + 3 {
            doc(&db, n, owner(), "home", "garden");
        }
        for query in [text("garden"), nearest()] {
            assert_eq!(outcome(&db, &query), Ok(vec![]), "none readable");
        }
        for n in 0..granted {
            share(&db, n, n, reader());
        }
        for query in [text("garden"), nearest()] {
            assert_eq!(outcome(&db, &query).is_err(), granted > CAP, "{granted}");
        }
        unchanged_by_unreadable_rows(&db, &[text("garden"), nearest()], &["garden"; 4]);
        for n in 0..granted {
            block_on(db.delete("doc_shares", row(100_000 + n), Default::default())).unwrap();
        }
        for query in [text("garden"), nearest()] {
            assert_eq!(outcome(&db, &query), Ok(vec![]), "none readable again");
        }
    }
}

/// The caps count what the rows hold now, not what they held when last
/// indexed.
#[test]
fn the_caps_count_rows_as_they_are_now() {
    let _caps = Caps::lowered();
    let dir = tempfile::tempdir().unwrap();
    let path: &Path = &dir.path().join("jazz.sqlite");
    let db = block_on(Db::open_at(config(), path, FileOptions::default())).unwrap();
    for n in 0..=CAP {
        doc(&db, n, reader(), "home", "garden");
    }
    // A write the engine has only queued yet.
    let body = crate::common::stored(&db, "docs", "body");
    jazz::storage::Storage::open(path)
        .unwrap()
        .execute_batch(&format!("UPDATE docs SET \"{body}\" = 'shed';"))
        .unwrap();
    assert_eq!(outcome(&db, &text("garden")), Ok(vec![]));
}

fn subscribe(db: &Db, query: &Query) -> SubscriptionStream {
    let prepared = db.prepare_query(query).unwrap();
    let mut stream =
        block_on(db.subscribe_for_identity(&prepared, ReadOpts::default(), reader())).unwrap();
    block_on(db.tick()).unwrap();
    while let Some(event) = stream.try_next_event() {
        if let SubscriptionEvent::Rejected { reason, .. } = event {
            panic!("{reason}");
        }
    }
    stream
}

/// What one tick told a live search: the rows entering and leaving it, and
/// whether it was refused.
fn told(db: &Db, stream: &mut SubscriptionStream) -> (Vec<RowUuid>, Vec<RowUuid>, bool) {
    block_on(db.tick()).unwrap();
    let (mut added, mut removed, mut refused) = (Vec::new(), Vec::new(), false);
    while let Some(event) = stream.try_next_event() {
        match event {
            SubscriptionEvent::Delta {
                added: a,
                removed: r,
                ..
            } => {
                added.extend(a.iter().map(|row| row.row_uuid()));
                removed.extend(r.iter().map(|row| row.row_uuid));
            }
            SubscriptionEvent::Rejected { .. } => refused = true,
            SubscriptionEvent::Closed => {}
        }
    }
    (added, removed, refused)
}

/// A live search is told nothing by writes to rows the reader may not
/// read, and crossing a cap by a policy change is told at that change.
#[test]
fn a_live_searchs_outcome_depends_only_on_readable_rows() {
    let _caps = Caps::lowered();
    for (query, unreadable_first) in [
        (text("garden"), false),
        (text("garden"), true),
        (nearest(), false),
        (nearest(), true),
    ] {
        let db = open();
        for n in 0..CAP + 1 {
            doc(&db, n, owner(), "home", "garden");
        }
        for n in 0..CAP {
            share(&db, n, n, reader());
        }
        let mut stream = subscribe(&db, &query);
        if unreadable_first {
            for n in 0..4 {
                doc(&db, 60_000 + n, owner(), "home", "garden");
                assert_eq!(told(&db, &mut stream), (vec![], vec![], false), "{query:?}");
            }
        }
        share(&db, CAP, CAP, reader());
        assert!(told(&db, &mut stream).2, "{query:?}: over the cap now");
    }
}

/// A live search notices a readable row taking it over a cap at that write,
/// whether or not the row matches the query's other filters, so no later
/// write decides when it is refused.
#[test]
fn a_live_search_crosses_a_cap_at_the_readable_write_that_crosses_it() {
    let _caps = Caps::lowered();
    let at_home =
        |query: Query| query.filter(eq(col("project"), lit(Value::String("home".into()))));
    // Text counts the readable rows holding the words, whatever their
    // project; vector the readable rows the query's filters match.
    for (query, project) in [
        (at_home(text("garden")), "work"),
        (at_home(nearest()), "home"),
    ] {
        let db = open();
        for n in 0..CAP {
            doc(&db, n, reader(), "home", "garden");
        }
        let mut stream = subscribe(&db, &query);
        // Farther than every row in a nearest search's window.
        doc(&db, 900, reader(), project, "garden");
        assert!(told(&db, &mut stream).2, "{query:?}");
    }
}

/// A device of the reader's: its own store, reading as the reader.
fn device(node: u8) -> Db {
    let db = block_on(Db::open(config_of(node, reader()))).unwrap();
    block_on(db.become_replica());
    db
}

/// `below` follows `above`, which serves it as the reader.
fn follow(below: &Db, above: &Db) -> Upstream {
    let (up, down) = duplex();
    let link = block_on(below.connect_upstream(up));
    block_on(below.set_remote_link_hint(RemoteLinkHint::Live));
    above.accept_subscriber(down, reader()).unwrap();
    link
}

/// The reader's device, following the server itself or through a relay that
/// reads as the reader too.
struct Chain {
    /// The reading device first, the server last.
    dbs: Vec<Db>,
    _links: Vec<Upstream>,
}

impl Chain {
    fn new(server: Db, relayed: bool) -> Self {
        let mut dbs = vec![device(6)];
        if relayed {
            dbs.push(device(5));
        }
        dbs.push(server);
        let links = dbs.windows(2).map(|w| follow(&w[0], &w[1])).collect();
        Self { dbs, _links: links }
    }

    fn tick(&self) {
        for db in &self.dbs {
            block_on(db.tick()).unwrap();
        }
    }

    /// What a one-shot read answers, through the bindings' entry point: the
    /// one that asks the server when `opts` say so.
    fn once(&self, query: &Query, opts: ReadOpts) -> Result<Vec<RowUuid>, String> {
        let query = postcard::to_allocvec(query).unwrap();
        let mut read = Box::pin(self.dbs[0].all_serialized_query(&query, opts, None, None, None));
        let mut context = Context::from_waker(Waker::noop());
        for _ in 0..200 {
            if let Poll::Ready(answer) = read.as_mut().poll(&mut context) {
                return answer
                    .map(|rows| match rows {
                        SerializedReadResult::Rows(rows) => sorted(&rows),
                        SerializedReadResult::Relation(_) => unreachable!("a plain search"),
                    })
                    .map_err(|error| error.message);
            }
            self.tick();
        }
        panic!("the read never answered");
    }

    /// What a live search shows once settled, or its refusal.
    fn live(&self, query: &Query) -> Result<Vec<RowUuid>, String> {
        let prepared = self.dbs[0].prepare_query(query).unwrap();
        let mut stream = block_on(self.dbs[0].subscribe(&prepared, ReadOpts::default())).unwrap();
        for _ in 0..12 {
            self.tick();
        }
        let mut rows = Vec::new();
        while let Some(event) = stream.try_next_event() {
            match event {
                SubscriptionEvent::Rejected { message, .. } => return Err(message),
                SubscriptionEvent::Delta { added, removed, .. } => {
                    rows.retain(|id| !removed.iter().any(|row| row.row_uuid == *id));
                    rows.extend(added.iter().map(|row| row.row_uuid()));
                }
                SubscriptionEvent::Closed => {}
            }
        }
        rows.sort_unstable();
        Ok(rows)
    }
}

fn sorted(rows: &[CurrentRow]) -> Vec<RowUuid> {
    let mut ids: Vec<_> = rows.iter().map(|row| row.row_uuid()).collect();
    ids.sort_unstable();
    ids
}

/// The server counts the caps as the user a relay reads for, so a search
/// through that user's own relay is answered or refused exactly as a direct
/// one, whether or not the devices already hold some of the matches. A
/// refusal by the server reaches every read that asks it; a one-shot
/// `LocalFirst` read that does not wait never asks, and covers the rows the
/// device holds.
///
/// ```text
/// alice's device ──search──► alice's relay ──as alice──► server (caps)
///                ◄─────────── rows, or the refusal ─────┘
/// ```
#[test]
fn a_search_through_the_readers_own_relay_is_capped_as_a_direct_one() {
    const REFUSED: &str = "the search would read more than 3 postings; use rarer words";
    const NO_REMOTE: &str = "index search at Remote tier or as of a cut (searches read the \
                             current rows) is not supported yet";
    let _caps = Caps::lowered();
    let waiting = ReadOpts {
        first_load: FirstLoad::WaitForRemote { timeout_ms: 60_000 },
        ..ReadOpts::default()
    };
    let remote = ReadOpts {
        tier: ReadTier::Remote,
        ..ReadOpts::default()
    };
    let first_two = vec![row(0), row(1)];
    for (relayed, warm, over) in [false, true]
        .into_iter()
        .flat_map(|relayed| [false, true].map(|warm| (relayed, warm)))
        .flat_map(|(relayed, warm)| [false, true].map(|over| (relayed, warm, over)))
    {
        let at = format!("relayed: {relayed}, warm: {warm}, over the cap: {over}");
        // More matches than the cap either way; alice may read all of them,
        // or only the first two.
        let chain = || {
            let server = open();
            block_on(server.set_authority()).unwrap();
            for n in 0..CAP + 1 {
                let who = if over || n < 2 { reader() } else { owner() };
                doc(
                    &server,
                    n,
                    who,
                    if n < 2 { "work" } else { "home" },
                    "garden",
                );
            }
            let chain = Chain::new(server, relayed);
            if warm {
                let work = Query::from("docs")
                    .filter(eq(col("project"), lit(Value::String("work".into()))));
                assert_eq!(chain.live(&work), Ok(first_two.clone()), "{at}");
            }
            chain
        };
        let garden = text("garden");
        let answered = if over {
            Err(REFUSED.to_owned())
        } else {
            Ok(first_two.clone())
        };
        assert_eq!(chain().live(&garden), answered, "live, {at}");
        assert_eq!(
            chain().once(&garden, waiting.clone()),
            answered,
            "waiting, {at}"
        );
        let held = if warm { first_two.clone() } else { vec![] };
        assert_eq!(
            chain().once(&garden, ReadOpts::default()),
            Ok(held),
            "held rows, {at}"
        );
        // Refused for what it is, not for a cap it also crosses.
        assert_eq!(
            chain().once(&garden, remote.clone()),
            Err(NO_REMOTE.to_owned()),
            "remote, {at}"
        );
    }
}

/// A backend's device: its own store, following the server as the system.
fn backend(server: &Db) -> (Db, Upstream) {
    let db = block_on(Db::open(config_of(7, AuthorSubject::SYSTEM))).unwrap();
    block_on(db.become_replica());
    let (up, down) = duplex();
    let link = block_on(db.connect_upstream(up));
    block_on(db.set_remote_link_hint(RemoteLinkHint::Live));
    server
        .accept_subscriber(down, AuthorSubject::SYSTEM)
        .unwrap();
    (db, link)
}

/// A one-shot read as `reader`, answered at its first poll: before any
/// message could have been sent for it.
fn at_once(
    db: &Db,
    query: &Query,
    opts: ReadOpts,
    tx: Option<OpenTransactionId>,
    reader: (AuthorSubject, BTreeMap<String, Value>),
) -> Result<Vec<RowUuid>, String> {
    let query = postcard::to_allocvec(query).unwrap();
    let mut read = Box::pin(db.all_serialized_query(&query, opts, tx, Some(reader), None));
    match read.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(answer) => answer
            .map(|rows| match rows {
                SerializedReadResult::Rows(rows) => sorted(&rows),
                SerializedReadResult::Relation(_) => unreachable!("a plain search"),
            })
            .map_err(|error| error.message),
        Poll::Pending => panic!("the read waits for the server"),
    }
}

/// A server counts a search's caps as the user its link is for, so a client
/// refuses to ask it for another reader's search: a backend's for one of its
/// users, or an account's under other claims than the link's. It is refused
/// before anything is sent, live, one-shot or in a transaction. What the
/// client holds it still searches, as that reader.
///
/// ```text
/// alice ──search──► backend ──✗ (its link is the system's)── server
///                      └── a search of the rows it holds, as alice
/// ```
#[test]
fn a_search_for_another_user_is_refused_before_the_server_is_asked() {
    let server = open();
    block_on(server.set_authority()).unwrap();
    for (n, who) in [reader(), reader(), owner()].into_iter().enumerate() {
        doc(&server, n as u32, who, "home", "garden");
    }
    let mine = vec![row(0), row(1)];
    let garden = text("garden");
    let none = BTreeMap::new;
    let waiting = || ReadOpts {
        first_load: FirstLoad::WaitForRemote { timeout_ms: 60_000 },
        ..ReadOpts::default()
    };
    let remote = || ReadOpts {
        tier: ReadTier::Remote,
        ..ReadOpts::default()
    };
    let refused = |answer: Result<Vec<RowUuid>, String>, what: &str| {
        let error = answer.expect_err(what);
        assert!(
            error.contains("for a user other than the client's own")
                && error.contains("`docs.search`"),
            "{what}: {error}"
        );
    };

    let (backend, _link) = backend(&server);
    let _held = {
        let prepared = backend.prepare_query(&Query::from("docs")).unwrap();
        let held = block_on(backend.subscribe(&prepared, ReadOpts::default())).unwrap();
        for _ in 0..12 {
            block_on(backend.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        held
    };
    let alice = || (reader(), none());
    refused(
        at_once(&backend, &garden, waiting(), None, alice()),
        "waiting",
    );
    refused(
        at_once(&backend, &garden, remote(), None, alice()),
        "remote",
    );
    let mergeable = OpenTransactionId::new();
    block_on(backend.begin_mergeable(mergeable)).unwrap();
    let serializable = OpenTransactionId::new();
    block_on(backend.begin_serializable(serializable)).unwrap();
    for (tx, what) in [(mergeable, "mergeable"), (serializable, "serializable")] {
        refused(
            at_once(&backend, &garden, waiting(), Some(tx), alice()),
            what,
        );
    }
    let prepared = backend.prepare_query(&garden).unwrap();
    for opts in [ReadOpts::default(), waiting(), remote()] {
        let live = block_on(backend.subscribe_for_identity(&prepared, opts, reader()));
        refused(live.map(|_| vec![]).map_err(|e| e.message), "live");
    }
    assert_eq!(
        at_once(&backend, &garden, ReadOpts::default(), None, alice()),
        Ok(mine.clone()),
        "the rows it holds, as alice"
    );
    assert!(
        block_on(backend.subscribe(&prepared, ReadOpts::default())).is_ok(),
        "the backend's own"
    );

    // Alice's own device: her search as herself, but not under other claims.
    let device = device(6);
    let _up = follow(&device, &server);
    let admin = BTreeMap::from([("role".to_owned(), Value::String("admin".into()))]);
    refused(
        at_once(&device, &garden, waiting(), None, (reader(), admin)),
        "other claims",
    );
    let chain = Chain {
        dbs: vec![device, server],
        _links: vec![],
    };
    assert_eq!(chain.once(&garden, waiting()), Ok(mine), "as herself");
}
