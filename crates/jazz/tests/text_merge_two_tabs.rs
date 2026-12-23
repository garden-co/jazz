//! Two tabs share a worker, and one types on top of what the other just
//! wrote. The server merges that with what others wrote meanwhile, also when
//! the first tab's edit is accepted before the second's reaches the worker
//! (SPEC 4 §4.6, "Base of a write").

use crate::common;
use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};
use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, ReadOpts, Reason, RemoteLinkHint, SubscriptionStream,
    Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, RowDescriptor, Schema, TableName,
    TableSchema,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

fn schema() -> JazzSchema {
    let tags = ColumnType::Array {
        element: Box::new(ColumnType::Text),
    };
    let columns = RowDescriptor::new(vec![
        ColumnDescriptor::new("body", ColumnType::Text).merge_strategy(ColumnMergeStrategy::Text),
        ColumnDescriptor::new("likes", ColumnType::BigInt)
            .merge_strategy(ColumnMergeStrategy::Counter),
        ColumnDescriptor::new("tags", tags).merge_strategy(ColumnMergeStrategy::GSet),
    ]);
    let table = TableSchema::with_policies(columns, allow_all_policies());
    compile_schema(
        &[(TableName::new("docs"), table)]
            .into_iter()
            .collect::<Schema>(),
    )
}

/// The user both tabs and their worker are signed in as.
fn user() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn config(node: u8, author: AuthorSubject) -> DbConfig {
    let node = NodeUuid::from_bytes([node; 16]);
    DbConfig::new(schema(), DbIdentity { node, author })
}

fn open_worker(path: &Path, user: AuthorSubject) -> Db {
    block_on(Db::open_at(config(3, user), path, FileOptions::default())).unwrap()
}

fn open_server(path: &Path) -> Db {
    let config = config(0xc0, AuthorSubject::SYSTEM);
    let server = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    block_on(server.set_authority()).unwrap();
    server
}

fn open_tab(node: u8, user: AuthorSubject) -> Db {
    let tab = block_on(Db::open(config(node, user))).unwrap();
    block_on(tab.set_non_durable_client());
    block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
    tab.track_upstream_rejections();
    tab
}

fn connect(client: &Db, server: &Db, user: AuthorSubject) -> Upstream {
    let (a, b) = duplex();
    let up = block_on(client.connect_upstream(a));
    block_on(server.accept_subscriber(b, user)).unwrap();
    up
}

/// Let `dbs` exchange everything they have; the others hear nothing.
fn pump(dbs: &[&Db]) {
    for _ in 0..14 {
        for db in dbs.iter().chain(dbs.iter().rev()) {
            block_on(db.tick()).unwrap();
        }
    }
}

fn hold(db: &Db) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from("docs")).unwrap();
    block_on(db.subscribe(&query, ReadOpts::default())).unwrap()
}

/// A doc as an app reads it.
#[derive(Clone, Debug, PartialEq)]
struct Doc {
    body: String,
    likes: i64,
    tags: BTreeSet<String>,
}

fn read(db: &Db, row: RowUuid) -> Doc {
    let query = db.prepare_query(&Query::from("docs")).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    let doc = rows.iter().find(|r| r.row_uuid() == row).unwrap();
    let string = |value: Value| match value {
        Value::String(value) => value,
        other => panic!("text: {other:?}"),
    };
    Doc {
        body: string(doc.cell("body").unwrap()),
        likes: match doc.cell("likes") {
            Some(Value::I64(likes)) => likes,
            other => panic!("a count: {other:?}"),
        },
        tags: match doc.cell("tags") {
            Some(Value::Array(tags)) => tags.into_iter().map(string).collect(),
            other => panic!("a set: {other:?}"),
        },
    }
}

/// `who` sets the body, likes the doc once and tags it with their name, on
/// top of what `db` shows.
fn edit(db: &Db, row: RowUuid, who: &str, body: &str) {
    let mut doc = read(db, row);
    doc.tags.insert(who.to_owned());
    let tags = doc.tags.into_iter().map(Value::String).collect();
    let cells = BTreeMap::from([
        ("body".to_owned(), Value::String(body.to_owned())),
        ("likes".to_owned(), Value::I64(doc.likes + 1)),
        ("tags".to_owned(), Value::Array(tags)),
    ]);
    block_on(db.update("docs", row, cells, Default::default())).unwrap();
}

/// The user's side: a worker, its tabs, and the server they sync with.
struct Net {
    dir: tempfile::TempDir,
    server: Db,
    worker: Db,
    alice: Db,
    bob: Db,
    dan: Db,
    row: RowUuid,
    user: AuthorSubject,
    links: Vec<Upstream>,
    _views: Vec<SubscriptionStream>,
}

/// Who writes before Alice, on her side of the server.
#[derive(Clone, Copy, Debug, PartialEq)]
enum By {
    Bob,
    Dan,
    /// The worker's own store.
    Worker,
}

impl Net {
    fn new() -> Self {
        Self::of(user())
    }

    fn of(user: AuthorSubject) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let server = open_server(&dir.path().join("server"));
        let start = BTreeMap::from([
            (
                "body".to_owned(),
                Value::String("one\ntwo\nthree\n".to_owned()),
            ),
            ("likes".to_owned(), Value::I64(0)),
            ("tags".to_owned(), Value::Array(Vec::new())),
        ]);
        let row = block_on(server.insert("docs", start, Default::default()))
            .unwrap()
            .row_uuid();
        let worker = open_worker(&dir.path().join("worker"), user);
        let [alice, bob, dan] = [11, 12, 13].map(|node| open_tab(node, user));
        let _views = [&alice, &bob, &dan].map(hold).into();
        let mut net = Net {
            dir,
            server,
            worker,
            alice,
            bob,
            dan,
            row,
            user,
            links: Vec::new(),
            _views,
        };
        net.link();
        net.sync();
        net
    }

    fn link(&mut self) {
        self.links = vec![connect(&self.worker, &self.server, self.user)];
        for tab in [&self.alice, &self.bob, &self.dan] {
            self.links.push(connect(tab, &self.worker, self.user));
        }
    }

    fn sync(&self) {
        let Net {
            alice, bob, dan, ..
        } = self;
        pump(&[alice, bob, dan, &self.worker, &self.server]);
    }

    /// Carol changes line two at the server. Then `before` write on Alice's
    /// side, each on top of the last, and Alice writes `edits` on top of
    /// them. Theirs are accepted before the worker hears of hers:
    ///
    /// ```text
    /// before ── edit ──► worker ──► Alice's tab (writes on top)
    ///                    worker ──► server: merges it with Carol's line
    ///                    worker ◄── Alice's edits (once `sync` runs)
    /// ```
    fn write_on_top(&self, before: &[(By, &str)], edits: &[&str]) {
        let Net {
            alice, bob, dan, ..
        } = self;
        edit(
            &self.server,
            self.row,
            "carol",
            "one\ntwo by carol\nthree\n",
        );
        for (by, body) in before {
            let (db, who) = match by {
                By::Bob => (bob, "bob"),
                By::Dan => (dan, "dan"),
                By::Worker => (&self.worker, "worker"),
            };
            edit(db, self.row, who, body);
            pump(&[alice, bob, dan, &self.worker]);
            assert_eq!(read(alice, self.row).body, *body);
        }
        for body in edits {
            edit(alice, self.row, "alice", body);
        }
        pump(&[&self.worker, &self.server]);
        assert!(!read(&self.server, self.row).tags.contains("alice"));
    }

    fn restart_worker(&mut self) {
        block_on(self.worker.close()).unwrap();
        self.worker = open_worker(&self.dir.path().join("worker"), self.user);
        self.link();
    }

    /// Everyone's doc once all is settled: the same for all, and nothing of
    /// Alice's refused.
    fn end(&self) -> Doc {
        self.sync();
        let end = read(&self.server, self.row);
        for db in [&self.alice, &self.bob, &self.dan, &self.worker] {
            assert_eq!(read(db, self.row), end);
        }
        assert!(self.alice.take_upstream_rejections().is_empty());
        end
    }
}

fn doc(body: &str, likes: i64, tags: &[&str]) -> Doc {
    Doc {
        body: body.to_owned(),
        likes,
        tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
    }
}

/// Alice types on top of what the user wrote in another tab, or in the
/// worker itself. Carol's words, which nobody there had seen, stay, and each
/// like and tag counts once.
#[test]
fn typing_on_another_tabs_edit_keeps_what_others_wrote() {
    for (by, who) in [(By::Bob, "bob"), (By::Worker, "worker")] {
        for restarts in [false, true] {
            let mut net = Net::new();
            net.write_on_top(
                &[(by, "one first\ntwo\nthree\n")],
                &["one first\ntwo\nthree alice\n"],
            );
            if restarts {
                net.restart_worker();
            }
            assert_eq!(
                net.end(),
                doc(
                    "one first\ntwo by carol\nthree alice\n",
                    3,
                    &["alice", "carol", who]
                ),
                "{by:?} wrote first, restarts {restarts}"
            );
        }
    }
}

/// Alice types twice on top of Bob's edit.
#[test]
fn a_second_edit_on_another_tabs_edit_keeps_what_others_wrote() {
    let net = Net::new();
    net.write_on_top(
        &[(By::Bob, "one bob\ntwo\nthree\n")],
        &[
            "one bob\ntwo\nthree alice\n",
            "one bob\ntwo\nthree alice again\n",
        ],
    );
    assert_eq!(
        net.end(),
        doc(
            "one bob\ntwo by carol\nthree alice again\n",
            4,
            &["alice", "bob", "carol"]
        )
    );
}

/// Alice types on top of Dan's edit, made on top of Bob's: she saw both.
#[test]
fn typing_on_an_edit_built_on_a_third_tabs_keeps_what_others_wrote() {
    let net = Net::new();
    net.write_on_top(
        &[
            (By::Bob, "one bob\ntwo\nthree\n"),
            (By::Dan, "one bob dan\ntwo\nthree\n"),
        ],
        &["one bob dan\ntwo\nthree alice\n"],
    );
    assert_eq!(
        net.end(),
        doc(
            "one bob dan\ntwo by carol\nthree alice\n",
            4,
            &["alice", "bob", "carol", "dan"]
        )
    );
}

/// Alice takes out what Bob wrote: she saw his words, so they go, and
/// Carol's stay.
#[test]
fn removing_another_tabs_words_keeps_what_others_wrote() {
    let net = Net::new();
    net.write_on_top(
        &[(By::Bob, "one bob\ntwo\nthree\n")],
        &["one\ntwo\nthree\n"],
    );
    assert_eq!(net.end().body, "one\ntwo by carol\nthree\n");
}

/// The server comes back from a backup made before Bob's edit, so it does
/// not know what Alice typed on. It refuses her edit, and she hears of it.
#[test]
fn an_edit_on_one_the_server_lost_is_refused_and_told() {
    let mut net = Net::new();
    let [path, backup] = ["server", "backup"].map(|name| net.dir.path().join(name));
    block_on(net.server.close()).unwrap();
    for end in ["", "-wal"] {
        let file = |name: &str| net.dir.path().join(format!("{name}{end}"));
        std::fs::copy(file("server"), file("backup")).unwrap();
    }
    net.server = open_server(&path);
    net.link();
    net.write_on_top(
        &[(By::Bob, "one bob\ntwo\nthree\n")],
        &["one bob\ntwo\nthree alice\n"],
    );

    net.server = open_server(&backup);
    let worker = connect(&net.worker, &net.server, net.user);
    net.links[0] = worker;
    net.sync();
    assert_eq!(read(&net.server, net.row), doc("one\ntwo\nthree\n", 0, &[]));
    let told = net.alice.take_upstream_rejections();
    assert_eq!(told.len(), 1);
    assert_eq!(told[0].error.reason, Some(Reason::PredecessorRejected));
}

/// The server dropped the doc's history, and Bob's edit as he sent it with
/// it, before Alice's edit on top of his arrives. It refuses her edit, as it
/// cannot tell what she changed, and she hears of it.
#[test]
fn an_edit_on_one_whose_history_is_gone_is_refused_and_told() {
    let net = Net::new();
    net.write_on_top(
        &[(By::Bob, "one bob\ntwo\nthree\n")],
        &["one bob\ntwo\nthree alice\n"],
    );
    let kept = read(&net.server, net.row);
    block_on(net.server.truncate_history("docs", &[net.row])).unwrap();
    net.sync();
    assert_eq!(read(&net.server, net.row), kept);
    let told = net.alice.take_upstream_rejections();
    assert_eq!(told.len(), 1);
    assert_eq!(told[0].error.reason, Some(Reason::BaseTruncated));
}

/// The user signs up while Alice's tab holds an edit on top of Bob's, which
/// was accepted from the guest they were. The account stays the same, so the
/// edit lands as the signed-in user's.
#[test]
fn typing_on_another_tabs_edit_lands_after_signing_up() {
    let account = user().account_id().unwrap();
    let guest = AuthorSubject::reserved(AuthorSubject::DEVICE_ACCOUNT_ISSUER, "key")
        .unwrap()
        .with_account(account);
    let signed_in = AuthorSubject::authenticated("urn:jazz:backend", "user")
        .unwrap()
        .with_account(account);
    let mut net = Net::of(guest);
    net.write_on_top(
        &[(By::Bob, "one bob\ntwo\nthree\n")],
        &["one bob\ntwo\nthree alice\n"],
    );
    // Offline from here: her edit reaches the worker alone.
    net.links[0] = block_on(net.worker.connect_upstream(duplex().0));
    pump(&[&net.alice, &net.worker]);

    net.user = signed_in;
    [net.alice, net.bob, net.dan] = [21, 22, 23].map(|node| open_tab(node, signed_in));
    net._views = [&net.alice, &net.bob, &net.dan].map(hold).into();
    net.restart_worker();
    assert_eq!(
        net.end(),
        doc(
            "one bob\ntwo by carol\nthree alice\n",
            3,
            &["alice", "bob", "carol"]
        )
    );
}

/// Alice likes the doc on top of Bob's edit, then types.
#[test]
fn typing_after_a_plain_change_on_another_tabs_edit_keeps_what_others_wrote() {
    let net = Net::new();
    edit(&net.server, net.row, "carol", "one\ntwo by carol\nthree\n");
    edit(&net.bob, net.row, "bob", "one bob\ntwo\nthree\n");
    pump(&[&net.alice, &net.bob, &net.worker]);
    let likes = Value::I64(read(&net.alice, net.row).likes + 1);
    for (column, value) in [
        ("likes", likes),
        (
            "body",
            Value::String("one bob\ntwo\nthree alice\n".to_owned()),
        ),
    ] {
        let cells = BTreeMap::from([(column.to_owned(), value)]);
        block_on(net.alice.update("docs", net.row, cells, Default::default())).unwrap();
    }
    pump(&[&net.worker, &net.server]);
    assert_eq!(
        net.end(),
        doc("one bob\ntwo by carol\nthree alice\n", 3, &["bob", "carol"])
    );
}
