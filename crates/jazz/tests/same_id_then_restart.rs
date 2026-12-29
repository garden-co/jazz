//! A create whose id the server already has is refused. Until that refusal
//! arrives, the server's row lies under the app's own. A restart in between
//! must not lose it: the server has shipped it and does not ship it again.

use crate::common::{allow_all_policies, compile_schema};
use jazz::db::*;
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase, ReadViewSourceSpec};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{
    ColumnDescriptor, ColumnType, RowDescriptor, Schema, SchemaBuilder, TableName, TableSchema,
    TableSchemaBuilder,
};
use jazz::wire::TransportError;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::rc::Rc;

type Wire = Rc<RefCell<VecDeque<SyncMessage>>>;

/// One end of a link. `left`: how many more messages it still receives.
struct Pipe {
    out: Wire,
    inbound: Wire,
    left: Rc<Cell<usize>>,
    /// Counts the `ResendWhole` it sends, and whether they get lost.
    asked: Rc<Cell<usize>>,
    unanswered: bool,
}

impl Transport for Pipe {
    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::current_wire_features()
    }
    fn features_known(&self) -> bool {
        true
    }
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if matches!(message, SyncMessage::ResendWhole { .. }) {
            self.asked.set(self.asked.get() + 1);
            if self.unanswered {
                return Ok(());
            }
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }
    fn try_recv(&mut self) -> Option<SyncMessage> {
        let left = self.left.get().checked_sub(1)?;
        let message = self.inbound.borrow_mut().pop_front()?;
        self.left.set(left);
        Some(message)
    }
}

fn unlimited() -> Rc<Cell<usize>> {
    Rc::new(Cell::new(usize::MAX))
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn note(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn open(node: u8, author: AuthorSubject, path: &Path) -> Db {
    let columns = RowDescriptor::new(vec![ColumnDescriptor::new("title", ColumnType::Text)]);
    let table = TableSchema::with_policies(columns, allow_all_policies());
    let tables: Schema = [(TableName::new("notes"), table)].into_iter().collect();
    let node = NodeUuid::from_bytes([node; 16]);
    let config = DbConfig::new(compile_schema(&tables), DbIdentity { node, author });
    let db = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    if author != AuthorSubject::SYSTEM {
        block_on(db.become_replica()).unwrap();
        db.track_upstream_rejections();
    }
    db
}

fn create(db: &Db, n: u8, title: &str) {
    try_create(db, n, title).unwrap();
}

fn try_create(db: &Db, n: u8, title: &str) -> Result<(), Error> {
    let cells = BTreeMap::from([("title".to_owned(), Value::String(title.to_owned()))]);
    let options = InsertOptions {
        row_id: Some(note(n)),
        ..Default::default()
    };
    block_on(db.insert("notes", cells, options)).map(drop)
}

fn list(db: &Db) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.subscribe(&query, ReadOpts::default())).unwrap()
}

/// Every note `db` holds, with its title.
fn notes(db: &Db) -> Vec<(RowUuid, String)> {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    let title = |row: &CurrentRow| {
        let cell = row.cells().find(|(name, _)| *name == "title");
        match cell.and_then(|(_, value)| value.cloned()) {
            Some(Value::String(title)) => title,
            other => panic!("a note's title is {other:?}"),
        }
    };
    let mut rows: Vec<_> = rows.iter().map(|r| (r.row_uuid(), title(r))).collect();
    rows.sort();
    rows
}

/// Which stores close and open again.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Restart {
    App,
    Relay,
    Both,
}

/// The app on its server, or on a relay with its store on disk between them.
struct World {
    dir: tempfile::TempDir,
    server: Db,
    relay: Option<Db>,
    app: Option<Db>,
    links: Vec<Upstream>,
    /// How often a store asked for rows whole.
    asked: Rc<Cell<usize>>,
    /// The server leaves those unanswered.
    unanswered: bool,
}

impl World {
    fn new(relayed: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let server = open(0, AuthorSubject::SYSTEM, &dir.path().join("server"));
        block_on(server.set_authority()).unwrap();
        let mut world = Self {
            dir,
            server,
            relay: None,
            app: None,
            links: Vec::new(),
            asked: Rc::default(),
            unanswered: false,
        };
        world.app = Some(open(1, alice(), &world.path("app")));
        world.relay = relayed.then(|| open(2, alice(), &world.path("relay")));
        world
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn app(&self) -> &Db {
        self.app.as_ref().unwrap()
    }

    /// Connects every store. The one that restarts receives `left` messages.
    fn connect(&mut self, restart: Restart, left: &Rc<Cell<usize>>) {
        let (asked, unanswered) = (self.asked.clone(), self.unanswered);
        let link = |client: &Db, server: &Db, left: Rc<Cell<usize>>| {
            let (up, down) = (Wire::default(), Wire::default());
            let client_end = Pipe {
                out: up.clone(),
                inbound: down.clone(),
                left,
                asked: asked.clone(),
                unanswered,
            };
            let server_end = Pipe {
                out: down,
                inbound: up,
                left: unlimited(),
                asked: Rc::default(),
                unanswered: false,
            };
            let upstream = block_on(client.connect_upstream(Box::new(client_end)));
            block_on(server.accept_subscriber(Box::new(server_end), alice())).unwrap();
            upstream
        };
        self.links = match &self.relay {
            None => vec![link(self.app(), &self.server, left.clone())],
            Some(relay) => {
                let (app, relayed) = match restart {
                    Restart::App => (left.clone(), unlimited()),
                    _ => (unlimited(), left.clone()),
                };
                vec![
                    link(relay, &self.server, relayed),
                    link(self.app(), relay, app),
                ]
            }
        };
    }

    fn run(&self) {
        let stores: Vec<&Db> = [Some(self.app()), self.relay.as_ref(), Some(&self.server)]
            .into_iter()
            .flatten()
            .collect();
        for _ in 0..6 {
            for db in stores.iter().chain(stores.iter().rev()) {
                block_on(db.tick()).unwrap();
            }
        }
    }

    fn restart(&mut self, which: Restart) {
        self.links.clear();
        if which != Restart::Relay {
            self.app = None;
            self.app = Some(open(1, alice(), &self.path("app")));
        }
        if which != Restart::App {
            self.relay = None;
            self.relay = Some(open(2, alice(), &self.path("relay")));
        }
    }
}

/// The app creates a note under an id the server has, reads `before` messages
/// before that and `after` messages since, and restarts. `None`: it had the
/// server's row before its create, so there was none.
fn created_twice(
    relayed: bool,
    listed: bool,
    restart: Restart,
    before: usize,
    after: usize,
) -> Option<bool> {
    let case = format!("relay {relayed}, list {listed}, {restart:?} after {before} + {after}");
    let mut world = World::new(relayed);
    create(&world.server, 2, "two");
    let left = unlimited();
    world.connect(restart, &left);
    let first = list(world.app());
    world.run();
    let shown = listed.then_some(first);
    world.links.clear();
    // Somebody else creates the note while the app is away.
    create(&world.server, 1, "theirs");
    left.set(before);
    world.connect(restart, &left);
    world.run();
    if left.get() > 0 {
        return None;
    }
    if let Err(error) = try_create(world.app(), 1, "mine") {
        assert_eq!(error.reason, Some(Reason::RowAlreadyExists), "{case}");
        return None;
    }
    world.run();
    left.set(after);
    world.run();
    let more = left.get() == 0;
    drop(shown);
    world.restart(restart);
    world.connect(restart, &unlimited());
    let _shown = list(world.app());
    world.run();
    let theirs = [(note(1), "theirs".to_owned()), (note(2), "two".to_owned())];
    assert_eq!(notes(&world.server), theirs, "{case}");
    assert_eq!(notes(world.app()), theirs, "{case}");
    let refused = block_on(world.app().rejected_transactions()).unwrap();
    assert_eq!(refused.len(), 1, "{case}");
    Some(more)
}

/// At every message it can stop at, with its list open or not.
fn stops_everywhere(relayed: bool, restart: Restart) {
    for listed in [true, false] {
        let mut runs = 0;
        for before in 0.. {
            let mut read_all = false;
            for after in 0.. {
                let Some(more) = created_twice(relayed, listed, restart, before, after) else {
                    read_all = true;
                    break;
                };
                runs += 1;
                if !more {
                    break;
                }
            }
            if read_all {
                break;
            }
        }
        assert!(runs > 10, "list {listed}: {runs} runs");
    }
}

#[test]
fn an_app_keeps_the_servers_row_under_its_refused_create() {
    stops_everywhere(false, Restart::App);
}

/// Also when no list in the app asks for the row.
#[test]
fn a_restarted_relay_keeps_the_servers_row_under_a_refused_create() {
    stops_everywhere(true, Restart::Relay);
    stops_everywhere(true, Restart::Both);
}

#[test]
fn an_app_behind_a_relay_keeps_the_servers_row_under_its_refused_create() {
    stops_everywhere(true, Restart::App);
}

/// Two devices import the same notes under the same ids. The second one hears
/// of the first one's while its own are still on their way, and restarts.
///
/// ```text
/// first  ──{1, 2, 3}──► server
/// second ◄──{1, 2, 3}── server
///        ──{1, 2, 3}──► refused, not heard: restart
/// ```
#[test]
fn the_same_import_on_two_devices() {
    let mut first = World::new(false);
    first.connect(Restart::App, &unlimited());
    let _first_list = list(first.app());
    first.run();
    // The second device is on the same server.
    let path = first.path("second");
    let second = open(3, alice(), &path);
    let (up, down) = duplex();
    let link = block_on(second.connect_upstream(up));
    block_on(first.server.accept_subscriber(down, alice())).unwrap();
    let shown = list(&second);
    for _ in 0..4 {
        block_on(second.tick()).unwrap();
        block_on(first.server.tick()).unwrap();
    }
    for n in 1..=3 {
        create(first.app(), n, &format!("first {n}"));
    }
    first.run();
    for n in 1..=3 {
        create(&second, n, &format!("second {n}"));
    }
    // It reads the first device's notes, and sends its own.
    block_on(second.tick()).unwrap();
    drop((link, shown, second));

    let second = open(3, alice(), &path);
    let (up, down) = duplex();
    let _link = block_on(second.connect_upstream(up));
    block_on(first.server.accept_subscriber(down, alice())).unwrap();
    let _shown = list(&second);
    for _ in 0..6 {
        block_on(second.tick()).unwrap();
        block_on(first.server.tick()).unwrap();
    }
    assert_eq!(notes(&second), notes(&first.server));
    assert_eq!(notes(&second).len(), 3);
    assert_eq!(block_on(second.rejected_transactions()).unwrap().len(), 3);
}

/// An app that lost its store creates its note again, under the same id, and
/// restarts before it hears that the server has it.
#[test]
fn a_create_repeated_after_the_store_was_lost() {
    let mut world = World::new(false);
    world.connect(Restart::App, &unlimited());
    create(world.app(), 1, "saved");
    world.run();
    world.links.clear();
    let path = world.path("new store");
    world.app = Some(open(4, alice(), &path));
    world.connect(Restart::App, &unlimited());
    let shown = list(world.app());
    block_on(world.app().tick()).unwrap();
    block_on(world.server.tick()).unwrap();
    create(world.app(), 1, "again");
    block_on(world.app().tick()).unwrap();
    drop(shown);
    world.links.clear();
    world.app = None;
    world.app = Some(open(4, alice(), &path));
    world.connect(Restart::App, &unlimited());
    let _shown = list(world.app());
    world.run();
    assert_eq!(notes(world.app()), [(note(1), "saved".to_owned())]);
}

/// Rows that went missing before: the store's saved points count them, so the
/// server ships nothing, but its answer lists them.
fn lose(path: &Path, n: u8) {
    let conn = rusqlite::Connection::open(path).unwrap();
    let id = note(n).0.as_bytes().to_vec();
    let lost = conn
        .execute("DELETE FROM notes WHERE id = ?1", [&id])
        .unwrap();
    assert_eq!(lost, 1);
}

impl World {
    /// Three notes, listed everywhere, and all stores closed.
    fn listed_and_closed(relayed: bool) -> Self {
        let mut world = World::new(relayed);
        for n in 1..=3 {
            create(&world.server, n, &format!("note {n}"));
        }
        world.connect(Restart::App, &unlimited());
        let shown = list(world.app());
        world.run();
        assert_eq!(notes(world.app()).len(), 3);
        drop(shown);
        world.links.clear();
        world.app = None;
        world.relay = None;
        world
    }

    fn open_again(&mut self, relayed: bool) {
        self.app = Some(open(1, alice(), &self.path("app")));
        self.relay = relayed.then(|| open(2, alice(), &self.path("relay")));
        self.connect(Restart::App, &unlimited());
    }

    /// Reads from the server while everything runs.
    fn remote(&self, query: &Query) -> usize {
        let query = postcard::to_allocvec(query).unwrap();
        let opts = ReadOpts::for_read_tier(ReadTier::Remote);
        let read = self
            .app()
            .all_serialized_query(&query, opts, None, None, None);
        let mut read = std::pin::pin!(read);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..20 {
            if let std::task::Poll::Ready(rows) = read.as_mut().poll(&mut context) {
                return match rows.unwrap() {
                    SerializedReadResult::Rows(rows) => rows.len(),
                    other => panic!("{other:?}"),
                };
            }
            self.run();
        }
        panic!("the read gets no answer");
    }
}

#[test]
fn a_list_brings_back_a_missing_row() {
    for (relayed, lost) in [(false, "app"), (true, "app"), (true, "relay")] {
        let mut world = World::listed_and_closed(relayed);
        lose(&world.path(lost), 1);
        if lost == "relay" {
            lose(&world.path("app"), 1);
        }
        world.open_again(relayed);
        assert_eq!(notes(world.app()).len(), 2);
        let _shown = list(world.app());
        world.run();
        assert_eq!(
            notes(world.app()),
            notes(&world.server),
            "{lost} of {relayed}"
        );
    }
}

/// By its id at once. A read of all notes asks for it, without waiting: the
/// next one has it.
#[test]
fn a_remote_read_brings_back_a_missing_row() {
    let by_id = Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(note(1).0))));
    for listed in [false, true] {
        for (query, rows) in [(&by_id, 1), (&Query::from("notes"), 3)] {
            let mut world = World::listed_and_closed(false);
            lose(&world.path("app"), 1);
            world.open_again(false);
            let _shown = listed.then(|| list(world.app()));
            let first = world.remote(query);
            world.run();
            assert!(rows == 3 || first == rows, "listed {listed}: {first}");
            assert_eq!(world.remote(query), rows, "listed {listed}");
        }
    }
}

/// A server that never answers is asked once per connection.
#[test]
fn a_missing_row_is_asked_for_once_per_connection() {
    let mut world = World::listed_and_closed(false);
    lose(&world.path("app"), 1);
    world.unanswered = true;
    world.open_again(false);
    let _shown = list(world.app());
    for connection in 1..=3 {
        for n in 0..5 {
            create(&world.server, 10 * connection + n, "more");
            world.run();
        }
        let _again = list(world.app());
        world.run();
        assert_eq!(world.asked.get(), usize::from(connection));
        world.links.clear();
        world.connect(Restart::App, &unlimited());
    }
}

/// A row the app deleted stays away, also before the server knows.
#[test]
fn a_deleted_row_is_not_brought_back() {
    let mut world = World::listed_and_closed(false);
    world.open_again(false);
    let shown = list(world.app());
    block_on(world.app().delete("notes", note(1), Default::default())).unwrap();
    // Its delete is on its way while the server lists the row.
    let left = Rc::new(Cell::new(usize::MAX));
    world.connect(Restart::App, &left);
    for _ in 0..10 {
        block_on(world.app().tick()).unwrap();
        assert_eq!(notes(world.app()).len(), 2);
        block_on(world.server.tick()).unwrap();
    }
    assert_eq!(world.asked.get(), 0);
    assert_eq!(notes(world.app()), notes(&world.server));
    drop(shown);
}

/// The app misses a row that is deleted: before the server lists it again, or
/// between its list and the app's asking.
#[test]
fn a_missing_row_that_is_gone_stays_away() {
    for listed in [true, false] {
        let mut world = World::listed_and_closed(false);
        lose(&world.path("app"), 1);
        world.open_again(false);
        let _shown = list(world.app());
        if listed {
            block_on(world.app().tick()).unwrap();
            block_on(world.server.tick()).unwrap();
        }
        block_on(world.server.delete("notes", note(1), Default::default())).unwrap();
        for _ in 0..8 {
            block_on(world.app().tick()).unwrap();
            block_on(world.server.tick()).unwrap();
        }
        assert_eq!(notes(world.app()).len(), 2, "listed {listed}");
        assert_eq!(world.asked.get(), usize::from(listed), "listed {listed}");
    }
}

fn docs(node: u8, author: AuthorSubject, path: &Path) -> Db {
    let main = jazz::tools::Value::Text("main".into());
    let table = TableSchemaBuilder::new("docs")
        .column("title", ColumnType::Text)
        .column_with_default("branch", ColumnType::Text, main)
        .branch_by("branch")
        .policies(allow_all_policies());
    let schema = compile_schema(&SchemaBuilder::new().table(table).build());
    let node = NodeUuid::from_bytes([node; 16]);
    let config = DbConfig::new(schema, DbIdentity { node, author });
    let db = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    if author != AuthorSubject::SYSTEM {
        block_on(db.become_replica()).unwrap();
    }
    db
}

fn on(branch: &str) -> BranchSelector {
    BranchSelector::new([("branch", Value::String(branch.into()))])
}

/// The rows a draft over main shows, as one sorted text.
fn draft_view(db: &Db, live: bool) -> (Option<SubscriptionStream>, Vec<String>) {
    let mut opts = ReadOpts::default();
    opts.read_view.source = ReadViewSourceSpec::BranchView {
        head: on("draft"),
        base: Some(BranchViewBase::Current(on("main"))),
    };
    let query = db.prepare_query(&Query::from("docs")).unwrap();
    let stream = live.then(|| block_on(db.subscribe(&query, opts.clone())).unwrap());
    let rows = block_on(db.all(&query, opts)).unwrap();
    let mut rows: Vec<_> = rows
        .iter()
        .map(|row| format!("{} {:?}", row.row_uuid().0, row.cells().collect::<Vec<_>>()))
        .collect();
    rows.sort();
    (stream, rows)
}

/// A draft over main, with a row on main alone, one on both, one on the draft
/// alone, and one whose draft copy was deleted: the app loses each in turn.
#[test]
fn a_draft_brings_back_a_missing_row_but_no_deleted_copy() {
    for lost in 1..=4 {
        let dir = tempfile::tempdir().unwrap();
        let server = docs(0, AuthorSubject::SYSTEM, &dir.path().join("server"));
        block_on(server.set_authority()).unwrap();
        for (n, branch) in [
            (1, "main"),
            (2, "main"),
            (2, "draft"),
            (3, "draft"),
            (4, "main"),
            (4, "draft"),
        ] {
            let title = Value::String(format!("{n} on {branch}"));
            let options = InsertOptions {
                row_id: Some(note(n)),
                target: ExactWriteTarget::Branch(on(branch)),
                ..Default::default()
            };
            block_on(server.insert("docs", BTreeMap::from([("title".into(), title)]), options))
                .unwrap();
        }
        let options = DeleteOptions {
            target: WriteTarget::BranchView {
                head: on("draft"),
                base: None,
            },
            ..Default::default()
        };
        block_on(server.delete("docs", note(4), options)).unwrap();
        let path = dir.path().join("app");
        let run = |app: &Db| {
            let (up, down) = duplex();
            let link = block_on(app.connect_upstream(up));
            block_on(server.accept_subscriber(down, alice())).unwrap();
            let (stream, _) = draft_view(app, true);
            for _ in 0..8 {
                block_on(app.tick()).unwrap();
                block_on(server.tick()).unwrap();
            }
            drop((link, stream));
            draft_view(app, false).1
        };
        let before = run(&docs(1, alice(), &path));
        assert_eq!(before, draft_view(&server, false).1);
        let conn = rusqlite::Connection::open(&path).unwrap();
        let id = note(lost).0.as_bytes().to_vec();
        conn.execute("DELETE FROM docs WHERE id = ?1", [&id])
            .unwrap();
        drop(conn);
        let app = docs(1, alice(), &path);
        assert_eq!(run(&app), before, "lost {lost}");
    }
}

/// A server with drafts, an app that listed them without a view, lost a row and
/// listed them again: what it lists before and after. With
/// `deleted`, the app deleted the row's draft copy before.
fn lost_from_a_plain_list(
    copies: &[(u8, &str, &str)],
    lost: u8,
    deleted: bool,
) -> [Vec<(u8, String)>; 2] {
    let dir = tempfile::tempdir().unwrap();
    let server = docs(0, AuthorSubject::SYSTEM, &dir.path().join("server"));
    block_on(server.set_authority()).unwrap();
    for (n, branch, title) in copies {
        let title = Value::String((*title).into());
        let options = InsertOptions {
            row_id: Some(note(*n)),
            target: ExactWriteTarget::Branch(on(branch)),
            ..Default::default()
        };
        block_on(server.insert("docs", BTreeMap::from([("title".into(), title)]), options))
            .unwrap();
    }
    let path = dir.path().join("app");
    let run = || {
        let app = docs(1, alice(), &path);
        let (up, down) = duplex();
        let link = block_on(app.connect_upstream(up));
        block_on(server.accept_subscriber(down, alice())).unwrap();
        let query = app.prepare_query(&Query::from("docs")).unwrap();
        let stream = block_on(app.subscribe(&query, ReadOpts::default())).unwrap();
        for _ in 0..8 {
            block_on(app.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        drop((link, stream));
        let rows = block_on(app.all(&query, ReadOpts::default())).unwrap();
        let title = |row: &CurrentRow| match row.cell("title") {
            Some(Value::String(title)) => title,
            other => panic!("{other:?}"),
        };
        let mut rows: Vec<_> = rows
            .iter()
            .map(|row| (row.row_uuid().0.as_bytes()[0], title(row)))
            .collect();
        rows.sort();
        drop(app);
        rows
    };
    let mut before = run();
    if deleted {
        let options = DeleteOptions {
            target: WriteTarget::BranchView {
                head: on("draft"),
                base: None,
            },
            ..Default::default()
        };
        let app = docs(1, alice(), &path);
        block_on(app.delete("docs", note(lost), options)).unwrap();
        drop(app);
        before = run();
    }
    let conn = rusqlite::Connection::open(&path).unwrap();
    let id = note(lost).0.as_bytes().to_vec();
    let copies: i64 = conn
        .query_row("SELECT count(*) FROM docs WHERE id = ?1", [&id], |r| {
            r.get(0)
        })
        .unwrap();
    // Its deleted copy (state 2) stays.
    let removed = conn
        .execute("DELETE FROM docs WHERE id = ?1 AND _state & 2 = 0", [&id])
        .unwrap();
    assert_eq!(copies - removed as i64, i64::from(deleted));
    drop(conn);
    [before, run()]
}

/// Without a view a row is asked for on the default branch, where most are.
#[test]
fn a_plain_list_brings_back_a_missing_row_of_the_default_branch() {
    let copies = [
        (1, "main", "one"),
        (2, "main", "two"),
        (3, "draft", "three"),
    ];
    let [before, after] = lost_from_a_plain_list(&copies, 1, false);
    assert_eq!(before.len(), 3);
    assert_eq!(after, before);
}

/// The app holds no more of the row than its deleted copy on a draft.
#[test]
fn a_plain_list_brings_back_a_missing_row_whose_draft_copy_was_deleted() {
    let copies = [(1, "main", "one"), (1, "draft", "mine"), (2, "main", "two")];
    let [before, after] = lost_from_a_plain_list(&copies, 1, true);
    assert_eq!(before, [(1, "one".into()), (2, "two".into())]);
    assert_eq!(after, before);
}

/// A page deleted in a draft, whose copy on main the app loses and gets back:
/// it stays deleted in the draft, over live main and over a snapshot, in open
/// lists, in single reads and after a restart.
#[test]
fn a_missing_row_that_comes_back_stays_deleted_in_the_draft() {
    for (case, frozen) in (0..24).map(|case| (case, case % 2 == 1)) {
        let own_copy = case / 2 % 2 == 1;
        let by_app = case / 4 % 2 == 1;
        let order = case / 8;
        let name = format!(
            "snapshot {frozen}, own copy {own_copy}, deleted by app {by_app}, order {order}"
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app");
        let server = docs(0, AuthorSubject::SYSTEM, &dir.path().join("server"));
        block_on(server.set_authority()).unwrap();
        let put = |n: u8, branch: &str, title: &str| {
            let options = InsertOptions {
                row_id: Some(note(n)),
                target: ExactWriteTarget::Branch(on(branch)),
                ..Default::default()
            };
            let cells = BTreeMap::from([("title".into(), Value::String(title.into()))]);
            block_on(server.insert("docs", cells, options)).unwrap();
        };
        put(1, "main", "one");
        put(2, "main", "two");
        if own_copy {
            put(1, "draft", "mine");
        }
        let pump = |app: &Db| {
            for _ in 0..12 {
                block_on(app.tick()).unwrap();
                block_on(server.tick()).unwrap();
            }
        };
        let connect = |app: &Db| {
            let (up, down) = duplex();
            let link = block_on(app.connect_upstream(up));
            block_on(server.accept_subscriber(down, alice())).unwrap();
            link
        };
        let query = Query::from("docs");
        let app = docs(1, alice(), &path);
        let prepared = app.prepare_query(&query).unwrap();
        let link = connect(&app);
        let plain = block_on(app.subscribe(&prepared, ReadOpts::default())).unwrap();
        pump(&app);
        let base = if frozen {
            BranchViewBase::Snapshot {
                branch: on("main"),
                snapshot: block_on(app.capture_snapshot()).unwrap(),
            }
        } else {
            BranchViewBase::Current(on("main"))
        };
        let view = ReadOpts::default().branch_view(on("draft"), Some(base.clone()));
        let draft = block_on(app.subscribe(&prepared, view.clone())).unwrap();
        pump(&app);
        let options = DeleteOptions {
            target: WriteTarget::BranchView {
                head: on("draft"),
                base: Some(base),
            },
            ..Default::default()
        };
        let writer = if by_app { &app } else { &server };
        block_on(writer.delete("docs", note(1), options)).unwrap();
        pump(&app);
        drop((link, plain, draft, app));
        let conn = rusqlite::Connection::open(&path).unwrap();
        let id = note(1).0.as_bytes().to_vec();
        let lost = conn
            .execute("DELETE FROM docs WHERE id = ?1 AND _state & 2 = 0", [&id])
            .unwrap();
        assert_eq!(lost, 1, "{name}");
        drop(conn);

        for restarted in [false, true] {
            let app = docs(1, alice(), &path);
            let prepared = app.prepare_query(&query).unwrap();
            let link = connect(&app);
            let open = |opts: &ReadOpts| block_on(app.subscribe(&prepared, opts.clone())).unwrap();
            let (plain, mut draft) = if order == 0 {
                let plain = open(&ReadOpts::default());
                (plain, open(&view))
            } else {
                let draft = open(&view);
                if order == 2 {
                    pump(&app);
                }
                (open(&ReadOpts::default()), draft)
            };
            let mut shown = BTreeMap::new();
            for changed in [false, true] {
                let name = format!("{name}, restarted {restarted}, changed {changed}");
                let title = format!("one, {restarted}");
                if changed {
                    let options = UpdateOptions {
                        target: WriteTarget::BranchView {
                            head: on("main"),
                            base: None,
                        },
                        ..Default::default()
                    };
                    let cells = BTreeMap::from([("title".into(), Value::String(title.clone()))]);
                    block_on(server.update("docs", note(1), cells, options)).unwrap();
                }
                for _ in 0..12 {
                    pump(&app);
                    while let Some(event) = draft.try_next_event() {
                        if let SubscriptionEvent::Delta {
                            reset,
                            added,
                            updated,
                            removed,
                            ..
                        } = event
                        {
                            if reset {
                                shown.clear();
                            }
                            for row in removed {
                                shown.remove(&row.row_uuid);
                            }
                            for row in added.iter().chain(&updated) {
                                shown.insert(row.row_uuid(), row.cell("title"));
                            }
                        }
                    }
                }
                let read = |opts: &ReadOpts| {
                    let rows = block_on(app.all(&prepared, opts.clone())).unwrap();
                    let mut rows: Vec<_> = rows.iter().map(|r| r.row_uuid()).collect();
                    rows.sort();
                    rows
                };
                assert_eq!(
                    shown.keys().copied().collect::<Vec<_>>(),
                    [note(2)],
                    "{name}"
                );
                assert_eq!(read(&view), [note(2)], "{name}");
                assert_eq!(read(&ReadOpts::default()), [note(1), note(2)], "{name}");
                let mut remote = view.clone();
                remote.tier = ReadTier::Remote;
                let bytes = postcard::to_allocvec(&query).unwrap();
                let rows = {
                    let mut read =
                        std::pin::pin!(app.all_serialized_query(&bytes, remote, None, None, None));
                    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                    let mut turns = 0;
                    loop {
                        if let std::task::Poll::Ready(rows) = read.as_mut().poll(&mut context) {
                            break rows.unwrap();
                        }
                        turns += 1;
                        assert!(turns < 200, "{name}");
                        block_on(app.tick()).unwrap();
                        block_on(server.tick()).unwrap();
                    }
                };
                let SerializedReadResult::Rows(rows) = rows else {
                    panic!("{name}");
                };
                let rows: Vec<_> = rows.iter().map(|r| r.row_uuid()).collect();
                assert_eq!(rows, [note(2)], "{name}");
            }
            drop((link, plain, draft));
        }
    }
}
