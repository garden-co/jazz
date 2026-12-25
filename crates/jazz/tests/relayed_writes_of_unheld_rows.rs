//! A session writes a row that the store it writes through no longer holds.
//! The store wrote no version of the row itself, yet the write settles, and so
//! does everything after it.

use crate::common;

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::*;
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{ArraySubquery, Query, provider_claim_key};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};
use jazz::tx::DurabilityTier;

use common::{
    allow_all_policies, compile_schema, exists, outer_eq, read_and_allow_all_writes, session_eq,
};

const FOLDER: u8 = 1;
const MEMBER: u8 = 2;
const PAGE: u8 = 3;

fn text(text: &str) -> Value {
    Value::String(text.into())
}

fn id(kind: u8, n: u8) -> RowUuid {
    RowUuid::from_bytes([kind, n, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1])
}

fn cells(cells: &[(&str, Value)]) -> BTreeMap<String, Value> {
    let owned = |(name, cell): &(&str, Value)| ((*name).to_owned(), cell.clone());
    cells.iter().map(owned).collect()
}

fn claims() -> BTreeMap<String, Value> {
    BTreeMap::from([(provider_claim_key("handle"), text("ann"))])
}

fn ann() -> AuthorSubject {
    AuthorSubject::for_test_bytes([1; 16])
}

/// Everyone reads `folders`; `pages`, by a `members` row with their handle.
/// Who may write a page: everyone, or if `ruled` who reads it.
fn schema(ruled: bool) -> JazzSchema {
    let member = || {
        exists(
            "members",
            vec![
                outer_eq("folder", "folder"),
                session_eq("handle", &["claims", "handle"]),
            ],
        )
    };
    let folders = TableSchemaBuilder::new("folders")
        .column("name", ColumnType::Text)
        .policies(allow_all_policies());
    let members = TableSchemaBuilder::new("members")
        .column("handle", ColumnType::Text)
        .fk_column("folder", "folders")
        .policies(allow_all_policies());
    let mut policies = read_and_allow_all_writes(member());
    if ruled {
        policies = policies.with_delete(member());
    }
    let pages = TableSchemaBuilder::new("pages")
        .column("title", ColumnType::Text)
        .fk_column("folder", "folders")
        .policies(policies);
    let schema = SchemaBuilder::new()
        .table(folders)
        .table(members)
        .table(pages);
    compile_schema(&schema.build())
}

fn open(node: u8, author: AuthorSubject, ruled: bool) -> Db {
    let node = NodeUuid::from_bytes([node; 16]);
    let identity = DbIdentity { node, author };
    block_on(Db::open(DbConfig::new(schema(ruled), identity))).unwrap()
}

/// The store the tabs share, on disk.
fn open_store(dir: &tempfile::TempDir, ruled: bool) -> Db {
    let node = NodeUuid::from_bytes([9; 16]);
    let config = DbConfig::new(
        schema(ruled),
        DbIdentity {
            node,
            author: ann(),
        },
    );
    let path = dir.path().join("store.sqlite");
    let store = block_on(Db::open_at(config, &path, FileOptions::default())).unwrap();
    block_on(store.become_replica());
    store
}

/// What the store sends the server: counts the rows it asks for, and loses
/// the asking while `deaf`. While `terse`, a deletion the server ships reaches
/// the store named as written instead.
#[derive(Clone, Default)]
struct Asked {
    rows: Rc<Cell<usize>>,
    deaf: Rc<Cell<bool>>,
    terse: Rc<Cell<bool>>,
    /// The deletions kept back, until their fates name them.
    named: Rc<RefCell<Vec<Image>>>,
}

struct Watched(Box<dyn Transport>, Asked);

impl Transport for Watched {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if let SyncMessage::ResendWhole { rows } = &message {
            self.1.rows.set(self.1.rows.get() + rows.len());
            if self.1.deaf.get() {
                return Ok(());
            }
        }
        self.0.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        let mut message = self.0.try_recv()?;
        if self.1.terse.get() {
            if let SyncMessage::Rows { images, .. } = &mut message {
                let shipped = images.extract_if(.., |image| image.deleted);
                self.1.named.borrow_mut().extend(shipped);
            }
            let fates: Vec<&mut Outcome> = match &mut message {
                SyncMessage::Fate { outcome, .. } => vec![outcome],
                SyncMessage::Rows { fates, .. } => {
                    fates.iter_mut().map(|fate| &mut fate.1).collect()
                }
                _ => Vec::new(),
            };
            for fate in fates {
                if let Outcome::Accepted { at, as_written, .. } = fate {
                    let mut named = self.1.named.borrow_mut();
                    let own = named.extract_if(.., |image| image.at.seq == *at);
                    as_written.extend(own.map(|image| {
                        // By the commit's first op; the store has no image
                        // to compare the digest with.
                        let named = (0u32, image.key, [0u8; 16]);
                        postcard::from_bytes(&postcard::to_allocvec(&named).unwrap()).unwrap()
                    }));
                }
            }
        }
        Some(message)
    }
}

type Link = (Upstream, SubscriberId);

fn link(above: &Db, below: &Db, asked: Option<&Asked>) -> Link {
    let (mut up, down) = duplex();
    if let Some(asked) = asked {
        up = Box::new(Watched(up, asked.clone()));
    }
    block_on(above.set_identity_claims(ann(), claims()));
    let up = block_on(below.connect_upstream(up));
    block_on(below.set_remote_link_hint(RemoteLinkHint::Live));
    let served = above.accept_subscriber_with_claims(down, ann(), Some(claims()));
    (up, block_on(served).unwrap())
}

struct Setup {
    dir: tempfile::TempDir,
    server: Db,
    store: Db,
    tabs: Vec<(Db, Link)>,
    up: Option<Link>,
    asked: Asked,
}

impl Setup {
    /// A server with a page in each of two folders, and a store with two
    /// tabs that read both. The store then lets go of the first page, which
    /// the first tab still holds.
    fn new(query: &Query, reader: usize, ruled: bool) -> Self {
        let server = open(0xee, AuthorSubject::SYSTEM, ruled);
        block_on(server.set_authority()).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let store = open_store(&dir, ruled);
        let mut setup = Self {
            dir,
            server,
            store,
            tabs: Vec::new(),
            up: None,
            asked: Asked::default(),
        };
        for n in 1..=2 {
            let folder = ("folder", Value::Uuid(id(FOLDER, n).0));
            setup.insert("folders", id(FOLDER, n), &[("name", text("f"))]);
            let member = [("handle", text("ann")), folder.clone()];
            setup.insert("members", id(MEMBER, n), &member);
            setup.insert("pages", id(PAGE, n), &[("title", text("first")), folder]);
        }
        setup.connect();
        setup.open_tabs(1, ruled);
        setup.read(0, query);
        setup.read(1, query);
        let nobody = cells(&[("handle", text("nobody"))]);
        let left = setup
            .server
            .update("members", id(MEMBER, 1), nobody, Default::default());
        block_on(left).unwrap();
        setup.settle();
        setup.read(reader, query);
        // A plain read lets go of the reader's own copy too.
        if Setup::titles(&setup.tabs[0].0).len() == 2 {
            assert_eq!(Setup::titles(&setup.store), ["first"]);
        }
        setup
    }

    fn insert(&self, table: &str, row: RowUuid, row_cells: &[(&str, Value)]) {
        let options = InsertOptions {
            row_id: Some(row),
            ..Default::default()
        };
        block_on(self.server.insert(table, cells(row_cells), options)).unwrap();
    }

    /// Two tabs whose nodes are numbered from `node`.
    fn open_tabs(&mut self, node: u8, ruled: bool) {
        for n in node..node + 2 {
            let tab = open(n, ann(), ruled);
            block_on(tab.set_non_durable_client());
            let served = link(&self.store, &tab, None);
            self.tabs.push((tab, served));
        }
        self.settle();
    }

    /// The store and its tabs close, and open again on what the store kept.
    fn restart(&mut self) {
        for (tab, (up, served)) in self.tabs.drain(..) {
            tab.detach_connection(&up);
            self.store.disconnect_subscriber(served);
        }
        self.disconnect();
        block_on(self.store.close()).unwrap();
        self.store = open_store(&self.dir, false);
        self.connect();
        self.open_tabs(3, false);
    }

    fn connect(&mut self) {
        self.up = Some(link(&self.server, &self.store, Some(&self.asked)));
    }

    fn disconnect(&mut self) {
        let (up, served) = self.up.take().unwrap();
        self.store.detach_connection(&up);
        self.server.disconnect_subscriber(served);
    }

    fn settle(&self) {
        for _ in 0..6 {
            for (tab, _) in &self.tabs {
                block_on(tab.tick()).unwrap();
            }
            block_on(self.store.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
            block_on(self.store.tick()).unwrap();
        }
        for (tab, _) in &self.tabs {
            block_on(tab.tick()).unwrap();
        }
    }

    /// One read of `query` by tab `n`, answered by the server.
    fn read(&self, n: usize, query: &Query) {
        let query = postcard::to_allocvec(query).unwrap();
        let read = ReadOpts::for_read_tier(ReadTier::Remote);
        let mut answer = pin!(
            self.tabs[n]
                .0
                .all_serialized_query(&query, read, None, None, None)
        );
        let mut context = Context::from_waker(Waker::noop());
        for _ in 0..60 {
            if let Poll::Ready(answer) = answer.as_mut().poll(&mut context) {
                answer.unwrap();
                return self.settle();
            }
            self.settle();
        }
        panic!("no answer");
    }

    fn delete(&self, n: usize) -> u64 {
        let tab = &self.tabs[n].0;
        let deleted = block_on(tab.delete("pages", id(PAGE, 1), Default::default())).unwrap();
        deleted.mergeable_tx_id()
    }

    fn rename(&self, n: usize, title: &str) {
        let cells = cells(&[("title", text(title))]);
        let tab = &self.tabs[n].0;
        block_on(tab.update("pages", id(PAGE, 2), cells, Default::default())).unwrap();
    }

    /// Whether the server accepted `tx` of tab `n`, once it answered.
    fn accepted(&self, n: usize, tx: u64) -> Option<bool> {
        let tab = &self.tabs[n].0;
        let mut wait = pin!(tab.wait_for_transaction(tx, DurabilityTier::Global));
        match wait.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(settled) => Some(settled.is_ok()),
            Poll::Pending => None,
        }
    }

    fn titles(db: &Db) -> Vec<String> {
        let query = db.prepare_query(&Query::from("pages")).unwrap();
        let read = ReadOpts::for_read_tier(ReadTier::LocalOnly);
        let rows = block_on(db.all(&query, read)).unwrap();
        let title = |row: &CurrentRow| match row.cell("title") {
            Some(Value::String(title)) => title,
            other => panic!("{other:?}"),
        };
        rows.iter().map(title).collect()
    }

    /// Both tabs' later writes reach the server and everyone below it.
    fn goes_on(&self) {
        for title in ["later", "last"] {
            self.rename(usize::from(title == "last"), title);
            self.settle();
            assert_eq!(Setup::titles(&self.server).last().unwrap(), title);
            assert_eq!(Setup::titles(&self.store), [title]);
        }
        let asked = self.asked.rows.get();
        self.settle();
        assert_eq!(self.asked.rows.get(), asked, "no more asking");
    }
}

fn nested() -> Query {
    let pages = ArraySubquery::new("pages", "pages", "folder", "id");
    Query::from("folders").array_subquery(pages)
}

/// A read that lets go of the store's copy, by the tab that then writes or
/// the other one: a plain read by the writer lets go of its own copy too.
fn reads() -> [(Query, usize); 3] {
    [(nested(), 0), (nested(), 1), (Query::from("pages"), 1)]
}

#[test]
fn a_delete_of_a_row_the_store_let_go_settles() {
    for (query, reader) in reads() {
        for changed in [false, true] {
            let setup = Setup::new(&query, reader, false);
            if changed {
                let title = cells(&[("title", text("changed"))]);
                let change = setup
                    .server
                    .update("pages", id(PAGE, 1), title, Default::default());
                block_on(change).unwrap();
                setup.settle();
            }
            let tx = setup.delete(0);
            setup.settle();
            assert_eq!(setup.accepted(0, tx), Some(true));
            assert_eq!(Setup::titles(&setup.server), ["first"]);
            assert_eq!(Setup::titles(&setup.store), ["first"]);
            assert_eq!(Setup::titles(&setup.tabs[0].0), ["first"]);
            assert!(setup.asked.rows.get() <= 1, "asks for the row once");
            setup.goes_on();
        }
    }
}

#[test]
fn a_delete_of_a_row_the_store_let_go_settles_after_a_reconnect() {
    for (query, reader) in reads() {
        let mut setup = Setup::new(&query, reader, false);
        setup.disconnect();
        let tx = setup.delete(0);
        setup.rename(0, "offline");
        setup.settle();
        assert_eq!(setup.accepted(0, tx), None);
        setup.connect();
        setup.settle();
        assert_eq!(setup.accepted(0, tx), Some(true));
        assert_eq!(Setup::titles(&setup.server), ["offline"]);
        assert_eq!(Setup::titles(&setup.tabs[0].0), ["offline"]);
        setup.goes_on();
    }
}

/// The store closes before it hears of the write, at any point until then.
#[test]
fn a_delete_of_a_row_the_store_let_go_settles_after_a_restart() {
    for (query, reader) in reads() {
        for reached in 0..4 {
            let mut setup = Setup::new(&query, reader, false);
            setup.asked.deaf.set(reached == 3);
            setup.delete(0);
            setup.rename(1, "before");
            for (tab, _) in &setup.tabs {
                block_on(tab.tick()).unwrap();
            }
            block_on(setup.store.tick()).unwrap();
            if reached > 0 {
                block_on(setup.server.tick()).unwrap();
            }
            if reached > 1 {
                setup.settle();
            }
            setup.asked.deaf.set(false);
            setup.restart();
            assert_eq!(Setup::titles(&setup.server), ["before"]);
            let mut settled = pin!(setup.store.wait_for_pending_writes(DurabilityTier::Global));
            let mut context = Context::from_waker(Waker::noop());
            assert!(settled.as_mut().poll(&mut context).is_ready());
            for n in 0..2 {
                setup.read(n, &query);
                assert_eq!(Setup::titles(&setup.tabs[n].0), ["before"]);
            }
            setup.goes_on();
        }
    }
}

/// An upsert needs to read the row it lands on: it is refused, and settles.
#[test]
fn an_upsert_of_a_row_the_store_let_go_settles() {
    for (query, reader) in reads() {
        let setup = Setup::new(&query, reader, false);
        let folder = Value::Uuid(id(FOLDER, 1).0);
        let cells = cells(&[("title", text("upserted")), ("folder", folder)]);
        let tab = &setup.tabs[0].0;
        let upserted = tab.upsert("pages", id(PAGE, 1), cells, Default::default());
        let tx = block_on(upserted).unwrap().mergeable_tx_id();
        setup.settle();
        assert_eq!(setup.accepted(0, tx), Some(false));
        assert_eq!(Setup::titles(&setup.server), ["first", "first"]);
        setup.goes_on();
    }
}

/// Without an answer to the request for the row, later writes still go out;
/// their confirmations wait behind the write's own. The request is not
/// repeated on the same connection, and is on the next.
///
/// The server ships a deletion whole where the store may not hold the row. The
/// store must settle one that a server only names as written too, so here the
/// transport turns the first answer into the second (`terse`).
#[test]
fn an_unanswered_request_for_a_row_is_repeated_on_the_next_connection_only() {
    let mut setup = Setup::new(&nested(), 1, false);
    // She reads the page again, though the store has not asked for it since.
    let back = cells(&[("handle", text("ann"))]);
    let joined = setup
        .server
        .update("members", id(MEMBER, 1), back, Default::default());
    block_on(joined).unwrap();
    setup.settle();
    assert_eq!(Setup::titles(&setup.store), ["first"]);
    setup.asked.deaf.set(true);
    setup.asked.terse.set(true);
    let tx = setup.delete(0);
    setup.settle();
    assert_eq!(setup.accepted(0, tx), None);
    assert_eq!(setup.asked.rows.get(), 1);
    setup.rename(0, "later");
    setup.settle();
    assert_eq!(Setup::titles(&setup.server), ["later"]);
    assert_eq!(setup.asked.rows.get(), 1);
    setup.asked.deaf.set(false);
    setup.asked.terse.set(false);
    setup.disconnect();
    setup.connect();
    setup.settle();
    assert_eq!(setup.accepted(0, tx), Some(true));
    assert_eq!(Setup::titles(&setup.tabs[0].0), ["later"]);
    setup.goes_on();
}

/// A refusal takes nothing away: the writer shows the row as before.
#[test]
fn a_refused_delete_of_a_row_the_store_let_go_settles() {
    for (query, reader) in reads() {
        let setup = Setup::new(&query, reader, true);
        let before = Setup::titles(&setup.tabs[0].0);
        let tx = setup.delete(0);
        setup.settle();
        assert_eq!(setup.accepted(0, tx), Some(false));
        assert_eq!(Setup::titles(&setup.server), ["first", "first"]);
        assert_eq!(Setup::titles(&setup.tabs[0].0), before);
        setup.goes_on();
    }
}
