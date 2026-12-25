//! How the server answers a delete of a row its writer may no longer read.
//! The writer's store, or the one it writes through, may have dropped the row
//! by then, so the answer evicts it and names no version of it as written.

use crate::common;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use common::{
    allow_all_policies, compile_schema, exists, outer_eq, read_and_allow_all_writes, session_eq,
};
use jazz::db::*;
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, provider_claim_key};
use jazz::records::Value;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};
use jazz::tx::DurabilityTier;

const MEMBER: u8 = 100;
/// The note everyone on the team keeps.
const KEPT: u8 = 9;

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn text(text: &str) -> Value {
    Value::String(text.into())
}

fn cells(cells: &[(&str, &str)]) -> BTreeMap<String, Value> {
    let owned = |(name, cell): &(&str, &str)| ((*name).to_owned(), text(cell));
    cells.iter().map(owned).collect()
}

fn ann() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn claims() -> BTreeMap<String, Value> {
    BTreeMap::from([(provider_claim_key("handle"), text("ann"))])
}

/// A team's members read its `notes`; anyone writes them.
fn open(node: u8, author: AuthorSubject) -> Db {
    let member = exists(
        "members",
        vec![
            outer_eq("team", "team"),
            session_eq("handle", &["claims", "handle"]),
        ],
    );
    let members = TableSchemaBuilder::new("members")
        .column("handle", ColumnType::Text)
        .column("team", ColumnType::Text)
        .policies(allow_all_policies());
    let notes = TableSchemaBuilder::new("notes")
        .column("title", ColumnType::Text)
        .column("team", ColumnType::Text)
        .policies(read_and_allow_all_writes(member));
    let schema = compile_schema(&SchemaBuilder::new().table(members).table(notes).build());
    let node = NodeUuid::from_bytes([node; 16]);
    block_on(Db::open(DbConfig::new(schema, DbIdentity { node, author }))).unwrap()
}

/// What the server sent, each message as it prints.
type Sent = Rc<RefCell<Vec<String>>>;

struct Recorded(Box<dyn Transport>, Sent);

impl Transport for Recorded {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.1.borrow_mut().push(format!("{message:?}"));
        self.0.send(message)
    }
    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.0.try_recv()
    }
}

struct Setup {
    server: Db,
    /// The store the clients write through, if any.
    store: Option<Db>,
    clients: Vec<Db>,
    links: RefCell<Vec<Upstream>>,
    sent: Sent,
}

impl Setup {
    /// Ann, a member of `red`, with two clients: through one store of hers,
    /// or each linked to the server.
    fn new(through_store: bool) -> Self {
        let server = open(0xee, AuthorSubject::SYSTEM);
        block_on(server.set_authority()).unwrap();
        let store = through_store.then(|| open(1, ann()));
        let clients = vec![open(10, ann()), open(11, ann())];
        let setup = Self {
            server,
            store,
            clients,
            links: RefCell::default(),
            sent: Sent::default(),
        };
        setup.insert(
            &setup.server,
            "members",
            MEMBER,
            &[("handle", "ann"), ("team", "red")],
        );
        if let Some(store) = &setup.store {
            block_on(store.become_replica());
            setup.link(store, &setup.server);
        }
        for client in &setup.clients {
            if setup.store.is_some() {
                block_on(client.set_non_durable_client());
            }
            setup.link(client, setup.store.as_ref().unwrap_or(&setup.server));
        }
        setup.settle();
        setup
    }

    fn link(&self, below: &Db, above: &Db) {
        let (up, down) = duplex();
        let link = block_on(below.connect_upstream(up));
        let down: Box<dyn Transport> = if std::ptr::eq(above, &self.server) {
            Box::new(Recorded(down, self.sent.clone()))
        } else {
            down
        };
        block_on(above.set_identity_claims(ann(), claims()));
        block_on(above.accept_subscriber_with_claims(down, ann(), Some(claims()))).unwrap();
        self.links.borrow_mut().push(link);
    }

    fn insert(&self, db: &Db, table: &str, n: u8, of: &[(&str, &str)]) -> u64 {
        let options = InsertOptions {
            row_id: Some(row(n)),
            ..Default::default()
        };
        block_on(db.insert(table, cells(of), options))
            .unwrap()
            .mergeable_tx_id()
    }

    /// Whether Ann is a member of `red`.
    fn joined(&self, joined: bool) {
        let handle = cells(&[("handle", if joined { "ann" } else { "nobody" })]);
        block_on(
            self.server
                .update("members", row(MEMBER), handle, Default::default()),
        )
        .unwrap();
        self.settle();
    }

    fn try_settle(&self) -> Result<(), Error> {
        for _ in 0..10 {
            for db in self.clients.iter().chain(&self.store).chain([&self.server]) {
                block_on(db.tick())?;
            }
        }
        Ok(())
    }

    fn settle(&self) {
        self.try_settle().unwrap();
    }

    /// One read of all notes by client `n`, answered by the server.
    fn read(&self, n: usize) -> Vec<String> {
        let query = postcard::to_allocvec(&Query::from("notes")).unwrap();
        let opts = ReadOpts::for_read_tier(ReadTier::Remote);
        let read = self.clients[n].all_serialized_query(&query, opts, None, None, None);
        let mut read = pin!(read);
        for _ in 0..20 {
            if let Poll::Ready(answer) = read.as_mut().poll(&mut Context::from_waker(Waker::noop()))
            {
                answer.unwrap();
                self.settle();
                return titles(&self.clients[n]);
            }
            self.settle();
        }
        panic!("no answer");
    }

    /// Whether client `n`'s commit `tx` was accepted; `None` while it waits.
    fn accepted(&self, n: usize, tx: u64) -> Option<bool> {
        let mut wait = pin!(self.clients[n].wait_for_transaction(tx, DurabilityTier::Global));
        match wait.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(verdict) => Some(verdict.is_ok()),
            Poll::Pending => None,
        }
    }

    fn delete(&self, n: usize, note: u8) -> u64 {
        block_on(self.clients[n].delete("notes", row(note), Default::default()))
            .unwrap()
            .mergeable_tx_id()
    }

    fn rename(&self, n: usize, note: u8, title: &str) -> Result<u64, Error> {
        let title = cells(&[("title", title)]);
        Ok(
            block_on(self.clients[n].update("notes", row(note), title, Default::default()))?
                .mergeable_tx_id(),
        )
    }

    /// Both clients read `notes` and Ann leaves; one reads again, so her
    /// store drops the notes the other client still holds.
    fn lost(&self, notes: &[u8]) {
        self.insert(
            &self.server,
            "members",
            MEMBER + 1,
            &[("handle", "ann"), ("team", "blue")],
        );
        self.insert(
            &self.server,
            "notes",
            KEPT,
            &[("title", "kept"), ("team", "blue")],
        );
        for &note in notes {
            self.insert(
                &self.server,
                "notes",
                note,
                &[("title", "lost"), ("team", "red")],
            );
        }
        self.settle();
        self.read(0);
        assert_eq!(self.read(1).len(), notes.len() + 1);
        self.joined(false);
        self.read(0);
        if let Some(store) = &self.store {
            assert_eq!(titles(store), ["kept"], "the store dropped them");
        }
        assert_eq!(titles(&self.clients[1]).len(), notes.len() + 1);
        self.sent.borrow_mut().clear();
    }

    /// An edit made after everything else still gets through.
    fn later_edits_arrive(&self) {
        let edit = self.rename(1, KEPT, "later").unwrap();
        self.settle();
        assert_eq!(self.accepted(1, edit), Some(true));
        assert!(titles(&self.server).contains(&"later".to_owned()));
    }
}

fn titles(db: &Db) -> Vec<String> {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    let read = ReadOpts::for_read_tier(ReadTier::LocalOnly);
    let title = |row: &CurrentRow| match row.cell("title") {
        Some(Value::String(title)) => title,
        other => panic!("{other:?}"),
    };
    let mut titles: Vec<_> = block_on(db.all(&query, read))
        .unwrap()
        .iter()
        .map(title)
        .collect();
    titles.sort();
    titles
}

/// A delete of a row the store below no longer holds is accepted, and what
/// follows it gets through.
#[test]
fn a_delete_of_a_lost_row_settles_through_a_store_without_it() {
    let setup = Setup::new(true);
    setup.lost(&[1]);
    let delete = setup.delete(1, 1);
    setup.settle();
    assert_eq!(setup.accepted(1, delete), Some(true));
    let sent = setup.sent.borrow().join("\n");
    assert!(
        sent.contains("AccessLost") && sent.contains("as_written: []"),
        "{sent}"
    );
    assert!(!sent.contains("Image"), "no row travels: {sent}");
    assert_eq!(titles(&setup.server), ["kept"]);
    setup.later_edits_arrive();
    assert_eq!(setup.read(1), ["later"], "a new read shows it no more");
}

/// Ann made the row herself, while she could read it.
#[test]
fn a_delete_of_a_lost_row_its_writer_made_settles() {
    let setup = Setup::new(true);
    setup.insert(
        &setup.server,
        "notes",
        KEPT,
        &[("title", "kept"), ("team", "red")],
    );
    setup.insert(
        &setup.clients[1],
        "notes",
        1,
        &[("title", "own"), ("team", "red")],
    );
    setup.insert(
        &setup.server,
        "members",
        MEMBER + 1,
        &[("handle", "ann"), ("team", "blue")],
    );
    let blue = cells(&[("team", "blue")]);
    block_on(
        setup
            .server
            .update("notes", row(KEPT), blue, Default::default()),
    )
    .unwrap();
    setup.settle();
    setup.read(0);
    assert_eq!(setup.read(1), ["kept", "own"]);
    setup.joined(false);
    setup.read(0);
    assert_eq!(titles(setup.store.as_ref().unwrap()), ["kept"]);
    let delete = setup.delete(1, 1);
    setup.settle();
    assert_eq!(setup.accepted(1, delete), Some(true));
    setup.later_edits_arrive();
}

/// Several at once, one with another write in its transaction, and one the
/// writer restores before the server answers.
#[test]
fn several_deletes_of_lost_rows_settle_with_what_goes_along() {
    let setup = Setup::new(true);
    setup.lost(&[1, 2, 3, 4]);
    let client = &setup.clients[1];
    let mut sent = vec![setup.delete(1, 1), setup.delete(1, 2)];
    let tx = block_on(client.mergeable_tx()).unwrap();
    block_on(tx.delete("notes", row(3), Default::default())).unwrap();
    let with = cells(&[("title", "with a delete")]);
    block_on(tx.update("notes", row(KEPT), with, Default::default())).unwrap();
    sent.push(block_on(tx.commit()).unwrap().0);
    sent.push(setup.delete(1, 4));
    let restored = block_on(client.restore("notes", row(4), None, Default::default()));
    setup.settle();
    for tx in sent {
        assert_eq!(setup.accepted(1, tx), Some(true));
    }
    if let Ok(restored) = restored {
        assert!(
            setup.accepted(1, restored.mergeable_tx_id()).is_some(),
            "decided"
        );
    }
    assert!(titles(&setup.server).contains(&"with a delete".to_owned()));
    setup.later_edits_arrive();
}

/// The client may show its own old copy again. Whatever is done with it is
/// decided, and nothing else waits for it.
#[test]
fn what_follows_a_delete_of_a_lost_row_is_decided() {
    for next in ["delete", "edit", "restore"] {
        let setup = Setup::new(true);
        setup.lost(&[1]);
        setup.delete(1, 1);
        setup.settle();
        let client = &setup.clients[1];
        let made = match next {
            "delete" => block_on(client.delete("notes", row(1), Default::default()))
                .map(|made| made.mergeable_tx_id()),
            "edit" => setup.rename(1, 1, "again"),
            _ => block_on(client.restore("notes", row(1), None, Default::default()))
                .map(|made| made.mergeable_tx_id()),
        };
        setup.settle();
        if let Ok(tx) = made {
            assert!(setup.accepted(1, tx).is_some(), "{next} is decided");
        }
        setup.later_edits_arrive();
    }
}

/// A writer who may read the row gets it named as written, and can restore it.
#[test]
fn a_delete_of_a_readable_row_is_answered_as_written() {
    for through_store in [true, false] {
        let setup = Setup::new(through_store);
        setup.insert(
            &setup.server,
            "notes",
            1,
            &[("title", "mine"), ("team", "red")],
        );
        setup.settle();
        setup.read(1);
        setup.sent.borrow_mut().clear();
        let delete = setup.delete(1, 1);
        setup.settle();
        assert_eq!(setup.accepted(1, delete), Some(true));
        let sent = setup.sent.borrow().join("\n");
        assert!(
            sent.contains("AsWritten") && !sent.contains("AccessLost"),
            "{sent}"
        );
        let restore = block_on(setup.clients[1].restore("notes", row(1), None, Default::default()));
        let restore = restore.unwrap().mergeable_tx_id();
        setup.settle();
        assert_eq!(setup.accepted(1, restore), Some(true));
        assert_eq!(titles(&setup.server), ["mine"]);
    }
}

/// A row Ann made for others and never could read. Whoever reads in between,
/// and so lets the store let go of it, her delete settles.
#[test]
fn a_delete_of_a_row_its_writer_never_could_read_settles() {
    for read in [None, Some(0), Some(1)] {
        for through_store in [true, false] {
            let setup = Setup::new(through_store);
            let blue = [("handle", "ann"), ("team", "blue")];
            setup.insert(&setup.server, "members", MEMBER + 1, &blue);
            let kept = [("title", "kept"), ("team", "blue")];
            setup.insert(&setup.server, "notes", KEPT, &kept);
            setup.settle();
            setup.read(1);
            let others = [("title", "for others"), ("team", "green")];
            let insert = setup.insert(&setup.clients[1], "notes", 1, &others);
            setup.settle();
            assert_eq!(setup.accepted(1, insert), Some(true));
            if let Some(reader) = read {
                setup.read(reader);
            }
            let delete = setup.delete(1, 1);
            setup.settle();
            assert_eq!(setup.accepted(1, delete), Some(true));
            assert_eq!(titles(&setup.server), ["kept"]);
            setup.later_edits_arrive();
        }
    }
}

/// Made, deleted and restored before the server answers, it stays with her as
/// the server has it.
#[test]
fn a_row_its_writer_never_could_read_stays_when_made_and_deleted_at_once() {
    for through_store in [true, false] {
        let setup = Setup::new(through_store);
        let others = [("title", "for others"), ("team", "green")];
        setup.insert(&setup.clients[1], "notes", 1, &others);
        setup.delete(1, 1);
        let client = &setup.clients[1];
        block_on(client.restore("notes", row(1), None, Default::default())).unwrap();
        setup.settle();
        assert_eq!(titles(&setup.server), ["for others"]);
        assert_eq!(titles(&setup.clients[1]), ["for others"]);
    }
}

/// A delete of an id Ann was never told of tells her no more of a hidden row
/// than of a deleted one, and nothing of what either holds.
#[test]
fn a_delete_of_an_unknown_id_tells_nothing_of_the_row() {
    for kind in ["hidden", "deleted", "none"] {
        let setup = Setup::new(false);
        if kind != "none" {
            let secret = [("title", "secret"), ("team", "green")];
            setup.insert(&setup.server, "notes", 1, &secret);
        }
        if kind == "deleted" {
            block_on(setup.server.delete("notes", row(1), Default::default())).unwrap();
        }
        setup.settle();
        setup.sent.borrow_mut().clear();
        let delete = setup.delete(1, 1);
        setup.settle();
        assert_eq!(setup.accepted(1, delete), Some(kind != "none"), "{kind}");
        let sent = setup.sent.borrow().join("\n");
        assert!(
            !sent.contains("Image") && !sent.contains("AsWritten"),
            "{kind}: {sent}"
        );
    }
}

/// A client linked to the server itself drops its copy too: the server cannot
/// tell its link from a store's. It can restore the row before the answer.
#[test]
fn a_client_drops_a_lost_row_it_deleted() {
    for restored in [false, true] {
        let setup = Setup::new(false);
        setup.insert(
            &setup.server,
            "notes",
            1,
            &[("title", "lost"), ("team", "red")],
        );
        setup.settle();
        assert_eq!(setup.read(1), ["lost"]);
        setup.joined(false);
        let delete = setup.delete(1, 1);
        let restore = restored
            .then(|| block_on(setup.clients[1].restore("notes", row(1), None, Default::default())));
        setup.settle();
        assert_eq!(setup.accepted(1, delete), Some(true));
        if let Some(restore) = restore {
            let restore = restore.unwrap().mergeable_tx_id();
            assert_eq!(setup.accepted(1, restore), Some(true));
            assert_eq!(titles(&setup.server), ["lost"]);
        } else {
            assert_eq!(titles(&setup.server), [""; 0]);
        }
        assert_eq!(titles(&setup.clients[1]), [""; 0]);
    }
}

/// Bob, who still reads the row Ann lost and deleted, restores it.
#[test]
fn a_reader_restores_a_row_deleted_by_one_who_lost_it() {
    let setup = Setup::new(true);
    let red = [("handle", "bob"), ("team", "red")];
    setup.insert(&setup.server, "members", MEMBER + 2, &red);
    let bob = AuthorSubject::for_test_bytes([0xb0; 16]);
    let his = open(20, bob);
    let (up, down) = duplex();
    let _link = block_on(his.connect_upstream(up));
    let claims = BTreeMap::from([(provider_claim_key("handle"), text("bob"))]);
    block_on(setup.server.set_identity_claims(bob, claims.clone()));
    block_on(
        setup
            .server
            .accept_subscriber_with_claims(down, bob, Some(claims)),
    )
    .unwrap();
    let query = his.prepare_query(&Query::from("notes")).unwrap();
    let _list = block_on(his.subscribe(&query, ReadOpts::default())).unwrap();
    let settle = || {
        for _ in 0..4 {
            setup.settle();
            block_on(his.tick()).unwrap();
        }
    };
    settle();
    setup.lost(&[1]);
    settle();
    assert_eq!(titles(&his), ["lost"]);
    setup.delete(1, 1);
    settle();
    assert_eq!(titles(&his), [""; 0]);
    block_on(his.restore("notes", row(1), None, Default::default())).unwrap();
    settle();
    assert_eq!(titles(&his), ["lost"]);
    assert_eq!(titles(&setup.server), ["kept", "lost"]);
}
