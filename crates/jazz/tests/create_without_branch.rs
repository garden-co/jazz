//! A create that names no branch is of the default branch: it is found there,
//! by whoever the rules let read it, and its writer hears that it landed
//! (INV-BVIEW-19).

use crate::common;

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;

use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};
use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, ExactWriteTarget, FileOptions, InsertOptions, Outcome,
    ReadOpts, SyncMessage, Transport, UpdateOptions, UpsertOptions, WriteIdentity, WriteTarget,
    block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    CmpOp, ColumnType, PolicyExpr, PolicyValue, SchemaBuilder, TablePolicies, TableSchemaBuilder,
};
use jazz::wire::TransportError;

fn text(t: &str) -> jazz::tools::Value {
    jazz::tools::Value::Text(t.into())
}

fn schema(policies: TablePolicies) -> JazzSchema {
    let table = TableSchemaBuilder::new("docs")
        .column("title", ColumnType::Text)
        .column_with_default("branch", ColumnType::Text, text("main"))
        .branch_by("branch")
        .policies(policies);
    compile_schema(&SchemaBuilder::new().table(table).build())
}

/// Rules that let a session read and write only the branches `op` says of
/// `main`.
fn only(op: CmpOp) -> TablePolicies {
    let rule = || PolicyExpr::Cmp {
        column: "branch".into(),
        op: op.clone(),
        value: PolicyValue::Literal(text("main")),
    };
    TablePolicies::new()
        .with_select(rule())
        .with_insert(rule())
        .with_update(Some(rule()), rule())
        .with_delete(rule())
}

fn open(author: AuthorSubject, policies: TablePolicies) -> Db {
    thread_local!(static NODE: Cell<u8> = const { Cell::new(0) });
    let node = NODE.with(|n| {
        n.set(n.get() + 1);
        NodeUuid::from_bytes([n.get(); 16])
    });
    let config = DbConfig::new(schema(policies), DbIdentity { node, author });
    block_on(Db::open(config)).unwrap()
}

fn server(policies: TablePolicies) -> Db {
    let server = open(AuthorSubject::SYSTEM, policies);
    block_on(server.set_authority()).unwrap();
    server
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}
fn row(id: u8) -> RowUuid {
    RowUuid::from_bytes([id; 16])
}
fn on(branch: &str) -> BranchSelector {
    BranchSelector::new([("branch", Value::String(branch.into()))])
}
fn title(text: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("title".into(), Value::String(text.into()))])
}

/// The titles `author` reads on `branch`, over `main` if `over_main`.
fn titles(db: &Db, author: AuthorSubject, branch: Option<&str>, over_main: bool) -> Vec<String> {
    let query = db.prepare_query(&Query::from("docs")).unwrap();
    let mut opts = ReadOpts::default();
    if let Some(branch) = branch {
        let base = over_main.then(|| BranchViewBase::current(on("main")));
        opts = opts.branch_view(on(branch), base);
    }
    let rows = block_on(db.all_for_identity(&query, opts, author)).unwrap();
    let mut titles: Vec<_> = (rows.iter())
        .map(|row| match row.cell("title") {
            Some(Value::String(title)) => title.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    titles.sort();
    titles
}

/// Make rows 1 (an insert) and 2 (an upsert) without naming a branch.
fn create(db: &Db, identity: &WriteIdentity) -> Result<(), jazz::db::Error> {
    let insert = InsertOptions {
        row_id: Some(row(1)),
        identity: identity.clone(),
        ..Default::default()
    };
    let upsert = UpsertOptions {
        identity: identity.clone(),
        ..Default::default()
    };
    block_on(db.insert("docs", title("insert"), insert))?;
    block_on(db.upsert("docs", row(2), title("upsert"), upsert)).map(drop)
}

/// What the server's fates said of a client's commits.
type Echoes = Rc<RefCell<Vec<usize>>>;

/// A link that counts the rows each acceptance names instead of shipping.
struct Tap(Box<dyn Transport>, Echoes);
impl Transport for Tap {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.0.send(message)
    }
    fn try_recv(&mut self) -> Option<SyncMessage> {
        let message = self.0.try_recv();
        if let Some(SyncMessage::Fate {
            outcome: Outcome::Accepted { as_written, .. },
            ..
        }) = &message
        {
            self.1.borrow_mut().push(as_written.len());
        }
        message
    }
}

struct Client {
    db: Db,
    echoes: Echoes,
}

impl Client {
    fn of(server: &Db) -> Self {
        let db = open(alice(), allow_all_policies());
        db.track_upstream_rejections();
        let echoes = Echoes::default();
        let (up, down) = duplex();
        block_on(db.connect_upstream(Box::new(Tap(up, echoes.clone()))));
        block_on(server.accept_subscriber(down, alice())).unwrap();
        Self { db, echoes }
    }

    fn sync(&self, server: &Db) {
        for _ in 0..5 {
            block_on(self.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        block_on(self.db.tick()).unwrap();
        assert_eq!(self.db.take_upstream_rejections().len(), 0);
    }
}

/// Made by the server's own backend, a thin client or one that syncs, the
/// rows are on `main`, under a draft over it, and editable there.
#[test]
fn a_create_without_a_branch_is_of_the_default_one() {
    for maker in ["backend", "thin", "synced"] {
        let server = server(allow_all_policies());
        let client = Client::of(&server);
        match maker {
            "backend" => create(&server, &WriteIdentity::default()).unwrap(),
            "thin" => create(&server, &WriteIdentity::session(alice(), BTreeMap::new())).unwrap(),
            _ => create(&client.db, &WriteIdentity::default()).unwrap(),
        }
        if maker == "synced" {
            let own = titles(&client.db, alice(), Some("main"), false);
            assert_eq!(own, ["insert", "upsert"], "its writer finds them at once");
        }
        client.sync(&server);
        let both = ["insert", "upsert"];
        assert_eq!(titles(&server, alice(), None, false), both, "{maker}");
        assert_eq!(
            titles(&server, alice(), Some("main"), false),
            both,
            "{maker}"
        );
        assert_eq!(
            titles(&server, alice(), Some("draft"), true),
            both,
            "{maker}"
        );
        assert!(titles(&server, alice(), Some("draft"), false).is_empty());
        let update = UpdateOptions {
            target: WriteTarget::BranchView {
                head: on("main"),
                base: None,
            },
            identity: WriteIdentity::session(alice(), BTreeMap::new()),
            ..Default::default()
        };
        block_on(server.update("docs", row(1), title("edited"), update)).unwrap();
        let edited = ["edited", "upsert"];
        assert_eq!(
            titles(&server, alice(), Some("main"), false),
            edited,
            "{maker}"
        );
        let again = InsertOptions {
            row_id: Some(row(1)),
            target: ExactWriteTarget::Branch(on("main")),
            ..Default::default()
        };
        block_on(server.insert("docs", title("twice"), again)).unwrap_err();
    }
}

/// The rules for `main` decide who may make such a row and who may read it.
#[test]
fn the_rules_of_the_default_branch_apply() {
    for (op, allowed) in [(CmpOp::Eq, true), (CmpOp::Ne, false)] {
        for synced in [false, true] {
            let server = server(only(op.clone()));
            let made = if synced {
                let client = Client::of(&server);
                create(&client.db, &WriteIdentity::default()).unwrap();
                for _ in 0..5 {
                    block_on(client.db.tick()).unwrap();
                    block_on(server.tick()).unwrap();
                }
                client.db.take_upstream_rejections().is_empty()
            } else {
                create(&server, &WriteIdentity::session(alice(), BTreeMap::new())).is_ok()
            };
            assert_eq!(made, allowed, "{op:?} synced={synced}");
        }
        let server = server(only(op.clone()));
        create(&server, &WriteIdentity::default()).unwrap();
        for branch in [None, Some("main")] {
            let seen = titles(&server, alice(), branch, false);
            assert_eq!(!seen.is_empty(), allowed, "{op:?} {branch:?}: {seen:?}");
        }
    }
}

/// Later writes that name no branch reach the row, however many wait.
#[test]
fn writes_queued_behind_the_create_land() {
    for in_one in [false, true] {
        let server = server(allow_all_policies());
        let client = Client::of(&server);
        let update = |t| (title(t), UpdateOptions::default());
        if in_one {
            let tx = block_on(client.db.mergeable_tx()).unwrap();
            let insert = InsertOptions {
                row_id: Some(row(1)),
                ..Default::default()
            };
            block_on(tx.insert("docs", title("first"), insert)).unwrap();
            let (cells, opts) = update("second");
            block_on(tx.update("docs", row(1), cells, opts)).unwrap();
            block_on(tx.commit()).unwrap();
        } else {
            create(&client.db, &WriteIdentity::default()).unwrap();
            let (cells, opts) = update("second");
            block_on(client.db.update("docs", row(1), cells, opts)).unwrap();
            block_on(client.db.delete("docs", row(2), DeleteOptions::default())).unwrap();
        }
        client.sync(&server);
        for db in [&server, &client.db] {
            assert_eq!(
                titles(db, alice(), Some("main"), false),
                ["second"],
                "{in_one}"
            );
        }
    }
}

/// A client from before this rule holds the row under another key, so its
/// server ships the row rather than name it as the client wrote it. A write
/// that names its branch is still only named.
#[test]
fn a_row_made_without_a_branch_ships_whole() {
    let server = server(allow_all_policies());
    let client = Client::of(&server);
    create(&client.db, &WriteIdentity::default()).unwrap();
    client.sync(&server);
    assert_eq!(*client.echoes.borrow(), [0, 0]);
    let named = InsertOptions {
        row_id: Some(row(3)),
        target: ExactWriteTarget::Branch(on("main")),
        ..Default::default()
    };
    block_on(client.db.insert("docs", title("named"), named)).unwrap();
    client.sync(&server);
    assert_eq!(*client.echoes.borrow(), [0, 0, 1]);
}

/// A row that an earlier version stored without its branch's default is still
/// the row of its id: a create doesn't make a second one beside it, and the
/// writes that name no branch find it.
#[test]
fn a_row_stored_without_its_default_is_not_made_twice() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    let open = || {
        let node = NodeUuid::from_bytes([0xb1; 16]);
        let author = AuthorSubject::SYSTEM;
        let config = DbConfig::new(schema(allow_all_policies()), DbIdentity { node, author });
        let db = block_on(Db::open_at(config, &path, FileOptions::default())).unwrap();
        block_on(db.set_authority()).unwrap();
        db
    };
    let create = |db: &Db, id: u8, identity: &WriteIdentity| {
        let options = InsertOptions {
            row_id: Some(row(id)),
            identity: identity.clone(),
            ..Default::default()
        };
        block_on(db.insert("docs", title("again"), options)).map(drop)
    };
    let writers = [
        WriteIdentity::default(),
        WriteIdentity::Session(alice(), Default::default()),
    ];
    let db = open();
    for id in [1, 2] {
        create(&db, id, &writers[0]).unwrap();
    }
    drop(db);
    // Its key as it was stored: the column's name, and no value.
    let mut key = 6u32.to_be_bytes().to_vec();
    key.extend(b"branch");
    key.extend(2u32.to_be_bytes());
    key.extend([1, 0xff]);
    let raw = rusqlite::Connection::open(&path).unwrap();
    let moved = raw.execute("UPDATE docs SET _branch = ?1", [&key]).unwrap();
    assert_eq!(moved, 2);
    drop(raw);

    let db = open();
    let refused = |id: u8, reason: &str| {
        for writer in &writers {
            let error = create(&db, id, writer).unwrap_err().to_string();
            assert!(error.contains(reason), "{error}");
        }
    };
    refused(1, "already exists");
    let edit = UpdateOptions::default();
    block_on(db.update("docs", row(1), title("edited"), edit)).unwrap();
    assert_eq!(titles(&db, alice(), None, false), ["again", "edited"]);
    block_on(db.delete("docs", row(2), DeleteOptions::default())).unwrap();
    refused(2, "already deleted");
    assert_eq!(titles(&db, alice(), None, false), ["edited"]);
}
