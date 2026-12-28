//! Branch writes through a relay that lacks the rows they were built on end
//! on the server as they do through a relay that holds them (jazz#6847).

use crate::common;
use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};
use jazz::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, ExactWriteTarget, InsertOptions, ReadOpts,
    RemoteLinkHint, UpdateOptions, Upstream, WriteTarget, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};
use std::collections::BTreeMap;

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn open(node: u8, author: AuthorSubject) -> Db {
    let todos = TableSchemaBuilder::new("todos")
        .column("branch_id", ColumnType::Uuid)
        .column("title", ColumnType::Text)
        .column("rank", ColumnType::Integer)
        .branch_by("branch_id")
        .policies(allow_all_policies());
    let schema = compile_schema(&SchemaBuilder::new().table(todos).build());
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author,
    };
    let db = block_on(Db::open(DbConfig::new(schema, identity))).unwrap();
    db.track_upstream_rejections();
    db
}

fn connect(client: &Db, server: &Db) -> Upstream {
    let (a, b) = duplex();
    let up = block_on(client.connect_upstream(a));
    block_on(server.accept_subscriber(b, alice())).unwrap();
    up
}

fn pump(dbs: &[&Db]) {
    for _ in 0..14 {
        for db in dbs.iter().chain(dbs.iter().rev()) {
            block_on(db.tick()).unwrap();
        }
    }
}

fn branch(byte: u8) -> BranchSelector {
    BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([byte; 16])))])
}

fn main_branch() -> BranchSelector {
    branch(0xe1)
}

fn draft() -> BranchSelector {
    branch(0xe2)
}

fn over_main() -> WriteTarget {
    WriteTarget::BranchView {
        head: draft(),
        base: Some(BranchViewBase::Current(main_branch())),
    }
}

fn only(on: BranchSelector) -> WriteTarget {
    WriteTarget::BranchView {
        head: on,
        base: None,
    }
}

fn row(byte: u8) -> RowUuid {
    RowUuid::from_bytes([byte; 16])
}

fn put(db: &Db, on: BranchSelector, id: u8, title: &str) {
    let cells = BTreeMap::from([
        ("title".to_owned(), Value::String(title.to_owned())),
        ("rank".to_owned(), Value::I32(1)),
    ]);
    let options = InsertOptions {
        row_id: Some(row(id)),
        target: ExactWriteTarget::Branch(on),
        ..Default::default()
    };
    block_on(db.insert("todos", cells, options)).unwrap();
}

fn rename(db: &Db, target: WriteTarget, id: u8, title: &str) {
    let cells = BTreeMap::from([("title".to_owned(), Value::String(title.to_owned()))]);
    let options = UpdateOptions {
        target,
        ..Default::default()
    };
    block_on(db.update("todos", row(id), cells, options)).unwrap();
}

fn delete(db: &Db, target: WriteTarget, id: u8) {
    let options = DeleteOptions {
        target,
        ..Default::default()
    };
    block_on(db.delete("todos", row(id), options)).unwrap();
}

fn move_to(db: &Db, from: BranchSelector, to: BranchSelector, id: u8) {
    let tx = block_on(db.mergeable_tx()).unwrap();
    block_on(tx.move_between_branches("todos", from, to, row(id))).unwrap();
    block_on(tx.commit()).unwrap();
}

type State = [Vec<String>; 3];
type Write<'a> = &'a dyn Fn(&Db);

/// What `db` shows in main, in the draft alone, and in the draft over main.
fn state(db: &Db) -> State {
    let query = db.prepare_query(&Query::from("todos")).unwrap();
    let base = Some(BranchViewBase::Current(main_branch()));
    [(main_branch(), None), (draft(), None), (draft(), base)].map(|(head, base)| {
        let view = ReadOpts::default().branch_view(head, base);
        let mut rows: Vec<_> = (block_on(db.all(&query, view)).unwrap().iter())
            .map(|r| format!("{:?} {:?}", r.cell("title"), r.cell("rank")))
            .collect();
        rows.sort();
        rows
    })
}

/// How the relay stands when the tab's offline write reaches it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Relay {
    Holds,
    Lacks,
    LacksOffline,
}

/// The server's and the tab's state after the tab's offline `write` went
/// through the relay, and what the tab was refused. Main holds rows 1 and 2,
/// the draft its own row 3 and its own version of row 2.
fn through(relay_is: Relay, write: Write) -> (State, State, Vec<String>) {
    let server = open(0, AuthorSubject::SYSTEM);
    block_on(server.set_authority()).unwrap();
    put(&server, main_branch(), 1, "one");
    put(&server, main_branch(), 2, "two");
    put(&server, draft(), 3, "three");
    rename(&server, over_main(), 2, "two, drafted");

    let watch = |db: &Db| {
        let query = db.prepare_query(&Query::from("todos")).unwrap();
        let base = Some(BranchViewBase::Current(main_branch()));
        [(main_branch(), None), (draft(), base)].map(|(head, base)| {
            let view = ReadOpts::default().branch_view(head, base);
            block_on(db.subscribe(&query, view)).unwrap()
        })
    };
    let tab = open(1, alice());
    let direct = connect(&tab, &server);
    let _tab_reads = watch(&tab);
    pump(&[&tab, &server]);
    assert_eq!(state(&tab), state(&server));
    assert!(tab.detach_connection(&direct));
    write(&tab);

    let relay = open(2, alice());
    let mut up = None;
    let mut held = None;
    if relay_is != Relay::LacksOffline {
        up = Some(connect(&relay, &server));
    } else {
        block_on(relay.set_remote_link_hint(RemoteLinkHint::Failed));
    }
    if relay_is == Relay::Holds {
        held = Some(watch(&relay));
        pump(&[&relay, &server]);
    }
    let _to_relay = connect(&tab, &relay);
    if up.is_none() {
        pump(&[&tab, &relay]);
        up = Some(connect(&relay, &server));
        block_on(relay.set_remote_link_hint(RemoteLinkHint::Live));
    }
    pump(&[&tab, &relay, &server]);
    let told: Vec<_> = (tab.take_upstream_rejections().iter())
        .map(|r| r.error.message.clone())
        .collect();
    assert_eq!(relay.pending_upload_count(), 0, "{relay_is:?}");
    assert_eq!(tab.pending_upload_count(), 0, "{relay_is:?}");
    drop((up, held));
    (state(&server), state(&tab), told)
}

#[test]
fn branch_writes_through_a_relay_without_their_rows() {
    let cases: [(&str, Write); 6] = [
        ("edit in main", &|db| {
            rename(db, only(main_branch()), 1, "new")
        }),
        ("edit in the draft", &|db| {
            rename(db, only(draft()), 3, "new")
        }),
        ("a first edit over main", &|db| {
            rename(db, over_main(), 1, "new")
        }),
        ("a second edit over main", &|db| {
            rename(db, over_main(), 2, "new");
            rename(db, over_main(), 2, "newer");
        }),
        ("delete in the draft over main", &|db| {
            delete(db, over_main(), 1)
        }),
        ("delete in main", &|db| delete(db, only(main_branch()), 1)),
    ];
    for (case, write) in cases {
        let (expected, _, _) = through(Relay::Holds, write);
        for relay in [Relay::Holds, Relay::Lacks, Relay::LacksOffline] {
            let (server, tab, told) = through(relay, write);
            assert_eq!(told, [""; 0], "{case}, {relay:?}");
            assert_eq!(server, expected, "{case}, {relay:?}: server");
            assert_eq!(tab, server, "{case}, {relay:?}: tab");
        }
    }
}

/// Moving a row between branches doesn't sync yet: the refusal is the same
/// without the row, and ends the write.
#[test]
fn a_branch_move_is_refused_with_or_without_its_row() {
    let write = |db: &Db| move_to(db, main_branch(), draft(), 1);
    let expected = through(Relay::Holds, &write);
    assert_eq!(expected.2.len(), 1, "{expected:?}");
    for relay in [Relay::Lacks, Relay::LacksOffline] {
        assert_eq!(through(relay, &write), expected, "{relay:?}");
    }
}
