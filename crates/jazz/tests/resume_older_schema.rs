//! An app on an older version of the schema repeats a read whose rule names
//! a column that version doesn't have. The server works out the read's prior
//! result by the current rule, so it needs that column too.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::{
    Db, DbConfig, DbIdentity, ExactWriteTarget, InsertOptions, ReadOpts, ReadTier,
    SerializedReadResult, SyncMessage, Transport, TransportError, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase, LensOp, MigrationLens, TableLens};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, Schema, SchemaBuilder, TableSchemaBuilder};

use common::{
    allow_all_policies, compile_schema, exists, outer_eq, read_and_allow_all_writes, session_eq,
};

/// What the current version did to the column its rule names.
#[derive(Clone, Copy, PartialEq)]
enum Change {
    Added,
    Renamed,
}

type Queue = Rc<RefCell<VecDeque<SyncMessage>>>;

struct Pipe {
    out: Queue,
    inbound: Queue,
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

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x55; 16])
}

fn text(text: &str) -> Value {
    Value::String(text.into())
}

fn on(branch: &str) -> BranchSelector {
    BranchSelector::new([("branch", text(branch))])
}

fn config(schema: JazzSchema, node: u8, author: AuthorSubject) -> DbConfig {
    let node = NodeUuid::from_bytes([node; 16]);
    DbConfig::new(schema, DbIdentity { node, author })
}

/// A page is readable by those with an `access` row for its `team`.
fn schema(older: bool, change: Change) -> Schema {
    let none = jazz::tools::Value::Text("none".into());
    let table = |name: &str| {
        let table = TableSchemaBuilder::new(name).column("who", ColumnType::Text);
        match (older, change) {
            (true, Change::Added) => table,
            (true, Change::Renamed) => table.column("squad", ColumnType::Text),
            _ => table.column_with_default("team", ColumnType::Text, none.clone()),
        }
    };
    let rule = exists(
        "access",
        vec![
            outer_eq("team", "team"),
            session_eq("who", &["identity", "subject"]),
        ],
    );
    let policies = match older {
        true => allow_all_policies(),
        false => read_and_allow_all_writes(rule),
    };
    let main = jazz::tools::Value::Text("main".into());
    let pages = table("pages")
        .column_with_default("branch", ColumnType::Text, main)
        .branch_by("branch");
    SchemaBuilder::new()
        .table(pages.policies(policies))
        .table(table("access").policies(allow_all_policies()))
        .build()
}

fn pump(server: &Db, client: &Db) {
    for _ in 0..5 {
        block_on(client.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    block_on(client.tick()).unwrap();
}

/// The ids of alice's pages, read once from the server.
fn pages(server: &Db, client: &Db, opts: &ReadOpts) -> Vec<RowUuid> {
    let query = postcard::to_allocvec(&Query::from("pages")).unwrap();
    let mut opts = opts.clone();
    opts.tier = ReadTier::Remote;
    let mut read = pin!(client.all_serialized_query(&query, opts, None, None, None));
    for _ in 0..30 {
        if let Poll::Ready(rows) = read.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            let SerializedReadResult::Rows(rows) = rows.unwrap() else {
                panic!("flat read");
            };
            let mut ids: Vec<_> = rows.iter().map(|row| row.row_uuid()).collect();
            ids.sort();
            return ids;
        }
        pump(server, client);
    }
    panic!("one-shot read did not settle");
}

/// Reads alice's pages, moves her from the red team to the blue one, and
/// reads them again on the same replica and on a new one.
fn repeats_after_an_access_change(change: Change, view: ReadOpts) {
    let versions = [true, false].map(|older| compile_schema(&schema(older, change)));
    let [older, current] = versions;
    let lens = ["pages", "access"].map(|table| TableLens {
        source_table: table.into(),
        target_table: table.into(),
        ops: vec![match change {
            Change::Added => LensOp::AddColumn {
                column: "team".into(),
                default: text("none"),
            },
            Change::Renamed => LensOp::RenameColumn {
                from: "squad".into(),
                to: "team".into(),
            },
        }],
    });
    let lens = MigrationLens::new(older.version_id(), current.version_id(), lens.into()).unwrap();
    let on_server = config(older.clone(), 9, AuthorSubject::SYSTEM);
    let server = block_on(Db::open_history_complete(on_server)).unwrap();
    block_on(server.admit_schema_with_lenses(current.clone(), &[lens])).unwrap();
    let bundle = block_on(server.publish_bundle(&schema(false, change))).unwrap();
    let writer = block_on(server.register_schema_view(current)).unwrap();

    let id = |n| RowUuid::from_bytes([n; 16]);
    let insert = |table: &str, n, who: &str, team: &str| {
        let cells = BTreeMap::from([("who".to_owned(), text(who)), ("team".into(), text(team))]);
        let target = match table {
            "pages" => ExactWriteTarget::Branch(on("main")),
            _ => ExactWriteTarget::Root,
        };
        let options = InsertOptions {
            row_id: Some(id(n)),
            target,
            ..Default::default()
        };
        block_on(writer.insert(table, cells, options)).unwrap();
    };
    insert("pages", 1, "someone", "red");
    insert("pages", 2, "someone", "blue");
    insert("pages", 3, "someone", "green");
    insert("access", 4, &alice().principal_parts().1, "red");

    let open = |node| {
        let client = block_on(Db::open(config(older.clone(), node, alice()))).unwrap();
        let (up, down) = (Queue::default(), Queue::default());
        let ours = Pipe {
            out: up.clone(),
            inbound: down.clone(),
        };
        let theirs = Pipe {
            out: down,
            inbound: up,
        };
        let upstream = block_on(client.connect_upstream(Box::new(ours)));
        server
            .accept_pinned_subscriber(Box::new(theirs), alice(), None, Some(bundle.clone()))
            .unwrap();
        (client, upstream)
    };
    let (client, _upstream) = open(1);
    assert_eq!(pages(&server, &client, &view), [id(1)]);
    let team = BTreeMap::from([("team".to_owned(), text("blue"))]);
    block_on(writer.update("access", id(4), team, Default::default())).unwrap();
    let (new, _upstream) = open(2);
    assert_eq!(pages(&server, &new, &view), [id(2)]);
    assert_eq!(pages(&server, &client, &view), [id(2)]);
}

#[test]
fn an_older_app_repeats_a_read_whose_rule_names_an_added_column() {
    repeats_after_an_access_change(Change::Added, ReadOpts::default());
}

#[test]
fn an_older_app_repeats_a_read_whose_rule_names_a_renamed_column() {
    repeats_after_an_access_change(Change::Renamed, ReadOpts::default());
}

#[test]
fn an_older_app_repeats_a_draft_over_main() {
    let main = BranchViewBase::Current(on("main"));
    let view = ReadOpts::default().branch_view(on("draft"), Some(main));
    repeats_after_an_access_change(Change::Added, view);
}
