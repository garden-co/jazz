//! A one-time read repeated after a row that decides access changed answers
//! as a new replica's read does. With no such change, it ships the rows
//! written since and no others.

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::{
    Db, DbConfig, DbIdentity, InsertOptions, ReadOpts, ReadTier, SerializedReadResult, SyncMessage,
    Transport, TransportError, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, Operation, PolicyExpr, SchemaBuilder, TableSchemaBuilder};

use common::{
    allow_all_policies, compile_schema, exists, outer_eq, read_and_allow_all_writes, session_eq,
};

type Queue = Rc<std::cell::RefCell<VecDeque<SyncMessage>>>;

struct Pipe {
    out: Queue,
    inbound: Queue,
    /// How many row versions went out.
    shipped: Rc<Cell<usize>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if let SyncMessage::Rows { images, .. } = &message {
            self.shipped.set(self.shipped.get() + images.len());
        }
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

fn id(kind: u8, n: u8) -> RowUuid {
    let mut bytes = [kind; 16];
    bytes[15] = n;
    RowUuid::from_bytes(bytes)
}

/// `pages` are read by their `folder`, `folders` by a `members` row.
fn schema() -> JazzSchema {
    let member = exists(
        "members",
        vec![
            outer_eq("folder", "id"),
            session_eq("who", &["identity", "subject"]),
        ],
    );
    let inherited = PolicyExpr::Inherits {
        operation: Operation::Select,
        via_column: "folder".into(),
        max_depth: None,
    };
    let table = |name: &str, column: &str| {
        let table = TableSchemaBuilder::new(name).column(column, ColumnType::Text);
        match name {
            "folders" => table,
            _ => table.fk_column("folder", "folders"),
        }
    };
    let schema = SchemaBuilder::new()
        .table(table("folders", "name").policies(read_and_allow_all_writes(member)))
        .table(table("members", "who").policies(allow_all_policies()))
        .table(table("pages", "title").policies(read_and_allow_all_writes(inherited)));
    compile_schema(&schema.build())
}

fn open(node: u8, author: AuthorSubject) -> Db {
    let node = NodeUuid::from_bytes([node; 16]);
    let config = DbConfig::new(schema(), DbIdentity { node, author });
    block_on(Db::open(config)).unwrap()
}

fn put(server: &Db, table: &str, row: RowUuid, (column, cell): (&str, &str), folder: Option<u8>) {
    let mut cells = BTreeMap::from([(column.to_owned(), text(cell))]);
    cells.extend(folder.map(|n| ("folder".to_owned(), Value::Uuid(id(1, n).0))));
    let options = InsertOptions {
        row_id: Some(row),
        ..Default::default()
    };
    block_on(server.insert(table, cells, options)).unwrap();
}

struct Reader<'s> {
    server: &'s Db,
    db: Db,
    shipped: Rc<Cell<usize>>,
    _upstream: jazz::db::Upstream,
}

impl<'s> Reader<'s> {
    fn new(server: &'s Db, node: u8) -> Self {
        let (up, down, shipped) = (Queue::default(), Queue::default(), Rc::default());
        let db = open(node, alice());
        let _upstream = block_on(db.connect_upstream(Box::new(Pipe {
            out: up.clone(),
            inbound: down.clone(),
            shipped: Rc::default(),
        })));
        let side = Pipe {
            out: down,
            inbound: up,
            shipped: Rc::clone(&shipped),
        };
        let claims = Some(BTreeMap::new());
        block_on(server.accept_subscriber_with_claims(Box::new(side), alice(), claims));
        Self {
            server,
            db,
            shipped,
            _upstream,
        }
    }

    /// Every page and its title, read once, and how many rows that shipped.
    fn pages(&self) -> (Vec<String>, usize) {
        let query = postcard::to_allocvec(&Query::from("pages")).unwrap();
        let opts = ReadOpts::for_read_tier(ReadTier::Remote);
        self.shipped.set(0);
        let mut read = pin!(self.db.all_serialized_query(&query, opts, None, None, None));
        for _ in 0..60 {
            if let Poll::Ready(rows) = read.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
                let SerializedReadResult::Rows(rows) = rows.unwrap() else {
                    panic!("flat read");
                };
                let page = |row: &jazz::db::CurrentRow| {
                    format!("{:?} {:?}", row.row_uuid(), row.cell("title"))
                };
                let mut pages: Vec<_> = rows.iter().map(page).collect();
                pages.sort();
                return (pages, self.shipped.get());
            }
            block_on(self.db.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
        }
        panic!("one-shot read did not settle");
    }
}

/// Two folders of ten pages; alice is a member of the first.
fn server() -> Db {
    let server = open(0, AuthorSubject::SYSTEM);
    block_on(server.set_authority()).unwrap();
    for folder in 1..=2 {
        put(&server, "folders", id(1, folder), ("name", "f"), None);
        for n in 0..10 {
            let row = id(2, folder * 10 + n);
            put(&server, "pages", row, ("title", "t"), Some(folder));
        }
    }
    let me = alice().principal_parts().1;
    put(&server, "members", id(3, 1), ("who", &me), Some(1));
    server
}

fn edit(server: &Db, page: RowUuid, title: &str) {
    let cells = BTreeMap::from([("title".to_owned(), text(title))]);
    block_on(server.update("pages", page, cells, Default::default())).unwrap();
}

#[test]
fn a_one_time_read_after_an_access_change_reads_as_a_new_replica() {
    let server = server();
    let reader = Reader::new(&server, 1);
    assert_eq!(reader.pages().0.len(), 10);
    let me = alice().principal_parts().1;
    let folder = |n: u8| BTreeMap::from([("folder".to_owned(), Value::Uuid(id(1, n).0))]);
    let changes: [(&str, &dyn Fn()); 4] = [
        ("another folder added", &|| {
            put(&server, "members", id(3, 2), ("who", &me), Some(2));
        }),
        ("a membership moved", &|| {
            block_on(server.update("members", id(3, 1), folder(2), Default::default())).unwrap();
        }),
        ("a membership deleted", &|| {
            block_on(server.delete("members", id(3, 2), Default::default())).unwrap();
        }),
        ("someone else's membership", &|| {
            put(&server, "members", id(3, 3), ("who", "someone"), Some(1));
        }),
    ];
    for ((change, make), node) in changes.into_iter().zip(2..) {
        make();
        edit(&server, id(2, 20), change);
        let new = Reader::new(&server, node).pages().0;
        assert_eq!(reader.pages().0, new, "{change}");
        assert_eq!(reader.pages(), (new, 0), "{change}, again");
    }
}

#[test]
fn a_one_time_read_with_no_access_change_ships_the_changes() {
    let server = server();
    let reader = Reader::new(&server, 1);
    assert_eq!(reader.pages().0.len(), 10);
    assert_eq!(reader.pages().1, 0);
    edit(&server, id(2, 10), "new");
    let (pages, shipped) = reader.pages();
    // The page, and the folder and membership that make it readable.
    assert_eq!((pages.len(), shipped), (10, 3));
    assert_eq!(pages, Reader::new(&server, 2).pages().0);
}
