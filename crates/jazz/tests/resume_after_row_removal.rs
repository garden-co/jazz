//! What a resumed read needs of rows that were erased or truncated (SPEC 4
//! §4.10, §4.11), in any table it depends on. `repeated_window_reads` has
//! the rows a window itself held.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, InsertOptions, ReadOpts, ReadTier, SerializedReadResult, SyncMessage,
    Transport, TransportError, Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{OrderDirection, Query, provider_claim_key};
use jazz::records::Value;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TableSchemaBuilder};

use crate::common::{
    allow_all_policies, compile_schema, exists, outer_eq, read_and_allow_all_writes,
};

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0x55; 16])
}

/// `notes(rank, replaces)`, each readable while no row of `archived(note)`
/// names it and no other note replaces it.
fn open(node: u8, author: AuthorSubject) -> Db {
    let archived = exists("archived", vec![outer_eq("note", "id")]);
    let replaced = exists("notes", vec![outer_eq("replaces", "id")]);
    let shown = PolicyExpr::and(vec![PolicyExpr::not(archived), PolicyExpr::not(replaced)]);
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("notes")
                .column("rank", ColumnType::BigInt)
                .nullable_fk_column("replaces", "notes")
                .policies(read_and_allow_all_writes(shown)),
        )
        .table(
            TableSchemaBuilder::new("archived")
                .fk_column("note", "notes")
                .policies(allow_all_policies()),
        )
        .build();
    block_on(Db::open(DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )))
    .unwrap()
}

fn note(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn rank(value: i64) -> BTreeMap<String, Value> {
    BTreeMap::from([("rank".to_owned(), Value::I64(value))])
}

/// An authority with `notes` notes, ranked 1 to `notes`.
fn authority(notes: u8) -> Db {
    let server = open(0, AuthorSubject::SYSTEM);
    block_on(server.set_authority()).unwrap();
    for n in 1..=notes {
        block_on(server.insert(
            "notes",
            rank(n.into()),
            InsertOptions {
                row_id: Some(note(n)),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    server
}

struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    /// The rows sent through it.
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

    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::current_wire_features()
    }
}

/// Links Alice's replica `db` to the authority.
fn link(server: &Db, db: &Db, shipped: &Rc<Cell<usize>>) -> Upstream {
    let (up, down) = (Rc::default(), Rc::default());
    let link = block_on(db.connect_upstream(Box::new(Pipe {
        out: Rc::clone(&up),
        inbound: Rc::clone(&down),
        shipped: Rc::default(),
    })));
    let session = Box::new(Pipe {
        out: down,
        inbound: up,
        shipped: Rc::clone(shipped),
    });
    // As every app's session, it has claims.
    let claims = BTreeMap::from([(provider_claim_key("team"), Value::I64(1))]);
    block_on(server.accept_subscriber_with_claims(session, alice(), Some(claims))).unwrap();
    link
}

/// Alice's replica, linked to the authority.
struct Client<'a> {
    server: &'a Db,
    db: Db,
    link: Upstream,
    shipped: Rc<Cell<usize>>,
}

impl<'a> Client<'a> {
    fn new(server: &'a Db) -> Self {
        let db = open(1, alice());
        let shipped = Rc::default();
        let link = link(server, &db, &shipped);
        Self {
            server,
            db,
            link,
            shipped,
        }
    }

    fn pump(&self) {
        for _ in 0..6 {
            block_on(self.db.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
        }
        block_on(self.db.tick()).unwrap();
    }

    /// A one-shot remote read.
    fn read(&self, query: &Query) -> Vec<RowUuid> {
        let query = postcard::to_allocvec(query).unwrap();
        let opts = ReadOpts::for_read_tier(ReadTier::Remote);
        let mut read = std::pin::pin!(self.db.all_serialized_query(&query, opts, None, None, None));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..64 {
            if let std::task::Poll::Ready(rows) = read.as_mut().poll(&mut context) {
                let SerializedReadResult::Rows(rows) = rows.unwrap() else {
                    panic!("a read of one table answers rows");
                };
                return rows.iter().map(|row| row.row_uuid()).collect();
            }
            self.pump();
        }
        panic!("the read did not complete");
    }

    /// What a live query shows that was open, then offline while `change`
    /// ran.
    fn live_across(&mut self, query: &Query, change: impl FnOnce()) -> Vec<RowUuid> {
        let prepared = self.db.prepare_query(query).unwrap();
        let opts = ReadOpts::for_read_tier;
        let _live = block_on(self.db.subscribe(&prepared, opts(ReadTier::Remote))).unwrap();
        self.pump();
        self.db.detach_connection(&self.link);
        change();
        self.link = link(self.server, &self.db, &self.shipped);
        self.pump();
        let shown = block_on(self.db.all(&prepared, opts(ReadTier::LocalOnly))).unwrap();
        shown.iter().map(|row| row.row_uuid()).collect()
    }
}

fn set_rank(server: &Db, row: RowUuid, to: i64) {
    block_on(server.update("notes", row, rank(to), Default::default())).unwrap();
    // A row's history is truncated only once its change went out.
    block_on(server.tick()).unwrap();
}

fn sorted() -> Query {
    Query::from("notes").order_by("rank", OrderDirection::Asc)
}

/// Truncating rows that did not change since Alice's read removes no
/// version it needs: her next read ships the truncated rows only.
#[test]
fn truncating_rows_that_did_not_change_keeps_a_read_resuming() {
    let server = authority(20);
    for n in 1..=5 {
        set_rank(&server, note(n), n.into());
    }
    let client = Client::new(&server);
    assert_eq!(client.read(&sorted()).len(), 20);
    client.shipped.take();

    let rows: Vec<_> = (1..=5).map(note).collect();
    block_on(server.truncate_history("notes", &rows)).unwrap();
    block_on(server.tick()).unwrap();

    assert_eq!(client.read(&sorted()).len(), 20);
    assert_eq!(client.shipped.take(), 5);
}

/// The row that keeps a note out, of another table or another note, is
/// erased, or names another note or is deleted and has its history
/// truncated. The notes themselves did not change: the one it kept out comes
/// back, the one it names now goes, and in a list with a limit the next one
/// moves up. A list reads as on a replica that starts then.
#[test]
fn a_read_follows_a_removed_version_of_the_row_that_kept_another_out() {
    use jazz::query::{col, in_list, lit, not};
    let unranked = not(in_list(col("rank"), [lit(Value::I64(90))]));
    let lists = [
        ("all", sorted()),
        ("limit", sorted().limit(2)),
        ("offset", sorted().limit(2).offset(1)),
        ("filter", sorted().filter(unranked).limit(2)),
    ];
    let blocker = note(50);
    let names = |n: u8| Value::Uuid(note(n).0);
    for (table, column) in [("archived", "note"), ("notes", "replaces")] {
        for how in ["erased", "moved", "deleted", "deleted, erased"] {
            // It names note 1, then note 3; or note 6, then note 1.
            for (from, to) in [(1, 3), (6, 1)] {
                for (list, query) in &lists {
                    for live in [false, true] {
                        let case = format!("{table}, {how}, {from} to {to}, {list}, live {live}");
                        let server = authority(6);
                        let mut cells = BTreeMap::from([(column.to_owned(), names(from))]);
                        if table == "notes" {
                            cells.extend(rank(80));
                        }
                        let options = InsertOptions {
                            row_id: Some(blocker),
                            ..Default::default()
                        };
                        block_on(server.insert(table, cells, options)).unwrap();
                        let mut client = Client::new(&server);
                        let before = client.read(query);

                        let settle = || (0..3).for_each(|_| block_on(server.tick()).unwrap());
                        let change = || {
                            if how == "moved" {
                                let mut cells = BTreeMap::from([(column.to_owned(), names(to))]);
                                if table == "notes" {
                                    cells.extend(rank(90));
                                }
                                let options = Default::default();
                                block_on(server.update(table, blocker, cells, options)).unwrap();
                            } else if how != "erased" {
                                block_on(server.delete(table, blocker, Default::default()))
                                    .unwrap();
                            }
                            settle();
                            if how.ends_with("erased") {
                                block_on(server.erase_rows(table, &[blocker])).unwrap();
                            } else {
                                block_on(server.truncate_history(table, &[blocker])).unwrap();
                            }
                            settle();
                        };
                        let after = if live {
                            client.live_across(query, change)
                        } else {
                            change();
                            client.read(query)
                        };

                        let fresh = Client::new(&server).read(query);
                        assert_eq!(after, fresh, "{case}");
                        assert_eq!(client.read(query), fresh, "{case}, again");
                        if from == 1 {
                            assert_ne!(after, before, "{case}");
                        }
                    }
                }
            }
        }
    }
}
