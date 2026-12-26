//! Repeated reads in one serializable transaction, of tables whose public
//! name is not the name the server stores them under. A server keeps the
//! schema it opened with while deployments admit later versions, so a table a
//! later version introduced or renamed is known to it by its stored name
//! only.
//!
//! The first read of a transaction takes its snapshot. The second is the
//! first pinned to it, and leaves a resume point. The third resumes from
//! that point, so it is the first whose resume the server judges:
//!
//! ```text
//! alice ──read 1──────────────► server   takes the snapshot S
//! alice ──read 2 at S─────────► server   opens fresh, settles at S
//! alice ──read 3 at S, since S► server   resumes
//! ```

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use jazz::db::{
    Db, DbConfig, DbIdentity, InsertOptions, ReadOpts, SyncMessage, Transport, TransportError,
    Upstream, WriteIdentity, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{MigrationLens, TableLens};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{ColumnType, OpenTransactionId, Schema, SchemaBuilder, TableSchemaBuilder};

use common::{allow_all_policies, compile_schema, exists, outer_eq, read_and_allow_all_writes};

fn named(table: &str) -> TableSchemaBuilder {
    TableSchemaBuilder::new(table)
        .column("name", ColumnType::Text)
        .policies(allow_all_policies())
}

fn schema(tables: Vec<TableSchemaBuilder>) -> Schema {
    tables
        .into_iter()
        .fold(SchemaBuilder::new(), SchemaBuilder::table)
        .build()
}

/// `teams(name)`: the version the server opens with.
fn v1() -> Schema {
    schema(vec![named("teams")])
}

/// v1 plus `labels(name, team)`.
fn v2() -> Schema {
    schema(vec![
        named("teams"),
        named("labels").fk_column("team", "teams"),
    ])
}

/// v2 with `teams` renamed to `groups` and `labels` to `tags`.
fn v3() -> Schema {
    schema(vec![
        named("groups"),
        named("tags").fk_column("team", "groups"),
    ])
}

/// v1 with `teams` renamed to `groups`.
fn v2_freeing_the_name() -> Schema {
    schema(vec![named("groups")])
}

/// [`v2_freeing_the_name`] plus a new table that takes the freed name:
/// `teams(name, group)`, a row readable while its group exists.
fn v3_reusing_the_name() -> Schema {
    schema(vec![
        named("groups"),
        named("teams")
            .fk_column("group", "groups")
            .policies(read_and_allow_all_writes(exists(
                "groups",
                vec![outer_eq("id", "group")],
            ))),
    ])
}

/// The lens from `source` to `target`, keeping each (source, target) table.
fn lens(source: &Schema, target: &Schema, tables: &[(&str, &str)]) -> MigrationLens {
    MigrationLens::new(
        compile_schema(source).version_id(),
        compile_schema(target).version_id(),
        tables
            .iter()
            .map(|(from, to)| TableLens {
                source_table: (*from).into(),
                target_table: (*to).into(),
                ops: vec![],
            })
            .collect(),
    )
    .unwrap()
}

/// The versions an app shipped, oldest first, with the lens into each after
/// the first.
struct Lineage {
    versions: Vec<Schema>,
    lenses: Vec<MigrationLens>,
}

fn introduced() -> Lineage {
    Lineage {
        versions: vec![v1(), v2()],
        lenses: vec![lens(&v1(), &v2(), &[("teams", "teams")])],
    }
}

fn introduced_then_renamed() -> Lineage {
    let mut lineage = introduced();
    lineage.versions.push(v3());
    lineage.lenses.push(lens(
        &v2(),
        &v3(),
        &[("teams", "groups"), ("labels", "tags")],
    ));
    lineage
}

fn name_reused() -> Lineage {
    let (freed, reused) = (v2_freeing_the_name(), v3_reusing_the_name());
    Lineage {
        lenses: vec![
            lens(&v1(), &freed, &[("teams", "groups")]),
            lens(&freed, &reused, &[("groups", "groups")]),
        ],
        versions: vec![v1(), freed, reused],
    }
}

fn config(schema: JazzSchema, node: u8, author: AuthorSubject) -> DbConfig {
    DbConfig::new(
        schema,
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

/// A duplex that records whether each read alice sends resumes (carries a
/// `since`): without a resume these tests would pass whatever the server
/// does with one.
struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    resumes: Rc<RefCell<Vec<bool>>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if let SyncMessage::Read { since, .. } = &message {
            self.resumes.borrow_mut().push(since.is_some());
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

/// A running server that opened with the lineage's first version and admitted
/// the others since, and alice's replica on the last, linked to it. Her
/// session is pinned to the last version's permissions, as a deploy publishes
/// them: the first version's know nothing of the later tables.
struct Net {
    server: Db,
    /// The server's handle on the last version, to seed and check rows by
    /// its names.
    current: Db,
    alice: Db,
    _link: Upstream,
    resumes: Rc<RefCell<Vec<bool>>>,
}

impl Net {
    fn new(lineage: Lineage) -> Self {
        let Lineage { versions, lenses } = lineage;
        let published = versions.last().unwrap().clone();
        let versions: Vec<_> = versions.iter().map(compile_schema).collect();
        let current = versions.last().unwrap().clone();
        let server = block_on(Db::open_history_complete(config(
            versions[0].clone(),
            0,
            AuthorSubject::SYSTEM,
        )))
        .unwrap();
        for (version, lens) in versions[1..].iter().zip(&lenses) {
            block_on(server.admit_schema_with_lenses(version.clone(), std::slice::from_ref(lens)))
                .unwrap();
        }
        let bundle = block_on(server.publish_bundle(&published)).unwrap();
        let view = block_on(server.register_schema_view(current.clone())).unwrap();
        let earlier = versions[..versions.len() - 1].to_vec();
        let alice = block_on(Db::open(
            config(current, 1, alice()).with_migrations(earlier, lenses),
        ))
        .unwrap();
        let (up, down) = (Rc::default(), Rc::default());
        let resumes: Rc<RefCell<Vec<bool>>> = Rc::default();
        let link = block_on(alice.connect_upstream(Box::new(Pipe {
            out: Rc::clone(&up),
            inbound: Rc::clone(&down),
            resumes: resumes.clone(),
        })));
        server
            .accept_pinned_subscriber(
                Box::new(Pipe {
                    out: down,
                    inbound: up,
                    resumes: Rc::default(),
                }),
                self::alice(),
                None,
                Some(bundle),
            )
            .unwrap();
        let net = Net {
            server,
            current: view,
            alice,
            _link: link,
            resumes,
        };
        net.pump();
        net
    }

    fn pump(&self) {
        for _ in 0..6 {
            block_on(self.alice.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
        }
        block_on(self.alice.tick()).unwrap();
    }

    /// Runs `step` to completion, pumping both sides between polls.
    fn drive<T>(&self, step: impl Future<Output = T>) -> T {
        let mut step = pin!(step);
        for _ in 0..60 {
            if let Poll::Ready(output) = step.as_mut().poll(&mut Context::from_waker(Waker::noop()))
            {
                return output;
            }
            self.pump();
        }
        panic!("the step did not finish");
    }

    fn seed(&self, table: &str, row: u8, cells: &[(&str, Value)]) {
        block_on(self.current.insert(
            table,
            owned(cells),
            InsertOptions {
                row_id: Some(id(row)),
                identity: WriteIdentity::Attribution(AuthorSubject::SYSTEM),
                ..Default::default()
            },
        ))
        .unwrap();
        self.pump();
    }

    fn begin(&self) -> OpenTransactionId {
        let open = OpenTransactionId::new();
        block_on(self.alice.begin_serializable(open)).unwrap();
        open
    }

    /// The names `query` returns in transaction `open`.
    fn read(&self, open: OpenTransactionId, query: &Query) -> Result<Vec<String>, String> {
        let prepared = self.alice.prepare_query(query).unwrap();
        self.drive(self.alice.tx_ref(open).all_prepared(&prepared))
            .map(|rows| names(&rows))
            .map_err(|error| error.to_string())
    }

    /// Reads `query` three times in one transaction, each returning
    /// `expected`, checks that the third resumed, and commits.
    fn read_three_times_and_commit(&self, query: &Query, expected: &[&str]) {
        let open = self.begin();
        let asked = self.resumes.borrow().len();
        for read in 1..=3 {
            assert_eq!(
                self.read(open, query),
                Ok(expected.iter().map(|&name| name.to_owned()).collect()),
                "read {read}"
            );
        }
        assert_eq!(
            self.resumes.borrow()[asked..].last(),
            Some(&true),
            "the third read resumes"
        );
        self.commit(open);
    }

    /// Commits `open`, and waits for the server to accept it.
    fn commit(&self, open: OpenTransactionId) {
        self.drive(self.alice.commit_serializable_handle(open))
            .unwrap();
        self.pump();
        let rejected = self.alice.take_upstream_rejections();
        assert!(rejected.is_empty(), "{rejected:?}");
    }

    /// The names in `table` on the server.
    fn stored(&self, table: &str) -> Vec<String> {
        let prepared = self.current.prepare_query(&Query::from(table)).unwrap();
        names(&block_on(self.current.all(&prepared, ReadOpts::default())).unwrap())
    }
}

fn id(row: u8) -> RowUuid {
    RowUuid::from_bytes([row; 16])
}

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn owned(cells: &[(&str, Value)]) -> BTreeMap<String, Value> {
    cells
        .iter()
        .map(|(column, value)| ((*column).to_owned(), value.clone()))
        .collect()
}

fn names(rows: &[jazz::db::CurrentRow]) -> Vec<String> {
    let mut names: Vec<_> = rows
        .iter()
        .map(|row| match row.cell("name") {
            Some(Value::String(name)) => name,
            other => panic!("a row has a name, not {other:?}"),
        })
        .collect();
    names.sort();
    names
}

/// Alice reads an empty table a later version introduced three times in one
/// transaction, and commits.
#[test]
fn an_introduced_table_reads_the_same_at_every_read() {
    let net = Net::new(introduced());
    net.read_three_times_and_commit(&Query::from("labels"), &[]);

    net.seed("teams", 1, &[("name", text("core"))]);
    net.seed(
        "labels",
        2,
        &[("name", text("bug")), ("team", Value::Uuid(id(1).0))],
    );
    net.read_three_times_and_commit(&Query::from("labels"), &["bug"]);
}

/// The same for a table the server opened with, which a later version
/// renamed, and for one a version introduced and the next renamed.
#[test]
fn a_renamed_table_reads_the_same_at_every_read() {
    let net = Net::new(introduced_then_renamed());
    for table in ["groups", "tags"] {
        net.read_three_times_and_commit(&Query::from(table), &[]);
    }
    net.seed("groups", 1, &[("name", text("core"))]);
    net.seed(
        "tags",
        2,
        &[("name", text("bug")), ("team", Value::Uuid(id(1).0))],
    );
    net.read_three_times_and_commit(&Query::from("groups"), &["core"]);
    net.read_three_times_and_commit(&Query::from("tags"), &["bug"]);
}

/// Filtered reads, and reads that include the row a reference names, of
/// introduced and renamed tables.
#[test]
fn filtered_and_including_reads_of_later_tables_resume() {
    for (lineage, table, parent) in [
        (introduced(), "labels", "teams"),
        (introduced_then_renamed(), "tags", "groups"),
    ] {
        let net = Net::new(lineage);
        net.seed(parent, 1, &[("name", text("core"))]);
        for (row, name) in [(2, "bug"), (3, "docs")] {
            net.seed(
                table,
                row,
                &[("name", text(name)), ("team", Value::Uuid(id(1).0))],
            );
        }
        let filtered = Query::from(table).filter(eq(col("name"), lit(text("bug"))));
        net.read_three_times_and_commit(&filtered, &["bug"]);
        net.read_three_times_and_commit(&Query::from(table).include("team"), &["bug", "docs"]);
        net.read_three_times_and_commit(&filtered.include("team"), &["bug"]);
    }
}

/// Alice's own insert shows in the transaction's later reads of an introduced
/// table, and is stored once she commits.
#[test]
fn a_transaction_reads_its_own_write_to_an_introduced_table() {
    let net = Net::new(introduced());
    net.seed("teams", 1, &[("name", text("core"))]);
    let labels = Query::from("labels");
    let open = net.begin();
    assert_eq!(net.read(open, &labels), Ok(vec![]));
    net.drive(net.alice.tx_ref(open).insert(
        "labels",
        owned(&[("name", text("bug")), ("team", Value::Uuid(id(1).0))]),
        InsertOptions {
            row_id: Some(id(2)),
            ..Default::default()
        },
    ))
    .unwrap();
    for read in 2..=4 {
        assert_eq!(
            net.read(open, &labels),
            Ok(vec!["bug".to_owned()]),
            "read {read}"
        );
    }
    assert_eq!(
        net.resumes.borrow().last(),
        Some(&true),
        "the last read resumes"
    );
    net.commit(open);
    assert_eq!(net.stored("labels"), ["bug"]);
}

/// A row written after alice's snapshot stays out of her transaction's reads,
/// resumed ones too, and shows in her next transaction.
#[test]
fn a_resumed_read_of_an_introduced_table_stays_at_its_snapshot() {
    let net = Net::new(introduced());
    net.seed("teams", 1, &[("name", text("core"))]);
    let label = |name| [("name", text(name)), ("team", Value::Uuid(id(1).0))];
    net.seed("labels", 2, &label("bug"));
    let labels = Query::from("labels");
    let open = net.begin();
    for _ in 1..=2 {
        assert_eq!(net.read(open, &labels), Ok(vec!["bug".to_owned()]));
    }
    net.seed("labels", 3, &label("docs"));
    assert_eq!(net.read(open, &labels), Ok(vec!["bug".to_owned()]));
    assert_eq!(
        net.resumes.borrow().last(),
        Some(&true),
        "the last read resumes"
    );
    net.alice.abandon_transaction_handle(open).unwrap();
    net.read_three_times_and_commit(&labels, &["bug", "docs"]);
}

/// A new table named as an older one was before its rename: the server's own
/// schema still has a table of that name, but it is the older one.
#[test]
fn a_table_that_took_a_freed_name_reads_the_same_at_every_read() {
    let net = Net::new(name_reused());
    net.seed("groups", 1, &[("name", text("core"))]);
    net.read_three_times_and_commit(&Query::from("teams"), &[]);
    net.seed(
        "teams",
        2,
        &[("name", text("web")), ("group", Value::Uuid(id(1).0))],
    );
    net.read_three_times_and_commit(&Query::from("teams"), &["web"]);
    net.read_three_times_and_commit(&Query::from("groups"), &["core"]);
}
