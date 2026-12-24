//! Encrypted text merges as key holders read them (`E2EE_PROTOCOL.md`
//! §5.7, `INV-E2EE-MERGE-3`): every read shows a cell's effective value,
//! the one a plaintext app shows, never a pending cell's value as sent.
//!
//! ```text
//!   alice (offline) ── "hello brave world" ──┐
//!                                            ├─► authority: mark, both stored as sent
//!   bob   (offline) ── "hello world!" ───────┘
//!                                            ──► every key holder reads
//!                                                "hello brave world!"
//! ```

mod common;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use common::{ALICE, ENVIRONMENT, allow_all, app_id, identity, new_space_key, text};
use jazz::db::{
    Db, DbConfig, ReadOpts, ReadTier, SyncMessage, Transport, TransportError, Upstream, block_on,
};
use jazz::e2ee::{E2eeDeclarations, EncryptedColumn, EncryptionEntry, PlainType, TextMerge};
use jazz::ids::{AuthorSubject, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::deployment::artifact::system_tables::{
    MERGE_RESOLUTIONS, merge_resolutions_table,
};
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, Operation, PolicyExpr, RowDescriptor,
    Schema, TableName, TablePolicies, TableSchema,
};
use jazz::wire::{WireFeatures, current_wire_features};
use jazz_e2ee::OsRandom;
use jazz_e2ee::registry::Registry;
use jazz_e2ee_client::{ClientConfig, E2eeClient, MemoryStore};

// ---- the app ----

/// `projects(name)`, the space table; `docs(projectId, title, body)`, whose
/// `body` is an encrypted `strategy` text column (optional when
/// `nullable`), stored as bytes; and `__e2ee_merge_resolutions`, read as
/// its target row (R19).
fn schema(strategy: ColumnMergeStrategy) -> JazzSchema {
    let table = |columns: Vec<ColumnDescriptor>| TableSchema {
        columns: RowDescriptor::new(columns),
        indexed_columns: None,
        composite_indexes: Vec::new(),
        policies: allow_all(),
        sharding: None,
        branch_by: Vec::new(),
        history: Default::default(),
    };
    let mut merges = merge_resolutions_table();
    merges.policies = TablePolicies::new().with_select(PolicyExpr::InheritsFrom {
        operation: Operation::Select,
        table_column: "tableId".to_owned(),
        id_column: "rowId".to_owned(),
        tables: vec!["docs".to_owned()],
        branch_column: Some("branch".to_owned()),
    });
    let schema = Schema::from([
        (
            TableName::new("projects"),
            table(vec![ColumnDescriptor::new("name", ColumnType::Text)]),
        ),
        (
            TableName::new("docs"),
            table(vec![
                ColumnDescriptor::new("projectId", ColumnType::Uuid).references("projects"),
                ColumnDescriptor::new("title", ColumnType::Text),
                ColumnDescriptor::new("body", ColumnType::Bytea).merge_strategy(strategy),
            ]),
        ),
        (TableName::from(MERGE_RESOLUTIONS), merges),
    ]);
    JazzSchema::new(&schema).unwrap()
}

fn declarations(strategy: ColumnMergeStrategy, nullable: bool) -> E2eeDeclarations {
    E2eeDeclarations {
        app_id: app_id(),
        environment: ENVIRONMENT.to_owned(),
        settings: Default::default(),
        tables: BTreeMap::from([(
            "docs".to_owned(),
            EncryptionEntry {
                space: "projectId".to_owned(),
                scope: "projects".to_owned(),
                columns: BTreeMap::from([(
                    "body".to_owned(),
                    EncryptedColumn {
                        plain: PlainType {
                            column_type: ColumnType::Text,
                            nullable,
                            default: None,
                        },
                        sealed_type: None,
                        merge: Some(TextMerge {
                            strategy,
                            function: jazz_text::MERGE_FN,
                        }),
                    },
                )]),
                equality: Vec::new(),
            },
        )]),
    }
}

// ---- links ----

struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    features: WireFeatures,
    /// Changes each message as it arrives (a dishonest server's).
    changed: fn(&mut SyncMessage),
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        let mut message = self.inbound.borrow_mut().pop_front()?;
        (self.changed)(&mut message);
        Some(message)
    }

    fn features(&self) -> WireFeatures {
        self.features
    }
}

fn link(server: &Db, client: &Db) -> Upstream {
    link_changed(server, client, |_| {})
}

/// A link on which `changed` rewrites what the server sends.
fn link_changed(server: &Db, client: &Db, changed: fn(&mut SyncMessage)) -> Upstream {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let features = current_wire_features();
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        features,
        changed,
    })));
    block_on(server.accept_subscriber(
        Box::new(Pipe {
            out: down,
            inbound: up,
            features,
            changed: |_| {},
        }),
        AuthorSubject::SYSTEM,
    ))
    .unwrap();
    upstream
}

// ---- the network ----

/// A key holder: its runtime, its database and its link.
struct Holder {
    client: E2eeClient,
    db: Db,
    _link: Upstream,
    /// A live read of every doc, so the device holds them.
    docs: RefCell<jazz::db::SubscriptionStream>,
}

struct Net {
    server: Db,
    holders: Vec<Holder>,
    strategy: ColumnMergeStrategy,
    nullable: bool,
    space: uuid::Uuid,
    key: Option<jazz_e2ee::protocol::content::HeldSpace>,
}

impl Net {
    /// An authority and `n` of alice's devices, each holding the key of
    /// one project.
    fn new(n: usize, strategy: ColumnMergeStrategy, nullable: bool) -> Self {
        let server = block_on(Db::open(DbConfig::new(schema(strategy), identity(0)))).unwrap();
        block_on(server.set_authority()).unwrap();
        let mut net = Net {
            server,
            holders: Vec::new(),
            strategy,
            nullable,
            space: uuid::Uuid::nil(),
            key: None,
        };
        let mut key = None;
        for i in 0..n {
            let client = block_on(E2eeClient::open(ClientConfig {
                store: Rc::new(MemoryStore::new()),
                declarations: declarations(strategy, nullable),
                account_id: ALICE.to_owned(),
                registry: Registry::builtin(),
                random: Box::new(OsRandom),
                device_account: None,
            }))
            .unwrap();
            let db = block_on(Db::open(
                DbConfig::new(schema(strategy), identity(1 + i as u8)).with_e2ee(client.hooks()),
            ))
            .unwrap();
            let link = link(&net.server, &db);
            let docs = block_on(db.subscribe(
                &db.prepare_query(&Query::from("docs")).unwrap(),
                Default::default(),
            ))
            .unwrap();
            net.holders.push(Holder {
                client,
                db,
                _link: link,
                docs: RefCell::new(docs),
            });
            net.sync(&[i]);
            assert!(block_on(net.holders[i].client.prepare(&net.holders[i].db)).unwrap());
            if i == 0 {
                net.space = block_on(net.holders[0].db.insert(
                    "projects",
                    BTreeMap::from([("name".to_owned(), text("plans"))]),
                    Default::default(),
                ))
                .unwrap()
                .row_uuid()
                .0;
                net.sync(&[0]);
                let address = common::address(&net.holders[0].db, net.space);
                key = Some(new_space_key(
                    &net.holders[0].client.device().unwrap(),
                    &address,
                ));
            }
            let held = key.clone().unwrap();
            net.holders[i]
                .client
                .record_fixture_rotation_check(held.address());
            block_on(net.holders[i].client.keep(held)).unwrap();
        }
        net.key = key;
        net.sync_all();
        net
    }

    /// Another of alice's devices on `store` (and a database at `path`),
    /// holding the project's key, not linked.
    fn device(
        &self,
        store: Rc<dyn jazz_e2ee_client::PrivateStore>,
        path: Option<&std::path::Path>,
        node: u8,
    ) -> (E2eeClient, Db) {
        let client = block_on(E2eeClient::open(ClientConfig {
            store,
            declarations: declarations(self.strategy, self.nullable),
            account_id: ALICE.to_owned(),
            registry: Registry::builtin(),
            random: Box::new(OsRandom),
            device_account: None,
        }))
        .unwrap();
        let config = DbConfig::new(schema(self.strategy), identity(node)).with_e2ee(client.hooks());
        let db = match path {
            Some(path) => {
                block_on(Db::open_at(config, path, jazz::db::FileOptions::default())).unwrap()
            }
            None => block_on(Db::open(config)).unwrap(),
        };
        (client, db)
    }

    /// Only `online` holders talk to the authority.
    fn sync(&self, online: &[usize]) {
        for _ in 0..12 {
            for &i in online {
                block_on(self.holders[i].db.tick()).unwrap();
            }
            block_on(self.server.tick()).unwrap();
        }
        for &i in online {
            block_on(self.holders[i].db.tick()).unwrap();
        }
    }

    fn sync_all(&self) {
        let all: Vec<usize> = (0..self.holders.len()).collect();
        self.sync(&all);
    }

    fn insert(&self, i: usize, body: Option<&str>) -> RowUuid {
        let body = self.body(body);
        block_on(self.holders[i].db.insert(
            "docs",
            BTreeMap::from([
                ("projectId".to_owned(), Value::Uuid(self.space)),
                ("title".to_owned(), text("t")),
                ("body".to_owned(), body),
            ]),
            Default::default(),
        ))
        .unwrap()
        .row_uuid()
    }

    fn body(&self, body: Option<&str>) -> Value {
        match (body, self.nullable) {
            (Some(body), false) => text(body),
            (Some(body), true) => Value::Nullable(Some(Box::new(text(body)))),
            (None, _) => Value::Nullable(None),
        }
    }

    fn write(&self, i: usize, row: RowUuid, body: Option<&str>) {
        block_on(self.holders[i].db.update(
            "docs",
            row,
            BTreeMap::from([("body".to_owned(), self.body(body))]),
            Default::default(),
        ))
        .unwrap();
    }

    /// What holder `i` reads for `row`'s body, locally: `Err` with the
    /// code when the read left the row out.
    fn read(&self, i: usize, row: RowUuid) -> Result<Option<String>, &'static str> {
        let db = &self.holders[i].db;
        let query = Query::from("docs");
        let bytes = postcard::to_allocvec(&query).unwrap();
        let (result, unreadable) = block_on(db.all_serialized_query_reporting(
            &bytes,
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
            None,
            None,
            None,
        ))
        .unwrap();
        if let Some(left) = unreadable.iter().find(|u| u.id == row) {
            return Err(left.code);
        }
        let rows = block_on(db.all(&db.prepare_query(&query).unwrap(), common::local())).unwrap();
        let _ = result;
        let row = rows.iter().find(|r| r.row_uuid() == row).expect("the row");
        Ok(match row.cell("body") {
            Some(Value::String(text)) => Some(text),
            Some(Value::Nullable(Some(inner))) => match *inner {
                Value::String(text) => Some(text),
                other => panic!("not text: {other:?}"),
            },
            Some(Value::Nullable(None)) => None,
            other => panic!("not text: {other:?}"),
        })
    }

    fn format(&self) -> jazz_text::TextFormat {
        match self.strategy {
            ColumnMergeStrategy::Markdown => jazz_text::TextFormat::Markdown,
            ColumnMergeStrategy::Html => jazz_text::TextFormat::Html,
            _ => jazz_text::TextFormat::Plain,
        }
    }
}

/// Contract: two key holders edit the same text offline; the authority
/// stores both as sent and marks the second. Every key holder, the second
/// writer included, reads the three-way merge, never a value as sent.
#[test]
fn every_key_holder_reads_the_merge_of_concurrent_offline_edits() {
    let net = Net::new(3, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("hello world"));
    net.sync_all();
    net.write(0, row, Some("hello brave world"));
    net.write(1, row, Some("hello world!"));
    net.sync(&[0]);
    net.sync(&[1]);
    net.sync_all();
    let merged = jazz_text::merge3(
        net.format(),
        "hello world",
        "hello brave world",
        "hello world!",
    );
    assert_eq!(merged, "hello brave world!");
    assert_eq!(
        common::count(&net.server, MERGE_RESOLUTIONS),
        1,
        "the authority marked the second write, and stored it as sent"
    );
    for i in 0..3 {
        assert_eq!(net.read(i, row), Ok(Some(merged.clone())), "holder {i}");
    }
}

/// Contract: a reader that holds the merged row but not yet its inputs
/// leaves it out, reports it `merge-pending`, and fetches them: once they
/// arrive it reads the merge.
#[test]
fn a_reader_without_the_inputs_reports_merge_pending_and_fetches_them() {
    let net = Net::new(3, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("one two three"));
    net.sync_all();
    net.write(0, row, Some("one 2 three"));
    net.write(1, row, Some("one two 3"));
    net.sync(&[0]);
    net.sync(&[1]);
    // Holder 2 receives the row (and its mark) but has not read the
    // inputs yet: its first local read may need to fetch them.
    net.sync_all();
    let expected = jazz_text::merge3(net.format(), "one two three", "one 2 three", "one two 3");
    let first = net.read(2, row);
    assert!(
        first == Ok(Some(expected.clone())) || first == Err("merge-pending"),
        "never the value as sent: {first:?}"
    );
    net.sync_all();
    assert_eq!(net.read(2, row), Ok(Some(expected)));
}

impl Net {
    /// Holder `i` edits `row`'s body into `text`, made from `edited_from`
    /// (`editedFrom`).
    fn edit(&self, i: usize, row: RowUuid, edited_from: &str, text: &str) {
        block_on(self.holders[i].db.update_with_large_value_mutations(
            "docs",
            row,
            BTreeMap::new(),
            vec![jazz::db::LargeValueUpdate::TextEdit {
                column: "body".to_owned(),
                text: text.to_owned(),
                edited_from: edited_from.to_owned(),
            }],
            Default::default(),
        ))
        .unwrap();
    }
}

/// Contract: a text edit over a pending cell builds on its effective value.
/// An edit made from that value stands; one made from an older value is
/// merged over it, as plaintext Core merges it, so neither side's edit is
/// lost.
#[test]
fn a_text_edit_builds_on_the_effective_value() {
    let net = Net::new(3, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("hello world"));
    net.sync_all();
    net.write(0, row, Some("hello brave world"));
    net.write(1, row, Some("hello world!"));
    net.sync(&[0]);
    net.sync(&[1]);
    net.sync_all();
    let merged = net.read(2, row).unwrap().unwrap();
    assert_eq!(merged, "hello brave world!");

    // Made from what it shows.
    net.edit(2, row, &merged, "hello brave world! bye");
    net.sync_all();
    for i in 0..3 {
        assert_eq!(
            net.read(i, row),
            Ok(Some("hello brave world! bye".to_owned())),
            "holder {i}"
        );
    }

    // Made from a value it showed earlier: merged over the current one.
    net.edit(0, row, "hello world", "HELLO world");
    net.sync_all();
    let expected = jazz_text::merge3(
        net.format(),
        "hello world",
        "hello brave world! bye",
        "HELLO world",
    );
    for i in 0..3 {
        assert_eq!(net.read(i, row), Ok(Some(expected.clone())), "holder {i}");
    }
}

/// Contract (Joe's disconnect criterion): a device that read a merged cell,
/// fetching its inputs, reads exactly the same once disconnected, and again
/// after a restart while still offline: the inputs are in its store, the
/// annotations in its private state, the key held.
#[test]
fn a_merged_cell_reads_the_same_offline_and_after_an_offline_restart() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("one two three"));
    net.sync_all();
    net.write(0, row, Some("zero one two three"));
    net.write(1, row, Some("one two three four"));
    net.sync(&[0]);
    net.sync(&[1]);
    net.sync_all();
    let expected = jazz_text::merge3(
        net.format(),
        "one two three",
        "zero one two three",
        "one two three four",
    );

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reader.db");
    let store = Rc::new(MemoryStore::new());
    let read = |db: &Db| -> Result<Option<String>, &'static str> {
        let query = Query::from("docs");
        let bytes = postcard::to_allocvec(&query).unwrap();
        let (_, unreadable) = block_on(db.all_serialized_query_reporting(
            &bytes,
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
            None,
            None,
            None,
        ))
        .unwrap();
        if let Some(left) = unreadable.iter().find(|u| u.id == row) {
            return Err(left.code);
        }
        let rows = block_on(db.all(&db.prepare_query(&query).unwrap(), common::local())).unwrap();
        Ok(rows
            .iter()
            .find(|r| r.row_uuid() == row)
            .and_then(|r| match r.cell("body") {
                Some(Value::String(text)) => Some(text),
                _ => None,
            }))
    };
    {
        let (client, db) = net.device(store.clone(), Some(&path), 9);
        let upstream = link(&net.server, &db);
        let _docs = block_on(db.subscribe(
            &db.prepare_query(&Query::from("docs")).unwrap(),
            Default::default(),
        ))
        .unwrap();
        for _ in 0..3 {
            for _ in 0..12 {
                block_on(db.tick()).unwrap();
                block_on(net.server.tick()).unwrap();
            }
            block_on(db.tick()).unwrap();
            if block_on(client.prepare(&db)).unwrap() {
                break;
            }
        }
        let held = net.key.clone().unwrap();
        client.record_fixture_rotation_check(held.address());
        block_on(client.keep(held)).unwrap();
        for _ in 0..12 {
            block_on(db.tick()).unwrap();
            block_on(net.server.tick()).unwrap();
        }
        assert_eq!(read(&db), Ok(Some(expected.clone())), "online");
        block_on(client.keep_merge_annotations()).unwrap();
        assert!(db.detach_connection(&upstream));
        assert_eq!(read(&db), Ok(Some(expected.clone())), "disconnected");
    }
    // Restarted, offline: no link at all.
    let (client, db) = net.device(store, Some(&path), 9);
    block_on(client.restore_merge_annotations(&db)).unwrap();
    assert!(
        block_on(client.prepare(&db)).unwrap(),
        "identities from the store"
    );
    assert_eq!(read(&db), Ok(Some(expected)), "restarted offline");
}

// ---- resolutions, unreadable inputs, strict and local reads ----

impl Net {
    /// The newest mark row on the authority.
    fn newest_mark(&self) -> jazz::db::CurrentRow {
        let query = self
            .server
            .prepare_query(&Query::from(MERGE_RESOLUTIONS))
            .unwrap();
        block_on(self.server.all(&query, ReadOpts::default()))
            .unwrap()
            .into_iter()
            .filter(|row| row.cell("role") == Some(text("mark")))
            .max_by_key(|row| match row.cell("at") {
                Some(Value::I64(at)) => at,
                _ => 0,
            })
            .expect("a mark")
    }

    /// A session that may update the doc stores a resolution of `mark`
    /// under R20: `merged` with `value`, or `unreadable`.
    fn resolve(&self, mark: &jazz::db::CurrentRow, value: Option<Vec<u8>>) {
        let mut cells: BTreeMap<String, Value> =
            ["tableId", "branch", "rowId", "columnId", "at", "inputs"]
                .into_iter()
                .map(|name| (name.to_owned(), mark.cell(name).unwrap()))
                .collect();
        cells.insert("role".to_owned(), text("resolution"));
        let some = |value: Value| Value::Nullable(Some(Box::new(value)));
        match value {
            Some(value) => {
                cells.insert("kind".to_owned(), some(text("merged")));
                cells.insert("value".to_owned(), some(Value::Bytes(value)));
            }
            None => {
                cells.insert("kind".to_owned(), some(text("unreadable")));
                cells.insert("value".to_owned(), Value::Nullable(None));
            }
        }
        block_on(self.server.insert(
            MERGE_RESOLUTIONS,
            cells,
            jazz::db::InsertOptions {
                identity: jazz::db::WriteIdentity::session(
                    jazz::ids::AuthorSubject::for_test_bytes([0x5e; 16]),
                    Default::default(),
                ),
                ..Default::default()
            },
        ))
        .unwrap();
    }

    /// `text` sealed for `row`'s body by holder 0.
    fn seal(&self, row: RowUuid, value: &str) -> Vec<u8> {
        self.holders[0].client.seal_cell_for_test(
            "docs",
            row,
            "body",
            &Value::Uuid(self.space),
            self.body(Some(value)),
        )
    }

    /// The authority stores `bytes` as `row`'s body: a writer without keys.
    fn raw_write(&self, row: RowUuid, bytes: &[u8]) {
        block_on(self.server.update(
            "docs",
            row,
            BTreeMap::from([("body".to_owned(), Value::Bytes(bytes.to_vec()))]),
            Default::default(),
        ))
        .unwrap();
    }

    /// Two offline writers: holder 0 writes `left`, holder 1 `right`, both
    /// over `row`'s current value; holder 1's is marked.
    fn concurrent(&self, row: RowUuid, left: Option<&str>, right: Option<&str>) {
        self.write(0, row, left);
        self.write(1, row, right);
        self.sync(&[0]);
        self.sync(&[1]);
        self.sync_all();
    }

    /// Every update holder `i`'s live read emitted for `row` since last
    /// asked.
    fn updates(&self, i: usize, row: RowUuid) -> usize {
        let mut stream = self.holders[i].docs.borrow_mut();
        let mut n = 0;
        while let Some(event) = stream.try_next_event() {
            if let jazz::db::SubscriptionEvent::Delta { added, updated, .. } = event {
                n += added
                    .iter()
                    .chain(updated.iter())
                    .filter(|r| r.row.row_uuid() == row)
                    .count();
            }
        }
        n
    }
}

fn reports(client: &E2eeClient) -> Rc<RefCell<Vec<jazz_e2ee_client::Report>>> {
    let reports = Rc::new(RefCell::new(Vec::new()));
    let sink = reports.clone();
    client.on_report(move |report| sink.borrow_mut().push(report.clone()));
    reports
}

/// Contract: a resolution whose value is the derived one changes nothing a
/// reader sees, and a live read emits nothing for it.
#[test]
fn a_matching_resolution_emits_nothing() {
    let net = Net::new(3, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("a b c"));
    net.sync_all();
    net.concurrent(row, Some("a B c"), Some("a b C"));
    let merged = net.read(2, row).unwrap().unwrap();
    assert_eq!(merged, "a B C");
    net.updates(2, row);
    let mark = net.newest_mark();
    net.resolve(&mark, Some(net.seal(row, &merged)));
    net.sync_all();
    assert_eq!(net.read(2, row), Ok(Some(merged)));
    assert_eq!(
        net.updates(2, row),
        0,
        "no emission for a matching resolution"
    );
}

/// Contract: a stored resolution wins over the derivation, even a wrong
/// one; with the mismatch check on the reader reports `merge-mismatch`.
/// A merged value that does not decrypt is reported, and the reader
/// derives instead.
#[test]
fn a_stored_resolution_wins_and_a_wrong_one_is_reported() {
    let net = Net::new(3, ColumnMergeStrategy::Text, false);
    let told = reports(&net.holders[2].client);
    let row = net.insert(0, Some("a b c"));
    net.sync_all();
    net.concurrent(row, Some("a B c"), Some("a b C"));
    let mark = net.newest_mark();
    net.resolve(&mark, Some(net.seal(row, "something else")));
    net.sync_all();
    assert_eq!(net.read(2, row), Ok(Some("something else".to_owned())));
    net.holders[2].client.flush_reports();
    assert!(
        told.borrow()
            .iter()
            .any(|r| matches!(r, jazz_e2ee_client::Report::MergeMismatch { id, .. } if *id == row)),
        "merge-mismatch reported: {:?}",
        told.borrow()
    );

    // A second merge, resolved with a value that does not decrypt: framed
    // as a cell record (Core checks framing only, R20), its ciphertext
    // corrupted.
    net.concurrent(row, Some("x something else"), Some("something else y"));
    let mark = net.newest_mark();
    let mut corrupt = net.seal(row, "anything");
    *corrupt.last_mut().unwrap() ^= 0xff;
    net.resolve(&mark, Some(corrupt));
    net.sync_all();
    let expected = jazz_text::merge3(
        net.format(),
        "something else",
        "x something else",
        "something else y",
    );
    assert_eq!(net.read(2, row), Ok(Some(expected)));
}

/// Contract: an unreadable `held` is absent, so the write stands as sent;
/// an unreadable `base` merges as "".
#[test]
fn unreadable_held_or_base_inputs_are_absent() {
    let net = Net::new(3, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("one two"));
    net.sync_all();
    // Holder 1 edits offline while a keyless writer stores bytes no key
    // opens: holder 1's write is marked over an unreadable held.
    net.write(1, row, Some("one two three"));
    net.raw_write(
        row,
        b"garbage that is not any cell record of this column at all",
    );
    net.sync(&[1]);
    net.sync_all();
    for i in 0..3 {
        assert_eq!(
            net.read(i, row),
            Ok(Some("one two three".to_owned())),
            "holder {i}"
        );
    }

    // Now the base is unreadable: both build on the keyless write.
    let row = net.insert(0, Some("seed"));
    net.sync_all();
    net.raw_write(
        row,
        b"more garbage that is not any cell record of this column at all",
    );
    net.sync_all();
    net.concurrent(row, Some("left"), Some("right"));
    let expected = jazz_text::merge3(net.format(), "", "left", "right");
    for i in 0..3 {
        assert_eq!(net.read(i, row), Ok(Some(expected.clone())), "holder {i}");
    }
}

/// Contract: a device that holds the merged row but not its inputs reads
/// it `merge-pending` from a `LocalOnly` read, which asks for nothing; a
/// strict read fails `merge-pending`, never returning the value as sent;
/// a live read fetches the inputs and the row then reads merged.
#[test]
fn local_and_strict_reads_of_a_cell_whose_inputs_are_not_held() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("one two three"));
    net.sync_all();
    net.concurrent(row, Some("one 2 three"), Some("one two 3"));
    let expected = jazz_text::merge3(net.format(), "one two three", "one 2 three", "one two 3");

    // A new device: it receives the row and its mark, not the inputs.
    let (client, db) = net.device(Rc::new(MemoryStore::new()), None, 7);
    let _upstream = link(&net.server, &db);
    let tick = |n: usize| {
        for _ in 0..n {
            block_on(db.tick()).unwrap();
            block_on(net.server.tick()).unwrap();
        }
        block_on(db.tick()).unwrap();
    };
    tick(12);
    assert!(block_on(client.prepare(&db)).unwrap());
    let held = net.key.clone().unwrap();
    client.record_fixture_rotation_check(held.address());
    block_on(client.keep(held)).unwrap();
    let query = db.prepare_query(&Query::from("docs")).unwrap();
    let docs = block_on(db.subscribe(&query, Default::default())).unwrap();
    // Rows and marks in, nothing fetched yet.
    block_on(db.tick()).unwrap();
    block_on(net.server.tick()).unwrap();
    block_on(db.tick()).unwrap();
    let local = |db: &Db| {
        let bytes = postcard::to_allocvec(&Query::from("docs")).unwrap();
        let (_, unreadable) = block_on(db.all_serialized_query_reporting(
            &bytes,
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
            None,
            None,
            None,
        ))
        .unwrap();
        unreadable.into_iter().find(|u| u.id == row).map(|u| u.code)
    };
    let rows = block_on(db.all(&query, ReadOpts::for_read_tier(ReadTier::LocalOnly))).unwrap();
    assert!(
        rows.iter().all(|r| r.row_uuid() != row),
        "left out, never shown as sent"
    );
    assert_eq!(local(&db), Some("merge-pending"));
    let strict = block_on(db.all_strict(&query, ReadOpts::for_read_tier(ReadTier::LocalOnly)));
    let error = strict.expect_err("a strict read never skips the row");
    assert_eq!(error.reason.map(|r| r.as_str()), Some("merge-pending"));
    tick(12);
    drop(docs);
    let rows = block_on(db.all(&query, ReadOpts::for_read_tier(ReadTier::LocalOnly))).unwrap();
    let found = rows
        .iter()
        .find(|r| r.row_uuid() == row)
        .expect("derived once fetched");
    assert_eq!(found.cell("body"), Some(text(&expected)));
}

/// Contract: a read in a serializable transaction is strict (protocol
/// §4.4, §5.7 "Serializable transactions"). On a device that holds the
/// merged row and its mark but not the mark's inputs, and fetches nothing
/// (a `LocalOnly` read, as offline), the transaction's read fails
/// `merge-pending`: it never returns the cell's value as sent and never
/// skips the row, where an ordinary read leaves the row out.
///
/// ```text
/// alice-0, alice-1 ──concurrent edits──► authority: mark
/// new device ◄── row + mark (no inputs) ── authority
/// new device: begin serializable ── read (LocalOnly) ──✗ merge-pending
/// ```
#[test]
fn a_serializable_read_of_a_cell_whose_inputs_are_not_held_fails_merge_pending() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("one two three"));
    net.sync_all();
    net.concurrent(row, Some("one 2 three"), Some("one two 3"));

    // A new device: it receives the row and its mark, not the inputs.
    let (client, db) = net.device(Rc::new(MemoryStore::new()), None, 7);
    let _upstream = link(&net.server, &db);
    for _ in 0..12 {
        block_on(db.tick()).unwrap();
        block_on(net.server.tick()).unwrap();
    }
    block_on(db.tick()).unwrap();
    assert!(block_on(client.prepare(&db)).unwrap());
    let held = net.key.clone().unwrap();
    client.record_fixture_rotation_check(held.address());
    block_on(client.keep(held)).unwrap();
    let query = db.prepare_query(&Query::from("docs")).unwrap();
    let _docs = block_on(db.subscribe(&query, Default::default())).unwrap();
    // Rows and marks in, nothing fetched yet; from here on it is offline.
    block_on(db.tick()).unwrap();
    block_on(net.server.tick()).unwrap();
    block_on(db.tick()).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::for_read_tier(ReadTier::LocalOnly))).unwrap();
    assert!(
        rows.iter().all(|r| r.row_uuid() != row),
        "an ordinary read leaves the row out"
    );

    let open = jazz::tools::OpenTransactionId::new();
    block_on(db.begin_serializable(open)).unwrap();
    let read = block_on(
        db.tx_ref(open)
            .all_prepared_at(&query, false, None, ReadTier::LocalOnly),
    );
    let error = match read {
        Ok(rows) => panic!(
            "a strict read never skips the row nor shows it as sent: {:?}",
            rows.iter()
                .find(|r| r.row_uuid() == row)
                .map(|r| r.cell("body"))
        ),
        Err(error) => error,
    };
    assert_eq!(
        error.reason.map(|r| r.as_str()),
        Some("merge-pending"),
        "{error:?}"
    );
    db.abandon_transaction_handle(open).unwrap();
}

/// Contract: a live read asking for `body`'s splices gets, for a merged
/// row, the splices that turn the effective value it showed into the new
/// effective value, diffed by the client (Core cannot diff ciphertext).
#[test]
fn splices_are_diffed_between_effective_values() {
    let net = Net::new(3, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("hello world"));
    net.sync_all();
    let db = &net.holders[2].db;
    let mut stream = block_on(db.subscribe(
        &db.prepare_query(&Query::from("docs")).unwrap(),
        ReadOpts {
            splices: vec!["body".to_owned()],
            ..Default::default()
        },
    ))
    .unwrap();
    while stream.try_next_event().is_some() {}
    let mut shown = "hello world".to_owned();
    net.concurrent(row, Some("hello brave world"), Some("hello world!"));
    let mut spliced = 0;
    while let Some(event) = stream.try_next_event() {
        let jazz::db::SubscriptionEvent::Delta { updated, added, .. } = event else {
            continue;
        };
        for out in added.iter().filter(|r| r.row.row_uuid() == row) {
            shown = match out.row.cell("body") {
                Some(Value::String(text)) => text,
                other => panic!("{other:?}"),
            };
        }
        for out in updated.iter().filter(|r| r.row.row_uuid() == row) {
            let new = match out.row.cell("body") {
                Some(Value::String(text)) => text,
                other => panic!("{other:?}"),
            };
            if let Some((_, splices)) = out.splices.iter().find(|(c, _)| c == "body") {
                let mut bytes = shown.clone().into_bytes();
                for splice in splices.iter().rev() {
                    let at = splice.at as usize;
                    bytes.splice(
                        at..at + splice.delete as usize,
                        splice.insert.iter().copied(),
                    );
                }
                assert_eq!(String::from_utf8(bytes).unwrap(), new, "splices apply");
                spliced += 1;
            }
            shown = new;
        }
    }
    assert_eq!(shown, "hello brave world!");
    assert!(spliced > 0, "the update carried splices");
}

/// Contract: a reader without the key reports the merged row `key-pending`,
/// never `merge-pending` or `invalid-ciphertext` (a missing key is not an
/// unreadable input, and leaves the mark pending), and reads the merge
/// once the key arrives.
#[test]
fn a_reader_without_the_key_reports_key_pending_then_reads_the_merge() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("one two three"));
    net.sync_all();
    net.concurrent(row, Some("one 2 three"), Some("one two 3"));
    let expected = jazz_text::merge3(net.format(), "one two three", "one 2 three", "one two 3");

    let (client, db) = net.device(Rc::new(MemoryStore::new()), None, 8);
    let _upstream = link(&net.server, &db);
    let _docs = block_on(db.subscribe(
        &db.prepare_query(&Query::from("docs")).unwrap(),
        Default::default(),
    ))
    .unwrap();
    let tick = || {
        for _ in 0..12 {
            block_on(db.tick()).unwrap();
            block_on(net.server.tick()).unwrap();
        }
        block_on(db.tick()).unwrap();
    };
    tick();
    assert!(block_on(client.prepare(&db)).unwrap());
    tick();
    let bytes = postcard::to_allocvec(&Query::from("docs")).unwrap();
    let left = |db: &Db| {
        let (_, unreadable) = block_on(db.all_serialized_query_reporting(
            &bytes,
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
            None,
            None,
            None,
        ))
        .unwrap();
        unreadable.into_iter().find(|u| u.id == row).map(|u| u.code)
    };
    let code = left(&db).expect("left out without the key");
    assert!(
        code == "key-pending" || code == "key-unavailable",
        "a missing key, not an unreadable input: {code}"
    );
    let held = net.key.clone().unwrap();
    client.record_fixture_rotation_check(held.address());
    block_on(client.keep(held)).unwrap();
    tick();
    assert_eq!(left(&db), None);
    let rows = block_on(db.all(
        &db.prepare_query(&Query::from("docs")).unwrap(),
        ReadOpts::for_read_tier(ReadTier::LocalOnly),
    ))
    .unwrap();
    let found = rows.iter().find(|r| r.row_uuid() == row).unwrap();
    assert_eq!(found.cell("body"), Some(text(&expected)));
}

/// Contract: a mark's inputs may be sealed under different keys of the
/// space (a rotation between them): a reader holding every key derives the
/// merge; one lacking the key of an input reports `key-pending` and never
/// shows the value as sent; once the key arrives it reads the merge.
#[test]
fn inputs_under_different_keys() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("one two three"));
    net.sync_all();
    // Holder 1 now writes under another key of the space only.
    let other = {
        let address = common::address(&net.holders[1].db, net.space);
        new_space_key(&net.holders[1].client.device().unwrap(), &address)
    };
    let (writer, writer_db) = net.device(Rc::new(MemoryStore::new()), None, 5);
    let _writer_link = link(&net.server, &writer_db);
    let _writer_docs = block_on(writer_db.subscribe(
        &writer_db.prepare_query(&Query::from("docs")).unwrap(),
        Default::default(),
    ))
    .unwrap();
    let tick = |db: &Db| {
        for _ in 0..12 {
            block_on(db.tick()).unwrap();
            block_on(net.server.tick()).unwrap();
        }
        block_on(db.tick()).unwrap();
    };
    tick(&writer_db);
    assert!(block_on(writer.prepare(&writer_db)).unwrap());
    writer.record_fixture_rotation_check(other.address());
    block_on(writer.keep(other.clone())).unwrap();
    tick(&writer_db);
    // Holder 0 (first key) and the writer (second key) edit concurrently.
    net.write(0, row, Some("one 2 three"));
    block_on(writer_db.update(
        "docs",
        row,
        BTreeMap::from([("body".to_owned(), text("one two 3"))]),
        Default::default(),
    ))
    .unwrap();
    net.sync(&[0]);
    tick(&writer_db);
    net.sync_all();
    let expected = jazz_text::merge3(net.format(), "one two three", "one 2 three", "one two 3");

    // A reader holding both keys derives the merge.
    let (reader, reader_db) = net.device(Rc::new(MemoryStore::new()), None, 6);
    let _reader_link = link(&net.server, &reader_db);
    let _reader_docs = block_on(reader_db.subscribe(
        &reader_db.prepare_query(&Query::from("docs")).unwrap(),
        Default::default(),
    ))
    .unwrap();
    tick(&reader_db);
    assert!(block_on(reader.prepare(&reader_db)).unwrap());
    // Only the second key first: the base and held inputs are under the
    // first.
    reader.record_fixture_rotation_check(other.address());
    block_on(reader.keep(other)).unwrap();
    tick(&reader_db);
    let bytes = postcard::to_allocvec(&Query::from("docs")).unwrap();
    let read = |db: &Db| -> Result<Option<Value>, &'static str> {
        let (_, unreadable) = block_on(db.all_serialized_query_reporting(
            &bytes,
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
            None,
            None,
            None,
        ))
        .unwrap();
        if let Some(left) = unreadable.into_iter().find(|u| u.id == row) {
            return Err(left.code);
        }
        let rows = block_on(db.all(
            &db.prepare_query(&Query::from("docs")).unwrap(),
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
        ))
        .unwrap();
        Ok(rows
            .iter()
            .find(|r| r.row_uuid() == row)
            .and_then(|r| r.cell("body")))
    };
    let code = read(&reader_db).expect_err("an input's key is missing");
    assert!(
        code == "key-pending" || code == "key-unavailable",
        "a missing key, never the value as sent: {code}"
    );
    let first = net.key.clone().unwrap();
    reader.record_fixture_rotation_check(first.address());
    block_on(reader.keep(first)).unwrap();
    tick(&reader_db);
    assert_eq!(read(&reader_db), Ok(Some(text(&expected))));
}

/// Contract: past the merge budget the write stands as sent, exactly as
/// plaintext Core falls back, and the reader reports `merge-fallback`.
#[test]
fn a_merge_past_the_budget_stands_as_sent_and_is_reported() {
    let net = Net::new(3, ColumnMergeStrategy::Text, false);
    for holder in &net.holders {
        holder.client.set_merge_budget(5);
    }
    let told = reports(&net.holders[2].client);
    let words = |f: &dyn Fn(usize) -> &'static str| -> String {
        (0..40).map(f).collect::<Vec<_>>().join(" ")
    };
    let base = words(&|_| "w");
    let row = net.insert(0, Some(&base));
    net.sync_all();
    // Edits interleaved through the whole text: the diff takes real work.
    let left = words(&|i| if i % 4 == 1 { "L" } else { "w" });
    let right = words(&|i| if i % 4 == 3 { "R" } else { "w" });
    net.concurrent(row, Some(&left), Some(&right));
    let expected = jazz_text::try_merge3_within(net.format(), &base, &left, &right, 5)
        .unwrap_or_else(|| right.clone());
    assert_eq!(expected, right, "the budget is overrun");
    assert_eq!(net.read(2, row), Ok(Some(right)));
    net.holders[2].client.flush_reports();
    assert!(
        told.borrow()
            .iter()
            .any(|r| matches!(r, jazz_e2ee_client::Report::MergeFallback { id, .. } if *id == row)),
        "merge-fallback reported: {:?}",
        told.borrow()
    );
}

// ---- one test per fix the review's revert-checks found unpinned ----

impl Net {
    /// Holder `i` writes `row`'s body twice in one commit (a chain).
    fn write_twice(&self, i: usize, row: RowUuid, first: &str, second: &str) {
        let db = &self.holders[i].db;
        let tx = block_on(db.mergeable_tx()).unwrap();
        for text in [first, second] {
            block_on(tx.update(
                "docs",
                row,
                BTreeMap::from([("body".to_owned(), self.body(Some(text)))]),
                Default::default(),
            ))
            .unwrap();
        }
        block_on(tx.commit()).unwrap();
    }

    /// One round of ticks: holder `i`, then the authority, then `i` again.
    fn round(&self, i: usize) {
        block_on(self.holders[i].db.tick()).unwrap();
        block_on(self.server.tick()).unwrap();
        block_on(self.holders[i].db.tick()).unwrap();
    }
}

/// Contract: a commit that writes the cell twice is folded as plaintext
/// Core folds it (E2EE §5.7, "Chain"): merge(base, held, c1), then
/// merge(c1, m1, sent) — which here differs from merge(base, held, sent).
#[test]
fn a_chained_commit_is_folded_as_plaintext_core_folds_it() {
    let net = Net::new(3, ColumnMergeStrategy::Text, false);
    // Found by search: the fold keeps one inserted "X" fewer than a single merge.
    let (base, held, c1, sent) = ("a b c d", "X a b c d", "X a b c d", "X X a b c d");
    let row = net.insert(0, Some(base));
    net.sync_all();
    net.write(0, row, Some(held));
    net.write_twice(1, row, c1, sent);
    net.sync(&[0]);
    net.sync(&[1]);
    net.sync_all();
    let format = net.format();
    let m1 = jazz_text::merge3(format, base, held, c1);
    let folded = jazz_text::merge3(format, c1, &m1, sent);
    assert_ne!(
        folded,
        jazz_text::merge3(format, base, held, sent),
        "the schedule must make the chain matter"
    );
    for i in 0..3 {
        assert_eq!(net.read(i, row), Ok(Some(folded.clone())), "holder {i}");
    }
}

/// Contract: a device restarted offline restores the annotation of an
/// image whose origin is an earlier mark (a later version wrote another
/// column): without it the cell could only read `merge-pending`.
#[test]
fn an_offline_restart_restores_an_origin_at_an_earlier_mark() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("one two three"));
    net.sync_all();
    net.concurrent(row, Some("zero one two three"), Some("one two three four"));
    // A later version that does not write the body: the cell's origin
    // stays the mark.
    block_on(net.holders[0].db.update(
        "docs",
        row,
        BTreeMap::from([("title".to_owned(), text("renamed"))]),
        Default::default(),
    ))
    .unwrap();
    net.sync_all();
    let expected = jazz_text::merge3(
        net.format(),
        "one two three",
        "zero one two three",
        "one two three four",
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reader.db");
    let store = Rc::new(MemoryStore::new());
    let read = |db: &Db| {
        let rows = block_on(db.all(
            &db.prepare_query(&Query::from("docs")).unwrap(),
            common::local(),
        ))
        .unwrap();
        rows.iter()
            .find(|r| r.row_uuid() == row)
            .map(|r| r.cell("body"))
    };
    {
        let (client, db) = net.device(store.clone(), Some(&path), 9);
        let upstream = link(&net.server, &db);
        let _docs = block_on(db.subscribe(
            &db.prepare_query(&Query::from("docs")).unwrap(),
            Default::default(),
        ))
        .unwrap();
        for _ in 0..24 {
            block_on(db.tick()).unwrap();
            block_on(net.server.tick()).unwrap();
        }
        assert!(block_on(client.prepare(&db)).unwrap());
        let held = net.key.clone().unwrap();
        client.record_fixture_rotation_check(held.address());
        block_on(client.keep(held)).unwrap();
        for _ in 0..12 {
            block_on(db.tick()).unwrap();
            block_on(net.server.tick()).unwrap();
        }
        assert_eq!(read(&db), Some(Some(text(&expected))), "online");
        block_on(client.keep_merge_annotations()).unwrap();
        assert!(db.detach_connection(&upstream));
    }
    let (client, db) = net.device(store, Some(&path), 9);
    block_on(client.restore_merge_annotations(&db)).unwrap();
    assert!(block_on(client.prepare(&db)).unwrap());
    assert_eq!(read(&db), Some(Some(text(&expected))), "restarted offline");
}

/// Contract: a null `held` decides the merge before `base` is read, as in
/// plaintext Core: a reader without the key of `base` still reads the
/// write as sent, never `key-pending`.
#[test]
fn a_null_held_decides_without_the_base_key() {
    let net = Net::new(3, ColumnMergeStrategy::Text, true);
    let row = net.insert(0, Some("seed"));
    net.sync_all();
    // The base is written under another key of the space, which the
    // holders lack.
    let other = {
        let address = common::address(&net.holders[1].db, net.space);
        new_space_key(&net.holders[1].client.device().unwrap(), &address)
    };
    let (writer, writer_db) = net.device(Rc::new(MemoryStore::new()), None, 5);
    let _writer_link = link(&net.server, &writer_db);
    let _writer_docs = block_on(writer_db.subscribe(
        &writer_db.prepare_query(&Query::from("docs")).unwrap(),
        Default::default(),
    ))
    .unwrap();
    let tick = |db: &Db| {
        for _ in 0..12 {
            block_on(db.tick()).unwrap();
            block_on(net.server.tick()).unwrap();
        }
        block_on(db.tick()).unwrap();
    };
    tick(&writer_db);
    assert!(block_on(writer.prepare(&writer_db)).unwrap());
    writer.record_fixture_rotation_check(other.address());
    block_on(writer.keep(other)).unwrap();
    tick(&writer_db);
    block_on(writer_db.update(
        "docs",
        row,
        BTreeMap::from([(
            "body".to_owned(),
            net.body(Some("written under the other key")),
        )]),
        Default::default(),
    ))
    .unwrap();
    tick(&writer_db);
    net.sync_all();
    // Concurrently: a clear, then an edit over the other key's base.
    net.write(0, row, None);
    net.write(1, row, Some("edited"));
    net.sync(&[0]);
    net.sync(&[1]);
    net.sync_all();
    assert_eq!(net.read(2, row), Ok(Some("edited".to_owned())));
}

/// Contract: a writer's accepted commit carries the annotation of every
/// marked cell of the rows it wrote, not only the cells it marked: right
/// after its fate, its own image of the row reads the merged body.
#[test]
fn a_writer_reads_the_merge_right_after_writing_another_column() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("one two three"));
    net.sync_all();
    net.concurrent(row, Some("zero one two three"), Some("one two three four"));
    let expected = jazz_text::merge3(
        net.format(),
        "one two three",
        "zero one two three",
        "one two three four",
    );
    assert_eq!(net.read(0, row), Ok(Some(expected.clone())));
    block_on(net.holders[0].db.update(
        "docs",
        row,
        BTreeMap::from([("title".to_owned(), text("renamed"))]),
        Default::default(),
    ))
    .unwrap();
    // One round: the write goes up and its fate comes back, nothing more.
    net.round(0);
    assert_eq!(net.read(0, row), Ok(Some(expected)));
}

/// Contract: a `LocalOnly` read asks the upstream for nothing (E2EE §4.6);
/// a `LocalFirst` read asks for the missing inputs; and once answers
/// arrive, what is still missing may be asked for again.
#[test]
fn local_only_reads_fetch_nothing_and_answers_clear_the_fetches() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("one two three"));
    net.sync_all();
    net.concurrent(row, Some("one 2 three"), Some("one two 3"));
    let (client, db) = net.device(Rc::new(MemoryStore::new()), None, 7);
    let _upstream = link(&net.server, &db);
    for _ in 0..12 {
        block_on(db.tick()).unwrap();
        block_on(net.server.tick()).unwrap();
    }
    assert!(block_on(client.prepare(&db)).unwrap());
    let held = net.key.clone().unwrap();
    client.record_fixture_rotation_check(held.address());
    block_on(client.keep(held)).unwrap();
    let query = db.prepare_query(&Query::from("docs")).unwrap();
    let docs = block_on(db.subscribe(&query, Default::default())).unwrap();
    block_on(db.tick()).unwrap();
    block_on(net.server.tick()).unwrap();
    block_on(db.tick()).unwrap();
    drop(docs);
    db.forget_merge_fetches_for_test();
    let rows = block_on(db.all(&query, ReadOpts::for_read_tier(ReadTier::LocalOnly))).unwrap();
    assert!(rows.iter().all(|r| r.row_uuid() != row), "merge-pending");
    assert_eq!(
        db.merge_fetches_in_flight_for_test(),
        0,
        "LocalOnly asks for nothing"
    );
    let _ = block_on(db.all(&query, ReadOpts::for_read_tier(ReadTier::LocalFirst)));
    assert!(
        db.merge_fetches_in_flight_for_test() > 0,
        "LocalFirst asks for the inputs"
    );
    for _ in 0..12 {
        block_on(db.tick()).unwrap();
        block_on(net.server.tick()).unwrap();
    }
    assert_eq!(
        db.merge_fetches_in_flight_for_test(),
        0,
        "answers arrived: nothing is held back from asking again"
    );
}

// ---- reads that wait for the server (E2EE §4.6) ----

/// A key holder that reads through the binding entry point, with the
/// runtime's waiting reader registered.
struct Waiting {
    /// The runtime: its waiting reader holds it weakly.
    _client: Rc<E2eeClient>,
    binding: jazz::binding_host::Binding,
    link: Option<Upstream>,
}

impl Net {
    /// Another of alice's devices on `store` and a database at `path`,
    /// holding the project's key, linked when `online`, its reads that
    /// wait run through the runtime's waiting reader. It holds no doc yet:
    /// a read brings the row, its inputs only when asked for.
    fn waiting(
        &self,
        store: Rc<dyn jazz_e2ee_client::PrivateStore>,
        path: &std::path::Path,
        online: bool,
    ) -> Waiting {
        let (client, db) = self.device(store, Some(path), 9);
        let client = Rc::new(client);
        let link = online.then(|| link(&self.server, &db));
        if online {
            for _ in 0..3 {
                for _ in 0..12 {
                    block_on(db.tick()).unwrap();
                    block_on(self.server.tick()).unwrap();
                }
                block_on(db.tick()).unwrap();
                if block_on(client.prepare(&db)).unwrap() {
                    break;
                }
            }
            let held = self.key.clone().unwrap();
            client.record_fixture_rotation_check(held.address());
            block_on(client.keep(held)).unwrap();
        } else {
            block_on(client.restore_merge_annotations(&db)).unwrap();
            assert!(
                block_on(client.prepare(&db)).unwrap(),
                "identities from the store"
            );
        }
        let binding = block_on(jazz::binding_host::Binding::new(db, identity(9), false)).unwrap();
        binding.set_waiting_reader(Some(client.waiting_reader(&binding.db, None)));
        Waiting {
            _client: client,
            binding,
            link,
        }
    }
}

/// What a read through the binding answered for `row`'s body: `Err` with
/// the code when it left the row out, `Ok(None)` when it has no such row.
fn body_of(
    (bytes, unreadable, _): (Vec<u8>, Vec<jazz::db::UnreadableRow>, Option<u64>),
    row: RowUuid,
) -> Result<Option<Value>, &'static str> {
    if let Some(left) = unreadable.iter().find(|u| u.id == row) {
        return Err(left.code);
    }
    Ok(jazz::binding_codec::decode_rows(&bytes)
        .unwrap()
        .into_iter()
        .flat_map(|batch| batch.rows)
        .find(|r| r.row_id == row)
        .and_then(|r| r.cells.get("body").cloned()))
}

impl Waiting {
    /// A one-shot read of every doc with `tier`, the authority answering
    /// while linked.
    fn read(&self, server: &Db, tier: &str, row: RowUuid) -> Result<Option<Value>, &'static str> {
        let query = postcard::to_allocvec(&Query::from("docs")).unwrap();
        let read = self
            .binding
            .all_reporting(
                query,
                &serde_json::json!({ "tier": tier }),
                None,
                None,
                None,
            )
            .unwrap();
        body_of(
            common::drive(server, &[&self.binding.db], read).unwrap(),
            row,
        )
    }
}

/// Two offline edits of `row`, the second marked; the authority holds the
/// merge's inputs, and `expected` is their merge.
fn marked_merge(net: &Net) -> (RowUuid, String) {
    let row = net.insert(0, Some("one two three"));
    net.sync_all();
    net.write(0, row, Some("zero one two three"));
    net.write(1, row, Some("one two three four"));
    net.sync(&[0]);
    net.sync(&[1]);
    net.sync_all();
    let expected = jazz_text::merge3(
        net.format(),
        "one two three",
        "zero one two three",
        "one two three four",
    );
    (row, expected)
}

/// Contract (E2EE §4.6, Joe's disconnect criterion): a `Remote` read by a
/// device that holds neither the row nor its merge inputs answers the
/// merge, not `merge-pending`: between its runs it waits for the inputs it
/// asked for, within its own bound, and keeps their annotations in the
/// private store (the cell's origin is a mark below its image, so a
/// restart needs the annotation). So the same read answers the same disconnected, and
/// after a restart while still offline, with nothing fetched since.
///
/// ```text
/// reader ──Remote read──► run: row arrives, inputs missing (merge-pending)
///          └─ wait for the inputs, keep annotations ──► run again: merge
/// disconnect ──► LocalOnly read: merge
/// restart offline ──► LocalOnly and LocalFirst reads: merge
/// ```
#[test]
fn a_waiting_read_answers_the_merge_and_reads_it_the_same_offline_and_after_a_restart() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let (row, expected) = marked_merge(&net);
    // A later version that does not write the body: the cell's origin is
    // the earlier mark, which only its annotation tells a restarted device.
    block_on(net.holders[0].db.update(
        "docs",
        row,
        BTreeMap::from([("title".to_owned(), text("renamed"))]),
        Default::default(),
    ))
    .unwrap();
    net.sync_all();
    let merged = Ok(Some(text(&expected)));

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reader.db");
    let store = Rc::new(MemoryStore::new());
    {
        let mut reader = net.waiting(store.clone(), &path, true);
        assert_eq!(reader.read(&net.server, "remote", row), merged, "online");
        let link = reader.link.take().unwrap();
        assert!(reader.binding.db.detach_connection(&link));
        assert_eq!(
            reader.read(&net.server, "local-only", row),
            merged,
            "disconnected"
        );
    }
    let reader = net.waiting(store, &path, false);
    assert_eq!(
        reader.read(&net.server, "local-only", row),
        merged,
        "restarted offline"
    );
    assert_eq!(
        reader.read(&net.server, "local-first", row),
        merged,
        "restarted offline, local first"
    );
}

/// Contract: without a waiting reader the same `Remote` read answers as an
/// ordinary read does: the row left out `merge-pending` (never as sent),
/// and its merge once the inputs it asked for arrive.
#[test]
fn without_a_waiting_reader_a_remote_read_leaves_the_row_merge_pending() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let (row, expected) = marked_merge(&net);
    let dir = tempfile::tempdir().unwrap();
    let reader = net.waiting(Rc::new(MemoryStore::new()), &dir.path().join("r.db"), true);
    reader.binding.set_waiting_reader(None);
    assert_eq!(
        reader.read(&net.server, "remote", row),
        Err("merge-pending")
    );
    assert_eq!(
        reader.read(&net.server, "remote", row),
        Ok(Some(text(&expected)))
    );
}

/// Contract: a subscription whose opening waits for the server opens with
/// the merge, not with the row left out `merge-pending`.
#[test]
fn a_waiting_subscription_opens_with_the_merge() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let (row, expected) = marked_merge(&net);
    let dir = tempfile::tempdir().unwrap();
    let reader = net.waiting(Rc::new(MemoryStore::new()), &dir.path().join("r.db"), true);
    let query = postcard::to_allocvec(&Query::from("docs")).unwrap();
    let mut stream = reader
        .binding
        .subscribe(
            &query,
            &serde_json::json!({ "tier": "local-first", "first_load_remote_wait_ms": 30_000 }),
            None,
            None,
        )
        .unwrap();
    let opening = (0..2_000)
        .find_map(|_| {
            let event = stream.try_next_event();
            if event.is_none() {
                block_on(reader.binding.db.tick()).unwrap();
                block_on(net.server.tick()).unwrap();
            }
            event
        })
        .expect("the subscription opened");
    let jazz::db::SubscriptionEvent::Delta {
        added, unreadable, ..
    } = &opening
    else {
        panic!("{opening:?}");
    };
    assert!(
        unreadable.as_deref().unwrap_or_default().is_empty(),
        "{unreadable:?}"
    );
    let body = added
        .iter()
        .find(|r| r.row.row_uuid() == row)
        .and_then(|r| r.row.cell("body"));
    assert_eq!(body, Some(text(&expected)));
}

/// Contract (`INV-E2EE-MERGE-3`): a local unsettled version whose cell
/// matches no settled image this store can name (the one it stands over is
/// not here) reads `merge-pending`, never the stored bytes as sent.
#[test]
fn an_unsettled_version_over_an_image_this_store_cannot_name_reads_merge_pending() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let (row, expected) = marked_merge(&net);
    // Holder 0, offline, writes another column: an unsettled version that
    // carries the marked body unwritten.
    block_on(net.holders[0].db.update(
        "docs",
        row,
        BTreeMap::from([("title".to_owned(), text("renamed"))]),
        Default::default(),
    ))
    .unwrap();
    assert_eq!(
        net.read(0, row),
        Ok(Some(expected)),
        "the image it stands over"
    );
    net.holders[0].db.unnameable_merge_images_for_test(true);
    assert_eq!(
        net.read(0, row),
        Err("merge-pending"),
        "an image it cannot name"
    );
}

/// Contract: a waiting read cut at its deadline while the annotations of
/// the inputs it waited for are being saved loses none of them: the
/// runtime's next pass saves them, so a restart offline still reads the
/// merge (Joe's criterion holds when a save is slow).
#[test]
fn a_waiting_read_cut_during_its_annotation_save_loses_none() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let (row, expected) = marked_merge(&net);
    // The cell's origin is the mark below its image: a restart needs the
    // annotation.
    block_on(net.holders[0].db.update(
        "docs",
        row,
        BTreeMap::from([("title".to_owned(), text("renamed"))]),
        Default::default(),
    ))
    .unwrap();
    net.sync_all();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reader.db");
    let memory = MemoryStore::new();
    let stalled = Rc::new(std::cell::Cell::new(false));
    let store = {
        let stalled = Rc::clone(&stalled);
        Rc::new(jazz_e2ee_client::testing::StoreWithSaveHook::new(
            memory.clone(),
            move |_, _, _, _| {
                if stalled.get() {
                    Box::pin(futures::future::pending())
                } else {
                    Box::pin(async { Ok(()) })
                }
            },
        ))
    };
    {
        let reader = net.waiting(store, &path, true);
        stalled.set(true);
        let query = postcard::to_allocvec(&Query::from("docs")).unwrap();
        let read = reader
            .binding
            .all_reporting(
                query,
                &serde_json::json!({ "tier": "local-first", "first_load_remote_wait_ms": 1_500 }),
                None,
                None,
                None,
            )
            .unwrap();
        // Driven until the read's deadline cuts its wait.
        let mut read = std::pin::pin!(read);
        let started = std::time::Instant::now();
        let answer = loop {
            if let Some(answer) = futures::FutureExt::now_or_never(read.as_mut()) {
                break answer.unwrap();
            }
            assert!(
                started.elapsed() < std::time::Duration::from_secs(20),
                "the read never answered"
            );
            block_on(reader.binding.db.tick()).unwrap();
            block_on(net.server.tick()).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(5));
        };
        let answered = body_of(answer, row);
        assert!(
            answered == Ok(Some(text(&expected))) || answered == Err("merge-pending"),
            "never as sent: {answered:?}"
        );
        // The save goes through on the runtime's next pass.
        stalled.set(false);
        block_on(reader._client.keep_merge_annotations()).unwrap();
    }
    let reader = net.waiting(Rc::new(memory), &path, false);
    assert_eq!(
        reader.read(&net.server, "local-only", row),
        Ok(Some(text(&expected))),
        "restarted offline"
    );
}

/// Contract: a waiting read waits again after each run while rows stay
/// `merge-pending` and its run asked for more. Here two more offline
/// edits are marked while the read waits for the first mark's inputs: its
/// second run finds the new mark, and it waits again for that mark's
/// inputs, then answers the merge of all three edits.
#[test]
fn a_waiting_read_waits_again_for_a_mark_its_next_run_finds() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let (row, _) = marked_merge(&net);
    // The next pair of offline edits, sent only once the read waits.
    net.write(0, row, Some("zero one two three four five"));
    net.write(1, row, Some("minus zero one two three four"));
    let dir = tempfile::tempdir().unwrap();
    let reader = net.waiting(Rc::new(MemoryStore::new()), &dir.path().join("r.db"), true);
    let db = &reader.binding.db;
    let answers = db.merge_answers_received();
    let query = postcard::to_allocvec(&Query::from("docs")).unwrap();
    let read = reader
        .binding
        .all_reporting(
            query,
            &serde_json::json!({ "tier": "remote" }),
            None,
            None,
            None,
        )
        .unwrap();
    let mut read = std::pin::pin!(read);
    let mut edited = false;
    let answer = (0..4_000)
        .find_map(|_| {
            let answer = futures::FutureExt::now_or_never(read.as_mut());
            if answer.is_none() {
                if !edited && db.merge_answers_received() > answers {
                    edited = true;
                    net.sync(&[0]);
                    net.sync(&[1]);
                }
                block_on(db.tick()).unwrap();
                block_on(net.server.tick()).unwrap();
            }
            answer
        })
        .expect("the read answered")
        .unwrap();
    assert!(edited, "the edits landed while the read waited");
    assert!(
        db.merge_answers_received() >= answers + 2,
        "it waited for a second answer"
    );
    net.sync_all();
    let expected = net.read(0, row);
    assert!(matches!(expected, Ok(Some(_))), "{expected:?}");
    assert_eq!(
        body_of(answer, row),
        expected.map(|body| body.map(|body| text(&body)))
    );
}

/// Contract: the same for a subscription whose opening waits: its hold
/// waits again for the mark its re-run result finds, and the opening lists
/// the merge of all three edits.
#[test]
fn a_waiting_subscription_waits_again_for_a_mark_its_result_finds() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let (row, _) = marked_merge(&net);
    net.write(0, row, Some("zero one two three four five"));
    net.write(1, row, Some("minus zero one two three four"));
    let dir = tempfile::tempdir().unwrap();
    let reader = net.waiting(Rc::new(MemoryStore::new()), &dir.path().join("r.db"), true);
    let db = &reader.binding.db;
    let answers = db.merge_answers_received();
    let query = postcard::to_allocvec(&Query::from("docs")).unwrap();
    let mut stream = reader
        .binding
        .subscribe(
            &query,
            &serde_json::json!({ "tier": "local-first", "first_load_remote_wait_ms": 30_000 }),
            None,
            None,
        )
        .unwrap();
    let mut edited = false;
    let opening = (0..4_000)
        .find_map(|_| {
            let event = stream.try_next_event();
            if event.is_none() {
                if !edited && db.merge_answers_received() > answers {
                    edited = true;
                    net.sync(&[0]);
                    net.sync(&[1]);
                }
                block_on(db.tick()).unwrap();
                block_on(net.server.tick()).unwrap();
            }
            event
        })
        .expect("the subscription opened");
    assert!(edited, "the edits landed while the opening waited");
    net.sync_all();
    let expected = net.read(0, row).unwrap().map(|body| text(&body));
    let jazz::db::SubscriptionEvent::Delta {
        added, unreadable, ..
    } = &opening
    else {
        panic!("{opening:?}");
    };
    assert!(
        unreadable.as_deref().unwrap_or_default().is_empty(),
        "{unreadable:?}"
    );
    let body = added
        .iter()
        .find(|r| r.row.row_uuid() == row)
        .and_then(|r| r.row.cell("body"));
    assert_eq!(body, expected);
}

/// Contract: two saves of merge annotations that overlap (a waiting read's
/// and the runtime's pass) keep the newer annotation of a cell, whichever
/// gets the documents lock first: the older snapshot never overwrites it,
/// so a restart offline does not read a resolved mark as pending again.
///
/// ```text
/// key save holds the lock (stalled)
/// pass:  note Pending ─ keep ──────────── waits for the lock ──┐ (woken, polled last)
/// read:  note Resolved ─ keep ── takes the lock first, saves ──┘
/// ```
#[test]
fn overlapping_annotation_saves_keep_the_newer_annotation() {
    use jazz::db::{CellOrigin, MergeAnnotation};
    use std::task::{Context, Poll, Waker};
    let net = Net::new(1, ColumnMergeStrategy::Text, false);
    let memory = MemoryStore::new();
    // A key save holds the documents lock until released.
    let released = Rc::new(std::cell::Cell::new(true));
    let store = {
        let released = Rc::clone(&released);
        Rc::new(jazz_e2ee_client::testing::StoreWithSaveHook::new(
            memory.clone(),
            move |_, doc, _, _| {
                let stalls = doc != "merge-annotations";
                let released = Rc::clone(&released);
                Box::pin(std::future::poll_fn(move |_| {
                    if !stalls || released.get() {
                        Poll::Ready(Ok(()))
                    } else {
                        Poll::Pending
                    }
                }))
            },
        ))
    };
    let (client, db) = net.device(store, None, 9);
    let (docs, body) = db.stored_column_for_test("docs", "body");
    let row = RowUuid::from_bytes([0xd0; 16]);
    let annotation = |origin: CellOrigin| MergeAnnotation {
        table: docs.clone(),
        id: *row.0.as_bytes(),
        key: Vec::new(),
        at: 100,
        column: body.clone(),
        origin,
    };
    let hooks = client.hooks();
    let mut cx = Context::from_waker(Waker::noop());
    {
        released.set(false);
        let held = net.key.clone().unwrap();
        client.record_fixture_rotation_check(held.address());
        let mut key_save = std::pin::pin!(client.keep(held));
        assert!(
            key_save.as_mut().poll(&mut cx).is_pending(),
            "the key save holds the lock"
        );
        // The runtime's pass: the mark as pending, waiting for the lock.
        hooks.merge_annotations_received(&[annotation(CellOrigin::Pending(Vec::new(), 100))]);
        let mut older = std::pin::pin!(client.keep_merge_annotations());
        assert!(older.as_mut().poll(&mut cx).is_pending());
        // It is resolved meanwhile.
        hooks.merge_annotations_received(&[annotation(CellOrigin::Resolved(Vec::new(), 100))]);
        released.set(true);
        assert!(key_save.as_mut().poll(&mut cx).is_ready());
        // A waiting read's keep takes the free lock before the woken pass.
        let mut newer = std::pin::pin!(client.keep_merge_annotations());
        let mut newer_done = newer.as_mut().poll(&mut cx).is_ready();
        let mut older_done = false;
        for _ in 0..100 {
            if !older_done {
                older_done = older.as_mut().poll(&mut cx).is_ready();
            }
            if !newer_done {
                newer_done = newer.as_mut().poll(&mut cx).is_ready();
            }
        }
        assert!(older_done && newer_done);
    }
    drop((hooks, client, db));

    let (client, db) = net.device(Rc::new(memory), None, 9);
    block_on(client.restore_merge_annotations(&db)).unwrap();
    assert_eq!(
        db.received_origin_for_test("docs", row, &[], "body", 100)
            .unwrap(),
        Some(CellOrigin::Resolved(Vec::new(), 100))
    );
}

/// Says of every earlier version of a marked cell in `message` that its
/// value comes from that same mark: the mark's inputs then lead back to it.
fn mark_origins_in_a_cycle(message: &mut SyncMessage) {
    let SyncMessage::Rows { images, merges, .. } = message else {
        return;
    };
    let mut cycles = Vec::new();
    for mark in merges.iter() {
        for image in images.iter() {
            let at = image.at.seq;
            if (&image.table, image.id, &image.key) == (&mark.table, mark.id, &mark.key)
                && image.at.accepted()
                && at < mark.at
            {
                let mut cycle = mark.clone();
                cycle.at = at;
                cycles.push(cycle);
            }
        }
    }
    merges.extend(cycles);
}

/// Contract: a server that says a merge's inputs come from the merge itself
/// cannot make a reader order the marks forever: the read ends, and leaves
/// the row out as `merge-pending` rather than showing it as sent. The same
/// rows from an honest server read as the merge.
///
/// ```text
/// server ──mark m, inputs' origin: m──► carol ──read──► merge-pending
/// ```
#[test]
fn a_merge_whose_inputs_lead_back_to_it_ends_the_read() {
    let net = Net::new(2, ColumnMergeStrategy::Text, false);
    let row = net.insert(0, Some("hello world"));
    net.sync_all();
    net.concurrent(row, Some("hello brave world"), Some("hello world!"));
    let read_from = |node: u8, changed: fn(&mut SyncMessage)| {
        let (client, db) = net.device(Rc::new(MemoryStore::new()), None, node);
        let _upstream = link_changed(&net.server, &db, changed);
        let tick = || {
            for _ in 0..12 {
                block_on(db.tick()).unwrap();
                block_on(net.server.tick()).unwrap();
            }
            block_on(db.tick()).unwrap();
        };
        tick();
        assert!(block_on(client.prepare(&db)).unwrap());
        let held = net.key.clone().unwrap();
        client.record_fixture_rotation_check(held.address());
        block_on(client.keep(held)).unwrap();
        let query = db.prepare_query(&Query::from("docs")).unwrap();
        let _docs = block_on(db.subscribe(&query, Default::default())).unwrap();
        tick();
        // The first read asks for what it lacks; the second has it.
        for _ in 0..2 {
            block_on(db.all(&query, common::local())).unwrap();
            tick();
        }
        let bytes = postcard::to_allocvec(&Query::from("docs")).unwrap();
        let (_, unreadable) = block_on(db.all_serialized_query_reporting(
            &bytes,
            ReadOpts::for_read_tier(ReadTier::LocalOnly),
            None,
            None,
            None,
        ))
        .unwrap();
        let rows = block_on(db.all(&query, common::local())).unwrap();
        (
            rows.iter()
                .find(|r| r.row_uuid() == row)
                .and_then(|r| r.cell("body")),
            unreadable.iter().find(|u| u.id == row).map(|u| u.code),
        )
    };
    assert_eq!(
        read_from(7, |_| {}),
        (Some(text("hello brave world!")), None),
        "an honest server"
    );
    assert_eq!(
        read_from(8, mark_origins_in_a_cycle),
        (None, Some("merge-pending"))
    );
}
