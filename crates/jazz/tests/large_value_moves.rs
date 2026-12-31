//! Large values that change columns: one update may move a value to a column
//! another schema version added, swap two, or write a row its transaction
//! already wrote. Every cell keeps its value, every count matches the cells,
//! and a value no cell holds any more is deleted.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::rc::Rc;

use crate::common::{allow_all_policies, compile_schema};
use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, InsertOptions, ReadOpts, SyncMessage, Transport,
    TransportError, Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{LensOp, MigrationLens, TableLens};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    ColumnMergeStrategy, ColumnType, OpenTransactionId, SchemaBuilder, TableName,
    TableSchemaBuilder,
};

/// `a` and `b` came with the table, `c` and `d` each with a migration.
const COLUMNS: [&str; 4] = ["a", "b", "c", "d"];
const VERSIONS: usize = 3;
const EMPTY: Value = Value::Nullable(None);

/// What the columns of a store hold.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Text,
    Bytes,
    Json,
    /// Text that merges, stored as a large value from 4 KiB up.
    Merged,
}

thread_local! {
    static KIND: Cell<Kind> = const { Cell::new(Kind::Text) };
}

fn schema(version: usize) -> JazzSchema {
    let kind = KIND.get();
    let column_type = match kind {
        Kind::Text | Kind::Merged => ColumnType::Text,
        Kind::Bytes => ColumnType::Bytea,
        Kind::Json => ColumnType::Json { schema: None },
    };
    let columns = &COLUMNS[..version + 2];
    let table = columns
        .iter()
        .fold(TableSchemaBuilder::new("docs"), |table, column| {
            table.nullable_column(column, column_type.clone())
        });
    let table = table.policies(allow_all_policies());
    let mut schema = SchemaBuilder::new().table(table).build();
    if kind == Kind::Merged {
        let table = schema.get_mut(&TableName::new("docs")).unwrap();
        for column in &mut table.columns.columns {
            *column = column.clone().merge_strategy(ColumnMergeStrategy::Text);
        }
    }
    compile_schema(&schema)
}

fn open_at(path: &Path, node: u8, version: usize) -> Db {
    let schemas: Vec<JazzSchema> = (0..=version).map(schema).collect();
    let lenses = (0..version)
        .map(|n| {
            let ops = vec![LensOp::AddColumn {
                column: COLUMNS[n + 2].into(),
                default: EMPTY,
            }];
            let table = TableLens {
                source_table: "docs".into(),
                target_table: "docs".into(),
                ops,
            };
            let (from, to) = (schemas[n].version_id(), schemas[n + 1].version_id());
            MigrationLens::new(from, to, vec![table]).unwrap()
        })
        .collect();
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author: AuthorSubject::SYSTEM,
    };
    let config = DbConfig::new(schemas[version].clone(), identity)
        .with_migrations(schemas[..version].to_vec(), lenses);
    block_on(Db::open_at(config, path, FileOptions::default())).unwrap()
}

/// A store that held each schema version in turn.
fn open(path: &Path, node: u8) -> Db {
    if !path.exists() {
        for version in 0..VERSIONS - 1 {
            drop(open_at(path, node, version));
        }
    }
    open_at(path, node, VERSIONS - 1)
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

/// A text of its own for each `n`, stored as a large value.
fn large(n: u64) -> String {
    (0..11_000).map(|i| format!("{n}.{i} ")).collect()
}

fn some(text: &str) -> Value {
    Value::Nullable(Some(Box::new(match KIND.get() {
        Kind::Text | Kind::Merged => Value::String(text.to_owned()),
        Kind::Bytes => Value::Bytes(text.as_bytes().to_vec()),
        Kind::Json => Value::String(format!("\"{text}\"")),
    })))
}

type Cells = BTreeMap<String, Value>;

fn cells(pairs: &[(&str, Option<&str>)]) -> Cells {
    pairs
        .iter()
        .map(|(column, text)| ((*column).to_owned(), text.map_or(EMPTY, some)))
        .collect()
}

#[derive(Clone, Copy, Debug)]
enum Write {
    Insert,
    Update,
    Upsert,
}

/// One transaction of `writes`, in order.
fn commit(db: &Db, writes: &[(Write, u8, Cells)]) -> Result<(), String> {
    let id = OpenTransactionId::new();
    block_on(db.begin_mergeable(id)).unwrap();
    let tx = db.tx_ref(id);
    for (write, n, cells) in writes {
        let cells = cells.clone();
        let done = match write {
            Write::Insert => {
                let options = InsertOptions {
                    row_id: Some(row(*n)),
                    ..Default::default()
                };
                block_on(tx.insert("docs", cells, options)).map(drop)
            }
            Write::Update => {
                block_on(tx.update("docs", row(*n), cells, Default::default())).map(drop)
            }
            Write::Upsert => {
                block_on(tx.upsert("docs", row(*n), cells, Default::default())).map(drop)
            }
        };
        if let Err(error) = done {
            db.abandon_transaction_handle(id).unwrap();
            return Err(error.message.to_string());
        }
    }
    block_on(db.commit_mergeable_handle(id))
        .map(drop)
        .map_err(|error| error.message.to_string())
}

/// Each row's cells, absent ones as [`EMPTY`].
fn read(db: &Db) -> BTreeMap<RowUuid, Cells> {
    let query = db.prepare_query(&Query::from("docs")).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    rows.iter()
        .map(|found| {
            let cells = COLUMNS
                .iter()
                .map(|column| ((*column).to_owned(), found.cell(column).unwrap_or(EMPTY)));
            (found.row_uuid(), cells.collect())
        })
        .collect()
}

/// Assert that each stored value is counted once per cell naming it. Returns
/// how many values are stored.
pub(crate) fn check_counts(path: &Path) -> usize {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut named: BTreeMap<i64, i64> = BTreeMap::new();
    for table in ["docs", "docs__h"] {
        let columns: Vec<String> = conn
            .prepare("SELECT name FROM pragma_table_info(?1) WHERE name LIKE '%~%'")
            .unwrap()
            .query_map([table], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(!columns.is_empty());
        for column in columns {
            let sql = format!(
                "SELECT \"{column}\" / 4096 FROM \"{table}\" WHERE typeof(\"{column}\") = 'integer'"
            );
            let mut statement = conn.prepare(&sql).unwrap();
            for id in statement.query_map([], |row| row.get(0)).unwrap() {
                *named.entry(id.unwrap()).or_default() += 1;
            }
        }
    }
    let counted: BTreeMap<i64, i64> = conn
        .prepare("SELECT id, refs FROM _jazz_lv_epoch")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(counted, named, "counts and cells");
    counted.len()
}

/// One end of an in-memory connection.
struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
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

struct Linked {
    client: Db,
    server: Db,
    _link: Upstream,
}

impl Linked {
    fn new(client: Db, server: Db) -> Self {
        let (up, down) = (
            Rc::new(RefCell::new(VecDeque::new())),
            Rc::new(RefCell::new(VecDeque::new())),
        );
        let link = block_on(client.connect_upstream(Box::new(Pipe {
            out: Rc::clone(&up),
            inbound: Rc::clone(&down),
        })));
        let accepted = server.accept_subscriber(
            Box::new(Pipe {
                out: down,
                inbound: up,
            }),
            AuthorSubject::SYSTEM,
        );
        block_on(accepted).unwrap();
        Self {
            client,
            server,
            _link: link,
        }
    }

    fn pump(&self) {
        for _ in 0..8 {
            block_on(self.client.tick()).unwrap();
            block_on(self.server.tick()).unwrap();
        }
    }
}

/// Run `writes` as one transaction on an authority, and on a client that
/// uploads it, over `before`; both hold `after`, now and once reopened.
fn check(before: Option<Cells>, writes: &[(Write, u8, Cells)], after: &Cells) {
    let expected = BTreeMap::from([(row(1), after.clone())]);
    let before: Vec<_> = before
        .into_iter()
        .map(|cells| (Write::Insert, 1, cells))
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let [alone, local, remote] =
        ["alone", "local", "remote"].map(|name| dir.path().join(format!("{name}.sqlite")));
    {
        let db = open(&alone, 1);
        block_on(db.set_authority()).unwrap();
        commit(&db, &before).unwrap();
        commit(&db, writes).unwrap();
        block_on(db.tick()).unwrap();
        assert_eq!(read(&db), expected, "{writes:?}");
    }
    {
        let linked = Linked::new(open(&local, 2), open(&remote, 3));
        block_on(linked.server.set_authority()).unwrap();
        commit(&linked.client, &before).unwrap();
        commit(&linked.client, writes).unwrap();
        assert_eq!(read(&linked.client), expected);
        // Closed before the server has it, the client still holds it.
        check_counts(&local);
        linked.pump();
        assert_eq!(read(&linked.client), expected);
        assert_eq!(read(&linked.server), expected);
    }
    for path in [&alone, &local, &remote] {
        check_counts(path);
        assert_eq!(read(&open(path, 1)), expected, "reopened");
    }
}

#[test]
fn a_value_moves_between_columns_of_different_versions() {
    let text = large(1);
    for from in COLUMNS {
        for to in COLUMNS.into_iter().filter(|to| *to != from) {
            let start = cells(&[(from, Some(&text)), (to, None)]);
            let moved = cells(&[(from, None), (to, Some(&text))]);
            let mut after = cells(&COLUMNS.map(|column| (column, None)));
            after.extend(moved.clone());
            let empty = Some(cells(&[]));
            for (before, first) in [
                (None, Write::Insert),
                (empty.clone(), Write::Update),
                (empty, Write::Upsert),
            ] {
                let writes = [(first, 1, start.clone()), (Write::Update, 1, moved.clone())];
                check(before, &writes, &after);
            }
            // Of a row an earlier transaction wrote.
            check(Some(start), &[(Write::Update, 1, moved)], &after);
        }
    }
}

#[test]
fn a_value_of_any_kind_moves_and_swaps() {
    let texts = [large(1), large(2)];
    for kind in [Kind::Bytes, Kind::Json, Kind::Merged] {
        KIND.set(kind);
        // Too short to be a large value of the other kinds.
        let len = if kind == Kind::Merged { 6_000 } else { 70_000 };
        let [x, y] = [0, 1].map(|n| Some(&texts[n][..len]));
        for (from, to) in [("a", "c"), ("c", "a"), ("d", "c")] {
            for other in [None, y] {
                let moved = cells(&[(from, other), (to, x)]);
                let writes = [
                    (Write::Insert, 1, cells(&[(from, x), (to, other)])),
                    (Write::Update, 1, moved.clone()),
                ];
                let mut after = cells(&COLUMNS.map(|column| (column, None)));
                after.extend(moved);
                check(None, &writes, &after);
            }
        }
    }
}

#[test]
fn values_swap_and_rotate_between_columns() {
    let texts = [large(1), large(2), large(3)];
    let [x, y, z] = [0, 1, 2].map(|n| Some(texts[n].as_str()));
    let rest = |used: &[(&str, Option<&str>)]| {
        let mut all = cells(&COLUMNS.map(|column| (column, None)));
        all.extend(cells(used));
        all
    };
    for (p, q) in [("a", "b"), ("a", "c"), ("c", "a"), ("c", "d"), ("d", "b")] {
        let swapped = [(p, y), (q, x)];
        let writes = [
            (Write::Insert, 1, cells(&[(p, x), (q, y)])),
            (Write::Update, 1, cells(&swapped)),
        ];
        check(None, &writes, &rest(&swapped));
    }
    for turned in [[y, z, x], [z, x, y], [x, x, x]] {
        let turned = [("a", turned[0]), ("c", turned[1]), ("d", turned[2])];
        let writes = [
            (Write::Insert, 1, cells(&[("a", x), ("c", y), ("d", z)])),
            (Write::Update, 1, cells(&turned)),
        ];
        check(None, &writes, &rest(&turned));
    }
}

/// A transaction undone after a move leaves the values as they were, and a
/// value nothing holds any more is deleted, moved or not.
#[test]
fn undone_moves_change_nothing_and_unused_values_are_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.sqlite");
    let (kept, moved) = (large(1), large(2));
    let db = open(&path, 1);
    block_on(db.set_authority()).unwrap();
    let start = cells(&[("a", None), ("c", Some(&kept))]);
    commit(&db, &[(Write::Insert, 1, start)]).unwrap();
    let before = read(&db);

    let writes = [
        (
            Write::Update,
            1,
            cells(&[("c", Some(&moved)), ("a", Some(&kept))]),
        ),
        (
            Write::Update,
            1,
            cells(&[("a", Some(&moved)), ("c", Some(&kept))]),
        ),
        (Write::Insert, 1, cells(&[])),
    ];
    assert!(commit(&db, &writes).is_err(), "row 1 exists");
    assert_eq!(read(&db), before);
    assert_eq!(check_counts(&path), 1);

    // Row 2 is written, moved and emptied in one transaction.
    let writes = [
        (Write::Insert, 2, cells(&[("c", Some(&moved))])),
        (Write::Update, 2, cells(&[("c", None), ("a", Some(&moved))])),
        (Write::Update, 2, cells(&[("a", None), ("c", None)])),
    ];
    commit(&db, &writes).unwrap();
    assert_eq!(check_counts(&path), 1, "the moved value is deleted");
}

/// Random transactions of moves, swaps and other writes, on a client and the
/// server it uploads to: both hold what a plain map does.
#[test]
fn random_moves_keep_every_value() {
    for seed in 0..12_u64 {
        // A new text each time, so that no other cell keeps it.
        let mut texts = (1..).map(large);
        let mut state = seed;
        let mut draw = |n: usize| {
            // SplitMix64.
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            ((z ^ (z >> 31)) % n as u64) as usize
        };
        let dir = tempfile::tempdir().unwrap();
        let (local, remote) = (dir.path().join("c.sqlite"), dir.path().join("s.sqlite"));
        let linked = Linked::new(open(&local, 2), open(&remote, 3));
        block_on(linked.server.set_authority()).unwrap();
        let mut held: BTreeMap<u8, Cells> = BTreeMap::new();
        for step in 0..12 {
            let mut writes = Vec::new();
            for _ in 0..1 + draw(4) {
                let n = 1 + draw(2) as u8;
                let any =
                    |draw: &mut dyn FnMut(usize) -> usize,
                     texts: &mut dyn Iterator<Item = String>| match draw(5) {
                        0 => EMPTY,
                        1 => some("4096"),
                        _ => some(&texts.next().unwrap()),
                    };
                let (write, cells) = match held.get(&n) {
                    None => (
                        Write::Insert,
                        COLUMNS
                            .map(|column| (column.to_owned(), any(&mut draw, &mut texts)))
                            .into(),
                    ),
                    Some(now) => {
                        let (p, q) = (COLUMNS[draw(4)], COLUMNS[draw(4)]);
                        let mut cells = Cells::from([(p.to_owned(), now[q].clone())]);
                        match draw(3) {
                            0 => cells.insert(q.to_owned(), now[p].clone()),
                            1 if p != q => cells.insert(q.to_owned(), EMPTY),
                            _ => cells.insert(q.to_owned(), any(&mut draw, &mut texts)),
                        };
                        (
                            if draw(3) == 0 {
                                Write::Upsert
                            } else {
                                Write::Update
                            },
                            cells,
                        )
                    }
                };
                held.entry(n).or_default().extend(cells.clone());
                writes.push((write, n, cells));
            }
            commit(&linked.client, &writes).unwrap();
            let expected: BTreeMap<_, _> = held
                .iter()
                .map(|(n, cells)| (row(*n), cells.clone()))
                .collect();
            let at = format!("seed {seed}, step {step}");
            assert_eq!(read(&linked.client), expected, "{at}");
            check_counts(&local);
            if draw(2) == 0 {
                linked.pump();
                assert_eq!(read(&linked.server), expected, "{at}");
                check_counts(&remote);
                check_counts(&local);
            }
        }
    }
}
