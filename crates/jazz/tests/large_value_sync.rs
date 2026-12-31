//! Chunked large values over sync: row images carry descriptors, replicas
//! pull chunks (prefetching indexed columns before the row is
//! installed), and clients push the nodes of their new values ahead of the
//! commit that references them (`SPEC/19_large_values.md`).

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::Rc;

use jazz::db::{
    AccessProof, Acting, BuiltOn, CellDelta, Db, DbConfig, DbIdentity, FirstLoad, InsertOptions,
    Outcome, ReadOpts, ReadSpan, ReadTier, RemoteLinkHint, SubscriptionStream, SyncCell,
    SyncMessage, Transport, TransportError, UpsertOptions, WireBase, WireChunk, WireDelta,
    WireError, WireKind, WireOp, WirePull, WireTarget, WireWrite, block_on, encode_frames,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::ReadViewSourceSpec;
use jazz::query::{OrderDirection, Query, col, eq, lit};
use jazz::records::Value;
use jazz::time::TxTime;
use jazz::tools::{
    CmpOp, ColumnMergeStrategy, ColumnType, HistoryPolicy, Operation, PolicyExpr, PolicyValue,
    SchemaBuilder, TableName, TableSchemaBuilder,
};
use jazz::tx::TxId;

use common::{allow_all_policies, compile_schema, exists, outer_eq, session_eq};

const LARGE: usize = 300 * 1024;

fn config(node: u8, author: AuthorSubject) -> DbConfig {
    config_with_photo_history(node, author, HistoryPolicy::Omitted)
}

/// [`config`], with `photos` under the history rule `photo_history`.
fn config_with_photo_history(
    node: u8,
    author: AuthorSubject,
    photo_history: HistoryPolicy,
) -> DbConfig {
    let docs = TableSchemaBuilder::new("docs")
        .column("body", ColumnType::Text)
        .column("blob", ColumnType::Bytea)
        .policies(allow_all_policies());
    let titled = TableSchemaBuilder::new("titled")
        .column("title", ColumnType::Text)
        .index_only(["title"])
        .policies(allow_all_policies());
    // Readable while any doc exists: its read policy reads `docs`.
    let notes = TableSchemaBuilder::new("notes")
        .column("text", ColumnType::Text)
        .policies(allow_all_policies().with_select(PolicyExpr::Exists {
            table: "docs".into(),
            condition: Box::new(PolicyExpr::True),
        }));
    // Readable as its note is: its read policy reads `notes`, and through
    // the note's, `docs`.
    let comments = TableSchemaBuilder::new("comments")
        .fk_column("note", "notes")
        .policies(allow_all_policies().with_select(PolicyExpr::Inherits {
            operation: Operation::Select,
            via_column: "note".into(),
            max_depth: None,
        }));
    // Reads that include their doc read `docs`.
    let links = TableSchemaBuilder::new("links")
        .fk_column("doc", "docs")
        .policies(allow_all_policies());
    // Writable by anyone, readable by no session.
    let drafts = TableSchemaBuilder::new("drafts")
        .column("body", ColumnType::Text)
        .policies(allow_all_policies().with_select(PolicyExpr::False));
    // Readable while `public`: a reader may see some of a row's versions
    // and not others.
    let shared = TableSchemaBuilder::new("shared")
        .column("body", ColumnType::Text)
        .column("public", ColumnType::Boolean)
        .policies(allow_all_policies().with_select(PolicyExpr::Cmp {
            column: "public".to_owned(),
            op: CmpOp::Eq,
            value: PolicyValue::Literal(jazz::tools::Value::Boolean(true)),
        }));
    // Readable by whoever a grant names: its read rests on another table,
    // and a grant can come after the photo's last version.
    let grants = TableSchemaBuilder::new("grants")
        .fk_column("photo", "photos")
        .column("reader", ColumnType::Text)
        .policies(allow_all_policies());
    let photos = TableSchemaBuilder::new("photos")
        .column("caption", ColumnType::Text)
        .column("image", ColumnType::Bytea)
        .policies(
            allow_all_policies()
                .with_select(exists(
                    "grants",
                    vec![
                        outer_eq("photo", "id"),
                        session_eq("reader", &["identity", "subject"]),
                    ],
                ))
                .with_history(photo_history),
        );
    // Its `body` merges concurrent text edits (SPEC 4 §4.3).
    let merged = TableSchemaBuilder::new("merged")
        .column("body", ColumnType::Text)
        .policies(allow_all_policies());
    let mut schema = SchemaBuilder::new()
        .table(docs)
        .table(titled)
        .table(notes)
        .table(comments)
        .table(links)
        .table(drafts)
        .table(merged)
        .table(shared)
        .table(grants)
        .table(photos)
        .build();
    for column in &mut schema
        .get_mut(&TableName::new("merged"))
        .unwrap()
        .columns
        .columns
    {
        *column = column.clone().merge_strategy(ColumnMergeStrategy::Text);
    }
    DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn open(node: u8, author: AuthorSubject) -> Db {
    block_on(Db::open(config(node, author))).unwrap()
}

/// [`open`], with `photos` under the history rule `photo_history`.
fn open_with_photo_history(node: u8, author: AuthorSubject, photo_history: HistoryPolicy) -> Db {
    block_on(Db::open(config_with_photo_history(
        node,
        author,
        photo_history,
    )))
    .unwrap()
}

fn user(n: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([n; 16])
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

fn text(seed: u64, len: usize) -> String {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (b'a' + (state % 26) as u8) as char
        })
        .collect()
}

/// A duplex that counts the chunk traffic it carries.
struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    log: Rc<RefCell<Vec<&'static str>>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        let kind = match &message {
            SyncMessage::ChunkRequests { .. } => "requests",
            SyncMessage::PushChunks { .. } => "push",
            SyncMessage::Chunks { .. } => "chunks",
            SyncMessage::Commit { .. } => "commit",
            _ => "other",
        };
        self.log.borrow_mut().push(kind);
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

type Log = Rc<RefCell<Vec<&'static str>>>;

/// Connect `client` to `server` as `identity`; the log records what both
/// sides sent, in order.
fn connect(server: &Db, client: &Db, identity: AuthorSubject) -> Log {
    connect_wires(server, client, identity).0
}

type Wire = Rc<RefCell<VecDeque<SyncMessage>>>;

/// [`connect`], also handing back the wire up to the server and the wire
/// down from it, to inject or inspect messages.
fn connect_wires(server: &Db, client: &Db, identity: AuthorSubject) -> (Log, Wire, Wire) {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let log = Rc::new(RefCell::new(Vec::new()));
    let _ = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        log: log.clone(),
    })));
    server
        .accept_subscriber(
            Box::new(Pipe {
                out: down.clone(),
                inbound: up.clone(),
                log: log.clone(),
            }),
            identity,
        )
        .unwrap();
    (log, up, down)
}

fn pump(server: &Db, clients: &[&Db]) {
    for _ in 0..12 {
        for client in clients {
            block_on(client.tick()).unwrap();
        }
        block_on(server.tick()).unwrap();
    }
    for client in clients {
        block_on(client.tick()).unwrap();
    }
}

fn subscribe(db: &Db, query: Query) -> SubscriptionStream {
    block_on(db.subscribe(&db.prepare_query(&query).unwrap(), ReadOpts::default())).unwrap()
}

fn local_cell(db: &Db, table: &str, n: u8, column: &str) -> Result<Option<Value>, jazz::db::Error> {
    let query = Query::from(table).filter(eq(col("id"), lit(Value::Uuid(row(n).0))));
    let rows = block_on(db.all(
        &db.prepare_query(&query).unwrap(),
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..ReadOpts::default()
        },
    ))?;
    Ok(rows.first().and_then(|row| {
        row.cells()
            .find(|(name, _)| *name == column)
            .and_then(|(_, value)| value.cloned())
    }))
}

fn insert(db: &Db, table: &str, n: u8, cells: Vec<(&str, Value)>) {
    block_on(
        db.insert(
            table,
            cells
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect(),
            InsertOptions {
                row_id: Some(row(n)),
                ..Default::default()
            },
        ),
    )
    .unwrap();
}

/// One commit holding the same large value in two rows proves the pushed
/// tree for both: the receipts settle only once the whole commit applies.
#[test]
fn one_commit_may_hold_the_same_large_value_twice() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    connect(&server, &alice, user(1));
    let body = text(41, LARGE);
    block_on(async {
        let tx = alice.mergeable_tx().await?;
        for n in [1, 2] {
            tx.insert(
                "docs",
                BTreeMap::from([
                    ("body".to_owned(), Value::String(body.clone())),
                    ("blob".to_owned(), Value::Bytes(Vec::new())),
                ]),
                InsertOptions {
                    row_id: Some(row(n)),
                    ..Default::default()
                },
            )
            .await?;
        }
        tx.commit().await
    })
    .unwrap();
    pump(&server, &[&alice]);
    for n in [1, 2] {
        assert_eq!(
            local_cell(&server, "docs", n, "body").unwrap(),
            Some(Value::String(body.clone()))
        );
    }
}

#[test]
fn a_replica_pulls_the_chunks_its_results_need() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let log = connect(&server, &alice, user(1));
    let body = text(1, LARGE);
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String(body.clone())),
            ("blob", Value::Bytes(vec![1, 2, 3])),
        ],
    );
    let mut stream = subscribe(&alice, Query::from("docs"));
    pump(&server, &[&alice]);
    assert!(log.borrow().contains(&"requests"), "{:?}", log.borrow());
    assert_eq!(
        local_cell(&alice, "docs", 1, "body").unwrap(),
        Some(Value::String(body.clone()))
    );
    // The subscription published the whole value, never a missing-chunk
    // rejection.
    let mut saw = false;
    while let Some(event) = stream.try_next_event() {
        let text = format!("{event:?}");
        assert!(!text.contains("Rejected"), "{text}");
        saw |= text.contains(&body[..64]);
    }
    assert!(saw, "the opening carried the value");
}

#[test]
fn a_range_read_on_a_replica_fetches_only_what_it_covers() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let _log = connect(&server, &alice, user(1));
    let blob: Vec<u8> = (0..LARGE * 4).map(|n| (n * 7 % 251) as u8).collect();
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String("small".into())),
            ("blob", Value::Bytes(blob.clone())),
        ],
    );
    // A query that projects only the small column installs the row
    // without any of the blob's chunks.
    let _stream = subscribe(&alice, Query::from("docs").select(["body"]));
    pump(&server, &[&alice]);
    let (before, _) = alice.large_value_nodes_for_test().unwrap();
    assert_eq!(before, 0, "nothing prefetched for an unindexed column");
    let range = 600_000..600_100;
    let first = block_on(alice.read_value_range("docs", row(1), "blob", range.clone()));
    assert!(first.is_err(), "the first read asks for the chunks");
    pump(&server, &[&alice]);
    let mut got = block_on(alice.read_value_range("docs", row(1), "blob", range.clone()));
    for _ in 0..4 {
        if got.is_ok() {
            break;
        }
        pump(&server, &[&alice]);
        got = block_on(alice.read_value_range("docs", row(1), "blob", range.clone()));
    }
    assert_eq!(got.unwrap(), blob[600_000..600_100]);
    let (after, _) = alice.large_value_nodes_for_test().unwrap();
    let (total, _) = server.large_value_nodes_for_test().unwrap();
    assert!(after < total, "only the covering path: {after} of {total}");
}

#[test]
fn a_range_read_pulls_its_whole_path_in_one_round_trip() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let log = connect(&server, &alice, user(1));
    let blob: Vec<u8> = (0..LARGE * 16).map(|n| (n * 7 % 251) as u8).collect();
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String("small".into())),
            ("blob", Value::Bytes(blob.clone())),
        ],
    );
    let _stream = subscribe(&alice, Query::from("docs").select(["body"]));
    pump(&server, &[&alice]);
    log.borrow_mut().clear();
    let range = 3_000_000..3_000_100;
    let first = block_on(alice.read_value_range("docs", row(1), "blob", range.clone()));
    assert!(first.is_err(), "the first read asks for the range");
    // One pull up, one answer down: the whole path, not a level per trip.
    block_on(alice.tick()).unwrap();
    block_on(server.tick()).unwrap();
    block_on(alice.tick()).unwrap();
    let got = block_on(alice.read_value_range("docs", row(1), "blob", range.clone()));
    assert_eq!(got.unwrap(), blob[3_000_000..3_000_100]);
    let pulls = log
        .borrow()
        .iter()
        .filter(|kind| **kind == "requests")
        .count();
    assert_eq!(pulls, 1, "{:?}", log.borrow());
    let (after, _) = alice.large_value_nodes_for_test().unwrap();
    let (total, _) = server.large_value_nodes_for_test().unwrap();
    assert!(after < total, "only the covering path: {after} of {total}");
}

#[test]
fn a_utf16_range_read_pulls_its_whole_path_in_one_round_trip() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let log = connect(&server, &alice, user(1));
    // Mixed widths: one, two and three UTF-8 bytes per code unit.
    let body: String = text(5, LARGE * 4)
        .chars()
        .enumerate()
        .map(|(n, c)| match n % 3 {
            0 => c,
            1 => 'é',
            _ => '€',
        })
        .collect();
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String(body.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    let _stream = subscribe(&alice, Query::from("docs").select(["blob"]));
    pump(&server, &[&alice]);
    log.borrow_mut().clear();
    let range = 700_000..700_050;
    let first = block_on(alice.read_text_utf16_range("docs", row(1), "body", range.clone()));
    assert!(first.is_err(), "the first read asks for the range");
    block_on(alice.tick()).unwrap();
    block_on(server.tick()).unwrap();
    block_on(alice.tick()).unwrap();
    let got = block_on(alice.read_text_utf16_range("docs", row(1), "body", range.clone()));
    let expected: String = body.chars().skip(700_000).take(50).collect();
    assert_eq!(got.unwrap(), expected);
    assert_eq!(requests(&log), 1, "{:?}", log.borrow());
    let (after, _) = alice.large_value_nodes_for_test().unwrap();
    let (total, _) = server.large_value_nodes_for_test().unwrap();
    assert!(after < total, "only the covering paths: {after} of {total}");
}

#[test]
fn pulls_answer_only_for_versions_the_reader_may_read() {
    let server = open(0, AuthorSubject::SYSTEM);
    let mallory = open(9, user(9));
    let (_, up, down) = connect_wires(&server, &mallory, user(9));
    let _stream = subscribe(&mallory, Query::from("docs").select(["blob"]));
    pump(&server, &[&mallory]);
    insert(
        &server,
        "drafts",
        2,
        vec![("body", Value::String(text(8, LARGE)))],
    );
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String(text(1, LARGE))),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    let draft = jazz::large_values::prepare(
        jazz::large_values::LargeValueKind::String,
        text(8, LARGE).as_bytes(),
    )
    .unwrap()
    .value_ref
    .root
    .object_hash
    .0;
    // A node this store never held.
    let unknown = jazz::large_values::prepare(
        jazz::large_values::LargeValueKind::String,
        text(9, LARGE).as_bytes(),
    )
    .unwrap()
    .value_ref
    .root
    .object_hash
    .0;
    // The doc's version as shipped to Mallory, read off the wire before
    // her replica takes it.
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let (seq, key, doc) = down
        .borrow()
        .iter()
        .find_map(|message| match message {
            SyncMessage::Rows { images, .. } => images.iter().find_map(|image| {
                let cell = image.cells.iter().find_map(|(name, cell)| match cell {
                    SyncCell::Large(descriptor) if common::unhashed(name).ends_with("body") => {
                        Some(descriptor)
                    }
                    _ => None,
                })?;
                let value = jazz::large_values::decode_large_value_ref(cell).ok()?;
                Some((image.at, image.key.clone(), value.root.object_hash.0))
            }),
            _ => None,
        })
        .expect("the doc's image");
    down.borrow_mut().clear();
    let pull =
        |table: &str, id: u8, seq: jazz::db::Pos, root: [u8; 32], nodes: Vec<[u8; 32]>| WirePull {
            table: table.to_owned(),
            id: *row(id).0.as_bytes(),
            key: key.clone(),
            at: seq,
            root,
            nodes,
            span: Some((0, LARGE as u64)),
        };
    let mut pulls = vec![
        // The doc's own tree, through its version: answered.
        pull("docs", 1, seq, doc, vec![doc]),
        // The draft's tree through the doc's version, as its root or as
        // a node under the doc's: neither is that version's.
        pull("docs", 1, seq, draft, vec![draft]),
        pull("docs", 1, seq, doc, vec![draft]),
        pull("docs", 1, seq, doc, vec![unknown]),
    ];
    // Through the draft's own row, at any version: she may read none.
    // Positions are clock times, so the reader guesses those near the doc's.
    pulls.extend(
        (seq.seq.saturating_sub(8)..seq.seq + 4)
            .map(|seq| pull("drafts", 2, jazz::db::Pos::at(seq), draft, vec![draft])),
    );
    up.borrow_mut()
        .push_back(SyncMessage::ChunkRequests { pulls });
    block_on(server.tick()).unwrap();
    let mut sent = BTreeSet::new();
    let mut missing = BTreeSet::new();
    for message in down.borrow().iter() {
        if let SyncMessage::Chunks {
            nodes,
            missing: absent,
        } = message
        {
            sent.extend(nodes.iter().map(|node| node.hash));
            missing.extend(absent.iter().map(|node| node.hash));
        }
    }
    assert!(sent.contains(&doc), "the doc's tree is answered");
    assert!(sent.len() > 1, "with the nodes beneath it the span covers");
    assert!(!sent.contains(&draft), "the draft's tree never is");
    // Held for a row she cannot read, or never held: answered alike.
    assert!(missing.contains(&draft));
    assert!(missing.contains(&unknown));
}

/// A replica orders synced chunked values as the authority does: by cell,
/// before every inline value (SPEC 19.5), with no chunk read.
#[test]
fn synced_chunked_values_sort_before_inline_ones() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let _log = connect(&server, &alice, user(1));
    let base = text(2, LARGE);
    let titles = ["short".to_owned(), format!("{base}b"), format!("{base}a")];
    for (n, title) in titles.iter().enumerate() {
        insert(
            &server,
            "titled",
            n as u8 + 1,
            vec![("title", Value::String(title.clone()))],
        );
    }
    let _stream = subscribe(&alice, Query::from("titled"));
    pump(&server, &[&alice]);
    let query = Query::from("titled")
        .select(["id"])
        .order_by("title", OrderDirection::Asc);
    for db in [&server, &alice] {
        let rows = block_on(db.all(
            &db.prepare_query(&query).unwrap(),
            ReadOpts {
                tier: ReadTier::LocalOnly,
                ..ReadOpts::default()
            },
        ))
        .unwrap();
        let ids: Vec<RowUuid> = rows.iter().map(|r| r.row_uuid()).collect();
        assert_eq!(ids.len(), 3);
        assert_eq!(ids[2], row(1), "the inline title sorts last");
    }
}

#[test]
fn client_edits_push_their_new_nodes_before_the_commit() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let bob = open(2, user(2));
    let log = connect(&server, &alice, user(1));
    let _bob_log = connect(&server, &bob, user(2));
    let _bob_stream = subscribe(&bob, Query::from("docs"));
    // Alice shows what she edits, so her replica holds its chunks.
    let _alice_stream = subscribe(&alice, Query::from("docs"));
    let mut expected = text(3, LARGE);
    insert(
        &alice,
        "docs",
        1,
        vec![
            ("body", Value::String(expected.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    pump(&server, &[&alice, &bob]);
    // Appends add tail entries; past the tail's bound the client
    // consolidates, and the new nodes go up ahead of that commit.
    for n in 0..70 {
        let suffix = format!("<{n}>");
        block_on(alice.append_value("docs", row(1), "body", suffix.clone().into_bytes())).unwrap();
        expected.push_str(&suffix);
        if n % 10 == 0 {
            pump(&server, &[&alice, &bob]);
        }
    }
    pump(&server, &[&alice, &bob]);
    let log = log.borrow();
    let push = log.iter().position(|k| *k == "push").expect("a push");
    assert!(
        log[push..].contains(&"commit"),
        "the push precedes a commit: {log:?}"
    );
    for db in [&server, &alice, &bob] {
        assert_eq!(
            local_cell(db, "docs", 1, "body").unwrap(),
            Some(Value::String(expected.clone()))
        );
    }
}

/// A duplex that keeps the encoded size of each commit and `Rows` it
/// carries, and whether its chunked values crossed as deltas.
struct Spy {
    out: Wire,
    inbound: Wire,
    sizes: Sizes,
}

impl Transport for Spy {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        let entry = match &message {
            SyncMessage::Commit { ops, .. } => {
                Some(("commit", ops.iter().any(|op| !op.deltas.is_empty())))
            }
            SyncMessage::PushChunks { .. } => Some(("push", false)),
            SyncMessage::Rows { images, .. } => {
                let mut cells = images.iter().flat_map(|image| image.cells.iter());
                let large = cells
                    .clone()
                    .any(|(_, cell)| matches!(cell, SyncCell::Large(_) | SyncCell::Delta(_)));
                let delta = cells.any(|(_, cell)| matches!(cell, SyncCell::Delta(_)));
                large.then_some(("rows", delta))
            }
            _ => None,
        };
        if let Some((kind, delta)) = entry {
            let size = encode_frames(message.clone())
                .unwrap()
                .iter()
                .map(Vec::len)
                .sum();
            self.sizes.borrow_mut().push((kind, size, delta));
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
}

type Sizes = Rc<RefCell<Vec<(&'static str, usize, bool)>>>;

fn connect_spied(server: &Db, client: &Db, identity: AuthorSubject) -> (Sizes, Sizes) {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let (sent, received) = (Sizes::default(), Sizes::default());
    let _ = block_on(client.connect_upstream(Box::new(Spy {
        out: up.clone(),
        inbound: down.clone(),
        sizes: sent.clone(),
    })));
    server
        .accept_subscriber(
            Box::new(Spy {
                out: down,
                inbound: up,
                sizes: received.clone(),
            }),
            identity,
        )
        .unwrap();
    (sent, received)
}

#[test]
fn edits_cross_the_wire_as_their_own_bytes() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let bob = open(2, user(2));
    let (alice_up, _) = connect_spied(&server, &alice, user(1));
    let (_, bob_down) = connect_spied(&server, &bob, user(2));
    let _bob_stream = subscribe(&bob, Query::from("docs"));
    let _alice_stream = subscribe(&alice, Query::from("docs"));
    let mut expected = text(4, LARGE);
    insert(
        &alice,
        "docs",
        1,
        vec![
            ("body", Value::String(expected.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    pump(&server, &[&alice, &bob]);
    // Each append extends the epoch the last one crossed in: it travels as
    // its few bytes, not as the value's whole edit list.
    for n in 0..200 {
        let suffix = format!("<{n}>");
        block_on(alice.append_value("docs", row(1), "body", suffix.clone().into_bytes())).unwrap();
        expected.push_str(&suffix);
        pump(&server, &[&alice, &bob]);
    }
    for (wire, kind) in [(&alice_up, "commit"), (&bob_down, "rows")] {
        let wire = wire.borrow();
        let later: Vec<_> = wire.iter().filter(|(k, ..)| *k == kind).skip(2).collect();
        assert!(later.len() >= 150, "{kind}: {wire:?}");
        let deltas = later.iter().filter(|(_, _, delta)| *delta).count();
        assert!(
            deltas * 10 >= later.len() * 9,
            "{kind}: mostly deltas: {wire:?}"
        );
        let small = later.iter().filter(|(_, size, _)| *size < 512).count();
        assert!(small * 10 >= later.len() * 9, "{kind}: small: {wire:?}");
    }
    for db in [&server, &alice, &bob] {
        assert_eq!(
            local_cell(db, "docs", 1, "body").unwrap(),
            Some(Value::String(expected.clone()))
        );
    }
}

/// A node whose `stamps` table defaults `body` and `blob` to values above
/// the inline threshold.
fn open_with_large_defaults(node: u8, author: AuthorSubject) -> Db {
    let stamps = TableSchemaBuilder::new("stamps")
        .column("title", ColumnType::Text)
        .column_with_default(
            "body",
            ColumnType::Text,
            jazz::tools::Value::Text(text(11, LARGE)),
        )
        .column_with_default(
            "blob",
            ColumnType::Bytea,
            jazz::tools::Value::Bytea(text(12, LARGE).into_bytes()),
        )
        .policies(allow_all_policies());
    let schema = SchemaBuilder::new().table(stamps).build();
    let config = DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    );
    block_on(Db::open(config)).unwrap()
}

/// A large default a row-creating write fills in travels as a written
/// large value does: chunked, its nodes pushed ahead, so each commit that
/// creates a row stays small instead of carrying the whole default
/// (jazz#6329). Alice creates rows by insert and by upsert, naming only
/// `title`; the server and Bob, subscribed, read the full defaults.
///
/// ```
/// alice ──push (default's nodes)──► server
///       ──commit (reference)──────► server ──rows──► bob
/// ```
#[test]
fn large_defaults_travel_chunked_not_inside_every_created_row() {
    let server = open_with_large_defaults(0, AuthorSubject::SYSTEM);
    let alice = open_with_large_defaults(1, user(1));
    let bob = open_with_large_defaults(2, user(2));
    let (alice_up, _) = connect_spied(&server, &alice, user(1));
    let _bob_log = connect(&server, &bob, user(2));
    let _bob_stream = subscribe(&bob, Query::from("stamps"));
    for n in 1..=3 {
        insert(
            &alice,
            "stamps",
            n,
            vec![("title", Value::String(format!("stamp {n}")))],
        );
        pump(&server, &[&alice, &bob]);
    }
    block_on(alice.upsert(
        "stamps",
        row(4),
        BTreeMap::from([("title".to_owned(), Value::String("stamp 4".to_owned()))]),
        UpsertOptions::default(),
    ))
    .unwrap();
    pump(&server, &[&alice, &bob]);
    let wire = alice_up.borrow();
    let commits: Vec<_> = wire.iter().filter(|(kind, ..)| *kind == "commit").collect();
    assert_eq!(commits.len(), 4, "{wire:?}");
    assert!(
        commits.iter().all(|(_, size, _)| *size < 16 * 1024),
        "each commit names its defaults by reference: {wire:?}"
    );
    assert!(
        wire.iter().any(|(kind, ..)| *kind == "push"),
        "the defaults' nodes go up as chunks: {wire:?}"
    );
    for (name, db) in [("server", &server), ("alice", &alice), ("bob", &bob)] {
        for n in 1..=4 {
            assert_eq!(
                local_cell(db, "stamps", n, "body").unwrap(),
                Some(Value::String(text(11, LARGE))),
                "{name}: row {n}"
            );
            assert_eq!(
                local_cell(db, "stamps", n, "blob").unwrap(),
                Some(Value::Bytes(text(12, LARGE).into_bytes())),
                "{name}: row {n}"
            );
        }
    }
}

#[test]
fn writers_get_each_others_edits_as_deltas_over_their_own() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let bob = open(2, user(2));
    let (_, alice_down) = connect_spied(&server, &alice, user(1));
    let (_, bob_down) = connect_spied(&server, &bob, user(2));
    let _alice_stream = subscribe(&alice, Query::from("docs"));
    let _bob_stream = subscribe(&bob, Query::from("docs"));
    let mut expected = text(5, LARGE);
    insert(
        &alice,
        "docs",
        1,
        vec![
            ("body", Value::String(expected.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    pump(&server, &[&alice, &bob]);
    // Each writer's own versions settle by its fate, unshipped; the
    // other's arrive as deltas over them.
    for n in 0..60 {
        let (writer, mark) = if n % 2 == 0 {
            (&alice, "a")
        } else {
            (&bob, "b")
        };
        let suffix = format!("<{mark}{n}>");
        block_on(writer.append_value("docs", row(1), "body", suffix.clone().into_bytes())).unwrap();
        expected.push_str(&suffix);
        pump(&server, &[&alice, &bob]);
    }
    for wire in [&alice_down, &bob_down] {
        let wire = wire.borrow();
        let later: Vec<_> = wire.iter().filter(|(k, ..)| *k == "rows").skip(2).collect();
        assert!(later.len() >= 25, "{wire:?}");
        let deltas = later.iter().filter(|(_, _, delta)| *delta).count();
        assert!(deltas * 10 >= later.len() * 9, "mostly deltas: {wire:?}");
    }
    for db in [&server, &alice, &bob] {
        assert_eq!(
            local_cell(db, "docs", 1, "body").unwrap(),
            Some(Value::String(expected.clone()))
        );
    }
}

/// A server-side duplex that names, in its first delta, a version the
/// replica does not hold (as after it evicted the row unannounced,
/// INV-SYNC-14), and logs the `ResendWhole`s it receives.
struct Spoil {
    out: Wire,
    inbound: Wire,
    spoiled: Rc<RefCell<bool>>,
    holds: Rc<RefCell<Vec<Vec<u64>>>>,
    /// The `ResendWhole`s are lost on the way, as in a link that drops.
    lose_holds: bool,
}

impl Transport for Spoil {
    fn send(&mut self, mut message: SyncMessage) -> Result<(), TransportError> {
        if let SyncMessage::Rows { images, .. } = &mut message
            && !*self.spoiled.borrow()
        {
            for (_, cell) in images.iter_mut().flat_map(|image| image.cells.iter_mut()) {
                if let SyncCell::Delta(delta) = cell {
                    delta.seq += 1 << 40;
                    *self.spoiled.borrow_mut() = true;
                }
            }
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        let message = self.inbound.borrow_mut().pop_front()?;
        if let SyncMessage::ResendWhole { rows } = &message {
            self.holds
                .borrow_mut()
                .push(rows.iter().map(|row| row.3).collect());
            if self.lose_holds {
                return self.try_recv();
            }
        }
        Some(message)
    }
}

#[test]
fn a_delta_over_a_version_the_replica_lacks_heals_by_asking_for_the_row() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let bob = open(2, user(2));
    connect(&server, &alice, user(1));
    let (up, down) = (Wire::default(), Wire::default());
    let spoiled = Rc::new(RefCell::new(false));
    let holds = Rc::new(RefCell::new(Vec::new()));
    let _ = block_on(bob.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        log: Log::default(),
    })));
    server
        .accept_subscriber(
            Box::new(Spoil {
                out: down,
                inbound: up,
                spoiled: spoiled.clone(),
                holds: holds.clone(),
                lose_holds: false,
            }),
            user(2),
        )
        .unwrap();
    let _bob_stream = subscribe(&bob, Query::from("docs"));
    let mut expected = text(6, LARGE);
    insert(
        &alice,
        "docs",
        1,
        vec![
            ("body", Value::String(expected.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    pump(&server, &[&alice, &bob]);
    for n in 0..6 {
        let suffix = format!("<{n}>");
        block_on(alice.append_value("docs", row(1), "body", suffix.clone().into_bytes())).unwrap();
        expected.push_str(&suffix);
        pump(&server, &[&alice, &bob]);
    }
    assert!(*spoiled.borrow(), "a delta crossed");
    assert!(
        holds.borrow().iter().any(|seqs| seqs == &[0]),
        "bob asked for the row whole: {:?}",
        holds.borrow()
    );
    assert_eq!(
        local_cell(&bob, "docs", 1, "body").unwrap(),
        Some(Value::String(expected))
    );
}

/// A replica whose `ResendWhole` is lost (the link drops with it in flight)
/// holds a stale version that no resume may count as held: the results it
/// settled meanwhile are not stored as resume points, and the row is asked
/// for again on the next connection.
#[test]
fn a_row_asked_for_whole_heals_after_its_hold_is_lost() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let bob = open(2, user(2));
    connect(&server, &alice, user(1));
    let (up, down) = (Wire::default(), Wire::default());
    let spoiled = Rc::new(RefCell::new(false));
    let holds = Rc::new(RefCell::new(Vec::new()));
    let _ = block_on(bob.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        log: Log::default(),
    })));
    server
        .accept_subscriber(
            Box::new(Spoil {
                out: down,
                inbound: up,
                spoiled: spoiled.clone(),
                holds: holds.clone(),
                lose_holds: true,
            }),
            user(2),
        )
        .unwrap();
    let bob_stream = subscribe(&bob, Query::from("docs"));
    let mut expected = text(6, LARGE);
    insert(
        &alice,
        "docs",
        1,
        vec![
            ("body", Value::String(expected.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    pump(&server, &[&alice, &bob]);
    let suffix = "<lost>".to_owned();
    block_on(alice.append_value("docs", row(1), "body", suffix.clone().into_bytes())).unwrap();
    expected.push_str(&suffix);
    pump(&server, &[&alice, &bob]);
    assert!(*spoiled.borrow(), "a delta crossed");
    assert!(!holds.borrow().is_empty(), "bob asked for the row whole");
    assert_ne!(
        local_cell(&bob, "docs", 1, "body").unwrap(),
        Some(Value::String(expected.clone())),
        "the lost ask leaves bob stale"
    );
    // The link drops; bob resubscribes on a new one.
    drop(bob_stream);
    let _ = connect(&server, &bob, user(2));
    let _bob_stream = subscribe(&bob, Query::from("docs"));
    pump(&server, &[&alice, &bob]);
    assert_eq!(
        local_cell(&bob, "docs", 1, "body").unwrap(),
        Some(Value::String(expected))
    );
}

#[test]
fn a_delta_over_a_version_the_writer_cannot_read_is_rejected() {
    let server = open(0, AuthorSubject::SYSTEM);
    let mallory = open(9, user(9));
    let (_, up, down) = connect_wires(&server, &mallory, user(9));
    insert(
        &server,
        "drafts",
        1,
        vec![("body", Value::String(text(7, LARGE)))],
    );
    pump(&server, &[&mallory]);
    let update = |tx: u64, body: Value, deltas: Vec<CellDelta>| SyncMessage::Commit {
        clock: 0,
        id: TxId::new(TxTime(tx), NodeUuid::from_bytes([9; 16])),
        kind: WireKind::Mergeable,
        ops: vec![WireOp {
            deltas,
            ..WireWrite::Update {
                table: "drafts".to_owned(),
                row: *row(1).0.as_bytes(),
                cells: [(common::stored(&server, "drafts", "body"), body)].into(),
                target: WireTarget::Root,
                at: None,
            }
            .into()
        }],
        acting: Acting::Own,
    };
    // Each version the server could have written the draft at, named as a
    // base: rebuilt, the write would carry the draft's hidden body.
    for seq in 1..=4u64 {
        up.borrow_mut().push_back(update(
            seq,
            Value::Nullable(None),
            vec![CellDelta {
                column: common::stored(&server, "drafts", "body"),
                depth: 0,
                key: Vec::new(),
                delta: WireDelta {
                    seq,
                    base: 0,
                    edits: Vec::new(),
                },
            }],
        ));
    }
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    // Refused for the base, before the update's own policies are checked.
    let fates: Vec<(u64, bool)> = down
        .borrow()
        .iter()
        .filter_map(|message| match message {
            SyncMessage::Fate {
                id: TxId {
                    time: TxTime(tx), ..
                },
                outcome:
                    Outcome::Refused {
                        error: WireError::Rejected { message, .. },
                        ..
                    },
                ..
            } => Some((*tx, message.contains("large-value delta"))),
            SyncMessage::Fate {
                id: TxId {
                    time: TxTime(tx), ..
                },
                ..
            } => Some((*tx, false)),
            _ => None,
        })
        .collect();
    assert_eq!(fates, vec![(1, true), (2, true), (3, true), (4, true)]);
}

/// A pull that cites a version the reader could read then, after the reader
/// lost access to the row, is answered with nothing (SPEC 19.9, INV-RLS-13).
#[test]
fn pulls_after_read_access_is_lost_are_answered_with_nothing() {
    let server = open(0, AuthorSubject::SYSTEM);
    let mallory = open(9, user(9));
    let (_, up, down) = connect_wires(&server, &mallory, user(9));
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String("x".to_owned())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    let _stream = subscribe(&mallory, Query::from("notes"));
    pump(&server, &[&mallory]);
    insert(
        &server,
        "notes",
        5,
        vec![("text", Value::String(text(3, LARGE)))],
    );
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let (seq, key, root) = down
        .borrow()
        .iter()
        .find_map(|message| match message {
            SyncMessage::Rows { images, .. } => images.iter().find_map(|image| {
                let cell = image.cells.iter().find_map(|(name, cell)| match cell {
                    SyncCell::Large(descriptor) if common::unhashed(name).ends_with("text") => {
                        Some(descriptor)
                    }
                    _ => None,
                })?;
                let value = jazz::large_values::decode_large_value_ref(cell).ok()?;
                Some((image.at, image.key.clone(), value.root.object_hash.0))
            }),
            _ => None,
        })
        .expect("the note's image");
    // Access goes: no doc exists any more.
    block_on(server.delete("docs", row(1), Default::default())).unwrap();
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let evicted = down
        .borrow()
        .iter()
        .any(|message| matches!(message, SyncMessage::AccessLost { .. }));
    down.borrow_mut().clear();
    up.borrow_mut().push_back(SyncMessage::ChunkRequests {
        pulls: vec![WirePull {
            table: "notes".to_owned(),
            id: *row(5).0.as_bytes(),
            key,
            at: seq,
            root,
            nodes: vec![root],
            span: Some((0, LARGE as u64)),
        }],
    });
    block_on(server.tick()).unwrap();
    let mut sent = BTreeSet::new();
    for message in down.borrow().iter() {
        if let SyncMessage::Chunks { nodes, .. } = message {
            sent.extend(nodes.iter().map(|node| node.hash));
        }
    }
    eprintln!("REVIEW PROBE: evicted={evicted} sent_nodes={}", sent.len());
    assert!(
        sent.is_empty(),
        "nodes of a row the reader can no longer read were sent ({} nodes, evicted={evicted})",
        sent.len()
    );
}

/// One `ChunkRequests` is answered with a bounded number of bytes, each
/// node once; the pulls past the budget are answered once that has been
/// sent, so a frame of many pulls cannot grow the outbox without bound.
#[test]
fn an_answer_to_many_pulls_is_bounded_and_the_rest_follows() {
    const MB: u64 = 1 << 20;
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let (_, up, down) = connect_wires(&server, &alice, user(1));
    let _stream = subscribe(&alice, Query::from("docs"));
    pump(&server, &[&alice]);
    let blob: Vec<u8> = text(9, 32 * MB as usize).into_bytes();
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String("x".to_owned())),
            ("blob", Value::Bytes(blob)),
        ],
    );
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let (seq, key, root) = down
        .borrow()
        .iter()
        .find_map(|message| match message {
            SyncMessage::Rows { images, .. } => images.iter().find_map(|image| {
                let cell = image.cells.iter().find_map(|(name, cell)| match cell {
                    SyncCell::Large(descriptor) if common::unhashed(name).ends_with("blob") => {
                        Some(descriptor)
                    }
                    _ => None,
                })?;
                let value = jazz::large_values::decode_large_value_ref(cell).ok()?;
                Some((image.at, image.key.clone(), value.root.object_hash.0))
            }),
            _ => None,
        })
        .expect("the doc's image");
    down.borrow_mut().clear();
    // Eight 4 MiB spans, each named twice.
    let pull = |at: u64| WirePull {
        table: "docs".to_owned(),
        id: *row(1).0.as_bytes(),
        key: key.clone(),
        at: seq,
        root,
        nodes: vec![root],
        span: Some((at * 4 * MB, (at + 1) * 4 * MB)),
    };
    up.borrow_mut().push_back(SyncMessage::ChunkRequests {
        pulls: (0..8).chain(0..8).map(pull).collect(),
    });
    let answered = |down: &Wire| {
        let mut bytes = 0;
        let mut hashes = Vec::new();
        for message in down.borrow_mut().drain(..) {
            if let SyncMessage::Chunks { nodes, .. } = message {
                for node in nodes {
                    bytes += node.bytes.len() as u64;
                    hashes.push(node.hash);
                }
            }
        }
        (bytes, hashes)
    };
    block_on(server.tick()).unwrap();
    let (first, hashes) = answered(&down);
    assert!(
        first > 0 && first <= 17 * MB,
        "the first answer carries {first} bytes"
    );
    let once: BTreeSet<_> = hashes.iter().collect();
    assert_eq!(once.len(), hashes.len(), "an answer sends each node once");
    // The deferred pulls are answered over the next ticks: every span's
    // nodes arrive.
    let mut all: BTreeSet<[u8; 32]> = hashes.into_iter().collect();
    assert_eq!(server.next_chunk_pull_tick_ms(), Some(0));
    for _ in 0..8 {
        if server.next_chunk_pull_tick_ms().is_none() {
            break;
        }
        block_on(server.tick()).unwrap();
        all.extend(answered(&down).1);
    }
    assert_eq!(server.next_chunk_pull_tick_ms(), None);
    let mut whole = BTreeSet::new();
    up.borrow_mut().push_back(SyncMessage::ChunkRequests {
        pulls: vec![pull(0)],
    });
    for _ in 0..8 {
        block_on(server.tick()).unwrap();
        whole.extend(answered(&down).1);
    }
    assert!(whole.is_subset(&all));
    assert!(all.len() > 4 * whole.len(), "all eight spans were answered");
}

#[test]
fn naming_a_hidden_trees_hash_reads_nothing() {
    let server = open(0, AuthorSubject::SYSTEM);
    let mallory = open(9, user(9));
    let (_, up, down) = connect_wires(&server, &mallory, user(9));
    insert(
        &server,
        "drafts",
        1,
        vec![("body", Value::String(text(8, LARGE)))],
    );
    let hidden = jazz::large_values::prepare(
        jazz::large_values::LargeValueKind::String,
        text(8, LARGE).as_bytes(),
    )
    .unwrap()
    .value_ref;
    let unknown = jazz::large_values::prepare(
        jazz::large_values::LargeValueKind::String,
        text(9, LARGE).as_bytes(),
    )
    .unwrap()
    .value_ref;
    pump(&server, &[&mallory]);
    // Mallory names the draft's tree (its hashes are no secret) in a doc
    // she may write and read, pushing nothing; and a tree nobody stored.
    let insert = |tx: u64, n: u8, value: &jazz::large_values::LargeValueRef| SyncMessage::Commit {
        clock: 0,
        id: TxId::new(TxTime(tx), NodeUuid::from_bytes([9; 16])),
        kind: WireKind::Mergeable,
        ops: vec![
            WireWrite::Insert {
                table: "docs".to_owned(),
                row: *row(n).0.as_bytes(),
                cells: [
                    (
                        common::stored(&server, "docs", "body"),
                        Value::Large(Box::new(value.clone())),
                    ),
                    (
                        common::stored(&server, "docs", "blob"),
                        Value::Bytes(Vec::new()),
                    ),
                ]
                .into(),
                target: WireTarget::Root,
                at: None,
            }
            .into(),
        ],
        acting: Acting::Own,
    };
    up.borrow_mut().push_back(insert(1, 1, &hidden));
    up.borrow_mut().push_back(insert(2, 2, &unknown));
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let fates: Vec<(u64, String)> = down
        .borrow()
        .iter()
        .filter_map(|message| match message {
            SyncMessage::Fate {
                id: TxId {
                    time: TxTime(tx), ..
                },
                outcome:
                    Outcome::Refused {
                        error: WireError::Rejected { message, .. },
                        ..
                    },
                ..
            } => Some((*tx, message.clone())),
            SyncMessage::Fate {
                id: TxId {
                    time: TxTime(tx), ..
                },
                ..
            } => Some((*tx, "accepted".to_owned())),
            _ => None,
        })
        .collect();
    assert_eq!(fates.len(), 2, "{fates:?}");
    // Refused alike: the answer does not tell what the server holds.
    assert_eq!(fates[0].1, fates[1].1, "{fates:?}");
    assert!(fates[0].1.contains("does not hold"), "{fates:?}");
    assert_eq!(local_cell(&server, "docs", 1, "body").unwrap(), None);
}

/// An access proof names a version of the written row, and proves its trees
/// only while the writer may read that version: naming a version the writer
/// may not read, of a row it may read now, proves nothing, and is refused
/// exactly as a tree nobody stored is (SPEC 19.4, "What possession
/// prevents").
#[test]
fn an_access_proof_the_writer_cannot_read_proves_nothing() {
    let server = open(0, AuthorSubject::SYSTEM);
    let mallory = open(9, user(9));
    let (_, up, down) = connect_wires(&server, &mallory, user(9));
    // The row held a secret body while private, then went public with
    // another.
    insert(
        &server,
        "shared",
        1,
        vec![
            ("body", Value::String(text(8, LARGE))),
            ("public", Value::Bool(false)),
        ],
    );
    let secret = server.write_conflicts("shared", row(1), None).unwrap()[0].seq;
    block_on(
        server.update(
            "shared",
            row(1),
            [
                ("body".to_owned(), Value::String("public".into())),
                ("public".to_owned(), Value::Bool(true)),
            ]
            .into(),
            Default::default(),
        ),
    )
    .unwrap();
    let hidden = jazz::large_values::prepare(
        jazz::large_values::LargeValueKind::String,
        text(8, LARGE).as_bytes(),
    )
    .unwrap()
    .value_ref;
    let unknown = jazz::large_values::prepare(
        jazz::large_values::LargeValueKind::String,
        text(9, LARGE).as_bytes(),
    )
    .unwrap()
    .value_ref;
    pump(&server, &[&mallory]);
    // Mallory writes the secret body's tree back into the row, naming the
    // private version as her proof; then a tree nobody stored.
    let update = |tx: u64, value: &jazz::large_values::LargeValueRef| SyncMessage::Commit {
        clock: 0,
        id: TxId::new(TxTime(tx), NodeUuid::from_bytes([9; 16])),
        kind: WireKind::Mergeable,
        ops: vec![WireOp {
            access_proof: Some(AccessProof {
                key: Vec::new(),
                seq: secret,
            }),
            ..WireWrite::Update {
                table: "shared".to_owned(),
                row: *row(1).0.as_bytes(),
                cells: [(
                    common::stored(&server, "shared", "body"),
                    Value::Large(Box::new(value.clone())),
                )]
                .into(),
                target: WireTarget::Root,
                at: None,
            }
            .into()
        }],
        acting: Acting::Own,
    };
    up.borrow_mut().push_back(update(1, &hidden));
    up.borrow_mut().push_back(update(2, &unknown));
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let fates: Vec<String> = down
        .borrow()
        .iter()
        .filter_map(|message| match message {
            SyncMessage::Fate {
                outcome:
                    Outcome::Refused {
                        error: WireError::Rejected { message, .. },
                        ..
                    },
                ..
            } => Some(message.clone()),
            SyncMessage::Fate { .. } => Some("accepted".to_owned()),
            _ => None,
        })
        .collect();
    assert_eq!(fates.len(), 2, "{fates:?}");
    assert_eq!(fates[0], fates[1], "{fates:?}");
    assert!(fates[0].contains("does not hold"), "{fates:?}");
    assert_eq!(
        local_cell(&server, "shared", 1, "body").unwrap(),
        Some(Value::String("public".into()))
    );
}

/// Pushed nodes are taken silently: the server answers a push of nodes it
/// already holds (for a row the pusher cannot read) as it answers a push of
/// new ones, with nothing (SPEC 19.9, "No existence oracle"). A node held
/// for someone else proves nothing until the writer pushed it itself
/// (SPEC 19.4, "What possession prevents").
#[test]
fn a_push_is_never_answered() {
    let server = open(0, AuthorSubject::SYSTEM);
    let mallory = open(9, user(9));
    let (_, up, down) = connect_wires(&server, &mallory, user(9));
    insert(
        &server,
        "drafts",
        1,
        vec![("body", Value::String(text(8, LARGE)))],
    );
    pump(&server, &[&mallory]);
    let prepared = |seed| {
        jazz::large_values::prepare(
            jazz::large_values::LargeValueKind::String,
            text(seed, LARGE).as_bytes(),
        )
        .unwrap()
    };
    let hidden = prepared(8).value_ref;
    let insert = |tx: u64, n: u8| SyncMessage::Commit {
        clock: 0,
        id: TxId::new(TxTime(tx), NodeUuid::from_bytes([9; 16])),
        kind: WireKind::Mergeable,
        ops: vec![
            WireWrite::Insert {
                table: "docs".to_owned(),
                row: *row(n).0.as_bytes(),
                cells: [
                    (
                        common::stored(&server, "docs", "body"),
                        Value::Large(Box::new(hidden.clone())),
                    ),
                    (
                        common::stored(&server, "docs", "blob"),
                        Value::Bytes(Vec::new()),
                    ),
                ]
                .into(),
                target: WireTarget::Root,
                at: None,
            }
            .into(),
        ],
        acting: Acting::Own,
    };
    let fates = || -> Vec<bool> {
        down.borrow()
            .iter()
            .filter_map(|message| match message {
                SyncMessage::Fate { outcome, .. } => Some(outcome.result().is_ok()),
                _ => None,
            })
            .collect()
    };
    // Held for the draft only: naming it proves nothing.
    up.borrow_mut().push_back(insert(1, 1));
    for _ in 0..2 {
        block_on(server.tick()).unwrap();
    }
    assert_eq!(fates(), [false]);
    let before = down.borrow().len();
    for seed in [8, 9] {
        up.borrow_mut().push_back(SyncMessage::PushChunks {
            nodes: prepared(seed)
                .staged_chunks
                .into_iter()
                .map(|chunk| WireChunk {
                    hash: chunk.node_ref.object_hash.0,
                    bytes: chunk.encoded,
                })
                .collect(),
        });
        for _ in 0..2 {
            block_on(server.tick()).unwrap();
        }
        assert_eq!(
            down.borrow().len(),
            before,
            "{:?}",
            down.borrow().iter().skip(before).collect::<Vec<_>>()
        );
    }
    // Pushed by Mallory herself, the same tree is hers to write: she holds
    // its content, as the push shows.
    up.borrow_mut().push_back(insert(2, 2));
    for _ in 0..2 {
        block_on(server.tick()).unwrap();
    }
    assert_eq!(fates(), [false, true]);
}

/// A delta stands in for its op's NULL cell, once per column: a second
/// delta for a column, or one over a cell holding a value, refuses the
/// commit rather than replacing what was sent (SPEC 8.2).
#[test]
fn a_delta_that_does_not_stand_in_for_a_null_cell_is_refused() {
    let server = open(0, AuthorSubject::SYSTEM);
    let mallory = open(9, user(9));
    let (_, up, down) = connect_wires(&server, &mallory, user(9));
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String(text(7, LARGE))),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    pump(&server, &[&mallory]);
    let delta = || CellDelta {
        column: common::stored(&server, "docs", "body"),
        depth: 0,
        key: Vec::new(),
        delta: WireDelta {
            seq: 1,
            base: 0,
            edits: Vec::new(),
        },
    };
    let update = |tx: u64, body: Value, deltas: Vec<CellDelta>| SyncMessage::Commit {
        clock: 0,
        id: TxId::new(TxTime(tx), NodeUuid::from_bytes([9; 16])),
        kind: WireKind::Mergeable,
        ops: vec![WireOp {
            deltas,
            ..WireWrite::Update {
                table: "docs".to_owned(),
                row: *row(1).0.as_bytes(),
                cells: [(common::stored(&server, "docs", "body"), body)].into(),
                target: WireTarget::Root,
                at: None,
            }
            .into()
        }],
        acting: Acting::Own,
    };
    up.borrow_mut()
        .push_back(update(1, Value::Nullable(None), vec![delta(), delta()]));
    up.borrow_mut()
        .push_back(update(2, Value::String("sent".into()), vec![delta()]));
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let fates: Vec<String> = down
        .borrow()
        .iter()
        .filter_map(|message| match message {
            SyncMessage::Fate {
                outcome:
                    Outcome::Refused {
                        error: WireError::Rejected { message, .. },
                        ..
                    },
                ..
            } => Some(message.clone()),
            SyncMessage::Fate { .. } => Some("accepted".to_owned()),
            _ => None,
        })
        .collect();
    assert_eq!(fates.len(), 2, "{fates:?}");
    assert!(
        fates[0].contains("names a column another delta"),
        "{fates:?}"
    );
    assert!(fates[1].contains("stands in for no NULL cell"), "{fates:?}");
}

/// A text write the authority merges is checked like any other: its
/// descriptor naming a hidden tree is refused before the merge reads it,
/// so neither the merged value nor the write as sent takes in its text.
#[test]
fn a_merged_text_write_naming_a_hidden_tree_is_refused() {
    let server = open(0, AuthorSubject::SYSTEM);
    let mallory = open(9, user(9));
    let (_, up, down) = connect_wires(&server, &mallory, user(9));
    insert(
        &server,
        "drafts",
        1,
        vec![("body", Value::String(text(8, LARGE)))],
    );
    let hidden = jazz::large_values::prepare(
        jazz::large_values::LargeValueKind::String,
        text(8, LARGE).as_bytes(),
    )
    .unwrap()
    .value_ref;
    insert(
        &server,
        "merged",
        2,
        vec![("body", Value::String("hello".into()))],
    );
    let seed = server.write_conflicts("merged", row(2), None).unwrap()[0].seq;
    block_on(server.update(
        "merged",
        row(2),
        [("body".to_owned(), Value::String("hello there".into()))].into(),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &[&mallory]);
    // Mallory edits the doc over its first version, which the authority
    // has to merge, naming the draft's tree as her value.
    up.borrow_mut().push_back(SyncMessage::Commit {
        clock: 0,
        id: TxId::new(TxTime(1), NodeUuid::from_bytes([9; 16])),
        kind: WireKind::Mergeable,
        ops: vec![WireOp {
            bases: vec![WireBase {
                key: Vec::new(),
                on: BuiltOn::Seq(seed),
            }],
            ..WireWrite::Update {
                table: "merged".to_owned(),
                row: *row(2).0.as_bytes(),
                cells: [(
                    common::stored(&server, "merged", "body"),
                    Value::Large(Box::new(hidden)),
                )]
                .into(),
                target: WireTarget::Root,
                at: None,
            }
            .into()
        }],
        acting: Acting::Own,
    });
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let fates: Vec<String> = down
        .borrow()
        .iter()
        .filter_map(|message| match message {
            SyncMessage::Fate {
                outcome:
                    Outcome::Refused {
                        error: WireError::Rejected { message, .. },
                        ..
                    },
                ..
            } => Some(message.clone()),
            SyncMessage::Fate { .. } => Some("accepted".to_owned()),
            _ => None,
        })
        .collect();
    assert_eq!(fates.len(), 1, "{fates:?}");
    assert!(fates[0].contains("does not hold"), "{fates:?}");
    assert_eq!(
        local_cell(&server, "merged", 2, "body").unwrap(),
        Some(Value::String("hello there".into()))
    );
    assert_eq!(server.as_sent_versions_for_test().unwrap(), 0);
}

#[test]
fn rebuilt_trees_push_only_their_new_nodes_even_while_commits_are_in_flight() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let bob = open(2, user(2));
    let (alice_up, _) = connect_spied(&server, &alice, user(1));
    connect(&server, &bob, user(2));
    let _bob_stream = subscribe(&bob, Query::from("docs"));
    let mut expected = text(10, LARGE);
    insert(
        &alice,
        "docs",
        1,
        vec![
            ("body", Value::String(expected.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    pump(&server, &[&alice, &bob]);
    alice_up.borrow_mut().clear();
    // Each append is too large for an epoch: it rebuilds the tree, reusing
    // all but its last leaves. The appends go up before any settles.
    for n in 0..8 {
        let suffix = format!("<{n}>{}", "y".repeat(400));
        block_on(alice.append_value("docs", row(1), "body", suffix.clone().into_bytes())).unwrap();
        expected.push_str(&suffix);
        block_on(alice.tick()).unwrap();
    }
    pump(&server, &[&alice, &bob]);
    let pushed: usize = alice_up
        .borrow()
        .iter()
        .filter(|(kind, ..)| *kind == "push")
        .map(|(_, size, _)| size)
        .sum();
    assert!(pushed > 0);
    assert!(pushed < 8 * LARGE / 2, "pushed {pushed} bytes");
    for db in [&server, &alice, &bob] {
        assert_eq!(
            local_cell(db, "docs", 1, "body").unwrap(),
            Some(Value::String(expected.clone()))
        );
    }
}

#[test]
fn a_streamed_upload_reaches_other_replicas() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let bob = open(2, user(2));
    let _a = connect(&server, &alice, user(1));
    let _b = connect(&server, &bob, user(2));
    let _bob_stream = subscribe(&bob, Query::from("docs"));
    let blob: Vec<u8> = (0..LARGE * 2).map(|n| (n * 13 % 253) as u8).collect();
    block_on(alice.insert_streaming_value_with_id(
        "docs",
        row(1),
        BTreeMap::from([("body".to_owned(), Value::String("upload".into()))]),
        "blob",
        std::io::Cursor::new(blob.clone()),
    ))
    .unwrap();
    pump(&server, &[&alice, &bob]);
    assert_eq!(
        local_cell(&server, "docs", 1, "blob").unwrap(),
        Some(Value::Bytes(blob.clone()))
    );
    assert_eq!(
        local_cell(&bob, "docs", 1, "blob").unwrap(),
        Some(Value::Bytes(blob))
    );
}

/// A streamed value small enough to be stored inline still reaches the
/// server as an ordinary row.
#[test]
fn a_small_streamed_upload_reaches_the_server() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let _a = connect(&server, &alice, user(1));
    block_on(alice.insert_streaming_value_with_id(
        "docs",
        row(1),
        BTreeMap::from([("body".to_owned(), Value::String("upload".into()))]),
        "blob",
        std::io::Cursor::new(vec![1, 2, 3, 4, 5, 6]),
    ))
    .unwrap();
    pump(&server, &[&alice]);
    assert_eq!(
        local_cell(&server, "docs", 1, "blob").unwrap(),
        Some(Value::Bytes(vec![1, 2, 3, 4, 5, 6]))
    );
}

/// A replica streams a small value before it first connects: the chunks
/// go up ahead of the commit once it does, and the server takes the row.
#[test]
fn a_small_value_streamed_before_connecting_reaches_the_server() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    jazz::db::block_on(alice.become_replica()).unwrap();
    block_on(alice.insert_streaming_value_with_id(
        "docs",
        row(1),
        BTreeMap::from([("body".to_owned(), Value::String("upload".into()))]),
        "blob",
        std::io::Cursor::new(vec![1, 2, 3, 4, 5, 6]),
    ))
    .unwrap();
    // A tick offline reclaims what nothing references.
    block_on(alice.tick()).unwrap();
    let _a = connect(&server, &alice, user(1));
    pump(&server, &[&alice]);
    assert_eq!(
        local_cell(&server, "docs", 1, "blob").unwrap(),
        Some(Value::Bytes(vec![1, 2, 3, 4, 5, 6]))
    );
}

/// A trusted backend streams a value for a session it acts for, chunk by
/// chunk as the bindings do: the row reaches the server.
#[test]
fn a_backends_streamed_upload_for_a_session_reaches_the_server() {
    for blob in [
        vec![1, 2, 3, 4, 5, 6],
        (0..LARGE).map(|n| (n % 251) as u8).collect(),
    ] {
        let server = open(0, AuthorSubject::SYSTEM);
        let backend = open(1, AuthorSubject::SYSTEM);
        let _link = connect(&server, &backend, AuthorSubject::SYSTEM);
        let cells = BTreeMap::from([("body".to_owned(), Value::String("upload".into()))]);
        let mut upload = backend
            .begin_streaming_value_upload("docs", &cells, "blob")
            .unwrap();
        for chunk in blob.chunks(64 * 1024) {
            block_on(backend.push_streaming_value_upload(&mut upload, chunk)).unwrap();
        }
        block_on(backend.finish_streaming_value_upload(
            upload,
            jazz::db::StreamingMutationKind::Insert,
            "docs",
            row(1),
            cells,
            "blob",
            jazz::db::WriteIdentity::session(user(5), Default::default()),
            None,
            None,
            None,
        ))
        .unwrap();
        pump(&server, &[&backend]);
        assert_eq!(
            local_cell(&server, "docs", 1, "blob").unwrap(),
            Some(Value::Bytes(blob.clone())),
            "{} bytes",
            blob.len()
        );
    }
}

/// Alice's second large upload, held back by the server's ingress limit:
/// the first lands within the window, the second waits for a later one.
fn held_upload() -> (Db, Db, (Log, Wire, Wire)) {
    let server = open(0, AuthorSubject::SYSTEM);
    server.set_large_value_staging_policy(jazz::db::LargeValueStagingPolicy {
        incoming_bytes_per_window: LARGE as u64,
        window_ms: 60_000,
        max_age_ms: 10 * 60 * 1_000,
        ..jazz::db::LargeValueStagingPolicy::default()
    });
    insert(
        &server,
        "titled",
        9,
        vec![("title", Value::String("on the server".into()))],
    );
    let alice = open(1, user(1));
    let wires = connect_wires(&server, &alice, user(1));
    pump(&server, &[&alice]);
    for n in [1, 2] {
        insert(
            &alice,
            "docs",
            n,
            vec![
                ("body", Value::String(text(u64::from(n), LARGE))),
                ("blob", Value::Bytes(Vec::new())),
            ],
        );
    }
    pump(&server, &[&alice]);
    assert!(local_cell(&server, "docs", 1, "body").unwrap().is_some());
    assert_eq!(
        local_cell(&server, "docs", 2, "body").unwrap(),
        None,
        "the second upload waits for the next ingress window"
    );
    (server, alice, wires)
}

fn remote_subscribe(db: &Db, table: &str) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from(table)).unwrap();
    block_on(db.subscribe(
        &query,
        ReadOpts {
            tier: ReadTier::Remote,
            ..ReadOpts::default()
        },
    ))
    .unwrap()
}

/// Applies a subscription's pending events to `shown`; whether the server
/// answered it.
fn drain(stream: &mut SubscriptionStream, shown: &mut BTreeSet<RowUuid>) -> bool {
    let mut answered = false;
    while let Some(event) = stream.try_next_event() {
        if let jazz::db::SubscriptionEvent::Delta {
            added,
            removed,
            settled,
            ..
        } = event
        {
            for gone in removed {
                shown.remove(&gone.row_uuid);
            }
            shown.extend(added.iter().map(|row| row.row.row_uuid()));
            answered |= settled;
        }
    }
    answered
}

/// A client uploading past the server's ingress limit can still read what
/// its held-back writes cannot change: a subscription to another table is
/// served now, while the upload waits.
///
/// ```text
/// alice ──push 2, commit 2(docs)──► held until the next window
/// alice ──subscribe(titled)───────► served, settles with the server's row
/// ```
#[test]
fn reads_of_other_tables_overtake_commits_held_by_the_ingress_limit() {
    let (server, alice, _log) = held_upload();
    let mut stream = remote_subscribe(&alice, "titled");
    pump(&server, &[&alice]);
    let mut shown = BTreeSet::new();
    assert!(
        drain(&mut stream, &mut shown),
        "the read is served while the upload is held"
    );
    assert_eq!(shown.into_iter().collect::<Vec<_>>(), [row(9)]);
    assert_eq!(local_cell(&server, "docs", 2, "body").unwrap(), None);
}

/// A read that could observe a write the ingress limit holds back waits for
/// it, and is answered with it once the upload is let through.
///
/// ```text
/// alice ──push 2, commit 2(docs)──► held
/// alice ──subscribe(docs)─────────► held behind commit 2
/// (limit lifted)                  ► commit 2, then the read: rows 1 and 2
/// ```
#[test]
fn reads_wait_for_commits_held_by_the_ingress_limit() {
    let (server, alice, _log) = held_upload();
    let mut stream = remote_subscribe(&alice, "docs");
    let mut shown = BTreeSet::new();
    pump(&server, &[&alice]);
    assert!(
        !drain(&mut stream, &mut shown),
        "the read waits behind the held commit"
    );
    assert_eq!(local_cell(&server, "docs", 2, "body").unwrap(), None);

    server.set_large_value_staging_policy(jazz::db::LargeValueStagingPolicy {
        incoming_bytes_per_window: u64::MAX,
        window_ms: 60_000,
        max_age_ms: 10 * 60 * 1_000,
        ..jazz::db::LargeValueStagingPolicy::default()
    });
    pump(&server, &[&alice]);
    assert!(local_cell(&server, "docs", 2, "body").unwrap().is_some());
    assert!(
        drain(&mut stream, &mut shown),
        "the read is answered once the upload lands"
    );
    assert_eq!(
        shown.into_iter().collect::<Vec<_>>(),
        [row(1), row(2)],
        "the read includes the writer's own upload"
    );
}

/// A read that reaches a table the held commits write only through its
/// policy (directly, or inherited through another table's) or through an
/// include waits too: the held write could change what it sees.
#[test]
fn reads_reaching_a_held_table_through_policies_or_includes_wait() {
    for (what, query) in [
        ("a policy reading docs", Query::from("notes")),
        (
            "a policy inherited from one reading docs",
            Query::from("comments"),
        ),
        ("an include of docs", Query::from("links").include("doc")),
    ] {
        let (server, alice, _wires) = held_upload();
        let mut stream = block_on(alice.subscribe(
            &alice.prepare_query(&query).unwrap(),
            ReadOpts {
                tier: ReadTier::Remote,
                ..ReadOpts::default()
            },
        ))
        .unwrap();
        let mut shown = BTreeSet::new();
        pump(&server, &[&alice]);
        assert!(
            !drain(&mut stream, &mut shown),
            "a read through {what} waits behind the held commit"
        );
        server.set_large_value_staging_policy(jazz::db::LargeValueStagingPolicy {
            incoming_bytes_per_window: u64::MAX,
            window_ms: 60_000,
            max_age_ms: 10 * 60 * 1_000,
            ..jazz::db::LargeValueStagingPolicy::default()
        });
        pump(&server, &[&alice]);
        assert!(
            drain(&mut stream, &mut shown),
            "a read through {what} is answered once the upload lands"
        );
    }
    // The control: the same tables without the include, the policy-free
    // `links`, depend on nothing held and are served at once.
    let (server, alice, _wires) = held_upload();
    let mut stream = remote_subscribe(&alice, "links");
    pump(&server, &[&alice]);
    assert!(
        drain(&mut stream, &mut BTreeSet::new()),
        "a read of links alone overtakes"
    );
}

/// A read frozen at a snapshot that names the writer's held commit waits
/// for it, though its table is another: the server cannot resolve the
/// snapshot before that commit applies, and would refuse it.
#[test]
fn a_snapshot_read_naming_a_held_commit_waits_for_it() {
    let (server, alice, (_log, up, down)) = held_upload();
    // Captured offline, the reference names the unsettled upload.
    jazz::db::block_on(alice.set_remote_link_hint(RemoteLinkHint::Failed));
    let snapshot = block_on(alice.capture_snapshot()).unwrap();
    assert!(
        !snapshot.dots.is_empty(),
        "the capture names the held commit"
    );
    // Alice's own store answers that read itself, so the read goes up as a
    // relay would send it: on the wire, behind the held commit.
    const READ: u64 = 9_999;
    up.borrow_mut().push_back(SyncMessage::Read {
        id: READ,
        query: Box::new(Query::from("titled")),
        binding: BTreeMap::new(),
        include_deleted: false,
        tier: ReadTier::Remote,
        wait: None,
        view: Box::new(ReadViewSourceSpec::Snapshot { snapshot }),
        since: None,
        span: ReadSpan::Once {
            at: None,
            mode: None,
        },
    });
    let reply = || {
        down.borrow().iter().find_map(|message| match message {
            SyncMessage::Settled { id: READ, .. } => Some(Ok(())),
            SyncMessage::Refused {
                id: READ, message, ..
            } => Some(Err(message.clone())),
            _ => None,
        })
    };
    for _ in 0..3 {
        block_on(server.tick()).unwrap();
    }
    assert_eq!(reply(), None, "the read waits behind the held commit");

    server.set_large_value_staging_policy(jazz::db::LargeValueStagingPolicy {
        incoming_bytes_per_window: u64::MAX,
        window_ms: 60_000,
        max_age_ms: 10 * 60 * 1_000,
        ..jazz::db::LargeValueStagingPolicy::default()
    });
    for _ in 0..3 {
        block_on(server.tick()).unwrap();
    }
    assert!(local_cell(&server, "docs", 2, "body").unwrap().is_some());
    assert_eq!(reply(), Some(Ok(())), "then the snapshot resolves");
}

/// One session's held upload holds back only its own reads: another
/// session reading the same table is served from what the server has.
#[test]
fn a_held_upload_does_not_hold_other_sessions_reads() {
    let (server, alice, _log) = held_upload();
    let bob = open(2, user(2));
    let _bob = connect(&server, &bob, user(2));
    let mut stream = remote_subscribe(&bob, "docs");
    pump(&server, &[&alice, &bob]);
    let mut shown = BTreeSet::new();
    assert!(drain(&mut stream, &mut shown), "bob's read is served");
    assert_eq!(shown.into_iter().collect::<Vec<_>>(), [row(1)]);
    assert_eq!(local_cell(&server, "docs", 2, "body").unwrap(), None);
}

// ---- through a relay ------------------------------------------------------

/// Tick a tab, its relay and the relay's upstream until quiet.
fn pump_chain(core: &Db, relay: &Db, tab: &Db) {
    for _ in 0..12 {
        block_on(tab.tick()).unwrap();
        block_on(relay.tick()).unwrap();
        block_on(core.tick()).unwrap();
        block_on(relay.tick()).unwrap();
        block_on(tab.tick()).unwrap();
    }
}

fn requests(log: &Log) -> usize {
    log.borrow()
        .iter()
        .filter(|kind| **kind == "requests")
        .count()
}

#[test]
fn a_range_read_through_a_relay_fetches_only_its_path_at_every_hop() {
    let core = open(0, AuthorSubject::SYSTEM);
    let relay = open(5, user(5));
    let tab = open(6, user(5));
    let upstream = connect(&core, &relay, user(5));
    let downstream = connect(&relay, &tab, user(5));
    let blob: Vec<u8> = (0..LARGE * 16).map(|n| (n * 7 % 251) as u8).collect();
    insert(
        &core,
        "docs",
        1,
        vec![
            ("body", Value::String("small".into())),
            ("blob", Value::Bytes(blob.clone())),
        ],
    );
    let _stream = subscribe(&tab, Query::from("docs").select(["body"]));
    pump_chain(&core, &relay, &tab);
    assert_eq!(relay.large_value_nodes_for_test().unwrap().0, 0);
    assert_eq!(tab.large_value_nodes_for_test().unwrap().0, 0);
    upstream.borrow_mut().clear();
    downstream.borrow_mut().clear();
    let range = 3_000_000..3_000_100;
    let first = block_on(tab.read_value_range("docs", row(1), "blob", range.clone()));
    assert!(first.is_err(), "the first read asks for the range");
    pump_chain(&core, &relay, &tab);
    let got = block_on(tab.read_value_range("docs", row(1), "blob", range.clone()));
    assert_eq!(got.unwrap(), blob[3_000_000..3_000_100]);
    // One pull per hop: the relay forwards what it lacks with the range,
    // and answers the tab from its store once the path arrives.
    assert_eq!(requests(&downstream), 1, "{:?}", downstream.borrow());
    assert_eq!(requests(&upstream), 1, "{:?}", upstream.borrow());
    let (total, _) = core.large_value_nodes_for_test().unwrap();
    let (at_relay, _) = relay.large_value_nodes_for_test().unwrap();
    let (at_tab, _) = tab.large_value_nodes_for_test().unwrap();
    assert!(
        at_relay < total,
        "the relay holds the path: {at_relay} of {total}"
    );
    assert_eq!(at_tab, at_relay, "the tab holds the same path");
    // A second tab reading the same range is answered by the relay alone.
    let other = open(7, user(5));
    let beside = connect(&relay, &other, user(5));
    let _other_stream = subscribe(&other, Query::from("docs").select(["body"]));
    pump_chain(&core, &relay, &other);
    upstream.borrow_mut().clear();
    let _ = block_on(other.read_value_range("docs", row(1), "blob", range.clone()));
    pump_chain(&core, &relay, &other);
    let got = block_on(other.read_value_range("docs", row(1), "blob", range.clone()));
    assert_eq!(got.unwrap(), blob[3_000_000..3_000_100]);
    assert_eq!(requests(&beside), 1);
    assert_eq!(requests(&upstream), 0, "{:?}", upstream.borrow());
}

#[test]
fn a_whole_value_reaches_a_tab_through_its_relay() {
    let core = open(0, AuthorSubject::SYSTEM);
    let relay = open(5, user(5));
    let tab = open(6, user(5));
    connect(&core, &relay, user(5));
    connect(&relay, &tab, user(5));
    let body = text(3, LARGE);
    insert(
        &core,
        "docs",
        1,
        vec![
            ("body", Value::String(body.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    let _stream = subscribe(&tab, Query::from("docs"));
    pump_chain(&core, &relay, &tab);
    assert_eq!(
        local_cell(&tab, "docs", 1, "body").unwrap(),
        Some(Value::String(body))
    );
}

#[test]
fn a_relay_forwards_no_pull_its_tab_may_not_make() {
    let core = open(0, AuthorSubject::SYSTEM);
    let relay = open(5, user(5));
    let tab = open(9, user(5));
    let upstream = connect(&core, &relay, user(5));
    let (_, up, down) = connect_wires(&relay, &tab, user(5));
    let _relay_stream = subscribe(&relay, Query::from("docs").select(["blob"]));
    let _stream = subscribe(&tab, Query::from("docs").select(["blob"]));
    pump_chain(&core, &relay, &tab);
    insert(
        &core,
        "drafts",
        2,
        vec![("body", Value::String(text(8, LARGE)))],
    );
    insert(
        &core,
        "docs",
        1,
        vec![
            ("body", Value::String(text(1, LARGE))),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    for _ in 0..4 {
        block_on(core.tick()).unwrap();
        block_on(relay.tick()).unwrap();
    }
    let draft = jazz::large_values::prepare(
        jazz::large_values::LargeValueKind::String,
        text(8, LARGE).as_bytes(),
    )
    .unwrap()
    .value_ref
    .root
    .object_hash
    .0;
    let (seq, key) = down
        .borrow()
        .iter()
        .find_map(|message| match message {
            SyncMessage::Rows { images, .. } => images
                .iter()
                .find(|image| image.id == *row(1).0.as_bytes())
                .map(|image| (image.at, image.key.clone())),
            _ => None,
        })
        .expect("the doc's image");
    down.borrow_mut().clear();
    upstream.borrow_mut().clear();
    let pull = |table: &str, id: u8, seq: jazz::db::Pos, root: [u8; 32]| WirePull {
        table: table.to_owned(),
        id: *row(id).0.as_bytes(),
        key: key.clone(),
        at: seq,
        root,
        nodes: vec![draft],
        span: Some((0, LARGE as u64)),
    };
    let mut pulls = vec![pull("docs", 1, seq, draft)];
    // Positions are clock times, so the tab guesses those near the doc's.
    pulls.extend(
        (seq.seq.saturating_sub(8)..seq.seq + 4)
            .map(|seq| pull("drafts", 2, jazz::db::Pos::at(seq), draft)),
    );
    up.borrow_mut()
        .push_back(SyncMessage::ChunkRequests { pulls });
    for _ in 0..4 {
        block_on(relay.tick()).unwrap();
        block_on(core.tick()).unwrap();
    }
    let mut missing = BTreeSet::new();
    for message in down.borrow().iter() {
        if let SyncMessage::Chunks {
            nodes,
            missing: absent,
        } = message
        {
            assert!(nodes.is_empty(), "nothing is sent");
            missing.extend(absent.iter().map(|node| node.hash));
        }
    }
    assert!(missing.contains(&draft));
    assert_eq!(requests(&upstream), 0, "nothing goes upstream");
    assert_eq!(relay.large_value_nodes_for_test().unwrap().0, 0);
}

#[test]
fn edits_cross_a_relay_as_deltas_both_ways() {
    // A relay serves one identity's sessions (a shared worker and its
    // tabs), so the tab writes as the relay's user.
    let core = open(0, AuthorSubject::SYSTEM);
    let relay = open(5, user(5));
    let tab = open(6, user(5));
    let (relay_up, relay_down) = connect_spied(&core, &relay, user(5));
    let (tab_up, tab_down) = connect_spied(&relay, &tab, user(5));
    let _relay_stream = subscribe(&relay, Query::from("docs"));
    let _stream = subscribe(&tab, Query::from("docs"));
    let mut expected = text(4, LARGE);
    insert(
        &tab,
        "docs",
        1,
        vec![
            ("body", Value::String(expected.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    pump_chain(&core, &relay, &tab);
    assert_eq!(
        local_cell(&core, "docs", 1, "body").unwrap(),
        Some(Value::String(expected.clone()))
    );
    // The tab's appends go up as deltas over each hop, and the core's
    // come down as deltas over each hop.
    for n in 0..60 {
        let suffix = format!("<{n}>");
        let writer = if n % 2 == 0 { &tab } else { &core };
        block_on(writer.append_value("docs", row(1), "body", suffix.clone().into_bytes())).unwrap();
        expected.push_str(&suffix);
        pump_chain(&core, &relay, &tab);
    }
    for (wire, kind) in [
        (&tab_up, "commit"),
        (&relay_up, "commit"),
        (&relay_down, "rows"),
        (&tab_down, "rows"),
    ] {
        let wire = wire.borrow();
        let later: Vec<_> = wire.iter().filter(|(k, ..)| *k == kind).skip(2).collect();
        assert!(later.len() >= 20, "{kind}: {wire:?}");
        let small = later
            .iter()
            .filter(|(_, size, delta)| *delta && *size < 512)
            .count();
        assert!(
            small * 10 >= later.len() * 9,
            "{kind}: small deltas: {wire:?}"
        );
    }
    for db in [&core, &relay, &tab] {
        assert_eq!(
            local_cell(db, "docs", 1, "body").unwrap(),
            Some(Value::String(expected.clone()))
        );
    }
}

// ---- partial selections ------------------------------------------------------

fn partial_rows(db: &Db, query: &Query, column: &str) -> Vec<Option<Value>> {
    let rows = block_on(db.all(
        &db.prepare_query(query).unwrap(),
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..ReadOpts::default()
        },
    ))
    .unwrap();
    rows.iter()
        .map(|row| {
            row.cells()
                .find(|(name, _)| *name == column)
                .and_then(|(_, value)| value.cloned())
        })
        .collect()
}

fn no_rejections(stream: &mut SubscriptionStream) -> usize {
    let mut events = 0;
    while let Some(event) = stream.try_next_event() {
        let text = format!("{event:?}");
        assert!(!text.contains("Rejected"), "{text}");
        events += 1;
    }
    events
}

#[test]
fn a_partial_select_through_a_relay_fetches_only_its_range_and_follows_edits() {
    use jazz::query::Part;
    let core = open(0, AuthorSubject::SYSTEM);
    let relay = open(5, user(5));
    let tab = open(6, user(5));
    let upstream = connect(&core, &relay, user(5));
    let downstream = connect(&relay, &tab, user(5));
    let mut blob: Vec<u8> = (0..LARGE * 16).map(|n| (n * 7 % 251) as u8).collect();
    insert(
        &core,
        "docs",
        1,
        vec![
            ("body", Value::String("small".into())),
            ("blob", Value::Bytes(blob.clone())),
        ],
    );
    let range = 3_000_000..3_000_100;
    let query = Query::from("docs").select(["blob"]).select_part(
        "blob",
        Part::Bytes {
            from: range.start as u64,
            to: range.end as u64,
        },
    );
    let mut stream = subscribe(&tab, query.clone());
    pump_chain(&core, &relay, &tab);
    assert!(no_rejections(&mut stream) > 0, "the subscription opened");
    assert_eq!(
        partial_rows(&tab, &query, "blob"),
        vec![Some(Value::Bytes(blob[range.clone()].to_vec()))]
    );
    let (total, _) = core.large_value_nodes_for_test().unwrap();
    let (at_relay, _) = relay.large_value_nodes_for_test().unwrap();
    let (at_tab, _) = tab.large_value_nodes_for_test().unwrap();
    assert!(
        at_relay < total,
        "the relay holds the path: {at_relay} of {total}"
    );
    assert!(at_tab <= at_relay, "the tab holds the path: {at_tab}");
    // The range's whole path in one pull per hop.
    assert_eq!(requests(&downstream), 1, "{:?}", downstream.borrow());
    assert_eq!(requests(&upstream), 1, "{:?}", upstream.borrow());
    upstream.borrow_mut().clear();
    downstream.borrow_mut().clear();
    // Edits outside the range and inside it reach the tab as deltas the
    // range reads through: nothing more is fetched.
    for n in 0..10u8 {
        block_on(core.append_value("docs", row(1), "blob", vec![n; 16])).unwrap();
        blob.extend([n; 16]);
        pump_chain(&core, &relay, &tab);
    }
    block_on(core.splice_value(
        "docs",
        row(1),
        "blob",
        jazz::db::LargeValueUpdateSplice {
            at: 3_000_010,
            delete: 5,
            insert: b"edited".to_vec(),
        },
        Default::default(),
    ))
    .unwrap();
    blob.splice(3_000_010..3_000_015, b"edited".iter().copied());
    pump_chain(&core, &relay, &tab);
    assert!(no_rejections(&mut stream) > 0, "the edits were delivered");
    assert_eq!(
        partial_rows(&tab, &query, "blob"),
        vec![Some(Value::Bytes(blob[range.clone()].to_vec()))]
    );
    assert_eq!(requests(&downstream), 0, "{:?}", downstream.borrow());
    assert_eq!(requests(&upstream), 0, "{:?}", upstream.borrow());
    assert_eq!(tab.large_value_nodes_for_test().unwrap().0, at_tab);
}

#[test]
fn a_partial_select_in_an_include_fetches_only_its_range_through_a_relay() {
    use jazz::query::{ArraySubquery, Part};
    use jazz::result_tree::ResultRelation;
    let core = open(0, AuthorSubject::SYSTEM);
    let relay = open(5, user(5));
    let tab = open(6, user(5));
    let upstream = connect(&core, &relay, user(5));
    let downstream = connect(&relay, &tab, user(5));
    let mut blob: Vec<u8> = (0..LARGE * 16).map(|n| (n * 11 % 251) as u8).collect();
    insert(
        &core,
        "docs",
        1,
        vec![
            ("body", Value::String("small".into())),
            ("blob", Value::Bytes(blob.clone())),
        ],
    );
    insert(&core, "links", 2, vec![("doc", Value::Uuid(row(1).0))]);
    let range = 2_000_000..2_000_080;
    let query = Query::from("links").array_subquery(
        ArraySubquery::new("doc", "docs", "id", "doc")
            .select(["blob"])
            .select_part(
                "blob",
                Part::Bytes {
                    from: range.start as u64,
                    to: range.end as u64,
                },
            ),
    );
    let included = |db: &Db| {
        let tree = block_on(db.all_result_tree(
            &db.prepare_query(&query).unwrap(),
            ReadOpts {
                tier: ReadTier::LocalOnly,
                ..ReadOpts::default()
            },
        ))
        .unwrap();
        tree.roots
            .iter()
            .flat_map(|node| {
                let ResultRelation::Array(children) = &node.relations["doc"] else {
                    panic!("expected an array relation");
                };
                children
                    .iter()
                    .map(|child| {
                        child
                            .row
                            .cells()
                            .find(|(name, _)| *name == "blob")
                            .and_then(|(_, value)| value.cloned())
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };
    let mut stream = subscribe(&tab, query.clone());
    pump_chain(&core, &relay, &tab);
    assert!(no_rejections(&mut stream) > 0, "the subscription opened");
    assert_eq!(
        included(&tab),
        vec![Some(Value::Bytes(blob[range.clone()].to_vec()))]
    );
    let (total, _) = core.large_value_nodes_for_test().unwrap();
    let (at_relay, _) = relay.large_value_nodes_for_test().unwrap();
    let (at_tab, _) = tab.large_value_nodes_for_test().unwrap();
    assert!(
        at_relay < total,
        "the relay holds the path: {at_relay} of {total}"
    );
    assert!(at_tab <= at_relay, "the tab holds the path: {at_tab}");
    assert_eq!(requests(&downstream), 1, "{:?}", downstream.borrow());
    assert_eq!(requests(&upstream), 1, "{:?}", upstream.borrow());
    upstream.borrow_mut().clear();
    downstream.borrow_mut().clear();
    // An edit inside the included range arrives as a delta it reads through.
    block_on(core.splice_value(
        "docs",
        row(1),
        "blob",
        jazz::db::LargeValueUpdateSplice {
            at: 2_000_020,
            delete: 3,
            insert: b"included".to_vec(),
        },
        Default::default(),
    ))
    .unwrap();
    blob.splice(2_000_020..2_000_023, b"included".iter().copied());
    pump_chain(&core, &relay, &tab);
    assert!(no_rejections(&mut stream) > 0, "the edit was delivered");
    assert_eq!(
        included(&tab),
        vec![Some(Value::Bytes(blob[range.clone()].to_vec()))]
    );
    assert_eq!(requests(&downstream), 0, "{:?}", downstream.borrow());
    assert_eq!(requests(&upstream), 0, "{:?}", upstream.borrow());
    assert_eq!(tab.large_value_nodes_for_test().unwrap().0, at_tab);
}

#[test]
fn partial_selects_read_only_their_part_of_text_and_json() {
    use jazz::query::Part;
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    connect(&server, &alice, user(1));
    let body: String = text(5, LARGE * 4)
        .chars()
        .enumerate()
        .map(|(n, c)| if n % 3 == 1 { 'é' } else { c })
        .collect();
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String(body.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    let (total, _) = server.large_value_nodes_for_test().unwrap();
    let utf16 = Query::from("docs").select(["body"]).select_part(
        "body",
        Part::TextUtf16 {
            from: 700_000,
            to: 700_050,
        },
    );
    let mut stream = subscribe(&alice, utf16.clone());
    pump(&server, &[&alice]);
    no_rejections(&mut stream);
    let expected: String = body.chars().skip(700_000).take(50).collect();
    assert_eq!(
        partial_rows(&alice, &utf16, "body"),
        vec![Some(Value::String(expected))]
    );
    let (after_utf16, _) = alice.large_value_nodes_for_test().unwrap();
    assert!(after_utf16 < total, "{after_utf16} of {total}");
    // UTF-8 bytes on code point boundaries; one splitting one is refused.
    let start = body.char_indices().nth(300_000).unwrap().0 as u64;
    let end = body.char_indices().nth(300_020).unwrap().0 as u64;
    let utf8 = Query::from("docs").select(["body"]).select_part(
        "body",
        Part::TextUtf8 {
            from: start,
            to: end,
        },
    );
    // A second subscription to the same rows in another part reads its
    // own part; the first keeps its own.
    let mut utf8_stream = subscribe(&alice, utf8.clone());
    pump(&server, &[&alice]);
    assert!(no_rejections(&mut utf8_stream) > 0);
    let got = partial_rows(&alice, &utf8, "body");
    let Some(Some(Value::String(got))) = got.first().cloned() else {
        panic!("{got:?}");
    };
    assert_eq!(got, body[start as usize..end as usize]);
    let (after_utf8, _) = alice.large_value_nodes_for_test().unwrap();
    assert!(after_utf8 < total, "{after_utf8} of {total}");
    let expected: String = body.chars().skip(700_000).take(50).collect();
    assert_eq!(
        partial_rows(&alice, &utf16, "body"),
        vec![Some(Value::String(expected))]
    );
    let split = Query::from("docs").select(["body"]).select_part(
        "body",
        Part::TextUtf8 {
            from: start + 1,
            to: end,
        },
    );
    let error = block_on(alice.all(
        &alice.prepare_query(&split).unwrap(),
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..ReadOpts::default()
        },
    ));
    assert!(
        format!("{error:?}").contains("splits a code point")
            || body.is_char_boundary(start as usize + 1),
        "{error:?}"
    );
}

#[test]
fn a_json_pointer_select_reads_its_subtree() {
    use jazz::query::Part;
    let schema = || {
        compile_schema(
            &SchemaBuilder::new()
                .table(
                    TableSchemaBuilder::new("docs")
                        .column("doc", ColumnType::Json { schema: None })
                        .policies(allow_all_policies()),
                )
                .build(),
        )
    };
    let open_json = |node: u8, author: AuthorSubject| {
        block_on(Db::open(DbConfig::new(
            schema(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        )))
        .unwrap()
    };
    let server = open_json(0, AuthorSubject::SYSTEM);
    let alice = open_json(1, user(1));
    connect(&server, &alice, user(1));
    // A column selected by JSON pointer cannot take splices yet.
    let pointer = Query::from("docs")
        .select(["doc"])
        .select_part("doc", Part::JsonPointer("/0".into()));
    let refused = block_on(alice.subscribe(
        &alice.prepare_query(&pointer).unwrap(),
        ReadOpts::default().with_splices(["doc"]),
    ));
    assert!(refused.is_err());
    let items: Vec<serde_json::Value> = (0..20_000)
        .map(|n| serde_json::json!({ "n": n, "text": text(n, 40) }))
        .collect();
    let doc = serde_json::json!(items);
    insert(
        &server,
        "docs",
        1,
        vec![("doc", Value::String(doc.to_string()))],
    );
    let query = Query::from("docs")
        .select(["doc"])
        .select_part("doc", Part::JsonPointer("/3/text".into()));
    let _stream = subscribe(&alice, query.clone());
    pump(&server, &[&alice]);
    assert_eq!(
        partial_rows(&alice, &query, "doc"),
        vec![Some(Value::String(
            serde_json::json!(text(3, 40)).to_string()
        ))]
    );
    let (after, _) = alice.large_value_nodes_for_test().unwrap();
    let (total, _) = server.large_value_nodes_for_test().unwrap();
    assert!(
        after < total,
        "a leading array index reads a prefix: {after} of {total}"
    );
}

/// `edits` applied in order to `bytes`.
fn apply_delta(bytes: &[u8], edits: &[jazz::db::LargeValueDeltaSplice]) -> Vec<u8> {
    let mut out = bytes.to_vec();
    for edit in edits {
        let at = edit.at as usize;
        out.splice(at..at + edit.delete as usize, edit.insert.iter().copied());
    }
    out
}

/// `edits` applied in order to `text` by their UTF-16 coordinates.
fn apply_delta_utf16(text: &str, edits: &[jazz::db::LargeValueDeltaSplice]) -> String {
    let mut units: Vec<u16> = text.encode_utf16().collect();
    for edit in edits {
        let at = edit.at_utf16 as usize;
        let insert = std::str::from_utf8(&edit.insert).unwrap();
        units.splice(at..at + edit.delete_utf16 as usize, insert.encode_utf16());
    }
    String::from_utf16(&units).unwrap()
}

#[test]
fn value_delta_turns_one_version_into_another() {
    let db = open(0, AuthorSubject::SYSTEM);
    let v1_text: String = text(11, LARGE * 8)
        .chars()
        .enumerate()
        .map(|(n, c)| if n % 97 == 0 { '😀' } else { c })
        .collect();
    let v1 = block_on(
        db.insert(
            "docs",
            [
                ("body".to_owned(), Value::String(v1_text.clone())),
                ("blob".to_owned(), Value::Bytes(Vec::new())),
            ]
            .into(),
            InsertOptions {
                row_id: Some(row(1)),
                ..Default::default()
            },
        ),
    )
    .unwrap()
    .version();
    let at = v1_text.char_indices().nth(1_000_000).unwrap().0 as u64;
    let v2 = block_on(db.splice_value(
        "docs",
        row(1),
        "body",
        jazz::db::LargeValueUpdateSplice {
            at,
            delete: 4,
            insert: "spliced é".as_bytes().to_vec(),
        },
        Default::default(),
    ))
    .unwrap()
    .version();
    let v3 = block_on(db.append_value("docs", row(1), "body", " and appended".into()))
        .unwrap()
        .version();
    let mut v3_text = v1_text.clone();
    v3_text.replace_range(at as usize..at as usize + 4, "spliced é");
    v3_text.push_str(" and appended");
    let forward = block_on(db.value_delta("docs", row(1), "body", v1, v3)).unwrap();
    assert_eq!(forward.len(), 2, "{forward:?}");
    assert_eq!(
        apply_delta(v1_text.as_bytes(), &forward),
        v3_text.as_bytes()
    );
    assert_eq!(apply_delta_utf16(&v1_text, &forward), v3_text);
    let back = block_on(db.value_delta("docs", row(1), "body", v3, v2)).unwrap();
    let mut v2_text = v3_text.clone();
    v2_text.truncate(v2_text.len() - " and appended".len());
    assert_eq!(apply_delta_utf16(&v3_text, &back), v2_text);
    // A whole new value with a small change is a small delta.
    let mut v4_text = v3_text.clone();
    let mid = v4_text.char_indices().nth(500_000).unwrap().0;
    v4_text.replace_range(mid..mid, "a whole new value ");
    let v4 = block_on(db.update(
        "docs",
        row(1),
        [("body".to_owned(), Value::String(v4_text.clone()))].into(),
        Default::default(),
    ))
    .unwrap()
    .version();
    let rewritten = block_on(db.value_delta("docs", row(1), "body", v3, v4)).unwrap();
    assert_eq!(apply_delta_utf16(&v3_text, &rewritten), v4_text);
    let moved: usize = rewritten
        .iter()
        .map(|edit| edit.delete as usize + edit.insert.len())
        .sum();
    assert!(moved < v4_text.len() / 10, "{moved} of {}", v4_text.len());
    // An inline side is one whole replace.
    let v5 = block_on(db.update(
        "docs",
        row(1),
        [("body".to_owned(), Value::String("short".into()))].into(),
        Default::default(),
    ))
    .unwrap()
    .version();
    let to_inline = block_on(db.value_delta("docs", row(1), "body", v4, v5)).unwrap();
    assert_eq!(apply_delta_utf16(&v4_text, &to_inline), "short");
    let from_inline = block_on(db.value_delta("docs", row(1), "body", v5, v1)).unwrap();
    assert_eq!(apply_delta_utf16("short", &from_inline), v1_text);
    // Between inline values: nothing when they are equal, else only the
    // characters that differ.
    let inline = |value: &str| {
        block_on(db.update(
            "docs",
            row(1),
            [("body".to_owned(), Value::String(value.into()))].into(),
            Default::default(),
        ))
        .unwrap()
        .version()
    };
    let (v6, v7) = (inline("short é text"), inline("short é text"));
    assert_eq!(
        block_on(db.value_delta("docs", row(1), "body", v6, v7)).unwrap(),
        []
    );
    let v8 = inline("short ü text");
    let narrow = block_on(db.value_delta("docs", row(1), "body", v7, v8)).unwrap();
    assert_eq!(apply_delta_utf16("short é text", &narrow), "short ü text");
    assert_eq!(
        (narrow.len(), narrow[0].at_utf16, narrow[0].delete_utf16),
        (1, 6, 1)
    );
}

#[test]
fn value_delta_needs_both_versions_readable() {
    let db = open(1, user(1));
    let handle = block_on(db.insert(
        "drafts",
        [("body".to_owned(), Value::String(text(12, LARGE * 2)))].into(),
        InsertOptions {
            row_id: Some(row(3)),
            ..Default::default()
        },
    ))
    .unwrap();
    let seq = handle.version();
    let error = block_on(db.value_delta("drafts", row(3), "body", seq, seq)).unwrap_err();
    assert!(error.to_string().contains("not readable"), "{error}");
    let system = open(0, AuthorSubject::SYSTEM);
    let missing = block_on(system.value_delta(
        "docs",
        row(4),
        "body",
        jazz::db::Pos::at(1),
        jazz::db::Pos::at(2),
    ))
    .unwrap_err();
    assert!(missing.to_string().contains("not held"), "{missing}");
}

/// The `column` splices of every updated row in the events `stream` holds.
fn splices_of(
    stream: &mut SubscriptionStream,
    column: &str,
) -> Vec<Option<Vec<jazz::db::LargeValueDeltaSplice>>> {
    let mut out = Vec::new();
    while let Some(event) = stream.try_next_event() {
        if let jazz::db::SubscriptionEvent::Delta { updated, .. } = event {
            for row in updated {
                out.push(
                    row.splices
                        .iter()
                        .find(|(name, _)| name == column)
                        .map(|(_, splices)| splices.clone()),
                );
            }
        }
    }
    out
}

#[test]
fn subscriptions_take_a_columns_changes_as_splices() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    connect(&server, &alice, user(1));
    let mut body = text(13, LARGE * 6);
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String(body.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    let query = Query::from("docs").select(["body"]);
    let mut stream = block_on(alice.subscribe(
        &alice.prepare_query(&query).unwrap(),
        ReadOpts::default().with_splices(["body"]),
    ))
    .unwrap();
    pump(&server, &[&alice]);
    no_rejections(&mut stream);
    // A remote edit arrives with its splices from the previous result.
    block_on(server.splice_value(
        "docs",
        row(1),
        "body",
        jazz::db::LargeValueUpdateSplice {
            at: 1_000_000,
            delete: 3,
            insert: "remote é".as_bytes().to_vec(),
        },
        Default::default(),
    ))
    .unwrap();
    pump(&server, &[&alice]);
    let next = {
        let mut next = body.clone();
        next.replace_range(1_000_000..1_000_003, "remote é");
        next
    };
    let remote = splices_of(&mut stream, "body");
    assert_eq!(remote.len(), 1, "{remote:?}");
    let splices = remote[0].clone().expect("the edit came as splices");
    assert_eq!(splices.len(), 1);
    assert_eq!(apply_delta_utf16(&body, &splices), next);
    body = next;
    // So does a local one, and the settlement that follows it.
    block_on(alice.append_value("docs", row(1), "body", " local".into())).unwrap();
    block_on(alice.tick()).unwrap();
    let local = splices_of(&mut stream, "body");
    assert_eq!(local.len(), 1, "{local:?}");
    let splices = local[0].clone().expect("the local edit came as splices");
    let appended = format!("{body} local");
    assert_eq!(apply_delta_utf16(&body, &splices), appended);
    pump(&server, &[&alice]);
    for splices in splices_of(&mut stream, "body").into_iter().flatten() {
        assert_eq!(apply_delta_utf16(&appended, &splices), appended);
    }
    // Only large-capable columns can be asked for.
    let refused = block_on(alice.subscribe(
        &alice.prepare_query(&query).unwrap(),
        ReadOpts::default().with_splices(["id"]),
    ));
    assert!(refused.is_err());
}

#[test]
fn a_range_select_takes_its_pages_changes_as_page_splices() {
    use jazz::query::Part;
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    connect(&server, &alice, user(1));
    let mut body = text(14, LARGE * 6);
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String(body.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    let page = 500_000..500_040;
    let query = Query::from("docs").select(["body"]).select_part(
        "body",
        Part::TextUtf16 {
            from: page.start as u64,
            to: page.end as u64,
        },
    );
    let mut stream = block_on(alice.subscribe(
        &alice.prepare_query(&query).unwrap(),
        ReadOpts::default().with_splices(["body"]),
    ))
    .unwrap();
    pump(&server, &[&alice]);
    no_rejections(&mut stream);
    let shown = |body: &str| body[page.clone()].to_owned();
    let before = shown(&body);
    // An edit inside the page is one page-relative splice.
    block_on(server.splice_value(
        "docs",
        row(1),
        "body",
        jazz::db::LargeValueUpdateSplice {
            at: 500_010,
            delete: 2,
            insert: "XY".as_bytes().to_vec(),
        },
        Default::default(),
    ))
    .unwrap();
    body.replace_range(500_010..500_012, "XY");
    pump(&server, &[&alice]);
    let got = splices_of(&mut stream, "body");
    assert_eq!(got.len(), 1, "{got:?}");
    let splices = got[0].clone().expect("page splices");
    assert_eq!(splices.len(), 1);
    assert_eq!((splices[0].at_utf16, splices[0].delete_utf16), (10, 2));
    assert_eq!(apply_delta_utf16(&before, &splices), shown(&body));
    // An insertion before the page shifts the window's content into it.
    let before = shown(&body);
    block_on(server.splice_value(
        "docs",
        row(1),
        "body",
        jazz::db::LargeValueUpdateSplice {
            at: 10,
            delete: 0,
            insert: "+++".as_bytes().to_vec(),
        },
        Default::default(),
    ))
    .unwrap();
    body.replace_range(10..10, "+++");
    pump(&server, &[&alice]);
    for splices in splices_of(&mut stream, "body") {
        let splices = splices.expect("page splices");
        assert_eq!(apply_delta_utf16(&before, &splices), shown(&body));
    }
}

/// An idle server and its idle client run no large-value reclaim pass per
/// tick: once a synced large value settled, ticks with nothing to send or
/// apply do no reclaim work on either side.
///
/// White-box on purpose: the pass count is the contract, which no read
/// observes.
#[test]
fn idle_sync_ticks_run_no_reclaim_pass() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    connect(&server, &alice, user(1));
    let _stream = subscribe(&alice, Query::from("docs"));
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String(text(70, LARGE))),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    pump(&server, &[&alice]);
    assert!(local_cell(&alice, "docs", 1, "body").unwrap().is_some());
    let passes = (
        server.large_value_reclaim_passes_for_test(),
        alice.large_value_reclaim_passes_for_test(),
    );
    pump(&server, &[&alice]);
    assert_eq!(
        (
            server.large_value_reclaim_passes_for_test(),
            alice.large_value_reclaim_passes_for_test(),
        ),
        passes,
        "idle ticks run no reclaim pass"
    );
}

fn bytes(seed: u64, len: usize) -> Vec<u8> {
    text(seed, len).into_bytes()
}

/// A photo shared after its last write: the reader may read its current
/// version, though not as of that version's own position, when no grant
/// existed yet. Its chunks are the row's content, so they are answered as
/// the row is (alpha.61 rc.1 adopter eval E15: the photo never arrived on
/// a local-first client, only on thin ones).
#[test]
fn a_row_shared_after_its_last_write_serves_its_chunks() {
    let server = open(0, AuthorSubject::SYSTEM);
    let image = bytes(61, LARGE);
    insert(
        &server,
        "photos",
        1,
        vec![
            ("caption", Value::String("beach".into())),
            ("image", Value::Bytes(image.clone())),
        ],
    );
    insert(
        &server,
        "grants",
        2,
        vec![
            ("photo", Value::Uuid(row(1).0)),
            ("reader", Value::String(user(1).principal_parts().1)),
        ],
    );
    let bob = open(1, user(1));
    let log = connect(&server, &bob, user(1));
    let _stream = subscribe(&bob, Query::from("photos"));
    pump(&server, &[&bob]);
    assert_eq!(
        local_cell(&bob, "photos", 1, "caption").unwrap(),
        Some(Value::String("beach".into())),
        "the row syncs"
    );
    assert!(log.borrow().contains(&"requests"), "{:?}", log.borrow());
    assert_eq!(
        local_cell(&bob, "photos", 1, "image").unwrap(),
        Some(Value::Bytes(image.clone())),
        "and so do its chunks"
    );

    // The reader may write the shared row, which keeps its value.
    block_on(bob.update(
        "photos",
        row(1),
        BTreeMap::from([("caption".to_owned(), Value::String("dunes".into()))]),
        Default::default(),
    ))
    .unwrap();
    pump(&server, &[&bob]);
    assert_eq!(
        local_cell(&server, "photos", 1, "caption").unwrap(),
        Some(Value::String("dunes".into())),
        "the server accepts the write"
    );
    assert_eq!(
        local_cell(&server, "photos", 1, "image").unwrap(),
        Some(Value::Bytes(image.clone()))
    );

    // Once the grant goes, the replica drops the row (SPEC 19.9). That its
    // chunks are no longer served is pinned in
    // `a_row_shared_later_serves_only_its_current_version`.
    block_on(server.delete("grants", row(2), Default::default())).unwrap();
    pump(&server, &[&bob]);
    assert_eq!(local_cell(&bob, "photos", 1, "caption").unwrap(), None);
}

/// Only the row's current version is read as the row is. A photo written
/// twice (bytes A, then B) and shared after: the reader is served B
/// through the current version and may build a write on it, but neither
/// pulls A nor bases a delta on the first version, which nothing granted
/// as of its position. Once the grant goes, B is not served either.
#[test]
fn a_row_shared_later_serves_only_its_current_version() {
    let server = open(0, AuthorSubject::SYSTEM);
    let (first, second) = (bytes(62, LARGE), bytes(63, LARGE));
    // A system replica sees every version as it is written: it names the
    // first one's position.
    let system = open(5, AuthorSubject::SYSTEM);
    let (_, _, seen) = connect_wires(&server, &system, AuthorSubject::SYSTEM);
    let _all = subscribe(&system, Query::from("photos").select(["caption"]));
    block_on(system.tick()).unwrap();
    block_on(server.tick()).unwrap();
    insert(
        &server,
        "photos",
        1,
        vec![
            ("caption", Value::String("v1".into())),
            ("image", Value::Bytes(first.clone())),
        ],
    );
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let first_at = seen
        .borrow()
        .iter()
        .find_map(|message| match message {
            SyncMessage::Rows { images, .. } => images
                .iter()
                .find(|image| image.table.ends_with("photos"))
                .map(|image| image.at),
            _ => None,
        })
        .expect("the first version, as the system replica sees it");
    block_on(server.update(
        "photos",
        row(1),
        BTreeMap::from([("image".to_owned(), Value::Bytes(second.clone()))]),
        Default::default(),
    ))
    .unwrap();
    insert(
        &server,
        "grants",
        2,
        vec![
            ("photo", Value::Uuid(row(1).0)),
            ("reader", Value::String(user(1).principal_parts().1)),
        ],
    );
    let root_of = |value: &[u8]| {
        jazz::large_values::prepare(jazz::large_values::LargeValueKind::Bytes, value)
            .unwrap()
            .value_ref
            .root
            .object_hash
            .0
    };
    let (root_a, root_b) = (root_of(&first), root_of(&second));

    let bob = open(1, user(1));
    let (_, up, down) = connect_wires(&server, &bob, user(1));
    let _stream = subscribe(&bob, Query::from("photos").select(["image"]));
    block_on(bob.tick()).unwrap();
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    // The current version as shipped, read off the wire before Bob's
    // replica takes it.
    let (current, key) = down
        .borrow()
        .iter()
        .find_map(|message| match message {
            SyncMessage::Rows { images, .. } => images
                .iter()
                .find(|image| image.table.ends_with("photos"))
                .map(|image| (image.at, image.key.clone())),
            _ => None,
        })
        .expect("the photo's image");
    down.borrow_mut().clear();
    let image_column = common::stored(&server, "photos", "image");
    let pull = |at: jazz::db::Pos, root: [u8; 32]| WirePull {
        table: "photos".to_owned(),
        id: *row(1).0.as_bytes(),
        key: key.clone(),
        at,
        root,
        nodes: vec![root],
        span: Some((0, LARGE as u64)),
    };
    let answered = |pulls: Vec<WirePull>| {
        down.borrow_mut().clear();
        up.borrow_mut()
            .push_back(SyncMessage::ChunkRequests { pulls });
        block_on(server.tick()).unwrap();
        let (mut sent, mut missing) = (BTreeSet::new(), BTreeSet::new());
        for message in down.borrow().iter() {
            if let SyncMessage::Chunks {
                nodes,
                missing: absent,
            } = message
            {
                sent.extend(nodes.iter().map(|node| node.hash));
                missing.extend(absent.iter().map(|node| node.hash));
            }
        }
        (sent, missing)
    };
    assert!(first_at.seq < current.seq);
    let pulls = vec![pull(current, root_b), pull(first_at, root_a)];
    let (sent, missing) = answered(pulls);
    assert!(
        sent.contains(&root_b),
        "the current version's value is served"
    );
    assert!(!sent.contains(&root_a), "the first version's never is");
    assert!(missing.contains(&root_a));

    // Deltas: over any earlier version refused, over the current accepted.
    let update = |tx: u64, seq: u64| SyncMessage::Commit {
        clock: 0,
        id: TxId::new(TxTime(tx), NodeUuid::from_bytes([1; 16])),
        kind: WireKind::Mergeable,
        ops: vec![WireOp {
            deltas: vec![CellDelta {
                column: image_column.clone(),
                depth: 0,
                key: Vec::new(),
                delta: WireDelta {
                    seq,
                    base: 0,
                    edits: Vec::new(),
                },
            }],
            ..WireWrite::Update {
                table: "photos".to_owned(),
                row: *row(1).0.as_bytes(),
                cells: [(image_column.clone(), Value::Nullable(None))].into(),
                target: WireTarget::Root,
                at: None,
            }
            .into()
        }],
        acting: Acting::Own,
    };
    down.borrow_mut().clear();
    let on_first = 1;
    up.borrow_mut().push_back(update(on_first, first_at.seq));
    let on_current = 1000;
    up.borrow_mut().push_back(update(on_current, current.seq));
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let fates: BTreeMap<u64, bool> = down
        .borrow()
        .iter()
        .filter_map(|message| match message {
            SyncMessage::Fate {
                id: TxId {
                    time: TxTime(tx), ..
                },
                outcome,
                ..
            } => Some((
                *tx,
                matches!(
                    outcome,
                    Outcome::Refused {
                        error: WireError::Rejected { message, .. },
                        ..
                    } if message.contains("large-value delta")
                ),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(fates.len(), 2, "{fates:?}");
    assert!(
        fates[&on_first],
        "a delta over the first version is refused: {fates:?}"
    );
    assert!(
        !fates[&on_current],
        "a delta over the current version is not: {fates:?}"
    );

    // The accepted write made a new current version, holding B too.
    let latest = down
        .borrow()
        .iter()
        .filter_map(|message| match message {
            SyncMessage::Rows { images, .. } => images
                .iter()
                .rfind(|image| image.table.ends_with("photos"))
                .map(|image| image.at),
            _ => None,
        })
        .next_back()
        .expect("the new version reaches Bob");
    assert!(latest.seq > current.seq);
    let (sent, _) = answered(vec![pull(latest, root_b)]);
    assert!(
        sent.contains(&root_b),
        "served through the new current version"
    );

    // Revoked: the current version's value is no longer served.
    block_on(server.delete("grants", row(2), Default::default())).unwrap();
    let (sent, missing) = answered(vec![pull(latest, root_b)]);
    assert!(sent.is_empty(), "nothing is served once the grant goes");
    assert!(missing.contains(&root_b));
}

/// A writer granted access after a row's last write edits its large value
/// with a delta over the version it holds, which another write supersedes
/// before the commit arrives (#5249). The base was readable while it was
/// current, so the commit lands over the new version like any concurrent
/// edit, rather than being refused. Versions superseded before the grant
/// stay unreadable: no pull through them, no delta over them.
///
/// ```text
/// server: V0 ── V1 ── grant(bob) ─────────── V2 (alice) ── bob's commit ✓
///                          │                                   ▲
/// bob:                     └── holds V1 ── delta over V1 ──────┘
///                                                 (V0: pull ✗, delta ✗)
/// ```
///
/// The pull and the delta over V0 are hand-built wire messages: no public
/// API names a version the replica never held.
#[test]
fn a_delta_shared_later_over_a_superseded_version_rebases() {
    let server = open(0, AuthorSubject::SYSTEM);
    let (zero, one) = (bytes(64, LARGE), bytes(65, LARGE));
    // V0, then V1, both before any grant.
    insert(
        &server,
        "photos",
        1,
        vec![
            ("caption", Value::String("v0".into())),
            ("image", Value::Bytes(zero.clone())),
        ],
    );
    let v0 = last_seq(&server);
    block_on(server.update(
        "photos",
        row(1),
        BTreeMap::from([
            ("caption".to_owned(), Value::String("v1".into())),
            ("image".to_owned(), Value::Bytes(one.clone())),
        ]),
        Default::default(),
    ))
    .unwrap();
    let v1 = last_seq(&server);
    assert!(v0 < v1);
    // Bob is granted after V1, and holds it.
    insert(
        &server,
        "grants",
        2,
        vec![
            ("photo", Value::Uuid(row(1).0)),
            ("reader", Value::String(user(1).principal_parts().1)),
        ],
    );
    let bob = open(1, user(1));
    let (_, up, down) = connect_wires(&server, &bob, user(1));
    let _stream = subscribe(&bob, Query::from("photos"));
    pump(&server, &[&bob]);
    assert_eq!(
        local_cell(&bob, "photos", 1, "image").unwrap(),
        Some(Value::Bytes(one.clone()))
    );

    // Bob stages an edit over V1; it goes as a delta naming V1.
    let suffix = b"<bob>".to_vec();
    block_on(bob.append_value("photos", row(1), "image", suffix.clone())).unwrap();
    for _ in 0..4 {
        block_on(bob.tick()).unwrap();
    }
    let staged = up.borrow().iter().any(|message| match message {
        SyncMessage::Commit { ops, .. } => ops
            .iter()
            .any(|op| op.deltas.iter().any(|delta| delta.delta.seq == v1)),
        _ => false,
    });
    assert!(staged, "bob's commit is a delta over V1: {:?}", up.borrow());

    // Alice's write (V2) reaches the server first.
    block_on(server.update(
        "photos",
        row(1),
        BTreeMap::from([("caption".to_owned(), Value::String("v2".into()))]),
        Default::default(),
    ))
    .unwrap();
    let v2 = last_seq(&server);
    assert!(v1 < v2);
    down.borrow_mut().clear();
    // The server alone takes the commit, so its fate is read off the wire
    // before Bob's replica takes it.
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let refused: Vec<String> = down
        .borrow()
        .iter()
        .filter_map(|message| match message {
            SyncMessage::Fate {
                outcome:
                    Outcome::Refused {
                        error: WireError::Rejected { message, .. },
                        ..
                    },
                ..
            } => Some(message.clone()),
            _ => None,
        })
        .collect();
    let fates = down
        .borrow()
        .iter()
        .filter(|message| matches!(message, SyncMessage::Fate { .. }))
        .count();
    assert_eq!(fates, 1, "bob's commit is decided");
    assert!(
        refused.is_empty(),
        "bob's commit is not refused: {refused:?}"
    );
    pump(&server, &[&bob]);
    // Landed over V2: Alice's caption and Bob's edit, on every side.
    let mut edited = one.clone();
    edited.extend_from_slice(&suffix);
    for db in [&server, &bob] {
        assert_eq!(
            local_cell(db, "photos", 1, "caption").unwrap(),
            Some(Value::String("v2".into()))
        );
        assert_eq!(
            local_cell(db, "photos", 1, "image").unwrap(),
            Some(Value::Bytes(edited.clone()))
        );
    }
    assert!(last_seq(&server) > v2);

    // V0 was superseded before the grant: Bob may neither pull it nor
    // base a delta on it.
    let key = Vec::new();
    let root_zero = jazz::large_values::prepare(jazz::large_values::LargeValueKind::Bytes, &zero)
        .unwrap()
        .value_ref
        .root
        .object_hash
        .0;
    down.borrow_mut().clear();
    up.borrow_mut().push_back(SyncMessage::ChunkRequests {
        pulls: vec![WirePull {
            table: "photos".to_owned(),
            id: *row(1).0.as_bytes(),
            key: key.clone(),
            at: jazz::db::Pos::at(v0),
            root: root_zero,
            nodes: vec![root_zero],
            span: Some((0, LARGE as u64)),
        }],
    });
    let image_column = common::stored(&server, "photos", "image");
    up.borrow_mut().push_back(SyncMessage::Commit {
        clock: 0,
        // Its own id, apart from the replica's commits.
        id: TxId::new(TxTime(1), NodeUuid::from_bytes([7; 16])),
        kind: WireKind::Mergeable,
        ops: vec![WireOp {
            deltas: vec![CellDelta {
                column: image_column.clone(),
                depth: 0,
                key: key.clone(),
                delta: WireDelta {
                    seq: v0,
                    base: 0,
                    edits: Vec::new(),
                },
            }],
            ..WireWrite::Update {
                table: "photos".to_owned(),
                row: *row(1).0.as_bytes(),
                cells: [(image_column, Value::Nullable(None))].into(),
                target: WireTarget::Root,
                at: None,
            }
            .into()
        }],
        acting: Acting::Own,
    });
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let (mut sent, mut missing, mut refused) = (BTreeSet::new(), BTreeSet::new(), false);
    for message in down.borrow().iter() {
        match message {
            SyncMessage::Chunks {
                nodes,
                missing: absent,
            } => {
                sent.extend(nodes.iter().map(|node| node.hash));
                missing.extend(absent.iter().map(|node| node.hash));
            }
            SyncMessage::Fate {
                outcome:
                    Outcome::Refused {
                        error: WireError::Rejected { message, .. },
                        ..
                    },
                ..
            } if message.contains("large-value delta") => refused = true,
            _ => {}
        }
    }
    assert!(!sent.contains(&root_zero), "V0's value is never served");
    assert!(missing.contains(&root_zero));
    assert!(refused, "a delta over V0 is refused");
}

/// The position of the photo's latest accepted version at the server.
fn last_seq(server: &Db) -> u64 {
    server
        .write_conflicts("photos", row(1), None)
        .unwrap()
        .last()
        .expect("an accepted version")
        .seq
}

/// A subscriber that joins a shared result while it waits for large-value
/// chunks waits with it: it is not opened on the rows from before the
/// change (nor told they are settled), and opens on the current rows once
/// the chunks arrive.
#[test]
fn a_subscriber_joining_a_result_that_awaits_chunks_opens_on_current_rows() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    connect(&server, &alice, user(1));
    let local = || ReadOpts {
        tier: ReadTier::LocalOnly,
        ..ReadOpts::default()
    };
    let subscribe_local = || {
        block_on(alice.subscribe(&alice.prepare_query(&Query::from("docs")).unwrap(), local()))
            .unwrap()
    };
    // A remote subscription brings the rows; the local ones share a result.
    let _remote = subscribe(&alice, Query::from("docs"));
    let mut first = subscribe_local();
    pump(&server, &[&alice]);
    while first.try_next_event().is_some() {}

    let body = text(7, LARGE);
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String(body.clone())),
            ("blob", Value::Bytes(vec![1, 2, 3])),
        ],
    );
    // The row reaches Alice, its chunks not yet.
    block_on(server.tick()).unwrap();
    block_on(alice.tick()).unwrap();
    let mut joiner = subscribe_local();
    let early: Vec<String> = std::iter::from_fn(|| joiner.try_next_event())
        .map(|event| format!("{event:?}"))
        .collect();
    assert!(
        early.is_empty(),
        "nothing before the chunks arrive: {early:?}"
    );

    pump(&server, &[&alice]);
    let later: Vec<String> = std::iter::from_fn(|| joiner.try_next_event())
        .map(|event| format!("{event:?}"))
        .collect();
    assert!(
        later
            .first()
            .is_some_and(|event| event.contains("reset: true") && event.contains(&body[..64])),
        "the joiner opens on the current row: {later:?}"
    );
}

// ---- session reads at the authority --------------------------------------------

/// A one-shot session read pushed straight onto the wire up to the server.
fn session_read(up: &Wire, id: u64, query: Query) {
    up.borrow_mut().push_back(SyncMessage::Read {
        id,
        query: Box::new(query),
        binding: BTreeMap::new(),
        include_deleted: false,
        tier: ReadTier::Remote,
        wait: None,
        view: Box::new(ReadViewSourceSpec::Current),
        since: None,
        span: ReadSpan::Once {
            at: None,
            mode: None,
        },
    });
}

/// What the server sent down after `from`, up to and including its
/// `Settled` for `id`; `None` if it did not settle.
fn answer(down: &Wire, from: usize, id: u64) -> Option<Vec<String>> {
    let messages = down.borrow();
    let mut out = Vec::new();
    for message in messages.iter().skip(from) {
        out.push(format!("{message:?}"));
        if matches!(message, SyncMessage::Settled { id: settled, .. } if *settled == id) {
            return Some(out);
        }
    }
    None
}

/// The authority answers a session's read with stored images: it never
/// decodes the rows' cells, so a partial selection of a large value reads
/// none of it there.
#[test]
fn an_authority_answers_a_session_read_without_reading_its_cells() {
    use jazz::query::Part;
    let core = open(0, AuthorSubject::SYSTEM);
    let tab = open(6, user(5));
    let (_, up, down) = connect_wires(&core, &tab, user(5));
    pump(&core, &[&tab]);
    let blob: Vec<u8> = (0..LARGE * 4).map(|n| (n * 5 % 251) as u8).collect();
    insert(
        &core,
        "docs",
        1,
        vec![
            ("body", Value::String(text(3, LARGE))),
            ("blob", Value::Bytes(blob)),
        ],
    );
    let query = Query::from("docs")
        .select(["body", "blob"])
        .select_part(
            "blob",
            Part::Bytes {
                from: 1000,
                to: 1100,
            },
        )
        .select_part("body", Part::TextUtf8 { from: 10, to: 20 });
    let from = down.borrow().len();
    session_read(&up, 77, query.clone());
    let before = jazz::cell_ranges_for_test();
    for _ in 0..3 {
        block_on(core.tick()).unwrap();
    }
    let ranges = jazz::cell_ranges_for_test() - before;
    let answer = answer(&down, from, 77).expect("the read settled");
    assert!(
        answer.iter().any(|message| message.starts_with("Rows")),
        "{answer:?}"
    );
    assert_eq!(ranges, 0, "the authority read {ranges} cell ranges");

    // A read of the whole columns rebuilds neither value.
    let from = down.borrow().len();
    session_read(&up, 78, Query::from("docs"));
    let before = jazz::full_materializations_for_test();
    for _ in 0..3 {
        block_on(core.tick()).unwrap();
    }
    let rebuilt = jazz::full_materializations_for_test() - before;
    assert!(self::answer(&down, from, 78).is_some());
    assert_eq!(rebuilt, 0, "the authority rebuilt {rebuilt} values whole");

    // Decoding them is what read them: the same two reads, decoded.
    jazz::decode_session_read_cells_for_test(true);
    let (ranges, rebuilt) = (
        jazz::cell_ranges_for_test(),
        jazz::full_materializations_for_test(),
    );
    session_read(&up, 79, query.clone());
    session_read(&up, 80, Query::from("docs"));
    for _ in 0..3 {
        block_on(core.tick()).unwrap();
    }
    jazz::decode_session_read_cells_for_test(false);
    assert_eq!(jazz::cell_ranges_for_test() - ranges, 2);
    assert_eq!(jazz::full_materializations_for_test() - rebuilt, 2);
}

/// A session read's answer is the same whether or not the authority
/// decodes the rows' cells: every part of it comes from row identities,
/// versions, joined rows and stored images. Two sessions of one identity
/// make the same reads in the same order, one with cells decoded and one
/// without (an answer depends on what its session already holds).
#[test]
fn a_session_reads_answer_does_not_depend_on_its_cells() {
    use jazz::query::{ArraySubquery, Part};
    let core = open(0, AuthorSubject::SYSTEM);
    let decoding = open(6, user(5));
    let skipping = open(7, user(5));
    let (_, up_decoding, down_decoding) = connect_wires(&core, &decoding, user(5));
    let (_, up_skipping, down_skipping) = connect_wires(&core, &skipping, user(5));
    pump(&core, &[&decoding, &skipping]);
    let blob: Vec<u8> = (0..LARGE * 2).map(|n| (n * 3 % 251) as u8).collect();
    for n in 1..=3u8 {
        insert(
            &core,
            "docs",
            n,
            vec![
                ("body", Value::String(text(u64::from(n), LARGE / 4))),
                ("blob", Value::Bytes(blob.clone())),
            ],
        );
        insert(&core, "links", 10 + n, vec![("doc", Value::Uuid(row(n).0))]);
    }
    insert(
        &core,
        "notes",
        20,
        vec![("text", Value::String("note".into()))],
    );
    insert(
        &core,
        "comments",
        21,
        vec![("note", Value::Uuid(row(20).0))],
    );
    insert(
        &core,
        "photos",
        30,
        vec![
            ("caption", Value::String("seen".into())),
            ("image", Value::Bytes(blob.clone())),
        ],
    );
    insert(
        &core,
        "photos",
        31,
        vec![
            ("caption", Value::String("unseen".into())),
            ("image", Value::Bytes(Vec::new())),
        ],
    );
    insert(
        &core,
        "grants",
        32,
        vec![
            ("photo", Value::Uuid(row(30).0)),
            ("reader", Value::String(user(5).principal_parts().1)),
        ],
    );
    let queries = vec![
        Query::from("docs"),
        Query::from("docs")
            .order_by("body", OrderDirection::Desc)
            .limit(2),
        Query::from("docs")
            .select(["blob"])
            .select_part("blob", Part::Bytes { from: 7, to: 77 }),
        Query::from("docs")
            .select(["body"])
            .select_part("body", Part::TextUtf16 { from: 3, to: 9 }),
        Query::from("links").array_subquery(
            ArraySubquery::new("doc", "docs", "id", "doc")
                .select(["blob"])
                .select_part("blob", Part::Bytes { from: 0, to: 9 }),
        ),
        Query::from("comments"),
        Query::from("photos"),
        Query::from("photos").filter(eq(col("caption"), lit(Value::String("seen".into())))),
        // Parts past the end of their values, chunked and inline: clamped
        // to the value (#5502), decoded or not.
        Query::from("docs").select(["blob"]).select_part(
            "blob",
            Part::Bytes {
                from: 0,
                to: (LARGE * 2 + 1) as u64,
            },
        ),
        Query::from("docs").select(["body"]).select_part(
            "body",
            Part::TextUtf16 {
                from: 10,
                to: LARGE as u64,
            },
        ),
        Query::from("photos")
            .select(["caption"])
            .select_part("caption", Part::TextUtf8 { from: 2, to: 99 }),
    ];
    let sent = |down: &Wire, from: usize| -> Vec<String> {
        down.borrow()
            .iter()
            .skip(from)
            .map(|message| format!("{message:?}"))
            .collect()
    };
    for (n, query) in queries.into_iter().enumerate() {
        let mut answers = Vec::new();
        for (decode, up, down) in [
            (true, &up_decoding, &down_decoding),
            (false, &up_skipping, &down_skipping),
        ] {
            jazz::decode_session_read_cells_for_test(decode);
            let from = down.borrow().len();
            session_read(up, 500 + n as u64, query.clone());
            for _ in 0..3 {
                block_on(core.tick()).unwrap();
            }
            answers.push(sent(down, from));
        }
        jazz::decode_session_read_cells_for_test(false);
        assert!(!answers[0].is_empty(), "query {n} was answered");
        assert_eq!(answers[0], answers[1], "query {n}");
        let refused = answers[0].iter().any(|m| m.starts_with("Refused"));
        assert!(!refused, "query {n}: {:?}", answers[0]);
    }
}

/// A relay decodes a session read's cells: the chunks it lacks are what
/// make it fetch them upstream, so it holds the part's path by the time it
/// answers.
#[test]
fn a_relay_holds_the_part_it_answers_a_session_read_with() {
    use jazz::query::Part;
    let core = open(0, AuthorSubject::SYSTEM);
    let relay = open(5, user(5));
    let tab = open(6, user(5));
    connect(&core, &relay, user(5));
    let (_, up, down) = connect_wires(&relay, &tab, user(5));
    let blob: Vec<u8> = (0..LARGE * 4).map(|n| (n * 7 % 251) as u8).collect();
    insert(
        &core,
        "docs",
        1,
        vec![
            ("body", Value::String("small".into())),
            ("blob", Value::Bytes(blob)),
        ],
    );
    for _ in 0..6 {
        block_on(relay.tick()).unwrap();
        block_on(core.tick()).unwrap();
    }
    assert_eq!(relay.large_value_nodes_for_test().unwrap().0, 0);
    let from = down.borrow().len();
    session_read(
        &up,
        77,
        Query::from("docs").select(["blob"]).select_part(
            "blob",
            Part::Bytes {
                from: 500_000,
                to: 500_100,
            },
        ),
    );
    let mut held = None;
    for _ in 0..24 {
        block_on(relay.tick()).unwrap();
        if answer(&down, from, 77).is_some() {
            held = Some(relay.large_value_nodes_for_test().unwrap().0);
            break;
        }
        block_on(core.tick()).unwrap();
    }
    let held = held.expect("the relay answered the read");
    assert!(held > 0, "the relay answered without the part's chunks");
}

// ---- ranges past the end (#5502) ---------------------------------------------

/// The values `column` took in `stream`'s events since it was last read,
/// in order. A rejection fails the test: the subscription must live on.
fn shown(stream: &mut SubscriptionStream, column: &str) -> Vec<Option<Value>> {
    let mut out = Vec::new();
    while let Some(event) = stream.try_next_event() {
        match event {
            jazz::db::SubscriptionEvent::Delta { added, updated, .. } => {
                for row in added.iter().chain(&updated) {
                    out.push(
                        row.cells()
                            .find(|(name, _)| *name == column)
                            .and_then(|(_, value)| value.cloned()),
                    );
                }
            }
            other => panic!("the subscription ended: {other:?}"),
        }
    }
    out
}

fn update(db: &Db, n: u8, cells: Vec<(&str, Value)>) {
    block_on(
        db.update(
            "docs",
            row(n),
            cells
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect(),
            jazz::db::UpdateOptions::default(),
        ),
    )
    .unwrap();
    block_on(db.tick()).unwrap();
}

/// #5502: a value that shrinks below a subscribed range clamps the range
/// to its new end (empty when it starts past it), and the subscription
/// follows the value as it grows again. UTF-16, UTF-8 and byte ranges.
#[test]
fn a_subscribed_range_past_a_shrunk_values_end_clamps_and_lives_on() {
    use jazz::query::Part;
    let db = open(0, AuthorSubject::SYSTEM);
    insert(
        &db,
        "docs",
        1,
        vec![
            ("body", Value::String("abcdefgh".into())),
            ("blob", Value::Bytes(b"abcdefgh".to_vec())),
        ],
    );
    let string = |s: &str| Some(Value::String(s.into()));
    let bytes = |b: &[u8]| Some(Value::Bytes(b.to_vec()));
    let ranged = |column: &str, part: Part| {
        Query::from("docs")
            .select(["body", "blob"])
            .select_part(column, part)
    };
    let whole = ranged("body", Part::TextUtf16 { from: 0, to: 8 });
    let tail = ranged("body", Part::TextUtf16 { from: 4, to: 8 });
    let middle = ranged("body", Part::TextUtf8 { from: 2, to: 6 });
    let blob = ranged("blob", Part::Bytes { from: 2, to: 6 });
    let mut whole_s = subscribe(&db, whole.clone());
    let mut tail_s = subscribe(&db, tail.clone());
    let mut middle_s = subscribe(&db, middle.clone());
    let mut blob_s = subscribe(&db, blob.clone());
    block_on(db.tick()).unwrap();
    assert_eq!(
        shown(&mut whole_s, "body").last(),
        Some(&string("abcdefgh"))
    );
    assert_eq!(shown(&mut tail_s, "body").last(), Some(&string("efgh")));
    assert_eq!(shown(&mut middle_s, "body").last(), Some(&string("cdef")));
    assert_eq!(shown(&mut blob_s, "blob").last(), Some(&bytes(b"cdef")));

    // Shrunk below every range: each clamps, the one past the end to empty.
    update(
        &db,
        1,
        vec![
            ("body", Value::String("ab".into())),
            ("blob", Value::Bytes(b"ab".to_vec())),
        ],
    );
    assert_eq!(shown(&mut whole_s, "body").last(), Some(&string("ab")));
    assert_eq!(shown(&mut tail_s, "body").last(), Some(&string("")));
    assert_eq!(shown(&mut middle_s, "body").last(), Some(&string("")));
    assert_eq!(shown(&mut blob_s, "blob").last(), Some(&bytes(b"")));
    // A one-shot read of the same query clamps alike.
    assert_eq!(partial_rows(&db, &tail, "body"), vec![string("")]);
    assert_eq!(partial_rows(&db, &blob, "blob"), vec![bytes(b"")]);

    // Partly overlapping: the part the value still covers.
    update(
        &db,
        1,
        vec![
            ("body", Value::String("abcdé".into())),
            ("blob", Value::Bytes(b"abcd".to_vec())),
        ],
    );
    assert_eq!(shown(&mut whole_s, "body").last(), Some(&string("abcdé")));
    assert_eq!(shown(&mut tail_s, "body").last(), Some(&string("é")));
    // "abcdé" is 6 UTF-8 bytes: [2, 6) is all there.
    assert_eq!(shown(&mut middle_s, "body").last(), Some(&string("cdé")));
    assert_eq!(shown(&mut blob_s, "blob").last(), Some(&bytes(b"cd")));
    assert_eq!(partial_rows(&db, &blob, "blob"), vec![bytes(b"cd")]);

    // Grown back: every range shows its whole window again.
    update(
        &db,
        1,
        vec![
            ("body", Value::String("abcdefgh".into())),
            ("blob", Value::Bytes(b"abcdefgh".to_vec())),
        ],
    );
    assert_eq!(
        shown(&mut whole_s, "body").last(),
        Some(&string("abcdefgh"))
    );
    assert_eq!(shown(&mut tail_s, "body").last(), Some(&string("efgh")));
    assert_eq!(shown(&mut middle_s, "body").last(), Some(&string("cdef")));
    assert_eq!(shown(&mut blob_s, "blob").last(), Some(&bytes(b"cdef")));
}

/// #5502 on chunked values a replica reads in part: the clamped range
/// reads through the shrunk value's tree, and grows back with it. The text
/// is multi-byte (`é` is one UTF-16 unit and two UTF-8 bytes, `🚀` two
/// and four), so UTF-16 and UTF-8 bounds differ from char counts.
#[test]
fn a_subscribed_range_on_a_replica_clamps_as_a_chunked_value_shrinks() {
    use jazz::query::Part;
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    connect(&server, &alice, user(1));
    let chars: Vec<char> = text(17, LARGE * 4)
        .chars()
        .enumerate()
        .map(|(n, c)| match n % 7 {
            1 => 'é',
            4 => '🚀',
            _ => c,
        })
        .collect();
    let body = |n: usize| chars[..n].iter().collect::<String>();
    let blob = text(19, LARGE * 4).into_bytes();
    let full = chars.len();
    insert(
        &server,
        "docs",
        1,
        vec![
            ("body", Value::String(body(full))),
            ("blob", Value::Bytes(blob.clone())),
        ],
    );
    // Window bounds on char boundaries 600_000..600_050, in each unit.
    let units = |n: usize, utf16: bool| -> u64 {
        chars[..n]
            .iter()
            .map(|c| if utf16 { c.len_utf16() } else { c.len_utf8() } as u64)
            .sum()
    };
    let (lo, hi) = (600_000, 600_050);
    let utf16_q = Query::from("docs").select(["body"]).select_part(
        "body",
        Part::TextUtf16 {
            from: units(lo, true),
            to: units(hi, true),
        },
    );
    let utf8_q = Query::from("docs").select(["body"]).select_part(
        "body",
        Part::TextUtf8 {
            from: units(lo, false),
            to: units(hi, false),
        },
    );
    let (from, to) = (700_000_u64, 700_050_u64);
    let bytes_q = Query::from("docs")
        .select(["blob"])
        .select_part("blob", Part::Bytes { from, to });
    let mut utf16_s = subscribe(&alice, utf16_q);
    let mut utf8_s = subscribe(&alice, utf8_q);
    let mut bytes_s = subscribe(&alice, bytes_q);
    pump(&server, &[&alice]);
    // What the window shows of a body `n` chars long, and of a blob `len`
    // bytes long.
    let text_window = |n: usize| Some(Value::String(chars[lo.min(n)..hi.min(n)].iter().collect()));
    let blob_window = |len: usize| {
        Some(Value::Bytes(
            blob[(from as usize).min(len)..(to as usize).min(len)].to_vec(),
        ))
    };
    let check = |n: usize,
                 len: usize,
                 utf16_s: &mut SubscriptionStream,
                 utf8_s: &mut SubscriptionStream,
                 bytes_s: &mut SubscriptionStream| {
        assert_eq!(shown(utf16_s, "body").last(), Some(&text_window(n)), "{n}");
        assert_eq!(shown(utf8_s, "body").last(), Some(&text_window(n)), "{n}");
        assert_eq!(
            shown(bytes_s, "blob").last(),
            Some(&blob_window(len)),
            "{len}"
        );
    };
    check(full, blob.len(), &mut utf16_s, &mut utf8_s, &mut bytes_s);

    // Shrunk to end inside each window, then before it; all stay chunked.
    for (n, len) in [
        (lo + 20, from as usize + 20),
        (lo - 1000, from as usize - 1000),
    ] {
        update(
            &server,
            1,
            vec![
                ("body", Value::String(body(n))),
                ("blob", Value::Bytes(blob[..len].to_vec())),
            ],
        );
        pump(&server, &[&alice]);
        check(n, len, &mut utf16_s, &mut utf8_s, &mut bytes_s);
    }

    // Grown back: the whole window again.
    update(
        &server,
        1,
        vec![
            ("body", Value::String(body(full))),
            ("blob", Value::Bytes(blob.clone())),
        ],
    );
    pump(&server, &[&alice]);
    check(full, blob.len(), &mut utf16_s, &mut utf8_s, &mut bytes_s);
}

/// The direct range read (`Db::read_value_range`) names exact bytes, like
/// a file read: past the end it still fails, and says so. A query's
/// inverted range, which no value can satisfy, is refused as it prepares.
#[test]
fn a_direct_range_read_past_the_end_still_fails_explicitly() {
    use jazz::query::Part;
    let db = open(0, AuthorSubject::SYSTEM);
    insert(
        &db,
        "docs",
        1,
        vec![
            ("body", Value::String("ab".into())),
            ("blob", Value::Bytes(b"ab".to_vec())),
        ],
    );
    for column in ["body", "blob"] {
        let error = block_on(db.read_value_range("docs", row(1), column, 0..8)).unwrap_err();
        assert!(
            format!("{error:?}").contains("value range is out of bounds"),
            "{error:?}"
        );
        assert_eq!(
            block_on(db.read_value_range("docs", row(1), column, 0..2)).unwrap(),
            b"ab"
        );
    }
    let inverted = Query::from("docs")
        .select(["body"])
        .select_part("body", Part::TextUtf16 { from: 2, to: 1 });
    let error = db.prepare_query(&inverted).map(|_| ()).unwrap_err();
    assert!(
        format!("{error:?}").contains("ends before it starts"),
        "{error:?}"
    );
}

/// Admitting an uploaded bytes value proves its tree once: the walk that
/// authenticates every node (object hash, logical hash, metrics) is the
/// whole check, because the logical-value validator reads nothing of a
/// bytes value. Reading the value back a second time proves nothing more.
/// Text keeps its read-back: UTF-8, its UTF-16 length and JSON are checked
/// on the bytes themselves.
#[test]
fn an_uploaded_bytes_value_is_read_once_on_admission() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    connect(&server, &alice, user(1));
    let blob: Vec<u8> = (0..LARGE * 4).map(|n| (n * 13 % 251) as u8).collect();
    let before = jazz::large_values::finalize_validation_bytes_for_test();
    insert(
        &alice,
        "docs",
        1,
        vec![
            ("body", Value::String("small".into())),
            ("blob", Value::Bytes(blob.clone())),
        ],
    );
    pump(&server, &[&alice]);
    let read = jazz::large_values::finalize_validation_bytes_for_test() - before;
    assert_eq!(
        local_cell(&server, "docs", 1, "blob").unwrap(),
        Some(Value::Bytes(blob.clone()))
    );
    assert!(
        read >= blob.len() as u64 && read < blob.len() as u64 * 3 / 2,
        "admission read {read} bytes of a {}-byte value",
        blob.len()
    );

    // A text value of the same size is still read back to check its text.
    let body = text(7, LARGE * 4);
    let before = jazz::large_values::finalize_validation_bytes_for_test();
    insert(
        &alice,
        "docs",
        2,
        vec![
            ("body", Value::String(body.clone())),
            ("blob", Value::Bytes(Vec::new())),
        ],
    );
    pump(&server, &[&alice]);
    let read = jazz::large_values::finalize_validation_bytes_for_test() - before;
    assert_eq!(
        local_cell(&server, "docs", 2, "body").unwrap(),
        Some(Value::String(body.clone()))
    );
    assert!(
        read >= 2 * body.len() as u64,
        "text admission read {read} bytes of a {}-byte value",
        body.len()
    );
}

/// With the read-back skipped for bytes, the tree walk alone still refuses
/// an upload that does not prove its value: a descriptor whose length or
/// logical hash disagrees with the pushed tree, a tree missing a leaf, and
/// a leaf whose bytes do not match the hash it is pushed under.
#[test]
fn an_uploaded_bytes_value_that_does_not_prove_its_tree_is_refused() {
    use jazz::large_values::{ChunkNode, LargeValueKind, StagedChunk, decode_node};

    let server = open(0, AuthorSubject::SYSTEM);
    let mallory = open(9, user(9));
    let (_, up, down) = connect_wires(&server, &mallory, user(9));
    pump(&server, &[&mallory]);
    let blob = |seed: u64| -> Vec<u8> {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        (0..LARGE * 2)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    };
    let prepared = |seed| jazz::large_values::prepare(LargeValueKind::Bytes, &blob(seed)).unwrap();
    let is_leaf = |chunk: &StagedChunk| {
        matches!(
            decode_node(
                LargeValueKind::Bytes,
                chunk.node_ref.object_hash,
                &chunk.encoded
            ),
            Ok(ChunkNode::Leaf { .. })
        )
    };
    let push = |chunks: Vec<StagedChunk>| {
        up.borrow_mut().push_back(SyncMessage::PushChunks {
            nodes: chunks
                .into_iter()
                .map(|chunk| WireChunk {
                    hash: chunk.node_ref.object_hash.0,
                    bytes: chunk.encoded,
                })
                .collect(),
        });
    };
    let id = |tx: u64| TxId::new(TxTime(tx), NodeUuid::from_bytes([9; 16]));
    let commit = |tx: u64, n: u8, value: jazz::large_values::LargeValueRef| {
        up.borrow_mut().push_back(SyncMessage::Commit {
            clock: 0,
            id: id(tx),
            kind: WireKind::Mergeable,
            ops: vec![
                WireWrite::Insert {
                    table: "docs".to_owned(),
                    row: *row(n).0.as_bytes(),
                    cells: [
                        (
                            common::stored(&server, "docs", "body"),
                            Value::String("small".into()),
                        ),
                        (
                            common::stored(&server, "docs", "blob"),
                            Value::Large(Box::new(value)),
                        ),
                    ]
                    .into(),
                    target: WireTarget::Root,
                    at: None,
                }
                .into(),
            ],
            acting: Acting::Own,
        });
    };
    let accepted = |tx: u64| -> Option<bool> {
        down.borrow().iter().find_map(|message| match message {
            SyncMessage::Fate {
                id: fate, outcome, ..
            } if *fate == id(tx) => Some(outcome.result().is_ok()),
            _ => None,
        })
    };
    let settle = || {
        for _ in 0..4 {
            block_on(server.tick()).unwrap();
        }
    };

    // The harness: an honest upload is accepted.
    let honest = prepared(1);
    push(honest.staged_chunks.clone());
    commit(1, 1, honest.value_ref.clone());
    settle();
    assert_eq!(accepted(1), Some(true), "an honest upload is admitted");

    // A descriptor one byte longer than its tree.
    let long = prepared(2);
    push(long.staged_chunks.clone());
    let mut value = long.value_ref.clone();
    value.byte_length += 1;
    commit(2, 2, value);
    // A descriptor naming another logical hash.
    let mut value = long.value_ref.clone();
    value.logical_hash.0[0] ^= 1;
    commit(3, 3, value);
    // A tree missing one leaf.
    let holed = prepared(3);
    let leaf = holed
        .staged_chunks
        .iter()
        .position(is_leaf)
        .expect("a multi-leaf tree");
    let mut chunks = holed.staged_chunks.clone();
    chunks.remove(leaf);
    push(chunks);
    commit(4, 4, holed.value_ref.clone());
    // A leaf pushed under its hash with other bytes.
    let flipped = prepared(4);
    let mut chunks = flipped.staged_chunks.clone();
    let leaf = chunks.iter().position(is_leaf).expect("a multi-leaf tree");
    let last = chunks[leaf].encoded.len() - 1;
    chunks[leaf].encoded[last] ^= 1;
    push(chunks);
    commit(5, 5, flipped.value_ref.clone());
    settle();

    for tx in 2..=5 {
        assert_ne!(accepted(tx), Some(true), "tx {tx} was admitted");
        let n = tx as u8;
        assert_eq!(
            local_cell(&server, "docs", n, "blob").ok().flatten(),
            None,
            "row {n} is on the server"
        );
    }
}

/// A duplex whose queue up to the server takes at most `cap` messages:
/// past that it refuses with `Backpressure`, as a full socket does.
struct Bounded {
    out: Wire,
    inbound: Wire,
    cap: usize,
    features: jazz::wire::WireFeatures,
}

impl Transport for Bounded {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if self.out.borrow().len() >= self.cap {
            return Err(TransportError::Backpressure);
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.features
    }
}

/// Connect `client` to `server` over a [`Bounded`] link of `cap`
/// messages each way, both negotiating `features`.
fn connect_bounded(
    server: &Db,
    client: &Db,
    identity: AuthorSubject,
    cap: usize,
    features: jazz::wire::WireFeatures,
) -> (Wire, Wire) {
    let (up, down, _) = connect_bounded_handle(server, client, identity, cap, features);
    (up, down)
}

/// [`connect_bounded`], also handing back the client's link.
fn connect_bounded_handle(
    server: &Db,
    client: &Db,
    identity: AuthorSubject,
    cap: usize,
    features: jazz::wire::WireFeatures,
) -> (Wire, Wire, jazz::db::Upstream) {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let upstream = block_on(client.connect_upstream(Box::new(Bounded {
        out: up.clone(),
        inbound: down.clone(),
        cap,
        features,
    })));
    server
        .accept_subscriber(
            Box::new(Bounded {
                out: down.clone(),
                inbound: up.clone(),
                cap: usize::MAX,
                features,
            }),
            identity,
        )
        .unwrap();
    (up, down, upstream)
}

/// A value's nodes are read a batch at a time as the link takes them: a
/// full queue holds at most what it took, and the commit follows its
/// last batch.
#[test]
fn a_large_push_reads_its_nodes_only_as_the_link_takes_them() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let (up, _down) = connect_bounded(&server, &alice, user(1), 2, jazz::wire::FEATURE_NONE);
    let blob = text(11, 8 << 20).into_bytes();
    insert(
        &alice,
        "docs",
        1,
        vec![
            ("body", Value::String(String::new())),
            ("blob", Value::Bytes(blob.clone())),
        ],
    );
    let mut kinds = Vec::new();
    let mut ticks = 0;
    loop {
        block_on(alice.tick()).unwrap();
        assert!(
            up.borrow().len() <= 2,
            "the link took no more than it holds"
        );
        let sent: Vec<SyncMessage> = up.borrow().iter().cloned().collect();
        kinds.extend(sent.iter().map(SyncMessage::kind));
        block_on(server.tick()).unwrap();
        ticks += 1;
        if local_cell(&server, "docs", 1, "blob").unwrap().is_some() || ticks > 64 {
            break;
        }
    }
    assert_eq!(
        local_cell(&server, "docs", 1, "blob").unwrap(),
        Some(Value::Bytes(blob))
    );
    let pushes = kinds.iter().filter(|kind| **kind == "PushChunks").count();
    assert!(
        pushes >= 8,
        "8 MiB goes in batches of a frame's half: {kinds:?}"
    );
    let commit = kinds
        .iter()
        .position(|kind| *kind == "Commit")
        .expect("a commit");
    assert!(
        kinds[..commit]
            .iter()
            .filter(|kind| **kind == "PushChunks")
            .count()
            == pushes,
        "every batch precedes the commit: {kinds:?}"
    );
}

type Reported = Rc<RefCell<Vec<jazz::db::Transfer>>>;

/// Every progress report `db` makes, in order.
fn record_transfers(db: &Db) -> Reported {
    let reported = Reported::default();
    let into = reported.clone();
    db.subscribe_transfers(Box::new(move |transfers| {
        into.borrow_mut().extend_from_slice(transfers);
    }));
    reported
}

fn insert_blob(db: &Db, n: u8, blob: &[u8]) {
    insert(
        db,
        "docs",
        n,
        vec![
            ("body", Value::String(String::new())),
            ("blob", Value::Bytes(blob.to_vec())),
        ],
    );
}

/// Over a link that acknowledges pushes, an upload's progress counts what
/// the server stored: it only grows, reaches its total, and is `Done` only
/// once the commit is accepted.
#[test]
fn upload_progress_counts_what_the_server_stored() {
    use jazz::db::TransferState;
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let (_up, down) = connect_bounded(&server, &alice, user(1), 2, jazz::wire::FEATURE_CHUNK_ACKS);
    let reported = record_transfers(&alice);
    let blob = text(12, 4 << 20).into_bytes();
    insert_blob(&alice, 1, &blob);
    let mut acks = 0;
    // Polled, unthrottled: the listener reports progress within a state at
    // most every 100 ms, and these ticks take less.
    let mut polled = Vec::new();
    for _ in 0..64 {
        block_on(alice.tick()).unwrap();
        polled.extend(alice.transfers());
        block_on(server.tick()).unwrap();
        acks += down
            .borrow()
            .iter()
            .filter(|message| matches!(message, SyncMessage::ChunksStored { .. }))
            .count();
        if alice
            .transfers()
            .iter()
            .any(|transfer| transfer.progress.state == TransferState::Done)
        {
            break;
        }
    }
    block_on(alice.tick()).unwrap();
    assert!(acks >= 4, "each stored push is acknowledged: {acks}");
    let reported = reported.borrow();
    let last = reported.last().expect("progress was reported");
    assert_eq!(last.progress.state, TransferState::Done);
    assert_eq!(last.progress.done_bytes, last.progress.total_bytes);
    assert!(last.progress.total_bytes >= blob.len() as u64);
    polled.extend(alice.transfers());
    assert!(
        polled
            .windows(2)
            .all(|pair| pair[0].progress.done_bytes <= pair[1].progress.done_bytes),
        "progress only grows: {polled:?}"
    );
    assert!(
        polled.iter().any(|transfer| {
            transfer.progress.state == TransferState::Transferring
                && transfer.progress.done_bytes > 0
                && transfer.progress.done_bytes < transfer.progress.total_bytes
        }),
        "some progress shows before the end: {polled:?}"
    );
    assert_eq!(
        reported
            .iter()
            .filter(|transfer| transfer.progress.state == TransferState::Done)
            .count(),
        1
    );
    assert_eq!(
        alice.transfer_progress(last.upload_tx().expect("an upload")),
        Some(last.progress)
    );
}

/// Over a link that does not acknowledge pushes (an older server), what
/// was handed to the link counts, and no `ChunksStored` is ever sent.
#[test]
fn upload_progress_without_acks_counts_what_was_handed_on() {
    use jazz::db::TransferState;
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let (_up, down) = connect_bounded(&server, &alice, user(1), 2, jazz::wire::FEATURE_NONE);
    let reported = record_transfers(&alice);
    insert_blob(&alice, 1, &text(13, 3 << 20).into_bytes());
    for _ in 0..64 {
        block_on(alice.tick()).unwrap();
        assert!(
            !down
                .borrow()
                .iter()
                .any(|message| matches!(message, SyncMessage::ChunksStored { .. })),
            "an old peer never sees the new message"
        );
        block_on(server.tick()).unwrap();
    }
    block_on(alice.tick()).unwrap();
    let reported = reported.borrow();
    assert!(reported.iter().any(|transfer| {
        transfer.progress.state == TransferState::Transferring && transfer.progress.done_bytes > 0
    }));
    assert_eq!(reported.last().unwrap().progress.state, TransferState::Done);
}

/// Offline, an upload waits, sized by its values until it starts.
#[test]
fn an_offline_upload_waits_with_its_values_length() {
    use jazz::db::TransferState;
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let (_up, _down, link) =
        connect_bounded_handle(&server, &alice, user(1), 2, jazz::wire::FEATURE_CHUNK_ACKS);
    alice.detach_connection(&link);
    let blob = text(14, 1 << 20).into_bytes();
    insert_blob(&alice, 1, &blob);
    block_on(alice.tick()).unwrap();
    let transfers = alice.transfers();
    assert_eq!(transfers.len(), 1, "{transfers:?}");
    assert_eq!(transfers[0].progress.state, TransferState::Waiting);
    assert_eq!(transfers[0].progress.total_bytes, blob.len() as u64);
    assert_eq!(transfers[0].progress.done_bytes, 0);
}

/// Through a relay, a tab's upload counts what the server stored, not
/// what the relay did: with the relay's upstream away, the tab's pushes
/// stay unacknowledged; once it is back they are acknowledged as the
/// server stores the relay's pushes.
#[test]
fn upload_progress_through_a_relay_counts_what_the_server_stored() {
    use jazz::db::TransferState;
    let core = open(0, AuthorSubject::SYSTEM);
    let relay = open(5, user(5));
    let tab = open(6, user(5));
    let (_relay_up, _relay_down, relay_link) =
        connect_bounded_handle(&core, &relay, user(5), 2, jazz::wire::FEATURE_CHUNK_ACKS);
    relay.detach_connection(&relay_link);
    let (_tab_up, tab_down) = connect_bounded(
        &relay,
        &tab,
        user(5),
        usize::MAX,
        jazz::wire::FEATURE_CHUNK_ACKS,
    );
    let reported = record_transfers(&tab);
    let blob = text(15, 2 << 20).into_bytes();
    insert_blob(&tab, 1, &blob);
    for _ in 0..8 {
        block_on(tab.tick()).unwrap();
        block_on(relay.tick()).unwrap();
    }
    block_on(tab.tick()).unwrap();
    assert!(
        !tab_down
            .borrow()
            .iter()
            .any(|message| matches!(message, SyncMessage::ChunksStored { .. })),
        "the relay holds its acknowledgement while its upstream is away"
    );
    let progress = tab.transfers()[0].progress;
    assert_eq!(progress.state, TransferState::Transferring);
    assert_eq!(progress.done_bytes, 0);
    // The relay's upstream comes back.
    connect_bounded(&core, &relay, user(5), 1, jazz::wire::FEATURE_CHUNK_ACKS);
    let mut polled = Vec::new();
    for _ in 0..64 {
        block_on(tab.tick()).unwrap();
        block_on(relay.tick()).unwrap();
        block_on(core.tick()).unwrap();
        block_on(relay.tick()).unwrap();
        block_on(tab.tick()).unwrap();
        polled.push(tab.transfers()[0].progress);
        if tab.transfers()[0].progress.state == TransferState::Done {
            break;
        }
    }
    assert!(
        polled.iter().any(|progress| {
            progress.state == TransferState::Transferring
                && progress.done_bytes > 0
                && progress.done_bytes < progress.total_bytes
        }),
        "acknowledgements reach the tab as the server stores: {polled:?}"
    );
    let reported = reported.borrow();
    assert_eq!(reported.last().unwrap().progress.state, TransferState::Done);
    assert_eq!(
        local_cell(&core, "docs", 1, "blob").unwrap(),
        Some(Value::Bytes(blob))
    );
}

/// A download's progress is how much of a value's tree the replica holds:
/// none before a read, part after a range read, all after a whole one.
#[test]
fn download_progress_counts_the_bytes_held_here() {
    use jazz::db::TransferState;
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    connect(&server, &alice, user(1));
    let blob = text(16, 2 << 20).into_bytes();
    insert_blob(&server, 1, &blob);
    let _stream = subscribe(&alice, Query::from("docs").select(["body"]));
    pump(&server, &[&alice]);
    let progress = |db: &Db| {
        block_on(db.download_progress("docs", row(1), "blob"))
            .unwrap()
            .expect("a chunked value")
    };
    let before = progress(&alice);
    assert_eq!(before.total_bytes, blob.len() as u64);
    assert!(before.done_bytes < before.total_bytes / 4, "{before:?}");
    assert_eq!(before.state, TransferState::Staging);
    let range = 1_000_000..1_000_100;
    let _ = block_on(alice.read_value_range("docs", row(1), "blob", range.clone()));
    assert_eq!(progress(&alice).state, TransferState::Transferring);
    pump(&server, &[&alice]);
    let part = progress(&alice);
    assert!(part.done_bytes > before.done_bytes && part.done_bytes < part.total_bytes);
    let whole = 0..blob.len() as u64;
    let mut read = Err(());
    for _ in 0..8 {
        read =
            block_on(alice.read_value_range("docs", row(1), "blob", whole.clone())).map_err(|_| ());
        if read.is_ok() {
            break;
        }
        pump(&server, &[&alice]);
    }
    assert_eq!(read, Ok(blob));
    let after = progress(&alice);
    assert_eq!(after.state, TransferState::Done);
    assert_eq!(after.done_bytes, after.total_bytes);
    assert_eq!(progress(&server).state, TransferState::Done);
}

/// A watched download reports where it starts, grows as chunks land, and
/// ends done; unwatched, it is no longer listed or reported.
#[test]
fn a_watched_download_reports_its_progress_as_chunks_land() {
    use jazz::db::{TransferOf, TransferState};
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    connect(&server, &alice, user(1));
    let blob = text(17, 2 << 20).into_bytes();
    insert_blob(&server, 1, &blob);
    let _stream = subscribe(&alice, Query::from("docs").select(["body"]));
    pump(&server, &[&alice]);
    let reported = record_transfers(&alice);
    let watch = block_on(alice.watch_download("docs", row(1), "blob"))
        .unwrap()
        .expect("a chunked value");
    let downloads = |transfers: &[jazz::db::Transfer]| {
        transfers
            .iter()
            .filter(|transfer| {
                transfer.of
                    == TransferOf::Download {
                        table: "docs".into(),
                        row: row(1),
                        column: "blob".into(),
                    }
            })
            .map(|transfer| transfer.progress)
            .collect::<Vec<_>>()
    };
    let first = downloads(&reported.borrow());
    assert_eq!(first.len(), 1, "where it starts is reported at once");
    assert_eq!(first[0].total_bytes, blob.len() as u64);
    assert_eq!(first[0].state, TransferState::Staging);
    assert_eq!(downloads(&alice.transfers()), first);
    // A second watch of the same value is told too; the value is listed once.
    let again = block_on(alice.watch_download("docs", row(1), "blob"))
        .unwrap()
        .expect("a chunked value");
    assert_eq!(downloads(&alice.transfers()).len(), 1);
    let whole = 0..blob.len() as u64;
    let mut read = Err(());
    for _ in 0..8 {
        read =
            block_on(alice.read_value_range("docs", row(1), "blob", whole.clone())).map_err(|_| ());
        if read.is_ok() {
            break;
        }
        pump(&server, &[&alice]);
    }
    assert_eq!(read, Ok(blob));
    block_on(alice.tick()).unwrap();
    let seen = downloads(&reported.borrow());
    let last = *seen.last().expect("reported");
    assert_eq!(last.state, TransferState::Done, "{seen:?}");
    assert_eq!(last.done_bytes, last.total_bytes);
    assert!(
        seen.windows(2)
            .all(|pair| pair[0].done_bytes <= pair[1].done_bytes),
        "progress only grows: {seen:?}"
    );
    alice.unwatch_download(watch);
    assert_eq!(downloads(&alice.transfers()).len(), 1, "one watch is left");
    alice.unwatch_download(again);
    assert!(downloads(&alice.transfers()).is_empty());
    let count = reported.borrow().len();
    pump(&server, &[&alice]);
    assert_eq!(reported.borrow().len(), count, "nothing more is reported");
    // A value held inline has nothing to download.
    assert_eq!(
        block_on(alice.watch_download("docs", row(1), "body")).unwrap(),
        None
    );
}

/// What one tick of the client sent up: (kind, node bytes for a push).
fn drain_up(up: &Wire) -> Vec<(&'static str, usize)> {
    up.borrow()
        .iter()
        .map(|message| {
            let bytes = match message {
                SyncMessage::PushChunks { nodes } => nodes.iter().map(|n| n.bytes.len()).sum(),
                _ => 0,
            };
            (message.kind(), bytes)
        })
        .collect()
}

/// Tick `client` and `server` `ticks` times, recording what went up.
fn run(client: &Db, server: &Db, up: &Wire, ticks: usize) -> Vec<(&'static str, usize)> {
    let mut sent = Vec::new();
    for _ in 0..ticks {
        block_on(client.tick()).unwrap();
        sent.extend(drain_up(up));
        block_on(server.tick()).unwrap();
    }
    block_on(client.tick()).unwrap();
    sent
}

fn pushed_bytes(sent: &[(&'static str, usize)]) -> usize {
    sent.iter().map(|(_, bytes)| bytes).sum()
}

const RESUME: jazz::wire::WireFeatures =
    jazz::wire::FEATURE_CHUNK_ACKS | jazz::wire::FEATURE_CHUNK_RESUME;

/// A push cut off part-way resumes on the next link: the client asks what
/// the server holds under its receipts and pushes only the rest.
#[test]
fn an_interrupted_push_resumes_where_it_stopped() {
    use jazz::db::TransferState;
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let (up, _down, link) = connect_bounded_handle(&server, &alice, user(1), 1, RESUME);
    let blob = text(21, 8 << 20).into_bytes();
    insert_blob(&alice, 1, &blob);
    let first = run(&alice, &server, &up, 4);
    let before = pushed_bytes(&first);
    assert!(
        before > 0 && before < blob.len() * 3 / 4,
        "part of it went up: {before}"
    );
    let progress = alice.transfers()[0].progress;
    assert!(progress.done_bytes > 0, "{progress:?}");
    // The link drops; the next one picks up where it stopped.
    alice.detach_connection(&link);
    let (up, _down) = connect_bounded(&server, &alice, user(1), 1, RESUME);
    let second = run(&alice, &server, &up, 32);
    assert!(second.iter().any(|(kind, _)| *kind == "HeldChunks"));
    let after = pushed_bytes(&second);
    assert!(
        after + before < blob.len() + blob.len() / 8,
        "the second link pushed only the rest: {before} then {after} of {}",
        blob.len()
    );
    assert_eq!(
        local_cell(&server, "docs", 1, "blob").unwrap(),
        Some(Value::Bytes(blob))
    );
    let progress = alice.transfers()[0].progress;
    assert_eq!(progress.state, TransferState::Done);
}

/// Over a link without resume (an older server), a push starts over.
#[test]
fn without_resume_an_interrupted_push_starts_over() {
    let server = open(0, AuthorSubject::SYSTEM);
    let alice = open(1, user(1));
    let (up, _down, link) =
        connect_bounded_handle(&server, &alice, user(1), 1, jazz::wire::FEATURE_CHUNK_ACKS);
    let blob = text(22, 4 << 20).into_bytes();
    insert_blob(&alice, 1, &blob);
    let before = pushed_bytes(&run(&alice, &server, &up, 2));
    assert!(before > 0);
    alice.detach_connection(&link);
    let (up, _down) = connect_bounded(&server, &alice, user(1), 1, jazz::wire::FEATURE_CHUNK_ACKS);
    let second = run(&alice, &server, &up, 32);
    assert!(!second.iter().any(|(kind, _)| *kind == "HeldChunks"));
    assert!(pushed_bytes(&second) >= blob.len());
    assert_eq!(
        local_cell(&server, "docs", 1, "blob").unwrap(),
        Some(Value::Bytes(blob))
    );
}

/// Push `len` bytes as alice over a resuming link until `batches` pushes
/// went up (with `policy` on the server), drop the link, and ask the
/// server as `asker` which of those nodes it holds: (held, asked).
fn held_after_push(
    policy: Option<jazz::db::LargeValueStagingPolicy>,
    len: usize,
    batches: usize,
    asker: u8,
) -> (usize, usize) {
    let server = open(0, AuthorSubject::SYSTEM);
    if let Some(policy) = policy {
        server.set_large_value_staging_policy(policy);
    }
    let alice = open(1, user(1));
    let (up, _down, link) = connect_bounded_handle(&server, &alice, user(1), 1, RESUME);
    insert_blob(&alice, 1, &text(23, len).into_bytes());
    let mut hashes: Vec<[u8; 32]> = Vec::new();
    let mut pushes = 0;
    for _ in 0..32 {
        block_on(alice.tick()).unwrap();
        for message in up.borrow().iter() {
            if let SyncMessage::PushChunks { nodes } = message {
                pushes += 1;
                hashes.extend(nodes.iter().map(|n| n.hash));
            }
        }
        block_on(server.tick()).unwrap();
        if pushes >= batches {
            break;
        }
    }
    assert!(pushes >= batches, "{pushes} pushes");
    alice.detach_connection(&link);
    std::thread::sleep(std::time::Duration::from_millis(2));
    let (up, down) = (Wire::default(), Wire::default());
    server
        .accept_subscriber(
            Box::new(Bounded {
                out: down.clone(),
                inbound: up.clone(),
                cap: usize::MAX,
                features: RESUME,
            }),
            user(asker),
        )
        .unwrap();
    up.borrow_mut().push_back(SyncMessage::HeldChunks {
        id: 7,
        hashes: hashes.clone(),
    });
    block_on(server.tick()).unwrap();
    let held = down
        .borrow()
        .iter()
        .find_map(|message| match message {
            SyncMessage::Held { id: 7, held } => Some(held.clone()),
            _ => None,
        })
        .expect("an answer");
    let count = (0..hashes.len())
        .filter(|index| held[index / 8] & (1 << (index % 8)) != 0)
        .count();
    (count, hashes.len())
}

/// `Held` counts only the asking session's author's own unexpired
/// receipts: another identity asking about the same nodes learns nothing,
/// and an expired receipt is not held.
#[test]
fn held_answers_only_for_the_askers_own_unexpired_receipts() {
    let (count, all) = held_after_push(None, 3 << 20, 1, 1);
    assert_eq!(count, all, "alice holds what she pushed");
    assert_eq!(
        held_after_push(None, 3 << 20, 1, 2).0,
        0,
        "bob learns nothing"
    );
    let expiring = jazz::db::LargeValueStagingPolicy {
        max_age_ms: 0,
        resumable_max_age_ms: 0,
        ..jazz::db::LargeValueStagingPolicy::default()
    };
    assert_eq!(
        held_after_push(Some(expiring), 3 << 20, 1, 1).0,
        0,
        "an expired receipt is not held"
    );
}

/// A resuming session's pushes get the longer resumable age only within
/// its author's quota: past it they get the staging policy's maximum age.
#[test]
fn resumable_receipts_are_bounded_by_the_authors_quota() {
    let policy = jazz::db::LargeValueStagingPolicy {
        max_age_ms: 0,
        resumable_max_age_ms: 60 * 60 * 1_000,
        resumable_quota_bytes: 3 << 19,
        ..jazz::db::LargeValueStagingPolicy::default()
    };
    let (count, all) = held_after_push(Some(policy), 4 << 20, 3, 1);
    // A batch is a little over 1 MiB: the first fits the 1.5 MiB quota,
    // the rest lapse at once.
    assert!(count > 0 && count < all / 2, "{count} of {all} held");
}

/// A push cut off part-way resumes after the client restarts too: its
/// pending commit reloads, asks what the server holds, and pushes the rest.
#[test]
fn an_interrupted_push_resumes_after_a_restart() {
    let dir = std::env::temp_dir().join(format!("jazz-resume-restart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("alice.sqlite");
    let open_alice = || {
        block_on(Db::open_at(
            config(1, user(1)),
            &path,
            jazz::db::FileOptions::default(),
        ))
        .unwrap()
    };
    let server = open(0, AuthorSubject::SYSTEM);
    let blob = text(24, 8 << 20).into_bytes();
    let before = {
        let alice = open_alice();
        let (up, _down) = connect_bounded(&server, &alice, user(1), 1, RESUME);
        insert_blob(&alice, 1, &blob);
        pushed_bytes(&run(&alice, &server, &up, 4))
    };
    assert!(before > 0 && before < blob.len() * 3 / 4, "{before}");
    let alice = open_alice();
    let (up, _down) = connect_bounded(&server, &alice, user(1), 1, RESUME);
    let second = run(&alice, &server, &up, 32);
    assert!(second.iter().any(|(kind, _)| *kind == "HeldChunks"));
    let after = pushed_bytes(&second);
    assert!(
        after + before < blob.len() + blob.len() / 8,
        "only the rest went up after the restart: {before} then {after}"
    );
    assert_eq!(
        local_cell(&server, "docs", 1, "blob").unwrap(),
        Some(Value::Bytes(blob))
    );
    drop(alice);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Through a relay, each hop resumes on its own: the relay's upstream
/// link drops mid-push and the relay picks up where it stopped, and the
/// tab's upload still finishes once the server holds it all.
#[test]
fn a_relay_resumes_its_own_interrupted_push() {
    use jazz::db::TransferState;
    let core = open(0, AuthorSubject::SYSTEM);
    let relay = open(5, user(5));
    let tab = open(6, user(5));
    let (relay_up, _relay_down, relay_link) =
        connect_bounded_handle(&core, &relay, user(5), 1, RESUME);
    let (_tab_up, _tab_down) = connect_bounded(&relay, &tab, user(5), usize::MAX, RESUME);
    let blob = text(25, 8 << 20).into_bytes();
    insert_blob(&tab, 1, &blob);
    let mut first = Vec::new();
    for _ in 0..4 {
        block_on(tab.tick()).unwrap();
        block_on(relay.tick()).unwrap();
        first.extend(drain_up(&relay_up));
        block_on(core.tick()).unwrap();
    }
    let before = pushed_bytes(&first);
    assert!(before > 0 && before < blob.len() * 3 / 4, "{before}");
    relay.detach_connection(&relay_link);
    let (relay_up, _relay_down) = connect_bounded(&core, &relay, user(5), 1, RESUME);
    let mut second = Vec::new();
    for _ in 0..48 {
        block_on(tab.tick()).unwrap();
        block_on(relay.tick()).unwrap();
        second.extend(drain_up(&relay_up));
        block_on(core.tick()).unwrap();
        block_on(relay.tick()).unwrap();
        block_on(tab.tick()).unwrap();
        if tab.transfers()[0].progress.state == TransferState::Done {
            break;
        }
    }
    assert!(second.iter().any(|(kind, _)| *kind == "HeldChunks"));
    let after = pushed_bytes(&second);
    assert!(
        after + before < blob.len() + blob.len() / 8,
        "the relay pushed only the rest: {before} then {after}"
    );
    assert_eq!(tab.transfers()[0].progress.state, TransferState::Done);
    assert_eq!(
        local_cell(&core, "docs", 1, "blob").unwrap(),
        Some(Value::Bytes(blob))
    );
}

// ---- history rules (readHistory, SPEC 7.6) and large values ----

/// A photo with three versions, V0 and V1 before Bob's grant and V2 after
/// it, on a server whose `photos` follow `rule`; Bob's replica connected
/// by hand-driven wires. Returns the server, Bob's wires, each version's
/// seq and each version's image root.
struct ThreeVersions {
    server: Db,
    _bob: Db,
    up: Wire,
    down: Wire,
    seqs: [u64; 3],
    roots: [[u8; 32]; 3],
}

fn image_root(image: &[u8]) -> [u8; 32] {
    jazz::large_values::prepare(jazz::large_values::LargeValueKind::Bytes, image)
        .unwrap()
        .value_ref
        .root
        .object_hash
        .0
}

fn three_versions(rule: HistoryPolicy) -> ThreeVersions {
    let server = open_with_photo_history(0, AuthorSubject::SYSTEM, rule);
    let images = [bytes(70, LARGE), bytes(71, LARGE), bytes(72, LARGE)];
    insert(
        &server,
        "photos",
        1,
        vec![
            ("caption", Value::String("v0".into())),
            ("image", Value::Bytes(images[0].clone())),
        ],
    );
    let mut seqs = [last_seq(&server), 0, 0];
    let write = |image: &[u8]| {
        block_on(server.update(
            "photos",
            row(1),
            BTreeMap::from([("image".to_owned(), Value::Bytes(image.to_vec()))]),
            Default::default(),
        ))
        .unwrap();
    };
    write(&images[1]);
    seqs[1] = last_seq(&server);
    insert(
        &server,
        "grants",
        2,
        vec![
            ("photo", Value::Uuid(row(1).0)),
            ("reader", Value::String(user(1).principal_parts().1)),
        ],
    );
    write(&images[2]);
    seqs[2] = last_seq(&server);
    let bob = open(1, user(1));
    let (_, up, down) = connect_wires(&server, &bob, user(1));
    pump(&server, &[&bob]);
    ThreeVersions {
        server,
        _bob: bob,
        up,
        down,
        seqs,
        roots: images.map(|image| image_root(&image)),
    }
}

impl ThreeVersions {
    /// Whether the server answers Bob's pull of version `n`'s image.
    fn pulls(&self, n: usize) -> bool {
        self.down.borrow_mut().clear();
        self.up.borrow_mut().push_back(SyncMessage::ChunkRequests {
            pulls: vec![WirePull {
                table: "photos".to_owned(),
                id: *row(1).0.as_bytes(),
                key: Vec::new(),
                at: jazz::db::Pos::at(self.seqs[n]),
                root: self.roots[n],
                nodes: vec![self.roots[n]],
                span: Some((0, LARGE as u64)),
            }],
        });
        for _ in 0..4 {
            block_on(self.server.tick()).unwrap();
        }
        self.down.borrow().iter().any(|message| {
            matches!(message, SyncMessage::Chunks { nodes, .. }
                if nodes.iter().any(|node| node.hash == self.roots[n]))
        })
    }

    /// Which versions `history.photos` lists to Bob, by index.
    fn listed(&self) -> Vec<usize> {
        let query = Query::from("history.photos")
            .filter(eq(col("id"), lit(Value::Uuid(row(1).0))))
            .order_by("$acceptedAt", OrderDirection::Asc);
        let prepared = self.server.prepare_query(&query).unwrap();
        let rows = block_on(
            self.server
                .all_for_identity(&prepared, ReadOpts::default(), user(1)),
        )
        .unwrap();
        rows.iter()
            .map(|row| {
                let image = row
                    .cells()
                    .find(|(name, _)| *name == "image")
                    .and_then(|(_, value)| value.cloned());
                let Some(Value::Bytes(image)) = image else {
                    panic!("image {image:?}");
                };
                self.roots
                    .iter()
                    .position(|root| *root == image_root(&image))
                    .expect("one of the versions")
            })
            .collect()
    }
}

/// Under every history rule a photo's chunks agree with its history: Bob,
/// granted while V1 was current, pulls a superseded version's image
/// exactly when `history.photos` lists that version to him. The current
/// version (V2) is read under `read` alone. The omitted rule is
/// `allOf(hasCurrentAccess(), hasHistoricalAccess())`.
///
/// ```text
/// V0 ── V1 ── grant(bob) ── V2
/// ```
#[test]
fn chunk_pulls_of_old_versions_follow_the_history_rule() {
    for (rule, readable) in [
        (HistoryPolicy::Omitted, vec![1, 2]),
        (HistoryPolicy::None, vec![2]),
        (HistoryPolicy::All, vec![0, 1, 2]),
        (HistoryPolicy::Rule(PolicyExpr::SelfRead), vec![0, 1, 2]),
        (
            HistoryPolicy::Rule(HistoryPolicy::current_and_historical_access()),
            vec![1, 2],
        ),
    ] {
        let photo = three_versions(rule.clone());
        let pulled: Vec<usize> = (0..3).filter(|n| photo.pulls(*n)).collect();
        assert_eq!(pulled, readable, "{rule:?}");
        let mut listed = photo.listed();
        if rule == HistoryPolicy::None {
            // `false` lists no version, the current one included.
            listed.push(2);
        }
        assert_eq!(listed, readable, "rows and chunks agree under {rule:?}");
    }
}

/// Naming a base is not reading history (SPEC 7.6): under
/// `readHistory: false` Bob's edit over V1, which Alice's V2 supersedes
/// in flight, still merges without a retry, while a pull of V1 is
/// refused.
///
/// ```text
/// server: V1 ── grant(bob) ── V2 (alice) ── bob's commit ✓
/// bob:          holds V1 ── delta over V1 ───────┘   (pull V1 ✗)
/// ```
#[test]
fn under_no_history_a_delta_over_a_version_superseded_in_flight_merges() {
    let server = open_with_photo_history(0, AuthorSubject::SYSTEM, HistoryPolicy::None);
    let one = bytes(80, LARGE);
    insert(
        &server,
        "photos",
        1,
        vec![
            ("caption", Value::String("v1".into())),
            ("image", Value::Bytes(one.clone())),
        ],
    );
    let v1 = last_seq(&server);
    insert(
        &server,
        "grants",
        2,
        vec![
            ("photo", Value::Uuid(row(1).0)),
            ("reader", Value::String(user(1).principal_parts().1)),
        ],
    );
    let bob = open(1, user(1));
    let (_, up, down) = connect_wires(&server, &bob, user(1));
    let _stream = subscribe(&bob, Query::from("photos"));
    pump(&server, &[&bob]);
    let suffix = b"<bob>".to_vec();
    block_on(bob.append_value("photos", row(1), "image", suffix.clone())).unwrap();
    for _ in 0..4 {
        block_on(bob.tick()).unwrap();
    }
    let staged = up.borrow().iter().any(|message| match message {
        SyncMessage::Commit { ops, .. } => ops
            .iter()
            .any(|op| op.deltas.iter().any(|delta| delta.delta.seq == v1)),
        _ => false,
    });
    assert!(staged, "bob's commit is a delta over V1");
    block_on(server.update(
        "photos",
        row(1),
        BTreeMap::from([("caption".to_owned(), Value::String("v2".into()))]),
        Default::default(),
    ))
    .unwrap();
    down.borrow_mut().clear();
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let refused = down.borrow().iter().any(|message| {
        matches!(
            message,
            SyncMessage::Fate {
                outcome: Outcome::Refused { .. },
                ..
            }
        )
    });
    assert!(!refused, "bob's commit is not refused");
    pump(&server, &[&bob]);
    let mut edited = one.clone();
    edited.extend_from_slice(&suffix);
    assert_eq!(
        local_cell(&server, "photos", 1, "image").unwrap(),
        Some(Value::Bytes(edited))
    );

    // A pull of V1, superseded, is a read: refused under `false`.
    let root = image_root(&one);
    down.borrow_mut().clear();
    up.borrow_mut().push_back(SyncMessage::ChunkRequests {
        pulls: vec![WirePull {
            table: "photos".to_owned(),
            id: *row(1).0.as_bytes(),
            key: Vec::new(),
            at: jazz::db::Pos::at(v1),
            root,
            nodes: vec![root],
            span: Some((0, LARGE as u64)),
        }],
    });
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let sent = down.borrow().iter().any(|message| {
        matches!(message, SyncMessage::Chunks { nodes, .. }
            if nodes.iter().any(|node| node.hash == root))
    });
    assert!(!sent, "V1's chunks are not served");
}

/// A session sends the server a read of `notes` as of a snapshot
/// reference taken while "draft" was current. Under `readHistory: false`
/// the server answers without the superseded version; without a rule it
/// ships it, as before.
#[test]
fn a_wire_snapshot_read_follows_the_history_rule() {
    for (rule, shipped_draft) in [(HistoryPolicy::None, false), (HistoryPolicy::Omitted, true)] {
        assert_eq!(wire_snapshot_read_ships_draft(rule), shipped_draft);
    }
}

/// Whether the server ships "draft", superseded, for a wire read as of a
/// snapshot taken while it was current, under `rule`.
fn wire_snapshot_read_ships_draft(rule: HistoryPolicy) -> bool {
    let reader = user(1);
    let schema = compile_schema(
        &SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("title", ColumnType::Text)
                    .policies(
                        jazz::tools::TablePolicies::new()
                            .with_select(PolicyExpr::True)
                            .with_insert(PolicyExpr::True)
                            .with_update(Some(PolicyExpr::True), PolicyExpr::True)
                            .with_history(rule),
                    ),
            )
            .build(),
    );
    let server = block_on(jazz::db::Db::open(jazz::db::DbConfig::new(
        schema.clone(),
        jazz::db::DbIdentity {
            node: NodeUuid::from_bytes([0x01; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )))
    .unwrap();
    let alice = block_on(jazz::db::Db::open(jazz::db::DbConfig::new(
        schema,
        jazz::db::DbIdentity {
            node: NodeUuid::from_bytes([0x02; 16]),
            author: reader,
        },
    )))
    .unwrap();
    block_on(server.insert(
        "notes",
        BTreeMap::from([("title".to_owned(), Value::String("draft".into()))]),
        jazz::db::InsertOptions {
            row_id: Some(row(1)),
            ..Default::default()
        },
    ))
    .unwrap();
    let snapshot = block_on(server.capture_snapshot()).unwrap();
    block_on(server.update(
        "notes",
        row(1),
        BTreeMap::from([("title".to_owned(), Value::String("final".into()))]),
        Default::default(),
    ))
    .unwrap();
    let (_log, up, down) = connect_wires(&server, &alice, reader);
    pump(&server, &[&alice]);
    down.borrow_mut().clear();
    const READ: u64 = 9_998;
    up.borrow_mut().push_back(SyncMessage::Read {
        id: READ,
        query: Box::new(Query::from("notes")),
        binding: BTreeMap::new(),
        include_deleted: false,
        tier: ReadTier::Remote,
        wait: None,
        view: Box::new(ReadViewSourceSpec::Snapshot { snapshot }),
        since: None,
        span: ReadSpan::Once {
            at: None,
            mode: None,
        },
    });
    for _ in 0..4 {
        block_on(server.tick()).unwrap();
    }
    let shipped = format!("{:?}", down.borrow());
    assert!(
        shipped.contains("Settled"),
        "the read is answered: {shipped}"
    );
    let bytes = |text: &str| {
        text.bytes()
            .map(|b| b.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    };
    shipped.contains("draft") || shipped.contains(&bytes("draft"))
}

/// Bob's two tabs share a worker, which has yet to fetch the text of a doc.
/// One tab asks for all docs, and the doc is written while the text is on
/// its way. The other asks for the same docs before, while, or after that,
/// or once the first has stopped: it gets them too.
///
/// ```text
/// first ───┐
///          ├──► worker ──► core ◄── write
/// second ──┘
/// ```
#[test]
fn every_tab_of_a_worker_gets_a_result_that_waited_for_its_text() {
    // Reads with `tier: "remote"`, and what apps in a browser do by default.
    let waits = FirstLoad::WaitForRemote { timeout_ms: 2_000 };
    for (tier, first_load) in [
        (ReadTier::Remote, FirstLoad::Deliver),
        (ReadTier::LocalFirst, waits),
    ] {
        for joins in ["with the first", "while it waits", "after", "once it left"] {
            for written in [false, true] {
                let case = format!("{tier:?}, joins {joins}, written meanwhile: {written}");
                let core = open(0, AuthorSubject::SYSTEM);
                let worker = open(5, user(5));
                let [first, second] = [6, 7].map(|node| open(node, user(5)));
                connect(&core, &worker, user(5));
                for tab in [&first, &second] {
                    block_on(tab.set_non_durable_client());
                    connect(&worker, tab, user(5));
                }
                let body = Value::String(text(61, LARGE));
                let cells = vec![("body", body.clone()), ("blob", Value::Bytes(vec![1]))];
                insert(&core, "docs", 1, cells);
                // The worker holds the doc, without its text.
                let _held = subscribe(&worker, Query::from("docs").select(["blob"]));
                pump(&core, &[&worker]);
                assert_eq!(worker.large_value_nodes_for_test().unwrap().0, 0);

                let view = |tab: &Db| {
                    let all = tab.prepare_query(&Query::from("docs")).unwrap();
                    let opts = ReadOpts {
                        tier,
                        first_load,
                        ..ReadOpts::default()
                    };
                    block_on(tab.subscribe(&all, opts)).unwrap()
                };
                let tick = |dbs: &[&Db]| {
                    for db in dbs {
                        block_on(db.tick()).unwrap();
                    }
                };
                let mut views = vec![view(&first)];
                if joins == "with the first" {
                    views.push(view(&second));
                }
                for _ in 0..2 {
                    tick(&[&first, &second, &worker]);
                }
                if joins == "while it waits" {
                    views.push(view(&second));
                    tick(&[&first, &second, &worker]);
                }
                if written {
                    let patch = BTreeMap::from([("blob".to_owned(), Value::Bytes(vec![2]))]);
                    block_on(core.update("docs", row(1), patch, Default::default())).unwrap();
                }
                for _ in 0..6 {
                    tick(&[&core, &worker, &first, &second]);
                }
                let shown = local_cell(&first, "docs", 1, "body").unwrap();
                assert_eq!(shown.as_ref(), Some(&body), "{case}");

                if joins == "once it left" {
                    views.clear();
                    pump_chain(&core, &worker, &first);
                }
                if ["after", "once it left"].contains(&joins) {
                    views.push(view(&second));
                }
                for _ in 0..12 {
                    tick(&[&core, &worker, &first, &second]);
                }
                let shown = local_cell(&second, "docs", 1, "body").unwrap();
                assert_eq!(shown.as_ref(), Some(&body), "{case}");
            }
        }
    }
}
