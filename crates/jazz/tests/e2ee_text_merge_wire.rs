//! Encrypted text merges on the wire (SPEC 8 §8.1.1, §8.3, §8.4, §8.13;
//! E2EE protocol §1.3 R19, §5.7): replicas receive what they need to
//! derive effective values.
//!
//! ```text
//!   writers (team red) ──► authority ──┬──► reader (red):  rows + marks + annotations
//!                                      ├──► reader (blue): nothing of the doc's marks
//!                                      └──► relay ──► reader: the same, passed on
//! ```
//!
//! - **Negotiation.** A client of an app with an encrypted text column
//!   opens only on a link that negotiated `FEATURE_ENCRYPTED_TEXT_MERGE`;
//!   the authority refuses an encrypted text write from a link without it.
//! - **R19.** A merge row is readable exactly by the target row's readers,
//!   as access changes.
//! - **With the row.** Mark and resolution rows and the derived origin
//!   travel with their target row, and on resume through `since`; derived
//!   origins equal a walk of the whole history; rows without marks cost one
//!   lookup per cell.
//! - **Inputs.** A writer gets its marks and their inputs with its fate;
//!   others fetch them under the row's read policy.
//! - **Relays** pass everything on and never ship a marked row bare.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use jazz::db::{
    CellOrigin, CellRef, Db, DbConfig, DbIdentity, InsertOptions, MergeAnnotation, Outcome,
    ReadOpts, ReadTier, SyncMessage, Transport, TransportError, UpdateOptions, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::deployment::artifact::system_tables::{
    MERGE_RESOLUTIONS, merge_resolutions_table,
};
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, Operation, PolicyExpr, RowDescriptor,
    Schema, TableName, TablePolicies, TableSchema,
};
use jazz::wire::{FEATURE_ENCRYPTED_TEXT_MERGE, WireFeatures, current_wire_features};

use crate::common::{compile_schema, read_and_allow_all_writes, session_eq};

// ---- the app ----

/// The stand-in for a cell cipher (Core never looks): `S` and the
/// plaintext XORed with a constant.
fn seal(text: &str) -> Vec<u8> {
    std::iter::once(b'S')
        .chain(text.bytes().map(|b| b ^ 0x5a))
        .collect()
}

/// `docs.body` is an encrypted text column, readable by the doc's team;
/// `__e2ee_merge_resolutions` reads as its target row (R19). `sealed`:
/// whether `body` is encrypted at all.
fn schema(sealed: bool) -> JazzSchema {
    schema_with(sealed, false)
}

/// [`schema`], with `docs` branched by `branch_id` when `branched`.
fn schema_with(sealed: bool, branched: bool) -> JazzSchema {
    compile_schema(&schema_source(sealed, branched))
}

/// [`schema_with`]'s source.
fn schema_source(sealed: bool, branched: bool) -> Schema {
    let body = if sealed {
        ColumnDescriptor::new("body", ColumnType::Bytea).merge_strategy(ColumnMergeStrategy::Text)
    } else {
        ColumnDescriptor::new("body", ColumnType::Text)
    };
    let mut schema = Schema::from([(
        TableName::new("docs"),
        TableSchema {
            columns: RowDescriptor::new(
                [
                    body,
                    ColumnDescriptor::new("title", ColumnType::Text),
                    ColumnDescriptor::new("team", ColumnType::Text),
                ]
                .into_iter()
                .chain(branched.then(|| ColumnDescriptor::new("branch_id", ColumnType::Uuid)))
                .collect(),
            ),
            indexed_columns: None,
            composite_indexes: Vec::new(),
            policies: read_and_allow_all_writes(session_eq("team", &["claims", "team"])),
            sharding: None,
            branch_by: if branched {
                vec!["branch_id".into()]
            } else {
                Vec::new()
            },
            history: Default::default(),
        },
    )]);
    if sealed {
        let mut merges = merge_resolutions_table();
        merges.policies = TablePolicies::new().with_select(PolicyExpr::InheritsFrom {
            operation: Operation::Select,
            table_column: "tableId".to_owned(),
            id_column: "rowId".to_owned(),
            tables: vec!["docs".to_owned()],
            branch_column: Some("branch".to_owned()),
        });
        schema.insert(TableName::from(MERGE_RESOLUTIONS), merges);
    }
    schema
}

fn claims(team: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([(
        jazz::query::provider_claim_key("team"),
        Value::String(team.to_owned()),
    )])
}

fn doc() -> RowUuid {
    RowUuid::from_bytes([0xd0; 16])
}

/// The unbranched key.
const MAIN: &[u8] = &[];

// ---- links ----

type Log = Rc<RefCell<Vec<SyncMessage>>>;

struct Pipe {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    log: Log,
    features: WireFeatures,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        self.log.borrow_mut().push(message.clone());
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> WireFeatures {
        self.features
    }
}

/// Link `client` to `server`, which serves it as `author` with `team`'s
/// claims; each end reports its features. What each end sent.
fn link_with(
    server: &Db,
    client: &Db,
    author: AuthorSubject,
    team: &str,
    (server_end, client_end): (WireFeatures, WireFeatures),
) -> (Log, Log) {
    let (sent, received, upstream) =
        link_kept(server, client, author, team, (server_end, client_end));
    std::mem::forget(upstream);
    (sent, received)
}

/// [`link_with`], keeping the client's link to detach later.
fn link_kept(
    server: &Db,
    client: &Db,
    author: AuthorSubject,
    team: &str,
    (server_end, client_end): (WireFeatures, WireFeatures),
) -> (Log, Log, jazz::db::Upstream) {
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let (sent, received) = (Rc::default(), Rc::default());
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        log: Rc::clone(&sent),
        features: client_end,
    })));
    server
        .accept_subscriber_with_claims(
            Box::new(Pipe {
                out: down,
                inbound: up,
                log: Rc::clone(&received),
                features: server_end,
            }),
            author,
            Some(claims(team)),
        )
        .unwrap();
    // Its reads are rechecked as fan-out runs, under the identity's claims.
    block_on(server.set_identity_claims(author, claims(team)));
    (sent, received, upstream)
}

fn open(node: u8, sealed: bool) -> Db {
    open_as(node, sealed, author(node))
}

fn open_as(node: u8, sealed: bool, author: AuthorSubject) -> Db {
    block_on(Db::open(DbConfig::new(
        schema(sealed),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )))
    .unwrap()
}

/// An authority.
fn open_core(sealed: bool) -> Db {
    let core = open_as(0xc0, sealed, AuthorSubject::SYSTEM);
    block_on(core.set_authority()).unwrap();
    core
}

fn author(node: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([node; 16])
}

struct Peer {
    db: Db,
    /// What it sent up, and what it was sent.
    sent: Log,
    received: Log,
    _subs: Vec<jazz::db::SubscriptionStream>,
}

/// An authority holding the doc (team red, body "seed") and its peers.
struct Net {
    core: Db,
    peers: Vec<Peer>,
}

impl Net {
    fn new() -> Self {
        let core = open_core(true);
        block_on(core.insert(
            "docs",
            BTreeMap::from([
                ("body".to_owned(), Value::Bytes(seal("seed"))),
                ("title".to_owned(), Value::String("t".to_owned())),
                ("team".to_owned(), Value::String("red".to_owned())),
            ]),
            InsertOptions {
                row_id: Some(doc()),
                ..Default::default()
            },
        ))
        .unwrap();
        Net {
            core,
            peers: Vec::new(),
        }
    }

    /// A client of team `team` on a link with every feature, holding the
    /// doc in a live read. Its index.
    fn join(&mut self, node: u8, team: &str) -> usize {
        let all = current_wire_features();
        self.join_with(node, team, (all, all))
    }

    fn join_with(&mut self, node: u8, team: &str, features: (WireFeatures, WireFeatures)) -> usize {
        let db = open(node, true);
        // It evaluates its own reads under its claims, as its server does.
        block_on(db.set_identity_claims(author(node), claims(team)));
        let (sent, received) = link_with(&self.core, &db, author(node), team, features);
        let subs = vec![subscribe_doc(&db)];
        self.peers.push(Peer {
            db,
            sent,
            received,
            _subs: subs,
        });
        self.sync();
        self.peers.len() - 1
    }

    fn sync(&self) {
        let online: Vec<usize> = (0..self.peers.len()).collect();
        self.sync_only(&online);
    }

    /// Only peers `online` talk to the authority.
    fn sync_only(&self, online: &[usize]) {
        for _ in 0..12 {
            for &i in online {
                block_on(self.peers[i].db.tick()).unwrap();
            }
            block_on(self.core.tick()).unwrap();
        }
        for &i in online {
            block_on(self.peers[i].db.tick()).unwrap();
        }
    }

    fn write(&self, i: usize, cells: &[(&str, Value)]) {
        block_on(
            self.peers[i].db.update(
                "docs",
                doc(),
                cells
                    .iter()
                    .map(|(name, value)| ((*name).to_owned(), value.clone()))
                    .collect(),
                UpdateOptions::default(),
            ),
        )
        .unwrap();
    }

    fn write_body(&self, i: usize, text: &str) {
        self.write(i, &[("body", Value::Bytes(seal(text)))]);
    }

    /// Peers `a` and `b` edit the body concurrently, `a` first: `b`'s
    /// write is marked. The mark's seq.
    fn concurrent_edit(&self, a: usize, b: usize) -> u64 {
        self.write_body(a, "from a");
        self.write_body(b, "from b");
        self.sync_only(&[a]);
        self.sync_only(&[b]);
        self.sync();
        let marks = self.marks();
        marks.last().copied().expect("the second edit is marked")
    }

    /// The seqs of the authority's mark rows, oldest first.
    fn marks(&self) -> Vec<u64> {
        let mut seqs: Vec<u64> = merge_rows(&self.core, ReadTier::LocalOnly)
            .into_iter()
            .filter(|(role, _)| role == "mark")
            .map(|(_, at)| at)
            .collect();
        seqs.sort_unstable();
        seqs
    }
}

fn subscribe_doc(db: &Db) -> jazz::db::SubscriptionStream {
    let query = db
        .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(doc().0))))
        .unwrap();
    block_on(db.subscribe(
        &query,
        ReadOpts {
            tier: ReadTier::Remote,
            ..Default::default()
        },
    ))
    .unwrap()
}

/// The merge rows `db` reads: (role, at).
fn merge_rows(db: &Db, tier: ReadTier) -> Vec<(String, u64)> {
    let query = db.prepare_query(&Query::from(MERGE_RESOLUTIONS)).unwrap();
    block_on(db.all(
        &query,
        ReadOpts {
            tier,
            ..Default::default()
        },
    ))
    .unwrap()
    .into_iter()
    .map(|row| {
        let Some(Value::String(role)) = row.cell("role") else {
            panic!("role")
        };
        let Some(Value::I64(at)) = row.cell("at") else {
            panic!("at")
        };
        (role, at as u64)
    })
    .collect()
}

/// Every merge annotation `log` carried.
fn annotations(log: &Log) -> Vec<MergeAnnotation> {
    log.borrow()
        .iter()
        .flat_map(|message| match message {
            SyncMessage::Rows { merges, .. } => merges.clone(),
            _ => Vec::new(),
        })
        .collect()
}

/// Every image of `table` `log` carried, as (id, seq).
fn shipped(log: &Log, table: &str) -> Vec<([u8; 16], u64)> {
    log.borrow()
        .iter()
        .flat_map(|message| match message {
            SyncMessage::Rows { images, .. } => images
                .iter()
                .filter(|image| image.table == table)
                .map(|image| (image.id, image.at.seq))
                .collect(),
            _ => Vec::new(),
        })
        .collect()
}

fn stored_table(db: &Db, table: &str) -> String {
    db.stored_column_for_test(table, "id").0
}

/// The stored `docs` table and `body` column the wire names.
fn stored_docs(db: &Db) -> (String, String) {
    db.stored_column_for_test("docs", "body")
}

// ---- negotiation ----

/// SPEC 8 §8.1.1: a client whose app declares an encrypted text column
/// refuses a link that did not negotiate the feature, and sends nothing on
/// it; the same app without one opens on it.
#[test]
fn a_client_refuses_to_open_an_encrypted_text_app_on_a_link_without_the_feature() {
    let all = current_wire_features();
    let without = all & !FEATURE_ENCRYPTED_TEXT_MERGE;
    assert_ne!(
        all & FEATURE_ENCRYPTED_TEXT_MERGE,
        0,
        "every build advertises it"
    );
    for (sealed, expect_open) in [(true, false), (false, true)] {
        let core = open_core(sealed);
        let client = open(0x51, sealed);
        let (sent, _) = link_with(&core, &client, author(0x51), "red", (all, without));
        let _sub = subscribe_doc(&client);
        for _ in 0..4 {
            block_on(client.tick()).unwrap();
            block_on(core.tick()).unwrap();
        }
        let joined = sent
            .borrow()
            .iter()
            .any(|message| matches!(message, SyncMessage::Join { .. }));
        assert_eq!(joined, expect_open, "sealed {sealed}");
    }
}

/// SPEC 8 §8.1.1: the authority refuses a commit that authors an encrypted
/// text column from a link without the feature, as
/// `encrypted-text-merge-unsupported`; other columns write as ever.
#[test]
fn the_authority_refuses_an_encrypted_text_write_from_a_link_without_the_feature() {
    let mut net = Net::new();
    let all = current_wire_features();
    let i = net.join_with(0x51, "red", (all & !FEATURE_ENCRYPTED_TEXT_MERGE, all));
    net.write(i, &[("title", Value::String("plain".to_owned()))]);
    net.sync();
    net.write_body(i, "sealed");
    net.sync();
    let fates: Vec<Outcome> = net.peers[i]
        .received
        .borrow()
        .iter()
        .filter_map(|message| match message {
            SyncMessage::Fate { outcome, .. } => Some(outcome.clone()),
            SyncMessage::Rows { fates, .. } => fates.first().map(|f| f.1.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(fates.len(), 2, "{fates:?}");
    assert!(matches!(fates[0], Outcome::Accepted { .. }), "{fates:?}");
    let Outcome::Refused {
        error: jazz::db::WireError::Rejected { reason, .. },
        ..
    } = &fates[1]
    else {
        panic!("refused: {fates:?}")
    };
    assert_eq!(reason.as_deref(), Some("encrypted-text-merge-unsupported"));
    // Nothing of it landed.
    let query = net.core.prepare_query(&Query::from("docs")).unwrap();
    let rows = block_on(net.core.all(&query, ReadOpts::default())).unwrap();
    assert_eq!(rows[0].cell("body"), Some(Value::Bytes(seal("seed"))));
    assert_eq!(
        rows[0].cell("title"),
        Some(Value::String("plain".to_owned()))
    );
}

// ---- R19 ----

/// R19: a merge row is readable exactly by whoever may read its target
/// row, and follows access as it changes.
#[test]
fn merge_rows_are_readable_exactly_by_the_target_row_s_readers() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    let reader = net.join(0x53, "red");
    let outsider = net.join(0x54, "blue");
    let at = net.concurrent_edit(a, b);
    // What the authority lets each read of the table see (R19 compiled).
    let remote = |net: &Net, i: usize| -> Vec<(String, u64)> {
        let core = &net.core;
        let query = core.prepare_query(&Query::from(MERGE_RESOLUTIONS)).unwrap();
        let identity = author([0x51, 0x52, 0x53, 0x54, 0x55, 0x56][i]);
        let mut rows: Vec<(String, u64)> =
            block_on(core.all_for_identity(&query, ReadOpts::default(), identity))
                .unwrap()
                .into_iter()
                .map(|row| {
                    let (Some(Value::String(role)), Some(Value::I64(at))) =
                        (row.cell("role"), row.cell("at"))
                    else {
                        panic!("a merge row")
                    };
                    (role, at as u64)
                })
                .collect();
        rows.sort();
        rows
    };
    assert_eq!(remote(&net, reader), vec![("mark".to_owned(), at)]);
    assert!(remote(&net, outsider).is_empty());
    // And with the row: the reader holds the mark, the outsider nothing.
    assert!(
        shipped(
            &net.peers[outsider].received,
            &stored_table(&net.core, MERGE_RESOLUTIONS)
        )
        .is_empty()
    );
    assert!(
        !shipped(
            &net.peers[reader].received,
            &stored_table(&net.core, MERGE_RESOLUTIONS)
        )
        .is_empty()
    );
    // The doc moves to team blue: the readers swap.
    net.write(a, &[("team", Value::String("blue".to_owned()))]);
    net.sync();
    assert!(remote(&net, reader).is_empty());
    assert_eq!(remote(&net, outsider), vec![("mark".to_owned(), at)]);
    // A later mark reaches only the doc's readers now.
    let later = {
        let c = net.join(0x55, "blue");
        let d = net.join(0x56, "blue");
        net.concurrent_edit(c, d)
    };
    assert!(later > at);
    let merges = stored_table(&net.core, MERGE_RESOLUTIONS);
    let reader_marks: Vec<u64> = shipped(&net.peers[reader].received, &merges)
        .into_iter()
        .map(|(_, seq)| seq)
        .collect();
    assert!(!reader_marks.contains(&later), "{reader_marks:?}");
    assert_eq!(
        remote(&net, outsider),
        vec![("mark".to_owned(), at), ("mark".to_owned(), later)]
    );
}

/// R19 reads the target row on the merge row's own branch: a reader of
/// the doc on main may not read the marks of the doc's draft, whose row it
/// may not read, and the reverse.
#[test]
fn r19_reads_the_target_row_on_the_merge_row_s_branch() {
    use jazz::db::{ExactWriteTarget, branch_key_for_test};
    use jazz::protocol::BranchSelector;
    let core = {
        let core = block_on(Db::open(DbConfig::new(
            schema_with(true, true),
            DbIdentity {
                node: NodeUuid::from_bytes([0xc0; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        block_on(core.set_authority()).unwrap();
        core
    };
    let branch = |byte: u8| {
        BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([byte; 16])))])
    };
    // The doc is team red on main, team blue on the draft.
    for (byte, team) in [(0x10, "red"), (0x20, "blue")] {
        block_on(core.insert(
            "docs",
            BTreeMap::from([
                ("body".to_owned(), Value::Bytes(seal("x"))),
                ("title".to_owned(), Value::String("t".to_owned())),
                ("team".to_owned(), Value::String(team.to_owned())),
            ]),
            InsertOptions {
                row_id: Some(doc()),
                target: ExactWriteTarget::Branch(branch(byte)),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    // A merge row for each branch's row (as Core records marks).
    let (table_id, column_id) = (
        block_on(core.table_identity("docs")).unwrap().unwrap().0,
        block_on(core.column_identity("docs", "body"))
            .unwrap()
            .unwrap()
            .0,
    );
    for (byte, at) in [(0x10, 1_i64), (0x20, 2)] {
        block_on(core.insert_core_merge_row_for_test(BTreeMap::from([
            ("tableId".to_owned(), Value::Uuid(table_id)),
            (
                "branch".to_owned(),
                Value::Bytes(branch_key_for_test(&branch(byte))),
            ),
            ("rowId".to_owned(), Value::Uuid(doc().0)),
            ("columnId".to_owned(), Value::Uuid(column_id)),
            ("at".to_owned(), Value::I64(at)),
            ("role".to_owned(), Value::String("mark".to_owned())),
            ("inputs".to_owned(), Value::Bytes(vec![0; 16])),
        ])))
        .unwrap();
    }
    let query = core.prepare_query(&Query::from(MERGE_RESOLUTIONS)).unwrap();
    let sees = |node: u8, team: &str| -> Vec<i64> {
        block_on(core.set_identity_claims(author(node), claims(team)));
        let mut ats: Vec<i64> =
            block_on(core.all_for_identity(&query, ReadOpts::default(), author(node)))
                .unwrap()
                .into_iter()
                .map(|row| match row.cell("at") {
                    Some(Value::I64(at)) => at,
                    other => panic!("at: {other:?}"),
                })
                .collect();
        ats.sort_unstable();
        ats
    };
    assert_eq!(sees(0x53, "red"), vec![1], "main's mark only");
    assert_eq!(sees(0x54, "blue"), vec![2], "the draft's mark only");
    assert!(sees(0x55, "green").is_empty());
}

// ---- rows ship with their target ----

/// SPEC 8 §8.4: the target row ships with its marks and the derived origin
/// of each marked cell; a reader's replica holds both.
#[test]
fn marks_and_annotations_ship_with_their_target_row() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    let reader = net.join(0x53, "red");
    let at = net.concurrent_edit(a, b);
    let (docs, body) = stored_docs(&net.core);
    let origin = net
        .core
        .cell_origin_for_test("docs", doc(), MAIN, "body", at)
        .unwrap();
    assert_eq!(origin, CellOrigin::Pending(MAIN.to_vec(), at));
    // One message carries the row at `at`, its mark and the annotation.
    let carried = net.peers[reader].received.borrow().iter().any(|message| {
        let SyncMessage::Rows { images, merges, .. } = message else {
            return false;
        };
        images
            .iter()
            .any(|image| image.table == docs && image.at.seq == at)
            && images.iter().any(|image| image.table != docs)
            && merges.contains(&MergeAnnotation {
                table: docs.clone(),
                id: *doc().0.as_bytes(),
                key: MAIN.to_vec(),
                at,
                column: body.clone(),
                origin: origin.clone(),
            })
    });
    assert!(carried, "{:#?}", net.peers[reader].received.borrow());
    assert_eq!(
        net.peers[reader]
            .db
            .received_origin_for_test("docs", doc(), MAIN, "body", at)
            .unwrap(),
        Some(origin)
    );
    assert_eq!(
        merge_rows(&net.peers[reader].db, ReadTier::LocalOnly),
        vec![("mark".to_owned(), at)]
    );
    // A later write of another column keeps the origin; one of the body
    // makes the cell its own again.
    net.write(a, &[("title", Value::String("x".to_owned()))]);
    net.sync();
    let after_title = latest_seq(&net.core);
    assert_eq!(
        net.peers[reader]
            .db
            .received_origin_for_test("docs", doc(), MAIN, "body", after_title)
            .unwrap(),
        Some(CellOrigin::Pending(MAIN.to_vec(), at))
    );
    net.write_body(a, "fresh");
    net.sync();
    let after_body = latest_seq(&net.core);
    assert_eq!(
        net.peers[reader]
            .db
            .received_origin_for_test("docs", doc(), MAIN, "body", after_body)
            .unwrap(),
        Some(CellOrigin::Stored(MAIN.to_vec(), after_body))
    );
}

fn latest_seq(core: &Db) -> u64 {
    core.write_conflicts("docs", doc(), None)
        .unwrap()
        .into_iter()
        .map(|write| write.seq)
        .max()
        .unwrap()
}

/// Rows of an app without marks ship as plain `Rows`: no annotation, no
/// merge row, and only one lookup per encrypted text cell, with no history
/// read (the cost of the pending check).
#[test]
fn rows_without_marks_ship_plain_and_cost_one_lookup_per_cell() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    for text in ["one", "two", "three"] {
        net.write_body(a, text);
        net.sync();
    }
    // A reader opens over the row: shipping it costs one lookup of its one
    // encrypted text cell, and no history read (with nothing cached: the
    // shipments to the writer cached it).
    net.core.forget_origins_for_test();
    let (lookups, versions) = net.core.origin_costs_for_test();
    let reader = net.join(0x53, "red");
    let (after_lookups, after_versions) = net.core.origin_costs_for_test();
    assert_eq!(
        after_versions, versions,
        "no history read for an unmarked cell"
    );
    let images = shipped(&net.peers[reader].received, &stored_docs(&net.core).0).len();
    assert_eq!(images, 1);
    assert_eq!(
        after_lookups - lookups,
        1,
        "one lookup per encrypted text cell shipped"
    );
    for peer in &net.peers {
        assert!(annotations(&peer.received).is_empty());
        assert!(
            peer.received
                .borrow()
                .iter()
                .all(|message| !matches!(message, SyncMessage::Rows { merges, fates, .. } if !merges.is_empty() || !fates.is_empty()))
        );
    }
}

/// E2EE §5.7: the origin the authority ships is the one a walk of the
/// whole history finds: the newest version at or before the image that
/// wrote the column, pending when that version is marked, stored when a
/// version after the newest mark wrote it.
#[test]
fn shipped_origins_equal_a_full_history_walk() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    let reader = net.join(0x53, "red");
    // Every version of the doc, and whether it wrote the body.
    let mut versions = vec![(latest_seq(&net.core), true)];
    let step = |net: &Net, versions: &mut Vec<(u64, bool)>, i: usize, body: Option<&str>| {
        match body {
            Some(text) => net.write_body(i, text),
            None => net.write(i, &[("title", Value::String(format!("t{i}")))]),
        }
        net.sync_only(&[i]);
        versions.push((latest_seq(&net.core), body.is_some()));
    };
    // Concurrent body edits (marked), a title edit, again, then a plain
    // body edit and a title edit after it.
    for (first, second) in [(a, b), (b, a)] {
        net.write_body(first, "first");
        net.write_body(second, "second");
        net.sync_only(&[first]);
        versions.push((latest_seq(&net.core), true));
        net.sync_only(&[second]);
        versions.push((latest_seq(&net.core), true));
        net.sync();
        step(&net, &mut versions, a, None);
    }
    step(&net, &mut versions, a, Some("plain"));
    step(&net, &mut versions, b, None);
    net.sync();
    let marks = net.marks();
    assert_eq!(marks.len(), 2, "{marks:?}");
    let mut checked = 0;
    for &(image, _) in &versions {
        // The walk.
        let writer = versions
            .iter()
            .filter(|(seq, wrote)| *wrote && *seq <= image)
            .map(|(seq, _)| *seq)
            .max()
            .unwrap();
        let expected = if marks.contains(&writer) {
            CellOrigin::Pending(MAIN.to_vec(), writer)
        } else if marks.iter().any(|m| *m <= image) {
            CellOrigin::Stored(MAIN.to_vec(), image)
        } else {
            CellOrigin::Unmarked
        };
        let derived = net
            .core
            .cell_origin_for_test("docs", doc(), MAIN, "body", image)
            .unwrap();
        assert_eq!(derived, expected, "image {image}");
        // What the reader received for that image, if it was shipped.
        if let Some(received) = net.peers[reader]
            .db
            .received_origin_for_test("docs", doc(), MAIN, "body", image)
            .unwrap()
        {
            assert_eq!(received, expected, "image {image}");
            checked += 1;
        }
    }
    assert!(checked >= 2, "the reader got annotations to compare");
}

// ---- inputs ----

/// SPEC 8 §8.3, §8.4: the marked writer's fate arrives in one message with
/// its mark and the version it missed (`held`), whose ciphertext it could
/// not hold; its own `sent` is not shipped back.
#[test]
fn the_writer_gets_its_mark_and_eager_inputs_with_its_fate() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    net.write_body(a, "from a");
    net.write_body(b, "from b");
    net.sync_only(&[a]);
    let held = latest_seq(&net.core);
    net.sync_only(&[b]);
    let at = *net.marks().last().unwrap();
    let (docs, _) = stored_docs(&net.core);
    let merges = stored_table(&net.core, MERGE_RESOLUTIONS);
    let with_fate = net.peers[b]
        .received
        .borrow()
        .iter()
        .find_map(|message| match message {
            SyncMessage::Rows { images, fates, .. } if !fates.is_empty() => {
                Some((images.clone(), fates.clone()))
            }
            _ => None,
        })
        .expect("the fate travels with its marks");
    let (images, fates) = with_fate;
    assert!(matches!(fates[0].1, Outcome::Accepted { at: landed, .. } if landed == at));
    assert!(
        images
            .iter()
            .any(|image| image.table == merges && image.at.seq == at)
    );
    assert!(
        images
            .iter()
            .any(|image| image.table == docs && image.at.seq == held),
        "the held version: {images:#?}"
    );
    // The writer can now read the held input from its own store.
    let value = net.peers[b]
        .db
        .stored_by_ref_for_test(
            "docs",
            doc(),
            "body",
            &CellRef::Effective(MAIN.to_vec(), held),
        )
        .unwrap();
    assert_eq!(value, Some(Value::Bytes(seal("from a"))));
    // No whole-row fetch was needed.
    assert!(
        net.peers[b]
            .sent
            .borrow()
            .iter()
            .all(|m| !matches!(m, SyncMessage::ResendWhole { .. }))
    );
}

/// SPEC 8 §8.4: `FetchMergeInputs` answers a reader of the row with the
/// mark's inputs, and a session that may not read the row with nothing.
#[test]
fn fetch_merge_inputs_answers_under_the_row_s_read_policy() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    let at = net.concurrent_edit(a, b);
    // Late joiners: one may read the doc, one may not.
    let reader = net.join(0x53, "red");
    let outsider = net.join(0x54, "blue");
    let (docs, _) = stored_docs(&net.core);
    for i in [reader, outsider] {
        net.peers[i].received.borrow_mut().clear();
        assert!(
            net.peers[i]
                .db
                .fetch_merge_inputs("docs", doc(), MAIN, "body", at)
                .unwrap()
        );
    }
    net.sync();
    for i in [reader, outsider] {
        assert!(
            net.peers[i].sent.borrow().iter().any(
                |m| matches!(m, SyncMessage::FetchMergeInputs { at: asked, .. } if *asked == at)
            )
        );
    }
    let docs_versions = |i: usize| -> Vec<u64> {
        let mut seqs: Vec<u64> = shipped(&net.peers[i].received, &docs)
            .into_iter()
            .map(|(_, seq)| seq)
            .collect();
        seqs.sort_unstable();
        seqs.dedup();
        seqs
    };
    // The reader: the base (seed), the held version (a's) and the sent one.
    assert!(
        docs_versions(reader).len() >= 3,
        "{:?}",
        docs_versions(reader)
    );
    assert!(
        docs_versions(outsider).is_empty(),
        "{:?}",
        docs_versions(outsider)
    );
    assert!(merge_rows(&net.peers[outsider].db, ReadTier::LocalOnly).is_empty());
}

// ---- resume ----

/// SPEC 8 §8.4, §8.11: a merge row written while a reader was away (here
/// a resolution, which adds no version of its row) counts as a change to its
/// target row when the reader resumes: the row ships again, with the
/// resolution and its annotation now resolved. Resuming with nothing new
/// ships the row nothing.
#[test]
fn a_merge_row_after_since_ships_its_row_on_resume() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    let at = net.concurrent_edit(a, b);
    let all = current_wire_features();
    let reader = open(0x53, true);
    block_on(reader.set_identity_claims(author(0x53), claims("red")));
    let (_, _, link) = link_kept(&net.core, &reader, author(0x53), "red", (all, all));
    let _sub = subscribe_doc(&reader);
    let pump = |net: &Net| {
        for _ in 0..12 {
            block_on(reader.tick()).unwrap();
            net.sync();
        }
        block_on(reader.tick()).unwrap();
    };
    pump(&net);
    assert_eq!(
        reader
            .received_origin_for_test("docs", doc(), MAIN, "body", at)
            .unwrap(),
        Some(CellOrigin::Pending(MAIN.to_vec(), at))
    );
    let (docs, _) = stored_docs(&net.core);
    let merges = stored_table(&net.core, MERGE_RESOLUTIONS);
    // Away and back with nothing new: the row is not shipped again.
    assert!(reader.detach_connection(&link));
    let (_, received, link) = link_kept(&net.core, &reader, author(0x53), "red", (all, all));
    pump(&net);
    assert!(shipped(&received, &docs).is_empty(), "resumed, unchanged");
    // Away while the mark is resolved (by a session, under R20).
    assert!(reader.detach_connection(&link));
    let query = net
        .core
        .prepare_query(&Query::from(MERGE_RESOLUTIONS))
        .unwrap();
    let mark = block_on(net.core.all(&query, ReadOpts::default()))
        .unwrap()
        .into_iter()
        .find(|row| row.cell("role") == Some(Value::String("mark".to_owned())))
        .unwrap();
    let mut cells: BTreeMap<String, Value> =
        ["tableId", "branch", "rowId", "columnId", "at", "inputs"]
            .into_iter()
            .map(|name| (name.to_owned(), mark.cell(name).unwrap()))
            .collect();
    cells.insert("role".to_owned(), Value::String("resolution".to_owned()));
    cells.insert(
        "kind".to_owned(),
        Value::Nullable(Some(Box::new(Value::String("merged".to_owned())))),
    );
    cells.insert(
        "value".to_owned(),
        Value::Nullable(Some(Box::new(Value::Bytes(seal("merged"))))),
    );
    insert_resolution(&net.core, cells);
    let (_, received, _link) = link_kept(&net.core, &reader, author(0x53), "red", (all, all));
    pump(&net);
    assert!(
        shipped(&received, &docs).iter().any(|(_, seq)| *seq >= at),
        "the target row ships again: {:#?}",
        received.borrow()
    );
    assert!(
        !shipped(&received, &merges).is_empty(),
        "with the resolution"
    );
    let head = latest_seq(&net.core);
    assert_eq!(
        reader
            .received_origin_for_test("docs", doc(), MAIN, "body", head)
            .unwrap(),
        Some(CellOrigin::Resolved(MAIN.to_vec(), at))
    );
    assert_eq!(
        {
            let mut rows = merge_rows(&reader, ReadTier::LocalOnly);
            rows.sort();
            rows
        },
        vec![("mark".to_owned(), at), ("resolution".to_owned(), at)]
    );
}

/// A resolution reaches every live read holding its target row as it is
/// written, though the row itself does not change.
#[test]
fn a_later_resolution_reaches_the_row_s_live_readers() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    let reader = net.join(0x53, "red");
    let outsider = net.join(0x54, "blue");
    let at = net.concurrent_edit(a, b);
    let query = net
        .core
        .prepare_query(&Query::from(MERGE_RESOLUTIONS))
        .unwrap();
    let mark = block_on(net.core.all(&query, ReadOpts::default()))
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let mut cells: BTreeMap<String, Value> =
        ["tableId", "branch", "rowId", "columnId", "at", "inputs"]
            .into_iter()
            .map(|name| (name.to_owned(), mark.cell(name).unwrap()))
            .collect();
    cells.insert("role".to_owned(), Value::String("resolution".to_owned()));
    cells.insert(
        "kind".to_owned(),
        Value::Nullable(Some(Box::new(Value::String("unreadable".to_owned())))),
    );
    insert_resolution(&net.core, cells);
    net.sync();
    let mut rows = merge_rows(&net.peers[reader].db, ReadTier::LocalOnly);
    rows.sort();
    assert_eq!(
        rows,
        vec![("mark".to_owned(), at), ("resolution".to_owned(), at)]
    );
    assert!(merge_rows(&net.peers[outsider].db, ReadTier::LocalOnly).is_empty());
}

// ---- relays ----

/// SPEC 8 §8.13: through a relay a reader gets the rows, marks and
/// annotations its upstream sent, unchanged; the relay records no mark.
#[test]
fn a_relay_passes_marks_and_annotations_on() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    // A relay (a durable worker, say) linked as a red member, and a tab
    // behind it.
    let relay = open(0x60, true);
    let all = current_wire_features();
    let (_relay_sent, _relay_received) =
        link_with(&net.core, &relay, author(0x60), "red", (all, all));
    let tab = open(0x61, true);
    let (_tab_sent, tab_received) = link_with(&relay, &tab, author(0x60), "red", (all, all));
    let _tab_sub = subscribe_doc(&tab);
    let pump = |net: &Net| {
        for _ in 0..12 {
            block_on(tab.tick()).unwrap();
            block_on(relay.tick()).unwrap();
            net.sync();
        }
        block_on(tab.tick()).unwrap();
    };
    pump(&net);
    let at = net.concurrent_edit(a, b);
    pump(&net);
    assert!(
        relay.merge_decisions_for_test().is_empty(),
        "a relay decides nothing"
    );
    let origin = CellOrigin::Pending(MAIN.to_vec(), at);
    assert_eq!(
        tab.received_origin_for_test("docs", doc(), MAIN, "body", at)
            .unwrap(),
        Some(origin.clone())
    );
    assert_eq!(
        merge_rows(&tab, ReadTier::LocalOnly),
        vec![("mark".to_owned(), at)]
    );
    assert!(
        annotations(&tab_received)
            .iter()
            .any(|m| m.at == at && m.origin == origin)
    );
}

/// Every image of `docs` at `at` in `log`: whether it came with an
/// annotation of `body` and which.
fn docs_annotations(log: &Log, docs: &str, at: u64) -> Vec<Option<CellOrigin>> {
    log.borrow()
        .iter()
        .flat_map(|message| match message {
            SyncMessage::Rows { images, merges, .. } => images
                .iter()
                .filter(|image| image.table == docs && image.at.seq == at)
                .map(|image| {
                    merges
                        .iter()
                        .find(|m| m.table == image.table && m.id == image.id && m.at == at)
                        .map(|m| m.origin.clone())
                })
                .collect(),
            _ => Vec::new(),
        })
        .collect()
}

/// SPEC 8 §8.13: a relay that holds no annotation for a row's encrypted
/// text cell (its cache dropped it, or it restarted) never ships the row
/// bare: it ships it with the cell's origin `Unknown`, so the read stays
/// complete and the reader treats the cell as a missing input, asks its
/// upstream for the row whole, and ships it again annotated once it
/// arrives. Live and one-shot reads alike.
#[test]
fn a_relay_without_an_annotation_ships_the_cell_unknown_never_bare() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    let at = net.concurrent_edit(a, b);
    let relay = open(0x60, true);
    block_on(relay.set_identity_claims(author(0x60), claims("red")));
    let all = current_wire_features();
    let (relay_sent, _) = link_with(&net.core, &relay, author(0x60), "red", (all, all));
    let _relay_sub = subscribe_doc(&relay);
    for _ in 0..12 {
        block_on(relay.tick()).unwrap();
        net.sync();
    }
    assert!(
        relay
            .received_origin_for_test("docs", doc(), MAIN, "body", at)
            .unwrap()
            .is_some()
    );
    // The relay loses the annotation (its cache dropped it).
    relay.forget_origins_for_test();
    let tab = open(0x61, true);
    block_on(tab.set_identity_claims(author(0x60), claims("red")));
    let (_tab_sent, tab_received) = link_with(&relay, &tab, author(0x60), "red", (all, all));
    let _tab_sub = subscribe_doc(&tab);
    // The relay alone: the upstream does not answer yet.
    for _ in 0..6 {
        block_on(tab.tick()).unwrap();
        block_on(relay.tick()).unwrap();
    }
    let (docs, _) = stored_docs(&net.core);
    assert_eq!(
        docs_annotations(&tab_received, &docs, at),
        vec![Some(CellOrigin::Unknown)],
        "shipped flagged, never bare"
    );
    assert_eq!(
        tab.received_origin_for_test("docs", doc(), MAIN, "body", at)
            .unwrap(),
        Some(CellOrigin::Unknown)
    );
    // The read settled: its result is complete, the row in it.
    assert!(
        tab_received
            .borrow()
            .iter()
            .any(|m| matches!(m, SyncMessage::Settled { .. }))
    );
    assert!(
        relay_sent
            .borrow()
            .iter()
            .any(|m| matches!(m, SyncMessage::ResendWhole { .. }))
    );
    // A one-shot read through the relay meanwhile: the same.
    let query = tab
        .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(doc().0))))
        .unwrap();
    tab_received.borrow_mut().clear();
    let mut once = std::pin::pin!(tab.all(
        &query,
        ReadOpts {
            tier: ReadTier::LocalFirst,
            ..Default::default()
        },
    ));
    for _ in 0..6 {
        block_on(tab.tick()).unwrap();
        block_on(relay.tick()).unwrap();
    }
    let _ = std::future::Future::poll(
        once.as_mut(),
        &mut std::task::Context::from_waker(std::task::Waker::noop()),
    );
    assert!(
        docs_annotations(&tab_received, &docs, at)
            .iter()
            .all(|origin| origin == &Some(CellOrigin::Unknown)),
        "{:?}",
        docs_annotations(&tab_received, &docs, at)
    );
    // The upstream answers: the row ships again with its annotation.
    for _ in 0..12 {
        block_on(tab.tick()).unwrap();
        block_on(relay.tick()).unwrap();
        net.sync();
    }
    block_on(tab.tick()).unwrap();
    assert_eq!(
        tab.received_origin_for_test("docs", doc(), MAIN, "body", at)
            .unwrap(),
        Some(CellOrigin::Pending(MAIN.to_vec(), at))
    );
    assert!(
        docs_annotations(&tab_received, &docs, at)
            .contains(&Some(CellOrigin::Pending(MAIN.to_vec(), at)))
    );
    assert!(
        docs_annotations(&tab_received, &docs, at)
            .iter()
            .all(Option::is_some),
        "the marked image shipped bare"
    );
}

/// A session of team red, which may update the doc, inserts a resolution
/// with `cells` under R20, its `value` (if any) framed as a cell record.
fn insert_resolution(core: &Db, mut cells: BTreeMap<String, Value>) {
    let resolver = author(0x5e);
    block_on(core.set_identity_claims(resolver, claims("red")));
    if let Some(Value::Nullable(Some(value))) = cells.get_mut("value")
        && let Value::Bytes(bytes) = value.as_mut()
    {
        let mut framed = b"JE2E\x01\x15jazz.e2ee.cell-record\x00\x00\x00\x01".to_vec();
        framed.extend_from_slice(b"00000000-0000-4000-8000-000000000000");
        framed.extend_from_slice(b"JE2E\x01\x04test\x00\x00\x00\x01");
        framed.extend_from_slice(bytes);
        *bytes = framed;
    }
    block_on(core.insert(
        MERGE_RESOLUTIONS,
        cells,
        InsertOptions {
            identity: core.session_as_bound(resolver),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// Insert a resolution of the mark at `at`, as a session would under R20.
fn resolve(core: &Db, at: u64) {
    let query = core.prepare_query(&Query::from(MERGE_RESOLUTIONS)).unwrap();
    let mark = block_on(core.all(&query, ReadOpts::default()))
        .unwrap()
        .into_iter()
        .find(|row| {
            row.cell("role") == Some(Value::String("mark".to_owned()))
                && row.cell("at") == Some(Value::I64(at as i64))
        })
        .unwrap();
    let mut cells: BTreeMap<String, Value> =
        ["tableId", "branch", "rowId", "columnId", "at", "inputs"]
            .into_iter()
            .map(|name| (name.to_owned(), mark.cell(name).unwrap()))
            .collect();
    cells.insert("role".to_owned(), Value::String("resolution".to_owned()));
    cells.insert(
        "kind".to_owned(),
        Value::Nullable(Some(Box::new(Value::String("merged".to_owned())))),
    );
    cells.insert(
        "value".to_owned(),
        Value::Nullable(Some(Box::new(Value::Bytes(seal("merged"))))),
    );
    insert_resolution(core, cells);
}

/// R19 as access changes: a reader that loses the doc loses its merge rows
/// with it (they read as their target), and one that regains it gets the
/// origin's mark back with the row, and the earlier marks and resolutions
/// it needs as inputs on request.
#[test]
fn merge_rows_leave_and_return_with_their_target_row() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    let reader = net.join(0x53, "red");
    let blue = net.join(0x54, "blue");
    let held = |net: &Net| {
        let mut rows = merge_rows(&net.peers[reader].db, ReadTier::LocalOnly);
        rows.sort();
        rows
    };
    let first = net.concurrent_edit(a, b);
    resolve(&net.core, first);
    net.sync();
    let second = net.concurrent_edit(b, a);
    net.sync();
    let all = vec![
        ("mark".to_owned(), first),
        ("mark".to_owned(), second),
        ("resolution".to_owned(), first),
    ];
    assert_eq!(held(&net), all);
    // Revoked: the doc moves to team blue.
    net.write(a, &[("team", Value::String("blue".to_owned()))]);
    net.sync();
    assert!(held(&net).is_empty(), "{:?}", held(&net));
    // Regranted: the row ships again with its origin's mark (rule 1); the
    // earlier, resolved mark is an input, fetched when needed.
    net.write(blue, &[("team", Value::String("red".to_owned()))]);
    net.sync();
    assert_eq!(held(&net), vec![("mark".to_owned(), second)]);
    assert!(
        net.peers[reader]
            .db
            .fetch_merge_inputs("docs", doc(), MAIN, "body", second)
            .unwrap()
    );
    net.sync();
    assert_eq!(held(&net), all, "and the rest on request");
    let head = latest_seq(&net.core);
    assert_eq!(
        net.peers[reader]
            .db
            .received_origin_for_test("docs", doc(), MAIN, "body", head)
            .unwrap(),
        Some(CellOrigin::Pending(MAIN.to_vec(), second))
    );
}

/// SPEC 8 §8.3 through a relay: a tab whose write is marked gets, with its
/// fate from its relay, the mark and the version it missed, so it never
/// shows its own value as sent as the effective one.
#[test]
fn a_writer_behind_a_relay_gets_its_mark_with_its_fate() {
    let mut net = Net::new();
    let b = net.join(0x52, "red");
    let relay = open(0x60, true);
    block_on(relay.set_identity_claims(author(0x60), claims("red")));
    let all = current_wire_features();
    link_with(&net.core, &relay, author(0x60), "red", (all, all));
    let tab = open(0x61, true);
    block_on(tab.set_identity_claims(author(0x60), claims("red")));
    let (_, tab_received) = link_with(&relay, &tab, author(0x60), "red", (all, all));
    let _tab_sub = subscribe_doc(&tab);
    let pump = |net: &Net| {
        for _ in 0..12 {
            block_on(tab.tick()).unwrap();
            block_on(relay.tick()).unwrap();
            block_on(net.core.tick()).unwrap();
        }
        block_on(tab.tick()).unwrap();
    };
    pump(&net);
    // The tab and b edit concurrently; b lands first.
    block_on(tab.update(
        "docs",
        doc(),
        BTreeMap::from([("body".to_owned(), Value::Bytes(seal("from tab")))]),
        UpdateOptions::default(),
    ))
    .unwrap();
    net.write_body(b, "from b");
    net.sync_only(&[b]);
    let held = latest_seq(&net.core);
    pump(&net);
    let at = *net.marks().last().expect("the tab's write is marked");
    assert!(at > held);
    let (docs, _) = stored_docs(&net.core);
    let merges = stored_table(&net.core, MERGE_RESOLUTIONS);
    let (images, fates) = tab_received
        .borrow()
        .iter()
        .find_map(|message| match message {
            SyncMessage::Rows { images, fates, .. } if !fates.is_empty() => {
                Some((images.clone(), fates.clone()))
            }
            _ => None,
        })
        .expect("the fate travels with the mark through the relay");
    assert!(matches!(fates[0].1, Outcome::Accepted { at: landed, .. } if landed == at));
    assert!(
        images
            .iter()
            .any(|image| image.table == merges && image.at.seq == at)
    );
    assert!(
        images
            .iter()
            .any(|image| image.table == docs && image.at.seq == held)
    );
    assert_eq!(
        tab.received_origin_for_test("docs", doc(), MAIN, "body", at)
            .unwrap(),
        Some(CellOrigin::Pending(MAIN.to_vec(), at))
    );
}

/// Two of Alice's tabs type in the sealed body offline, the second on top of
/// the first. Their relay loses both; the first edit reaches the authority
/// another way, and b writes over it. The new relay cannot know the first, and
/// passes the second on as sent: the authority marks it over b's alone, and
/// both relay and tab get that mark (jazz#6847).
#[test]
fn an_edit_on_one_the_relay_never_had_is_marked_all_the_same() {
    let mut net = Net::new();
    let b = net.join(0x52, "red");
    let all = current_wire_features();
    let alice = author(0x60);
    let [first, second, lost, relay] = [0x61, 0x62, 0x63, 0x64].map(|node| {
        let db = open_as(node, true, alice);
        block_on(db.set_identity_claims(alice, claims("red")));
        db
    });
    let link = |server: &Db, client: &Db| link_kept(server, client, alice, "red", (all, all)).2;
    let pump = |dbs: &[&Db]| {
        for _ in 0..12 {
            for db in dbs.iter().chain(dbs.iter().rev()) {
                block_on(db.tick()).unwrap();
            }
        }
    };
    let write = |tab: &Db, text: &str| {
        let cells = BTreeMap::from([("body".to_owned(), Value::Bytes(seal(text)))]);
        block_on(tab.update("docs", doc(), cells, UpdateOptions::default())).unwrap();
    };
    for tab in [&first, &second] {
        block_on(tab.set_non_durable_client());
    }
    for db in [&first, &second, &lost, &relay] {
        block_on(db.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
    }
    let _subs = [&first, &second].map(subscribe_doc);
    let up = link(&net.core, &lost);
    let links = [&first, &second].map(|tab| link(&lost, tab));
    pump(&[&first, &second, &lost, &net.core]);
    assert!(lost.detach_connection(&up));
    block_on(lost.set_remote_link_hint(jazz::db::RemoteLinkHint::Failed));
    write(&first, "from first");
    pump(&[&first, &lost, &second]);
    write(&second, "from first and second");
    pump(&[&second, &lost]);
    for (tab, link) in [&first, &second].into_iter().zip(&links) {
        assert!(tab.detach_connection(link));
    }

    let direct = link(&net.core, &first);
    pump(&[&first, &net.core]);
    assert!(first.detach_connection(&direct));
    let built_on = latest_seq(&net.core);
    net.sync();
    net.write_body(b, "from first and b");
    net.sync();
    assert!(net.marks().is_empty(), "b had seen the first");

    relay.set_base_wait_for_test(std::time::Duration::ZERO);
    let _up = link(&net.core, &relay);
    let _link = link(&relay, &second);
    second.track_upstream_rejections();
    pump(&[&second, &relay, &net.core]);
    assert!(second.take_upstream_rejections().is_empty());
    assert_eq!(second.pending_upload_count(), 0);
    let marks = net.marks();
    assert_eq!(marks.len(), 1, "marked once");
    assert!(marks[0] > built_on + 1);
    for db in [&net.core, &relay, &second] {
        let query = db.prepare_query(&Query::from("docs")).unwrap();
        let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
        let sent = Value::Bytes(seal("from first and second"));
        assert_eq!(rows[0].cell("body"), Some(sent));
    }
    assert_eq!(
        second
            .received_origin_for_test("docs", doc(), MAIN, "body", marks[0])
            .unwrap(),
        Some(CellOrigin::Pending(MAIN.to_vec(), marks[0]))
    );
}

/// Alice edits the sealed body and the plain title offline, and comes back
/// through a relay that lacks the doc: the relay passes the edit on as she
/// sent it, so the authority marks it over b's and she gets that mark, as
/// through a relay that holds the doc (jazz#6847).
#[test]
fn an_offline_edit_through_a_relay_that_lacks_the_doc_is_marked_all_the_same() {
    for relay_holds in [true, false] {
        for offline_relay in [false, true] {
            let case = format!("relay holds {relay_holds}, offline first {offline_relay}");
            let mut net = Net::new();
            let b = net.join(0x52, "red");
            let all = current_wire_features();
            let alice = author(0x60);
            let tab = open(0x61, true);
            block_on(tab.set_identity_claims(alice, claims("red")));
            let (_, _, direct) = link_kept(&net.core, &tab, alice, "red", (all, all));
            let _tab_sub = subscribe_doc(&tab);
            let pump = |dbs: &[&Db]| {
                for _ in 0..12 {
                    for db in dbs.iter().chain(dbs.iter().rev()) {
                        block_on(db.tick()).unwrap();
                    }
                }
            };
            pump(&[&tab, &net.core]);
            assert!(tab.detach_connection(&direct));
            let cells = BTreeMap::from([
                ("body".to_owned(), Value::Bytes(seal("from tab"))),
                ("title".to_owned(), Value::String("new".to_owned())),
            ]);
            block_on(tab.update("docs", doc(), cells, UpdateOptions::default())).unwrap();
            net.write_body(b, "from b");
            net.sync_only(&[b]);
            let held = latest_seq(&net.core);

            let relay = open_as(0x63, true, alice);
            block_on(relay.set_identity_claims(alice, claims("red")));
            let mut relay_sub = None;
            if relay_holds {
                let (_, _, up) = link_kept(&net.core, &relay, alice, "red", (all, all));
                relay_sub = Some(subscribe_doc(&relay));
                pump(&[&relay, &net.core]);
                assert!(relay.detach_connection(&up));
            }
            if offline_relay {
                block_on(relay.set_remote_link_hint(jazz::db::RemoteLinkHint::Failed));
                link_with(&relay, &tab, alice, "red", (all, all));
                pump(&[&tab, &relay]);
                assert_eq!(relay.pending_upload_count(), 1, "{case}");
                link_with(&net.core, &relay, alice, "red", (all, all));
                block_on(relay.set_remote_link_hint(jazz::db::RemoteLinkHint::Live));
            } else {
                link_with(&net.core, &relay, alice, "red", (all, all));
                link_with(&relay, &tab, alice, "red", (all, all));
            }
            pump(&[&tab, &relay, &net.core]);

            assert_eq!(relay.pending_upload_count(), 0, "{case}");
            let marks = net.marks();
            assert_eq!(marks.len(), 1, "{case}: marked once");
            assert!(marks[0] > held, "{case}");
            for db in [&net.core, &tab, &relay] {
                let query = db.prepare_query(&Query::from("docs")).unwrap();
                let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
                let title = rows[0].cell("title");
                assert_eq!(title, Some(Value::String("new".to_owned())), "{case}");
                // Nobody without the keys merges: her value, marked.
                let body = rows[0].cell("body");
                assert_eq!(body, Some(Value::Bytes(seal("from tab"))), "{case}");
            }
            assert_eq!(
                tab.received_origin_for_test("docs", doc(), MAIN, "body", marks[0])
                    .unwrap(),
                Some(CellOrigin::Pending(MAIN.to_vec(), marks[0])),
                "{case}"
            );
            drop(relay_sub);
        }
    }
}

/// SPEC 4 §4.6: Alice types on top of what the user just wrote in Bob's tab,
/// behind the same relay. Bob's edit is merged with Carol's before the relay
/// hears of Alice's. Alice never saw Carol's words, so hers is marked too,
/// rather than counted as having removed them.
#[test]
fn an_edit_on_another_tab_s_is_marked_for_what_neither_saw() {
    let mut net = Net::new();
    let carol = net.join(0x52, "red");
    let all = current_wire_features();
    let relay = open(0x60, true);
    let [alice, bob] = [0x61, 0x62].map(|node| open(node, true));
    for db in [&relay, &alice, &bob] {
        block_on(db.set_identity_claims(author(0x60), claims("red")));
    }
    link_with(&net.core, &relay, author(0x60), "red", (all, all));
    for tab in [&alice, &bob] {
        link_with(&relay, tab, author(0x60), "red", (all, all));
    }
    let _subs = [&alice, &bob].map(subscribe_doc);
    let pump = |dbs: &[&Db]| {
        for _ in 0..12 {
            for db in dbs {
                block_on(db.tick()).unwrap();
            }
        }
    };
    let write = |tab: &Db, text: &str| {
        let body = BTreeMap::from([("body".to_owned(), Value::Bytes(seal(text)))]);
        block_on(tab.update("docs", doc(), body, UpdateOptions::default())).unwrap();
    };
    pump(&[&alice, &bob, &relay, &net.core]);
    net.write_body(carol, "seed carol");
    net.sync_only(&[carol]);
    write(&bob, "bob seed");
    pump(&[&bob, &relay, &alice]);
    write(&alice, "bob seed alice");
    pump(&[&relay, &net.core]);
    let bobs = latest_seq(&net.core);
    assert_eq!(net.marks(), [bobs]);
    pump(&[&alice, &bob, &relay, &net.core]);
    let alices = latest_seq(&net.core);
    assert!(alices > bobs);
    assert_eq!(net.marks(), [bobs, alices]);
}

/// SPEC 8 §8.1.1: a link that did not negotiate the feature carries none of
/// it: no merge row (not even through the target row's watch), no
/// `MergeRows`. Its rows ship as plain `Rows`, as on `main`.
#[test]
fn a_link_without_the_feature_gets_no_merge_rows() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    let all = current_wire_features();
    let plain = net.join_with(0x53, "red", (all & !FEATURE_ENCRYPTED_TEXT_MERGE, all));
    let at = net.concurrent_edit(a, b);
    resolve(&net.core, at);
    net.sync();
    let merges = stored_table(&net.core, MERGE_RESOLUTIONS);
    let (docs, _) = stored_docs(&net.core);
    let received = net.peers[plain].received.borrow();
    assert!(shipped(&net.peers[plain].received, &merges).is_empty());
    assert!(
        received
            .iter()
            .all(|m| !matches!(m, SyncMessage::Rows { merges, fates, .. } if !merges.is_empty() || !fates.is_empty()))
    );
    assert!(
        !shipped(&net.peers[plain].received, &docs).is_empty(),
        "its rows still ship"
    );
    assert!(
        received
            .iter()
            .all(|m| !matches!(m, SyncMessage::AccessLost { table, .. } if *table == merges)),
        "nor evictions of them"
    );
}

/// `INV-E2EE-MERGE-7`: a replica keeps a cell's mark rows as long as it
/// holds the target row. A second read holding the doc keeps them when the
/// first ends.
#[test]
fn merge_rows_stay_while_another_read_holds_their_target() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    let reader = net.join(0x53, "red");
    let second = subscribe_doc(&net.peers[reader].db);
    let at = net.concurrent_edit(a, b);
    net.sync();
    // The first read ends (it was the peer's own), the second holds on.
    let Peer { _subs, .. } = &mut net.peers[reader];
    _subs.clear();
    net.sync();
    assert_eq!(
        merge_rows(&net.peers[reader].db, ReadTier::LocalOnly),
        vec![("mark".to_owned(), at)]
    );
    drop(second);
    net.sync();
    // Ended reads leave their rows cold, target and marks alike.
    assert_eq!(
        merge_rows(&net.peers[reader].db, ReadTier::LocalOnly),
        vec![("mark".to_owned(), at)]
    );
}

/// `INV-E2EE-MERGE-7`: evicting the target evicts its merge rows in the same
/// step, though another read (here one of the table itself) still names
/// them.
#[test]
fn evicting_the_target_evicts_its_merge_rows_though_another_read_names_them() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    let reader = net.join(0x53, "red");
    let direct = {
        let db = &net.peers[reader].db;
        let query = db.prepare_query(&Query::from(MERGE_RESOLUTIONS)).unwrap();
        block_on(db.subscribe(
            &query,
            ReadOpts {
                tier: ReadTier::Remote,
                ..Default::default()
            },
        ))
        .unwrap()
    };
    let at = net.concurrent_edit(a, b);
    net.sync();
    assert_eq!(
        merge_rows(&net.peers[reader].db, ReadTier::LocalOnly),
        vec![("mark".to_owned(), at)]
    );
    net.write(a, &[("team", Value::String("blue".to_owned()))]);
    net.sync();
    let query = net.peers[reader]
        .db
        .prepare_query(&Query::from("docs"))
        .unwrap();
    assert!(
        block_on(net.peers[reader].db.all(
            &query,
            ReadOpts {
                tier: ReadTier::LocalOnly,
                ..Default::default()
            }
        ))
        .unwrap()
        .is_empty(),
        "the doc left"
    );
    assert!(
        merge_rows(&net.peers[reader].db, ReadTier::LocalOnly).is_empty(),
        "and its mark with it"
    );
    drop(direct);
}

/// `INV-E2EE-MERGE-7` through a branch view: a reader who may read the
/// draft but not main sees the doc, not yet copied into the draft, through
/// the draft view over main. Its image (main's version, with a pending mark)
/// ships with the cell's mark row, admitted with the image, so the reader
/// can never take the value as sent as the effective one: with the
/// annotation it is pending, and without it (a restart) it is `Unknown`,
/// never unmarked.
#[test]
fn an_inherited_row_through_a_view_ships_with_its_mark() {
    use jazz::db::{ExactWriteTarget, WriteTarget, branch_key_for_test};
    use jazz::protocol::{BranchSelector, BranchViewBase};
    let branch = |byte: u8| {
        BranchSelector::new([("branch_id", Value::Uuid(uuid::Uuid::from_bytes([byte; 16])))])
    };
    let (main, draft) = (branch(0x10), branch(0x20));
    // Readable by whoever's claim names the row's branch.
    let schema = || {
        let mut source = schema_source(true, true);
        source.get_mut(&TableName::new("docs")).unwrap().policies =
            read_and_allow_all_writes(session_eq("branch_id", &["claims", "branch"]));
        compile_schema(&source)
    };
    let open_with = |node: u8, author: AuthorSubject| {
        block_on(Db::open(DbConfig::new(
            schema(),
            DbIdentity {
                node: NodeUuid::from_bytes([node; 16]),
                author,
            },
        )))
        .unwrap()
    };
    let branch_claims = |byte: u8| {
        BTreeMap::from([(
            jazz::query::provider_claim_key("branch"),
            Value::Uuid(uuid::Uuid::from_bytes([byte; 16])),
        )])
    };
    let core = open_with(0xc0, AuthorSubject::SYSTEM);
    block_on(core.set_authority()).unwrap();
    block_on(core.insert(
        "docs",
        BTreeMap::from([
            ("body".to_owned(), Value::Bytes(seal("seed"))),
            ("title".to_owned(), Value::String("t".to_owned())),
            ("team".to_owned(), Value::String("red".to_owned())),
        ]),
        InsertOptions {
            row_id: Some(doc()),
            target: ExactWriteTarget::Branch(main.clone()),
            ..Default::default()
        },
    ))
    .unwrap();
    let all = current_wire_features();
    let join = |node: u8, claim: u8, view: ReadOpts| {
        let db = open_with(node, author(node));
        block_on(db.set_identity_claims(author(node), branch_claims(claim)));
        let up = Rc::new(RefCell::new(VecDeque::new()));
        let down = Rc::new(RefCell::new(VecDeque::new()));
        let received: Log = Rc::default();
        std::mem::forget(block_on(db.connect_upstream(Box::new(Pipe {
            out: up.clone(),
            inbound: down.clone(),
            log: Rc::default(),
            features: all,
        }))));
        core.accept_subscriber_with_claims(
            Box::new(Pipe {
                out: down,
                inbound: up,
                log: Rc::clone(&received),
                features: all,
            }),
            author(node),
            Some(branch_claims(claim)),
        )
        .unwrap();
        block_on(core.set_identity_claims(author(node), branch_claims(claim)));
        let query = db
            .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(doc().0))))
            .unwrap();
        let sub = block_on(db.subscribe(
            &query,
            ReadOpts {
                tier: ReadTier::Remote,
                ..view
            },
        ))
        .unwrap();
        std::mem::forget(sub);
        (db, received)
    };
    let on_main = ReadOpts::default().branch_view(main.clone(), None);
    let draft_view =
        ReadOpts::default().branch_view(draft.clone(), Some(BranchViewBase::Current(main.clone())));
    let (a, _) = join(0x51, 0x10, on_main.clone());
    let (b, _) = join(0x52, 0x10, on_main);
    let (reader, received) = join(0x53, 0x20, draft_view);
    let peers = [&a, &b, &reader];
    let pump = |only: &[&Db]| {
        for _ in 0..12 {
            for db in only {
                block_on(db.tick()).unwrap();
            }
            block_on(core.tick()).unwrap();
        }
        for db in only {
            block_on(db.tick()).unwrap();
        }
    };
    pump(&peers);
    let main_target = || WriteTarget::BranchView {
        head: main.clone(),
        base: None,
    };
    for (db, text) in [(&a, "from a"), (&b, "from b")] {
        block_on(db.update(
            "docs",
            doc(),
            BTreeMap::from([("body".to_owned(), Value::Bytes(seal(text)))]),
            UpdateOptions {
                target: main_target(),
                ..Default::default()
            },
        ))
        .unwrap();
    }
    pump(&[&a]);
    pump(&[&b]);
    pump(&peers);
    let marks: Vec<u64> = merge_rows(&core, ReadTier::LocalOnly)
        .into_iter()
        .filter(|(role, _)| role == "mark")
        .map(|(_, at)| at)
        .collect();
    let at = *marks.last().expect("b's write is marked");
    let (docs, _) = stored_docs(&core);
    let main_key = branch_key_for_test(&main);
    // The reader sees the doc through the view: main's version at `at`.
    let shipped_docs: Vec<u64> = shipped(&received, &docs)
        .into_iter()
        .map(|(_, seq)| seq)
        .collect();
    assert!(
        shipped_docs.contains(&at),
        "the reader reads it through the view: {shipped_docs:?}"
    );
    // Its cell is pending, and the reader holds the mark it rests on.
    assert_eq!(
        reader
            .received_origin_for_test("docs", doc(), &main_key, "body", at)
            .unwrap(),
        Some(CellOrigin::Pending(main_key.clone(), at))
    );
    assert_eq!(
        merge_rows(&reader, ReadTier::LocalOnly),
        vec![("mark".to_owned(), at)]
    );
}

/// SPEC 8 §8.4 through a relay that was away for an edit: it holds the
/// seed version and the newest, not the one in between that an `Effective`
/// input names. It does not answer with its older version in its place: it
/// asks its upstream, and every answer it ships carries the named version.
#[test]
fn a_relay_away_for_an_edit_answers_an_effective_input_with_the_version_it_names() {
    let mut net = Net::new();
    let a = net.join(0x51, "red");
    let b = net.join(0x52, "red");
    let all = current_wire_features();
    let relay = open(0x60, true);
    block_on(relay.set_identity_claims(author(0x60), claims("red")));
    let (_, _, upstream) = link_kept(&net.core, &relay, author(0x60), "red", (all, all));
    let _relay_sub = subscribe_doc(&relay);
    let tick_relay = |net: &Net| {
        for _ in 0..12 {
            block_on(relay.tick()).unwrap();
            net.sync();
        }
    };
    tick_relay(&net);
    // Away while the edits land; back, it catches up to the newest only.
    assert!(relay.detach_connection(&upstream));
    let at = net.concurrent_edit(a, b);
    link_with(&net.core, &relay, author(0x60), "red", (all, all));
    tick_relay(&net);
    let decision = net
        .core
        .merge_decisions_for_test()
        .into_iter()
        .find(|d| d.at == at)
        .unwrap();
    let CellRef::Effective(_, held) = decision.held.clone() else {
        panic!("held is an Effective ref: {decision:?}");
    };
    let effective = CellRef::Effective(MAIN.to_vec(), held);
    let tab = open(0x61, true);
    block_on(tab.set_identity_claims(author(0x60), claims("red")));
    let (_, tab_received) = link_with(&relay, &tab, author(0x60), "red", (all, all));
    assert!(
        tab.fetch_merge_inputs("docs", doc(), MAIN, "body", at)
            .unwrap()
    );
    for _ in 0..3 {
        for _ in 0..12 {
            block_on(tab.tick()).unwrap();
            block_on(relay.tick()).unwrap();
            net.sync();
        }
    }
    let (docs, _) = stored_docs(&net.core);
    let answers: Vec<Vec<u64>> = tab_received
        .borrow()
        .iter()
        .filter_map(|message| match message {
            SyncMessage::Rows { images, merges, .. } if !merges.is_empty() => Some(
                images
                    .iter()
                    .filter(|image| image.table == docs)
                    .map(|image| image.at.seq)
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .filter(|versions| versions.len() > 1)
        .collect();
    assert!(!answers.is_empty(), "the inputs were answered");
    for versions in &answers {
        assert!(
            versions.contains(&held),
            "answered {versions:?}; the ref names {held}"
        );
    }
    let input =
        |db: &Db| block_on(db.stored_by_ref_for_test("docs", doc(), "body", &effective)).unwrap();
    assert_eq!(input(&tab), Some(Value::Bytes(seal("from a"))));
}

/// SPEC 8 §8.4 through a relay: an `Effective` input names a version. A
/// relay that holds only an older version of the row, or none, cannot
/// answer it from its store: it asks its upstream, and the reader receives
/// the very version the ref names, never the relay's older one.
#[test]
fn a_relay_answers_an_effective_input_with_the_version_it_names() {
    for relay_held_an_older_version in [true, false] {
        let mut net = Net::new();
        let a = net.join(0x51, "red");
        let b = net.join(0x52, "red");
        let all = current_wire_features();
        let relay = open(0x60, true);
        block_on(relay.set_identity_claims(author(0x60), claims("red")));
        let tick_relay = |net: &Net| {
            for _ in 0..12 {
                block_on(relay.tick()).unwrap();
                net.sync();
            }
        };
        let _relay_sub = if relay_held_an_older_version {
            // The relay holds the seed version, then misses the edits.
            link_with(&net.core, &relay, author(0x60), "red", (all, all));
            let sub = subscribe_doc(&relay);
            tick_relay(&net);
            Some(sub)
        } else {
            None
        };
        let at = net.concurrent_edit(a, b);
        let decision = net
            .core
            .merge_decisions_for_test()
            .into_iter()
            .find(|d| d.at == at)
            .unwrap();
        let CellRef::Effective(_, held) = decision.held.clone() else {
            panic!("held is an Effective ref: {decision:?}");
        };
        if !relay_held_an_older_version {
            link_with(&net.core, &relay, author(0x60), "red", (all, all));
        }
        // The relay catches up to the newest image only: no edit between.
        let tab = open(0x61, true);
        block_on(tab.set_identity_claims(author(0x60), claims("red")));
        link_with(&relay, &tab, author(0x60), "red", (all, all));
        let _tab_sub = subscribe_doc(&tab);
        let pump = |net: &Net| {
            for _ in 0..12 {
                block_on(tab.tick()).unwrap();
                block_on(relay.tick()).unwrap();
                net.sync();
            }
            block_on(tab.tick()).unwrap();
        };
        pump(&net);
        assert!(
            tab.fetch_merge_inputs("docs", doc(), MAIN, "body", at)
                .unwrap()
        );
        pump(&net);
        pump(&net);
        let input = |db: &Db| {
            block_on(db.stored_by_ref_for_test(
                "docs",
                doc(),
                "body",
                &CellRef::Effective(MAIN.to_vec(), held),
            ))
            .unwrap()
        };
        assert_eq!(
            input(&tab),
            Some(Value::Bytes(seal("from a"))),
            "relay held an older version: {relay_held_an_older_version}"
        );
        assert_eq!(input(&tab), input(&net.core));
    }
}

// ---- reading main's merges through the draft (R19 through the head) ----

fn branch_of(byte: u8) -> jazz::protocol::BranchSelector {
    jazz::protocol::BranchSelector::new([(
        "branch_id",
        Value::Uuid(uuid::Uuid::from_bytes([byte; 16])),
    )])
}

fn branch_claims(byte: u8) -> BTreeMap<String, Value> {
    BTreeMap::from([(
        jazz::query::provider_claim_key("branch"),
        Value::Uuid(uuid::Uuid::from_bytes([byte; 16])),
    )])
}

/// [`schema_source`], branched, with `docs` readable by whoever's claim
/// names the row's branch or its team, unless the row is titled `hidden`.
fn branch_readers_schema() -> JazzSchema {
    let mut source = schema_source(true, true);
    source.get_mut(&TableName::new("docs")).unwrap().policies =
        read_and_allow_all_writes(PolicyExpr::and(vec![
            PolicyExpr::or(vec![
                session_eq("branch_id", &["claims", "branch"]),
                session_eq("team", &["claims", "team"]),
            ]),
            PolicyExpr::not(PolicyExpr::eq_literal(
                "title",
                jazz::tools::Value::Text("hidden".to_owned()),
            )),
        ]));
    compile_schema(&source)
}

fn open_branched(node: u8, author: AuthorSubject) -> Db {
    block_on(Db::open(DbConfig::new(
        branch_readers_schema(),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )))
    .unwrap()
}

/// An authority holding the doc on main (`branch_of(0x10)`), body "seed".
fn branched_core() -> Db {
    let core = open_branched(0xc0, AuthorSubject::SYSTEM);
    block_on(core.set_authority()).unwrap();
    block_on(core.insert(
        "docs",
        BTreeMap::from([
            ("body".to_owned(), Value::Bytes(seal("seed"))),
            ("title".to_owned(), Value::String("t".to_owned())),
            ("team".to_owned(), Value::String("red".to_owned())),
        ]),
        InsertOptions {
            row_id: Some(doc()),
            target: jazz::db::ExactWriteTarget::Branch(branch_of(0x10)),
            ..Default::default()
        },
    ))
    .unwrap();
    core
}

/// `db` holds the doc in a live read through `view`.
fn subscribe_doc_through(db: &Db, view: ReadOpts) {
    let query = db
        .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(doc().0))))
        .unwrap();
    let sub = block_on(db.subscribe(
        &query,
        ReadOpts {
            tier: ReadTier::Remote,
            ..view
        },
    ))
    .unwrap();
    std::mem::forget(sub);
}

/// A peer of `claim`'s branch on `core`, holding the doc in a live read
/// through `view` from the start, or (`None`) once subscribed. Its db and
/// what it was sent.
fn join_branched(core: &Db, node: u8, claim: u8, view: Option<ReadOpts>) -> (Db, Log) {
    join_with_claims(core, node, branch_claims(claim), view)
}

/// [`join_branched`] with any claims.
fn join_with_claims(
    core: &Db,
    node: u8,
    claims: BTreeMap<String, Value>,
    view: Option<ReadOpts>,
) -> (Db, Log) {
    join_as(core, node, author(node), claims, view)
}

/// [`join_with_claims`] as `who` (a relay's tab shares its identity).
fn join_as(
    core: &Db,
    node: u8,
    who: AuthorSubject,
    claims: BTreeMap<String, Value>,
    view: Option<ReadOpts>,
) -> (Db, Log) {
    let all = current_wire_features();
    let db = open_branched(node, who);
    block_on(db.set_identity_claims(who, claims.clone()));
    let up = Rc::new(RefCell::new(VecDeque::new()));
    let down = Rc::new(RefCell::new(VecDeque::new()));
    let received: Log = Rc::default();
    std::mem::forget(block_on(db.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        log: Rc::default(),
        features: all,
    }))));
    core.accept_subscriber_with_claims(
        Box::new(Pipe {
            out: down,
            inbound: up,
            log: Rc::clone(&received),
            features: all,
        }),
        who,
        Some(claims.clone()),
    )
    .unwrap();
    block_on(core.set_identity_claims(who, claims));
    if let Some(view) = view {
        subscribe_doc_through(&db, view);
    }
    (db, received)
}

fn pump_branched(core: &Db, peers: &[&Db]) {
    for _ in 0..12 {
        for db in peers {
            block_on(db.tick()).unwrap();
        }
        block_on(core.tick()).unwrap();
    }
    for db in peers {
        block_on(db.tick()).unwrap();
    }
}

fn update_doc(db: &Db, target: jazz::db::WriteTarget, column: &str, value: Value) {
    block_on(db.update(
        "docs",
        doc(),
        BTreeMap::from([(column.to_owned(), value)]),
        UpdateOptions {
            target,
            ..Default::default()
        },
    ))
    .unwrap();
}

/// Alice and bob write the body on main concurrently: bob's is marked.
/// The mark's seq.
fn concurrent_on_main(
    core: &Db,
    (alice, bob): (&Db, &Db),
    peers: &[&Db],
    texts: (&str, &str),
) -> u64 {
    let on_main = || jazz::db::WriteTarget::BranchView {
        head: branch_of(0x10),
        base: None,
    };
    update_doc(alice, on_main(), "body", Value::Bytes(seal(texts.0)));
    update_doc(bob, on_main(), "body", Value::Bytes(seal(texts.1)));
    pump_branched(core, &[alice]);
    pump_branched(core, &[bob]);
    pump_branched(core, peers);
    merge_rows(core, ReadTier::LocalOnly)
        .into_iter()
        .filter(|(role, _)| role == "mark")
        .map(|(_, at)| at)
        .max()
        .expect("bob's write is marked")
}

/// A resolution of main's mark at `at` by a session of main.
fn resolve_on_main(core: &Db, at: u64) {
    let query = core.prepare_query(&Query::from(MERGE_RESOLUTIONS)).unwrap();
    let mark = block_on(core.all(&query, ReadOpts::default()))
        .unwrap()
        .into_iter()
        .find(|row| {
            row.cell("role") == Some(Value::String("mark".to_owned()))
                && row.cell("at") == Some(Value::I64(at as i64))
        })
        .unwrap();
    let mut cells: BTreeMap<String, Value> =
        ["tableId", "branch", "rowId", "columnId", "at", "inputs"]
            .into_iter()
            .map(|name| (name.to_owned(), mark.cell(name).unwrap()))
            .collect();
    cells.insert("role".to_owned(), Value::String("resolution".to_owned()));
    cells.insert(
        "kind".to_owned(),
        Value::Nullable(Some(Box::new(Value::String("unreadable".to_owned())))),
    );
    let resolver = author(0x5e);
    block_on(core.set_identity_claims(resolver, branch_claims(0x10)));
    block_on(core.insert(
        MERGE_RESOLUTIONS,
        cells,
        InsertOptions {
            identity: core.session_as_bound(resolver),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// The ids of the authority's merge rows of `role` at `at` on main.
fn main_merge_ids(core: &Db, role: &str, at: u64) -> Vec<[u8; 16]> {
    let main_key = jazz::db::branch_key_for_test(&branch_of(0x10));
    let query = core.prepare_query(&Query::from(MERGE_RESOLUTIONS)).unwrap();
    block_on(core.all(&query, ReadOpts::default()))
        .unwrap()
        .into_iter()
        .filter(|row| {
            row.cell("role") == Some(Value::String(role.to_owned()))
                && row.cell("at") == Some(Value::I64(at as i64))
                && row.cell("branch") == Some(Value::Bytes(main_key.clone()))
        })
        .map(|row| *row.row_uuid().0.as_bytes())
        .collect()
}

/// E2EE R19 and §5.7 ("A reader of the head who may not read the base"):
/// a reader who may read the doc through the draft view, but not on main,
/// reads main's marks and resolutions of the cells the draft inherits
/// through the head, never main's versions (the marks' inputs).
///
/// ```text
///   alice, bob (main) ── concurrent bodies ──► mark M1 on main
///   reader (draft view over main, may not read main)
///     uncopied doc: main's image through the view ── M1, then M1's resolution
///   alice, bob ── concurrent bodies ──► mark M2 on main
///   alice ── title through the draft view ──► draft copy (body inherits M2)
///     draft copy ── M2 with the head image, M2's resolution when it lands
///     FetchMergeInputs(main, M2) ── M2 and its resolution, no main version
///   the reader loses the draft ── M2's rows evicted with the head
///   outsider (no branch) ── nothing at all
/// ```
#[test]
fn a_draft_reader_reads_main_s_marks_and_resolutions_through_the_head() {
    use jazz::db::{WriteTarget, branch_key_for_test};
    use jazz::protocol::BranchViewBase;
    let (main, draft) = (branch_of(0x10), branch_of(0x20));
    let core = branched_core();
    let subscribe = subscribe_doc_through;
    let join =
        |node: u8, claim: u8, view: Option<ReadOpts>| join_branched(&core, node, claim, view);
    let on_main = ReadOpts::default().branch_view(main.clone(), None);
    let draft_view = || {
        ReadOpts::default().branch_view(draft.clone(), Some(BranchViewBase::Current(main.clone())))
    };
    let (alice, _) = join(0x51, 0x10, Some(on_main.clone()));
    let (bob, _) = join(0x52, 0x10, Some(on_main));
    let (reader, received) = join(0x53, 0x20, Some(draft_view()));
    let (outsider, outsider_received) = join(0x54, 0x30, Some(draft_view()));
    // Draft readers that open their read later: after main's resolution
    // (the doc not copied yet), and after the copy.
    let (late, late_received) = join(0x55, 0x20, None);
    let (later, later_received) = join(0x56, 0x20, None);
    // A draft reader that reads the draft's own rows only (no base), from
    // the start.
    let (exact, exact_received) = join(
        0x57,
        0x20,
        Some(ReadOpts::default().branch_view(draft.clone(), None)),
    );
    let peers = [&alice, &bob, &reader, &outsider, &late, &later, &exact];
    let pump = |only: &[&Db]| pump_branched(&core, only);
    pump(&peers);
    let write = update_doc;
    let on_draft_target = || WriteTarget::BranchView {
        head: draft.clone(),
        base: Some(BranchViewBase::Current(main.clone())),
    };
    let concurrent =
        |a: &str, b: &str| -> u64 { concurrent_on_main(&core, (&alice, &bob), &peers, (a, b)) };
    let resolve_main = |at: u64| {
        resolve_on_main(&core, at);
        pump(&peers);
    };
    let main_key = branch_key_for_test(&main);
    let merge_ids = |role: &str, at: u64| main_merge_ids(&core, role, at);
    let merges_stored = stored_table(&core, MERGE_RESOLUTIONS);
    let (docs, _) = stored_docs(&core);
    let got = |log: &Log, id: [u8; 16]| shipped(log, &merges_stored).iter().any(|(i, _)| *i == id);

    // The doc is not in the draft yet: the reader reads main's image
    // through the view, with its mark, and the resolution when it lands.
    let m1 = concurrent("from alice", "from bob");
    assert!(
        merge_ids("mark", m1).iter().all(|id| got(&received, *id)),
        "main's mark ships with main's image read through the view"
    );
    resolve_main(m1);
    let r1 = merge_ids("resolution", m1);
    assert_eq!(r1.len(), 1);
    assert!(
        got(&received, r1[0]),
        "main's resolution reaches the reader holding main's image through the view"
    );
    // A draft reader opening its read now gets main's image through the
    // view with M1 and its resolution.
    subscribe(&late, draft_view());
    pump(&peers);
    assert!(
        merge_ids("mark", m1)
            .into_iter()
            .chain(r1.clone())
            .all(|id| got(&late_received, id)),
        "M1 and its resolution ship with main's image read through the view"
    );

    // A second merge on main, then a copy into the draft that leaves the
    // body unauthored: the draft copy's body inherits main's mark M2.
    let m2 = concurrent("again alice", "again bob");
    write(
        &alice,
        on_draft_target(),
        "title",
        Value::String("draft".to_owned()),
    );
    pump(&peers);
    let draft_key = branch_key_for_test(&draft);
    let draft_annotation = annotations(&received)
        .into_iter()
        .rev()
        .find(|merge| merge.key == draft_key);
    assert_eq!(
        draft_annotation.map(|merge| merge.origin),
        Some(CellOrigin::Pending(main_key.clone(), m2)),
        "the reader holds the draft copy, whose body inherits main's M2"
    );
    assert!(
        merge_ids("mark", m2).iter().all(|id| got(&received, *id)),
        "M2 ships with the head image, read through the head"
    );
    // M2's resolution reaches the reader's live read of the head.
    resolve_main(m2);
    let r2 = merge_ids("resolution", m2);
    assert!(
        got(&exact_received, r2[0]),
        "main's later resolution reaches a reader of the draft's own rows"
    );
    assert!(
        got(&received, r2[0]),
        "main's later resolution reaches the reader through the head copy it holds"
    );

    // A draft reader opening its read after the copy and the resolution
    // never held main's image: M2 and its resolution ship with the head.
    subscribe(&later, draft_view());
    pump(&peers);
    for log in [&later_received, &exact_received] {
        assert!(
            merge_ids("mark", m2)
                .into_iter()
                .chain(r2.clone())
                .all(|id| got(log, id)),
            "M2 and its resolution ship with the head copy"
        );
    }

    // Asked for M2's inputs: the mark and its resolution, never main's
    // versions (the base's history stays under main's read policy).
    received.borrow_mut().clear();
    assert!(
        reader
            .fetch_merge_inputs("docs", doc(), &main_key, "body", m2)
            .unwrap()
    );
    pump(&peers);
    assert!(got(&received, r2[0]), "the fetch answers M2's resolution");
    let main_versions: Vec<SyncMessage> = received
        .borrow()
        .iter()
        .filter(|message| {
            matches!(message, SyncMessage::Rows { images, .. }
                if images.iter().any(|image| image.table == docs && image.key == main_key))
        })
        .cloned()
        .collect();
    assert!(
        main_versions.is_empty(),
        "no version of main's row reaches the draft reader: {main_versions:?}"
    );

    // The outsider may read neither: nothing of either mark reaches it.
    for at in [m1, m2] {
        for role in ["mark", "resolution"] {
            for id in merge_ids(role, at) {
                assert!(!got(&outsider_received, id), "{role} at {at}");
            }
        }
    }

    // The draft copy is hidden (the reader's own write): M2's rows go
    // with it.
    received.borrow_mut().clear();
    later_received.borrow_mut().clear();
    exact_received.borrow_mut().clear();
    write(
        &reader,
        on_draft_target(),
        "title",
        Value::String("hidden".to_owned()),
    );
    pump(&peers);
    let evicted = |log: &Log, id: [u8; 16]| {
        log.borrow().iter().any(|message| {
            matches!(message, SyncMessage::AccessLost { table, id: lost, .. }
                if *table == merges_stored && *lost == id)
        })
    };
    assert!(
        merge_ids("mark", m2)
            .into_iter()
            .chain(r2.clone())
            .all(|id| evicted(&received, id)),
        "M2's mark and resolution are evicted with the head"
    );
    // The later readers held only the head copy (the exact reader never
    // held main's image, even through a view): M2's rows go with it.
    for log in [&later_received, &exact_received] {
        assert!(
            merge_ids("mark", m2)
                .into_iter()
                .chain(r2.clone())
                .all(|id| evicted(log, id)),
            "M2's mark and resolution are evicted with the head the reader held"
        );
    }
}

/// What [`frozen_draft_reader`] saw: what the frozen view itself shipped
/// (after the reader's live read of main ended), and what the frozen view
/// reads on the authority for that reader.
#[derive(Debug)]
struct FrozenReader {
    /// Rows the frozen view returns for the reader.
    rows: usize,
    m1_mark: bool,
    m2_merges: bool,
    m1_resolution: bool,
}

/// The frozen draft reader scenario: the reader is in main's team until
/// the capture (a replica must have synced past a cut to read at it), its
/// live read of main ends, and then, unless `keeps_access`, the doc moves
/// to another team. It then reads the doc through the draft view over
/// main as of the capture, while main merges again (M2, resolved) and M1
/// is resolved.
fn frozen_draft_reader(keeps_access: bool) -> FrozenReader {
    use jazz::protocol::BranchViewBase;
    let core = branched_core();
    let on_main = ReadOpts::default().branch_view(branch_of(0x10), None);
    let (alice, _) = join_branched(&core, 0x51, 0x10, Some(on_main.clone()));
    let (bob, _) = join_branched(&core, 0x52, 0x10, Some(on_main.clone()));
    let mut claims = branch_claims(0x20);
    claims.insert(
        jazz::query::provider_claim_key("team"),
        Value::String("red".to_owned()),
    );
    let (frozen, received) = join_with_claims(&core, 0x53, claims, None);
    let query = frozen
        .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(doc().0))))
        .unwrap();
    let live = block_on(frozen.subscribe(
        &query,
        ReadOpts {
            tier: ReadTier::Remote,
            ..on_main
        },
    ))
    .unwrap();
    let peers = [&alice, &bob, &frozen];
    pump_branched(&core, &peers);
    let m1 = concurrent_on_main(&core, (&alice, &bob), &peers, ("from alice", "from bob"));
    let snapshot = block_on(core.capture_snapshot()).unwrap();
    pump_branched(&core, &peers);
    drop(live);
    pump_branched(&core, &peers);
    if !keeps_access {
        update_doc(
            &alice,
            jazz::db::WriteTarget::BranchView {
                head: branch_of(0x10),
                base: None,
            },
            "team",
            Value::String("blue".to_owned()),
        );
        pump_branched(&core, &peers);
    }
    // The draft over main as of the capture.
    let frozen_view = ReadOpts::default().branch_view(
        branch_of(0x20),
        Some(BranchViewBase::Snapshot {
            branch: branch_of(0x10),
            snapshot,
        }),
    );
    let from = received.borrow().len();
    let _frozen_read = block_on(frozen.subscribe(
        &query,
        ReadOpts {
            tier: ReadTier::Remote,
            ..frozen_view.clone()
        },
    ))
    .unwrap();
    pump_branched(&core, &peers);
    let merges = stored_table(&core, MERGE_RESOLUTIONS);
    let got = |ids: Vec<[u8; 16]>| {
        let log: Log = Rc::new(RefCell::new(received.borrow()[from..].to_vec()));
        let shipped = shipped(&log, &merges);
        !ids.is_empty() && ids.iter().any(|id| shipped.iter().any(|(i, _)| i == id))
    };
    let m1_mark = got(main_merge_ids(&core, "mark", m1));
    // Main merges again after the cut, and M2 is resolved.
    let m2 = concurrent_on_main(&core, (&alice, &bob), &peers, ("again alice", "again bob"));
    resolve_on_main(&core, m2);
    pump_branched(&core, &peers);
    let m2_merges =
        got(main_merge_ids(&core, "mark", m2)) || got(main_merge_ids(&core, "resolution", m2));
    resolve_on_main(&core, m1);
    pump_branched(&core, &peers);
    let r1 = main_merge_ids(&core, "resolution", m1);
    assert_eq!(r1.len(), 1);
    let rows = block_on(
        core.all_for_identity(
            &core
                .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(doc().0))))
                .unwrap(),
            frozen_view,
            author(0x53),
        ),
    )
    .unwrap()
    .len();
    FrozenReader {
        rows,
        m1_mark,
        m2_merges,
        m1_resolution: got(r1),
    }
}

/// E2EE R19 through the head, over a frozen base (SPEC 11, §5.7 "Inherited
/// cells"): a reader who keeps access reads the doc through the draft view
/// over main as of a capture, and the frozen view itself ships main's mark
/// at the cut and, later, its resolution.
///
/// ```text
///   alice, bob (main) ── concurrent bodies ──► M1        capture
///   reader (draft over main as of the capture) ── the doc, with M1
///   M1 resolved ────────────────────────────────────────────── to it
/// ```
#[test]
fn a_frozen_draft_reader_reads_main_s_merge_at_its_cut() {
    let seen = frozen_draft_reader(true);
    assert_eq!(seen.rows, 1, "the frozen view reads the doc");
    assert!(
        seen.m1_mark,
        "the frozen view ships M1, main's mark as of the cut"
    );
    assert!(
        seen.m1_resolution,
        "M1's later resolution reaches the frozen reader"
    );
}

/// [`a_frozen_draft_reader_reads_main_s_merge_at_its_cut`] for a reader who
/// may no longer read the doc on main: the doc's version at the cut is
/// then history, and the default history rule needs current access (SPEC
/// 7.6), so the frozen view reads no doc and ships none of its merges, M1's
/// mark and later resolution included, nor M2's.
///
/// ```text
///   alice, bob (main) ── concurrent bodies ──► M1        capture
///   alice ── the doc to team blue: the reader may not read it on main
///   reader (draft over main as of the capture) ── nothing
///   alice, bob ── after the cut ──► M2, resolved; M1 resolved ── never to it
/// ```
#[test]
fn a_frozen_draft_reader_who_lost_the_doc_reads_none_of_its_merges() {
    let seen = frozen_draft_reader(false);
    assert_eq!(seen.rows, 0, "the frozen view reads no doc");
    assert!(!seen.m1_mark, "M1's mark never reaches the frozen reader");
    assert!(!seen.m2_merges, "M2's merges never reach the frozen reader");
    assert!(
        !seen.m1_resolution,
        "M1's resolution never reaches the frozen reader"
    );
}

// ---- reading through the head: what is never admitted ----

/// The draft view over main, for a peer of the draft.
fn draft_over_main() -> ReadOpts {
    ReadOpts::default().branch_view(
        branch_of(0x20),
        Some(jazz::protocol::BranchViewBase::Current(branch_of(0x10))),
    )
}

/// Whether `log` carried any of the authority's merge rows of the mark at
/// `at` on main (the mark or its resolution).
fn got_main_merge(core: &Db, log: &Log, at: u64) -> bool {
    let merges = stored_table(core, MERGE_RESOLUTIONS);
    let shipped = shipped(log, &merges);
    ["mark", "resolution"].into_iter().any(|role| {
        main_merge_ids(core, role, at)
            .into_iter()
            .any(|id| shipped.iter().any(|(i, _)| *i == id))
    })
}

/// R19 through the head admits a base merge only for a cell whose origin
/// it is. The draft copy writes its own body, so its body no longer
/// inherits main's cell; main then merges again. A draft-only reader of
/// the copy, live through the draft view over main, gets neither the new
/// mark nor its resolution: not through the copy (its cell's origin is
/// its own), nor as main's row read through the view (the copy masks it).
#[test]
fn a_draft_copy_with_its_own_body_admits_no_later_main_merge() {
    let core = branched_core();
    let on_main = ReadOpts::default().branch_view(branch_of(0x10), None);
    let (alice, _) = join_branched(&core, 0x51, 0x10, Some(on_main.clone()));
    let (bob, _) = join_branched(&core, 0x52, 0x10, Some(on_main));
    let (reader, received) = join_branched(&core, 0x53, 0x20, Some(draft_over_main()));
    let peers = [&alice, &bob, &reader];
    pump_branched(&core, &peers);
    let on_draft = jazz::db::WriteTarget::BranchView {
        head: branch_of(0x20),
        base: Some(jazz::protocol::BranchViewBase::Current(branch_of(0x10))),
    };
    update_doc(
        &alice,
        on_draft,
        "body",
        Value::Bytes(seal("the draft's own")),
    );
    pump_branched(&core, &peers);
    let at = concurrent_on_main(&core, (&alice, &bob), &peers, ("from alice", "from bob"));
    resolve_on_main(&core, at);
    pump_branched(&core, &peers);
    assert!(
        !got_main_merge(&core, &received, at),
        "main's merge after the copy wrote its own body reaches the draft reader"
    );
}

/// R19 through the head admits a base row read through a view only when
/// that view's result holds it. The reader reads the draft over main as
/// of a capture (it could read main then; the doc moves to another team
/// after), and live through the draft view over main with a filter the
/// doc fails. Main merges again after the cut: its frozen view shows the
/// row as of the cut, and its live view leaves the row out, so the new
/// merge reaches it through neither.
#[test]
fn a_draft_view_that_leaves_the_row_out_admits_none_of_its_merges() {
    use jazz::protocol::BranchViewBase;
    let core = branched_core();
    let on_main = ReadOpts::default().branch_view(branch_of(0x10), None);
    let (alice, _) = join_branched(&core, 0x51, 0x10, Some(on_main.clone()));
    let (bob, _) = join_branched(&core, 0x52, 0x10, Some(on_main.clone()));
    let mut claims = branch_claims(0x20);
    claims.insert(
        jazz::query::provider_claim_key("team"),
        Value::String("red".to_owned()),
    );
    let (reader, received) = join_with_claims(&core, 0x53, claims, Some(on_main));
    let peers = [&alice, &bob, &reader];
    pump_branched(&core, &peers);
    let snapshot = block_on(core.capture_snapshot()).unwrap();
    pump_branched(&core, &peers);
    update_doc(
        &alice,
        jazz::db::WriteTarget::BranchView {
            head: branch_of(0x10),
            base: None,
        },
        "team",
        Value::String("blue".to_owned()),
    );
    pump_branched(&core, &peers);
    let frozen = ReadOpts {
        tier: ReadTier::Remote,
        ..ReadOpts::default().branch_view(
            branch_of(0x20),
            Some(BranchViewBase::Snapshot {
                branch: branch_of(0x10),
                snapshot,
            }),
        )
    };
    let all = reader.prepare_query(&Query::from("docs")).unwrap();
    let _frozen_read = block_on(reader.subscribe(&all, frozen)).unwrap();
    let filtered = reader
        .prepare_query(&Query::from("docs").filter(eq(col("title"), lit("not this one"))))
        .unwrap();
    let _filtered_read = block_on(reader.subscribe(
        &filtered,
        ReadOpts {
            tier: ReadTier::Remote,
            ..draft_over_main()
        },
    ))
    .unwrap();
    pump_branched(&core, &peers);
    let at = concurrent_on_main(&core, (&alice, &bob), &peers, ("from alice", "from bob"));
    resolve_on_main(&core, at);
    pump_branched(&core, &peers);
    assert!(
        !got_main_merge(&core, &received, at),
        "main's merge reaches a reader whose live view leaves the row out"
    );
}

/// R19 through the head admits a base merge through a copy only when the
/// reader may read the copy. The draft reader reads its draft copy, which
/// wrote its own body. Main then merges, and alice copies the doc into a
/// third branch the reader may not read: that copy's body inherits main's
/// mark. Main's resolution does not reach the reader through it.
#[test]
fn a_copy_the_reader_may_not_read_admits_none_of_its_merges() {
    let core = branched_core();
    let on_main = ReadOpts::default().branch_view(branch_of(0x10), None);
    let (alice, _) = join_branched(&core, 0x51, 0x10, Some(on_main.clone()));
    let (bob, _) = join_branched(&core, 0x52, 0x10, Some(on_main));
    let (reader, received) = join_branched(&core, 0x53, 0x20, Some(draft_over_main()));
    let peers = [&alice, &bob, &reader];
    pump_branched(&core, &peers);
    let over_main = |head: u8| jazz::db::WriteTarget::BranchView {
        head: branch_of(head),
        base: Some(jazz::protocol::BranchViewBase::Current(branch_of(0x10))),
    };
    update_doc(
        &alice,
        over_main(0x20),
        "body",
        Value::Bytes(seal("the draft's own")),
    );
    pump_branched(&core, &peers);
    let at = concurrent_on_main(&core, (&alice, &bob), &peers, ("from alice", "from bob"));
    update_doc(
        &alice,
        over_main(0x30),
        "title",
        Value::String("elsewhere".to_owned()),
    );
    pump_branched(&core, &peers);
    let elsewhere = jazz::db::branch_key_for_test(&branch_of(0x30));
    let copy = block_on(core.all(
        &core.prepare_query(&Query::from("docs")).unwrap(),
        ReadOpts::default().branch_view(branch_of(0x30), None),
    ))
    .unwrap();
    assert_eq!(copy.len(), 1, "the third branch holds a copy");
    assert!(
        matches!(
            block_on(core.cell_origin_for_test(
                "docs",
                doc(),
                &elsewhere,
                "body",
                copy[0].seq().seq
            ))
            .unwrap(),
            CellOrigin::Pending(..)
        ),
        "its body inherits main's mark"
    );
    resolve_on_main(&core, at);
    pump_branched(&core, &peers);
    assert!(
        !got_main_merge(&core, &received, at),
        "main's merge reaches a reader through a copy it may not read"
    );
}

/// A live branch view whose result waits for large-value chunks (as a
/// relay's can while they arrive) may hold rows it no longer would, so
/// nothing is admitted through it meanwhile (R19 through the head fails
/// closed). What it refused then is checked again once it has run: main's
/// resolution, landing while the draft reader's view waits, reaches it as
/// soon as the view stops waiting, with no further change to the row.
#[test]
fn a_resolution_refused_while_a_view_waits_ships_once_it_runs() {
    let core = branched_core();
    let on_main = ReadOpts::default().branch_view(branch_of(0x10), None);
    let (alice, _) = join_branched(&core, 0x51, 0x10, Some(on_main.clone()));
    let (bob, _) = join_branched(&core, 0x52, 0x10, Some(on_main));
    let (reader, received) = join_branched(&core, 0x53, 0x20, Some(draft_over_main()));
    let peers = [&alice, &bob, &reader];
    pump_branched(&core, &peers);
    let at = concurrent_on_main(&core, (&alice, &bob), &peers, ("from alice", "from bob"));
    core.views_awaiting_chunks_for_test(true);
    resolve_on_main(&core, at);
    pump_branched(&core, &peers);
    let merges = stored_table(&core, MERGE_RESOLUTIONS);
    let got = |id: [u8; 16]| shipped(&received, &merges).iter().any(|(i, _)| *i == id);
    let resolution = main_merge_ids(&core, "resolution", at);
    assert_eq!(resolution.len(), 1);
    assert!(!got(resolution[0]), "nothing ships through a waiting view");
    core.views_awaiting_chunks_for_test(false);
    pump_branched(&core, &peers);
    assert!(
        got(resolution[0]),
        "the resolution ships once the view runs"
    );
}

/// SPEC 8 §8.13 with SPEC 11: a relay that lost a row's annotation asks its
/// upstream for the row whole (`ResendWhole`). For a relayed draft-only
/// reader that reads main's doc through the draft view (not copied into
/// the draft), the upstream must answer as that view reads it, never as a
/// direct read of main, which the reader may not make: the row stays, with
/// its annotation, and is never evicted.
///
/// ```text
///   alice, bob (main) ── concurrent bodies ──► M (doc not copied)
///   relay (as the reader, draft view over main) ── main's image with M
///   relay loses its annotations ── ResendWhole(main's row) ──► authority
///   reader (through the relay, draft view) ── keeps the doc, annotated M
/// ```
#[test]
fn a_relay_re_asking_a_row_its_reader_sees_through_a_view_keeps_it() {
    let core = branched_core();
    let on_main = ReadOpts::default().branch_view(branch_of(0x10), None);
    let (alice, _) = join_branched(&core, 0x51, 0x10, Some(on_main.clone()));
    let (bob, _) = join_branched(&core, 0x52, 0x10, Some(on_main));
    let (relay, _) = join_branched(&core, 0x60, 0x20, Some(draft_over_main()));
    let peers = [&alice, &bob, &relay];
    pump_branched(&core, &peers);
    let at = concurrent_on_main(&core, (&alice, &bob), &peers, ("from alice", "from bob"));
    let main_key = jazz::db::branch_key_for_test(&branch_of(0x10));
    assert_eq!(
        relay
            .received_origin_for_test("docs", doc(), &main_key, "body", at)
            .unwrap(),
        Some(CellOrigin::Pending(main_key.clone(), at)),
        "the relay holds main's doc through the view, annotated"
    );
    // The relay loses its annotations; the reader joins through it.
    relay.forget_origins_for_test();
    let (reader, received) = join_as(
        &relay,
        0x61,
        author(0x60),
        branch_claims(0x20),
        Some(draft_over_main()),
    );
    for _ in 0..6 {
        pump_branched(&core, &[&alice, &bob, &relay, &reader]);
    }
    let (docs, _) = stored_docs(&core);
    let evicted = received.borrow().iter().any(|message| {
        matches!(message, SyncMessage::AccessLost { table, id, key, .. }
            if *table == docs && *id == *doc().0.as_bytes() && *key == main_key)
    });
    assert!(
        !evicted,
        "the reader lost the doc it reads through the view"
    );
    let held = block_on(
        reader.all(
            &reader
                .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(doc().0))))
                .unwrap(),
            ReadOpts {
                tier: ReadTier::LocalOnly,
                ..draft_over_main()
            },
        ),
    )
    .unwrap();
    assert_eq!(held.len(), 1, "the reader reads the doc through the view");
    assert_eq!(
        reader
            .received_origin_for_test("docs", doc(), &main_key, "body", at)
            .unwrap(),
        Some(CellOrigin::Pending(main_key.clone(), at)),
        "annotated again once the relay's upstream answered"
    );
    // It holds main's mark, so the cell reads derived or `merge-pending`,
    // never as sent; and main's resolution reaches it through the relay,
    // so it reads the merged value.
    let merges = stored_table(&core, MERGE_RESOLUTIONS);
    let got = |id: [u8; 16]| shipped(&received, &merges).iter().any(|(i, _)| *i == id);
    assert!(
        main_merge_ids(&core, "mark", at).into_iter().all(got),
        "the reader holds main's mark"
    );
    resolve_on_main(&core, at);
    for _ in 0..6 {
        pump_branched(&core, &[&alice, &bob, &relay, &reader]);
    }
    let resolution = main_merge_ids(&core, "resolution", at);
    assert_eq!(resolution.len(), 1);
    assert!(
        got(resolution[0]),
        "main's resolution reaches the reader through the relay"
    );
}
