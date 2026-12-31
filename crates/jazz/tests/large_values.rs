//! Chunked large values: a `string`, `json` or `bytes` value above
//! the inline threshold is stored as a descriptor over a content-defined
//! chunk tree, and still reads as its logical value (`INV-CONTENT-1`).
//! Queries compare it by cell, never by content (SPEC 19.5).

use crate::common;
use jazz_types::legacy_test_future::ResultFutureExt;

use std::collections::BTreeMap;
use std::path::PathBuf;

use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, InsertOptions, Journal, JsonSetEdit, LargeValueUpdate,
    LargeValueUpdatePage, LargeValueUpdateSplice, ReadOpts, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{OrderDirection, Part, Query, col, contains, eq, gt, in_list, lit, lt, ne};
use jazz::records::Value;
use jazz::tools::{ColumnType, OpenTransactionId, SchemaBuilder, TableSchemaBuilder};

use common::{allow_all_policies, compile_schema};

/// Above the 64 KiB inline threshold, and several leaves long.
const LARGE: usize = 300 * 1024;

fn config(indexed: bool) -> DbConfig {
    let mut docs = TableSchemaBuilder::new("docs")
        .column("body", ColumnType::Text)
        .column("blob", ColumnType::Bytea)
        .nullable_column("tag", ColumnType::Text)
        .policies(allow_all_policies());
    if indexed {
        docs = docs.index_only(["body"]);
    }
    let notes = TableSchemaBuilder::new("notes")
        .column("doc", ColumnType::Json { schema: None })
        .policies(allow_all_policies());
    DbConfig::new(
        compile_schema(&SchemaBuilder::new().table(docs).table(notes).build()),
        DbIdentity {
            node: NodeUuid::from_bytes([3; 16]),
            author: AuthorSubject::SYSTEM,
        },
    )
}

fn db() -> Db {
    block_on(Db::open(config(false))).unwrap()
}

fn row(n: u8) -> RowUuid {
    RowUuid::from_bytes([n; 16])
}

/// Deterministic text without repeats, so the chunker cuts it into many
/// content-defined leaves.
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

fn insert(db: &Db, n: u8, body: &str, blob: &[u8]) {
    block_on(db.insert(
        "docs",
        BTreeMap::from([
            ("body".to_owned(), Value::String(body.to_owned())),
            ("blob".to_owned(), Value::Bytes(blob.to_vec())),
        ]),
        InsertOptions {
            row_id: Some(row(n)),
            ..Default::default()
        },
    ))
    .unwrap();
}

/// A row with `body` and a nullable `tag` (`None` leaves it null).
fn insert_tagged(db: &Db, n: u8, body: &str, tag: Option<&str>) {
    let tag = Value::Nullable(tag.map(|tag| Box::new(Value::String(tag.to_owned()))));
    block_on(db.insert(
        "docs",
        BTreeMap::from([
            ("body".to_owned(), Value::String(body.to_owned())),
            ("blob".to_owned(), Value::Bytes(Vec::new())),
            ("tag".to_owned(), tag),
        ]),
        InsertOptions {
            row_id: Some(row(n)),
            ..Default::default()
        },
    ))
    .unwrap();
}

fn cell(row: &jazz::db::CurrentRow, name: &str) -> Value {
    row.cells()
        .find(|(n, _)| *n == name)
        .and_then(|(_, value)| value.cloned())
        .unwrap()
}

fn ids(db: &Db, query: Query) -> Vec<RowUuid> {
    let prepared = db.prepare_query(&query).unwrap();
    block_on(db.all(&prepared, ReadOpts::default()))
        .unwrap()
        .iter()
        .map(|row| row.row_uuid())
        .collect()
}

#[test]
fn large_values_are_chunked_and_read_back_whole() {
    let db = db();
    let body = text(1, LARGE);
    let blob: Vec<u8> = text(2, LARGE)
        .into_bytes()
        .into_iter()
        .map(|b| b ^ 0x80)
        .collect();
    insert(&db, 1, &body, &blob);
    insert(&db, 2, "small", b"\x00\xff");

    let (nodes, roots) = db.large_value_nodes_for_test().unwrap();
    assert!(nodes > 4, "both values span several nodes: {nodes}");
    assert_eq!(roots, 2, "one chunked root per large cell");

    let prepared = db
        .prepare_query(&Query::from("docs").order_by("id", OrderDirection::Asc))
        .unwrap();
    let rows = block_on(db.all(&prepared, ReadOpts::default())).unwrap();
    assert_eq!(cell(&rows[0], "body"), Value::String(body));
    assert_eq!(cell(&rows[0], "blob"), Value::Bytes(blob));
    assert_eq!(cell(&rows[1], "body"), Value::String("small".to_owned()));
    assert_eq!(cell(&rows[1], "blob"), Value::Bytes(b"\x00\xff".to_vec()));
}

/// A chunked value equals no inline literal, a literal over the threshold
/// is refused, and a chunked cell equals itself.
#[test]
fn equality_compares_chunked_values_by_cell() {
    let db = db();
    let body = text(3, LARGE);
    insert(&db, 1, &body, b"");
    insert(&db, 2, &text(4, LARGE), b"");
    insert(&db, 3, "short", b"");
    let short = || lit(Value::String("short".into()));
    assert_eq!(
        ids(&db, Query::from("docs").filter(eq(col("body"), short()))),
        [row(3)]
    );
    assert_eq!(
        ids(&db, Query::from("docs").filter(ne(col("body"), short()))),
        [row(1), row(2)]
    );
    assert_eq!(
        ids(
            &db,
            Query::from("docs").filter(in_list(
                col("body"),
                [short(), lit(Value::String("x".into()))]
            ))
        ),
        [row(3)]
    );
    assert_eq!(
        ids(
            &db,
            Query::from("docs").filter(eq(col("body"), col("body")))
        ),
        [row(1), row(2), row(3)]
    );
    for query in [
        Query::from("docs").filter(eq(col("body"), lit(Value::String(body.clone())))),
        Query::from("docs").filter(ne(col("body"), lit(Value::String(body.clone())))),
        Query::from("docs").filter(in_list(col("body"), [lit(Value::String(body.clone()))])),
    ] {
        let error = db
            .prepare_query(&query)
            .and_then(|prepared| block_on(db.all(&prepared, ReadOpts::default())).map(|_| ()));
        let error = error.expect_err("a literal over the inline threshold");
        assert!(
            error
                .message
                .contains("over 65536 bytes is not supported yet"),
            "{error:?}"
        );
    }
}

/// Null is a value under `eq` and `ne` on a large-capable column, and
/// equal to no chunked cell.
#[test]
fn null_compares_as_a_value_against_chunked_cells() {
    let db = db();
    insert_tagged(&db, 1, "a", Some(&text(11, LARGE)));
    insert_tagged(&db, 2, "b", None);
    insert_tagged(&db, 3, "c", Some("short"));
    let null = || lit(Value::Nullable(None));
    assert_eq!(
        ids(&db, Query::from("docs").filter(eq(col("tag"), null()))),
        [row(2)]
    );
    assert_eq!(
        ids(&db, Query::from("docs").filter(ne(col("tag"), null()))),
        [row(1), row(3)]
    );
}

/// Two columns holding the same value written whole share one cell, so
/// they compare equal; the same value reached through an append is
/// another cell and compares unequal (SPEC 19.5).
#[test]
fn two_columns_with_equal_content_compare_by_cell() {
    let db = db();
    let value = text(12, LARGE);
    insert_tagged(&db, 1, &value, Some(&value));
    let (head, tail) = value.split_at(LARGE - 5);
    insert_tagged(&db, 2, head, Some(&value));
    block_on(db.append_value("docs", row(2), "body", tail.as_bytes().to_vec())).unwrap();
    insert_tagged(&db, 3, "short", Some("short"));
    insert_tagged(&db, 4, &value, Some("short"));
    assert_eq!(
        ids(&db, Query::from("docs").filter(eq(col("body"), col("tag")))),
        [row(1), row(3)]
    );
    assert_eq!(
        ids(&db, Query::from("docs").filter(ne(col("tag"), col("body")))),
        [row(2), row(4)]
    );
}

/// A range between a large-capable column and any other column matches
/// inline cells only, from either side.
#[test]
fn ranges_against_other_columns_skip_chunked_cells() {
    let db = db();
    insert(&db, 1, &text(13, LARGE), b"");
    insert(&db, 2, "short", b"");
    assert_eq!(
        ids(&db, Query::from("docs").filter(lt(col("body"), col("id")))),
        [row(2)]
    );
    assert_eq!(
        ids(&db, Query::from("docs").filter(gt(col("id"), col("body")))),
        [row(2)]
    );
}

/// Grouping by a large-capable column groups chunked values by cell
/// (SPEC 19.5): copies written whole share their tree and so their cell,
/// while the same value reached through an appended edit is another cell.
#[test]
fn grouping_by_a_chunked_column_groups_by_cell() {
    let db = db();
    let body = text(9, LARGE);
    insert(&db, 1, &body, b"");
    insert(&db, 2, &body, b"");
    let (head, tail) = body.split_at(LARGE - 5);
    insert(&db, 3, head, b"");
    block_on(db.append_value("docs", row(3), "body", tail.as_bytes().to_vec())).unwrap();
    insert(&db, 4, "short", b"");
    insert(&db, 5, "short", b"");
    let groups = ids(&db, Query::from("docs").count().group_by("body"));
    assert_eq!(groups.len(), 3, "{groups:?}");
    assert_eq!(
        groups,
        ids(&db, Query::from("docs").count().group_by("body"))
    );
}

fn ordered(db: &Db, direction: OrderDirection) -> Vec<RowUuid> {
    ids(db, Query::from("docs").order_by("body", direction))
}

/// Chunked values sort before every inline value ascending (after them
/// descending) and take part in no range, with or without an index.
#[test]
fn chunked_values_sort_first_and_never_match_ranges() {
    for indexed in [false, true] {
        let db = block_on(Db::open(config(indexed))).unwrap();
        let values = [
            "zzz".to_owned(),
            text(5, LARGE),
            "b".repeat(1000),
            text(6, LARGE),
            "a".to_owned(),
        ];
        for (n, value) in values.iter().enumerate() {
            insert(&db, n as u8 + 1, value, b"");
        }
        let ascending = ordered(&db, OrderDirection::Asc);
        let mut chunked = ascending[..2].to_vec();
        chunked.sort();
        assert_eq!(chunked, [row(2), row(4)], "indexed: {indexed}");
        assert_eq!(
            ascending[2..],
            [row(5), row(3), row(1)],
            "indexed: {indexed}"
        );
        let mut descending = ordered(&db, OrderDirection::Desc);
        descending.reverse();
        assert_eq!(descending, ascending, "indexed: {indexed}");
        let first_two = ids(
            &db,
            Query::from("docs")
                .order_by("body", OrderDirection::Asc)
                .limit(2),
        );
        assert_eq!(first_two, ascending[..2], "indexed: {indexed}");
        let lit = |text: &str| lit(Value::String(text.into()));
        assert_eq!(
            ids(&db, Query::from("docs").filter(gt(col("body"), lit("")))),
            [row(1), row(3), row(5)],
            "indexed: {indexed}"
        );
        assert_eq!(
            ids(
                &db,
                Query::from("docs").filter(lt(col("body"), lit("zzzz")))
            ),
            [row(1), row(3), row(5)],
            "indexed: {indexed}"
        );
    }
}

#[test]
fn contains_never_matches_chunked_values() {
    let db = db();
    let body = text(7, LARGE);
    let blob = text(8, LARGE).into_bytes();
    insert(&db, 1, &body, &blob);
    insert(&db, 2, &body[..20], &blob[..20]);
    let needle = body[..10].to_owned();
    assert_eq!(
        ids(
            &db,
            Query::from("docs").filter(contains(col("body"), lit(Value::String(needle))))
        ),
        [row(2)]
    );
    let needle = blob[..10].to_vec();
    assert_eq!(
        ids(
            &db,
            Query::from("docs").filter(contains(col("blob"), lit(Value::Bytes(needle))))
        ),
        [row(2)]
    );
    // A chunked cell is an INTEGER: its digits are not its content.
    assert!(
        ids(
            &db,
            Query::from("docs").filter(contains(col("body"), lit(Value::String("1".into()))))
        )
        .is_empty()
    );
}

#[test]
fn history_versions_keep_their_own_roots() {
    let db = db();
    insert(&db, 1, &text(9, LARGE), b"");
    block_on(db.update(
        "docs",
        row(1),
        BTreeMap::from([("body".to_owned(), Value::String(text(10, LARGE)))]),
        Default::default(),
    ))
    .unwrap();
    let (_, roots) = db.large_value_nodes_for_test().unwrap();
    assert_eq!(roots, 2, "the superseded version still references its root");
    block_on(db.tick()).unwrap();
    let (_, roots) = db.large_value_nodes_for_test().unwrap();
    assert_eq!(roots, 2, "nothing referenced is reclaimed");
    // Shrinking a large value to an inline one releases only the current
    // cell's reference.
    block_on(db.update(
        "docs",
        row(1),
        BTreeMap::from([("body".to_owned(), Value::String("now small".to_owned()))]),
        Default::default(),
    ))
    .unwrap();
    let (_, roots) = db.large_value_nodes_for_test().unwrap();
    assert_eq!(roots, 2, "both large versions are history now");
    let prepared = db.prepare_query(&Query::from("docs")).unwrap();
    let rows = block_on(db.all(&prepared, ReadOpts::default())).unwrap();
    assert_eq!(
        cell(&rows[0], "body"),
        Value::String("now small".to_owned())
    );
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("jazz-large-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("store.sqlite")
}

/// Every journal mode, including the ones browser VFSes need (no WAL):
/// the large-value reader connection sees exactly the committed chunks.
#[test]
fn a_file_store_reads_chunks_back_after_reopening() {
    for journal in [Journal::Wal, Journal::Rollback, Journal::Memory] {
        let path = scratch(&format!("reopen-{journal:?}"));
        let options = FileOptions {
            journal,
            ..FileOptions::default()
        };
        let values: Vec<String> = (0..4).map(|n| text(20 + n, LARGE)).collect();
        {
            let db = block_on(Db::open_at(config(true), &path, options)).unwrap();
            for (n, value) in values.iter().enumerate() {
                insert(&db, n as u8 + 1, value, b"");
            }
            // Read back within the same session, through the reader.
            for (n, value) in values.iter().enumerate() {
                assert_eq!(body(&db, n as u8 + 1), *value, "{journal:?}");
            }
        }
        let db = block_on(Db::open_at(config(true), &path, options)).unwrap();
        for (n, value) in values.iter().enumerate() {
            assert_eq!(body(&db, n as u8 + 1), *value, "{journal:?}");
        }
        assert_eq!(
            ordered(&db, OrderDirection::Asc).len(),
            values.len(),
            "{journal:?}"
        );
    }
}

/// The file needs nothing but SQLite: a plain connection, with no Jazz
/// collation or functions registered, opens the schema, checks every index
/// included), prepares the statements
/// large-value operators compile to, and fires the refcount triggers.
#[test]
fn a_plain_sqlite_connection_runs_the_schema_queries_and_triggers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vanilla.sqlite");
    let statements = {
        let db = block_on(Db::open_at(config(true), &path, FileOptions::default())).unwrap();
        insert(&db, 1, &text(40, LARGE), &vec![7; LARGE]);
        insert(&db, 2, "short", b"tiny");
        let mut statements = Vec::new();
        for query in [
            Query::from("docs").filter(contains(col("body"), lit(Value::String("x".into())))),
            Query::from("docs").filter(contains(col("blob"), lit(Value::Bytes(vec![1])))),
            Query::from("docs").filter(eq(col("body"), lit(Value::String("x".into())))),
            Query::from("docs").filter(gt(col("body"), lit(Value::String("x".into())))),
            Query::from("docs").order_by("body", OrderDirection::Desc),
        ] {
            let prepared = db.prepare_query(&query).unwrap();
            statements.push(db.explain_query_plan(&prepared, None).unwrap().0);
        }
        block_on(db.close()).unwrap();
        statements
    };
    let plain = rusqlite::Connection::open(&path).unwrap();
    let schema: Vec<String> = plain
        .prepare("SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    for sql in &schema {
        let lower = sql.to_lowercase();
        assert!(
            !lower.contains("collate") && !lower.contains("jz_"),
            "{sql}"
        );
    }
    let check: String = plain
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(check, "ok");
    for sql in &statements {
        plain.prepare(sql).unwrap_or_else(|e| panic!("{e}: {sql}"));
    }
    let durable = |plain: &rusqlite::Connection| -> i64 {
        plain
            .query_row(
                "SELECT COALESCE(SUM(refs), 0) FROM _jazz_lv_root",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    let before = durable(&plain);
    assert!(before > 0);
    plain.execute("DELETE FROM docs", []).unwrap();
    assert!(
        durable(&plain) < before,
        "the delete triggers released the roots"
    );
}

fn body(db: &Db, n: u8) -> String {
    let prepared = db
        .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(Value::Uuid(row(n).0)))))
        .unwrap();
    let rows = block_on(db.all(&prepared, ReadOpts::default())).unwrap();
    match cell(&rows[0], "body") {
        Value::String(text) => text,
        other => panic!("{other:?}"),
    }
}

#[test]
fn range_reads_slice_chunked_and_inline_cells() {
    let db = db();
    let body = text(30, LARGE);
    let blob: Vec<u8> = (0..LARGE).map(|n| (n * 7 % 251) as u8).collect();
    insert(&db, 1, &body, &blob);
    insert(&db, 2, "short", b"tiny");
    for range in [0..10, 70_000..70_100, (LARGE - 5) as u64..LARGE as u64] {
        let (from, to) = (range.start as usize, range.end as usize);
        let got = block_on(db.read_value_range("docs", row(1), "blob", range.clone())).unwrap();
        assert_eq!(got, blob[from..to]);
        let got = block_on(db.read_value_range("docs", row(1), "body", range.clone())).unwrap();
        assert_eq!(got, body.as_bytes()[from..to]);
    }
    assert_eq!(
        block_on(db.read_value_range("docs", row(2), "blob", 1..3)).unwrap(),
        b"in"
    );
    assert!(block_on(db.read_value_range("docs", row(1), "blob", 0..LARGE as u64 + 1)).is_err());

    // UTF-16 ranges count code units: each emoji is two.
    let emoji = format!("{}{}", "\u{1F600}".repeat(40_000), text(31, 1000));
    block_on(db.update(
        "docs",
        row(2),
        BTreeMap::from([("body".to_owned(), Value::String(emoji.clone()))]),
        Default::default(),
    ))
    .unwrap();
    let units: Vec<u16> = emoji.encode_utf16().collect();
    let got = block_on(db.read_text_utf16_range("docs", row(2), "body", 79_990..80_010)).unwrap();
    assert_eq!(got, String::from_utf16(&units[79_990..80_010]).unwrap());
    assert!(
        block_on(db.read_text_utf16_range("docs", row(2), "body", 1..4)).is_err(),
        "a boundary inside a surrogate pair fails"
    );
}

#[test]
fn appends_extend_the_edit_tail_until_consolidation() {
    let db = db();
    let mut expected = text(32, LARGE);
    insert(&db, 1, &expected, b"");
    block_on(db.tick()).unwrap();
    let (nodes, _) = db.large_value_nodes_for_test().unwrap();
    for n in 0..8 {
        let suffix = format!("<{n}>");
        block_on(db.append_value("docs", row(1), "body", suffix.clone().into_bytes())).unwrap();
        expected.push_str(&suffix);
    }
    let (after, _) = db.large_value_nodes_for_test().unwrap();
    assert_eq!(after, nodes, "a tail append writes no chunks");
    assert_eq!(body(&db, 1), expected);
    // Past an epoch's edit bytes the value is consolidated into new nodes.
    for n in 8..(8 + jazz::large_values::epoch::EPOCH_EDIT_BYTES / 4) {
        let suffix = format!("[{n}]");
        block_on(db.append_value("docs", row(1), "body", suffix.clone().into_bytes())).unwrap();
        expected.push_str(&suffix);
    }
    let (after, _) = db.large_value_nodes_for_test().unwrap();
    assert!(
        after > nodes,
        "consolidation wrote new nodes: {nodes} -> {after}"
    );
    assert_eq!(body(&db, 1), expected);
}

#[test]
fn many_versions_with_small_edits_share_one_epoch() {
    let db = db();
    let mut expected = text(33, LARGE);
    insert(&db, 1, &expected, b"");
    let (nodes, _) = db.large_value_nodes_for_test().unwrap();
    // Each append is its own commit, so its own version in history.
    for n in 0..300 {
        let suffix = if n % 2 == 0 { "a" } else { "é" };
        block_on(db.append_value("docs", row(1), "body", suffix.as_bytes().to_vec())).unwrap();
        expected.push_str(suffix);
    }
    let (after, _) = db.large_value_nodes_for_test().unwrap();
    assert_eq!(after, nodes, "no version wrote a node");
    let (epochs, edit_bytes) = db.large_value_epochs_for_test().unwrap();
    assert_eq!(epochs, 1, "every version names a prefix of one epoch");
    // A one-character append costs two or three bytes of edits.
    assert!(edit_bytes <= 300 * 3, "{edit_bytes} edit bytes");
    assert_eq!(body(&db, 1), expected);
    block_on(db.tick()).unwrap();
    assert_eq!(db.large_value_epochs_for_test().unwrap().0, 1);
}

/// SQLite rolling back by itself (a full disk, an I/O error) a transaction
/// that appended to a committed chunked value leaves the committed value
/// readable: the rolled-back append's edits are gone, the committed ones
/// stay. On an in-memory store the chunk cache is the only copy of the
/// value's epoch, so the rollback must not drop the committed epoch the
/// append extended.
///
/// ```text
/// insert 300 KiB ── append ×3 (committed) ── tx { append; SQLite rolls back } ── read
/// ```
#[test]
fn sqlite_rolling_back_an_append_keeps_the_committed_value() {
    let db = db();
    let mut expected = text(36, LARGE);
    insert(&db, 1, &expected, b"");
    for n in 0..3 {
        let more = format!("[{n}]");
        block_on(db.append_value("docs", row(1), "body", more.clone().into_bytes())).unwrap();
        expected.push_str(&more);
    }
    let end = expected.len() as u64;
    let batch = OpenTransactionId::new();
    let failed: Result<(), jazz::db::Error> = block_on(async {
        db.begin_mergeable(batch).await?;
        db.tx_ref(batch)
            .update_with_large_value_mutations(
                "docs",
                row(1),
                BTreeMap::new(),
                vec![LargeValueUpdate::Splice {
                    column: "body".into(),
                    within: LargeValueUpdatePage::TextUtf8 { from: end, to: end },
                    splices: vec![LargeValueUpdateSplice {
                        at: 0,
                        delete: 0,
                        insert: b"[lost]".to_vec(),
                    }],
                }],
                Default::default(),
            )
            .await?;
        jazz::db::block_on(db.rollback_sqlite_transaction_for_test());
        Err(jazz::db::Error::new(
            jazz::db::ErrorCode::Storage,
            "disk I/O error".to_owned(),
        ))
    });
    assert!(failed.is_err());
    assert_eq!(body(&db, 1), expected);
}

#[test]
fn an_inline_value_grown_past_the_threshold_is_chunked() {
    let db = db();
    let start = text(33, 60 * 1024);
    insert(&db, 1, &start, b"");
    assert_eq!(db.large_value_nodes_for_test().unwrap().1, 0);
    let more = text(34, 10 * 1024);
    block_on(db.append_value("docs", row(1), "body", more.clone().into_bytes())).unwrap();
    assert_eq!(db.large_value_nodes_for_test().unwrap().1, 1);
    assert_eq!(body(&db, 1), format!("{start}{more}"));
}

#[test]
fn splices_edit_chunked_values_in_place() {
    let db = db();
    let mut expected = text(35, LARGE).into_bytes();
    insert(&db, 1, std::str::from_utf8(&expected).unwrap(), b"");
    for n in 0..100_u64 {
        let at = (n * 2_903) % (expected.len() as u64 - 10);
        let insert = format!("({n})").into_bytes();
        block_on(db.splice_value(
            "docs",
            row(1),
            "body",
            LargeValueUpdateSplice {
                at,
                delete: 3,
                insert: insert.clone(),
            },
            Default::default(),
        ))
        .unwrap();
        expected.splice(at as usize..at as usize + 3, insert);
    }
    assert_eq!(body(&db, 1).into_bytes(), expected);
    assert!(
        block_on(db.splice_value(
            "docs",
            row(1),
            "body",
            LargeValueUpdateSplice {
                at: 0,
                delete: 1,
                insert: vec![0xFF],
            },
            Default::default(),
        ))
        .is_err(),
        "a splice that breaks UTF-8 is rejected"
    );
    assert_eq!(
        body(&db, 1).into_bytes(),
        expected,
        "and leaves the row unchanged"
    );
}

/// UTF-8 text splices count bytes and refuse an offset inside a code point,
/// in the stored value or in an earlier splice's insert, without rebuilding
/// the whole chunked value.
#[test]
fn partial_updates_refuse_utf8_offsets_off_a_char_boundary() {
    let db = db();
    let original = format!("{}{}", "é\u{1F600}".repeat(30_000), "tail");
    assert!(original.len() > LARGE / 2);
    insert(&db, 1, &original, b"");
    let splice = |within: std::ops::Range<usize>, splices: Vec<LargeValueUpdateSplice>| {
        vec![LargeValueUpdate::Splice {
            column: "body".into(),
            within: LargeValueUpdatePage::text(within),
            splices,
        }]
    };
    let update = |edits| {
        let before = jazz::large_values::full_materializations_for_test();
        let result = block_on(db.update_with_large_value_mutations(
            "docs",
            row(1),
            BTreeMap::new(),
            edits,
            Default::default(),
        ));
        assert_eq!(
            jazz::large_values::full_materializations_for_test(),
            before,
            "a UTF-8 splice reads only the bytes at its ends"
        );
        result
    };
    // "é" is 2 bytes and "😀" 4: one repeat is 6 bytes.
    let middle = 6 * 20_000;
    for (at, delete) in [
        (middle + 1, 0),
        (middle, 1),
        (middle + 2, 2),
        (middle + 3, 0),
    ] {
        let error = update(splice(
            0..original.len(),
            vec![LargeValueUpdateSplice::text(at, delete, "x")],
        ))
        .expect_err("an offset inside a code point is refused");
        assert!(
            error.to_string().contains(jazz::db::NOT_CHAR_BOUNDARY),
            "{at}+{delete}: {error:?}"
        );
    }
    // The second splice lands inside the first one's "ü".
    let error = update(splice(
        middle..middle + 6,
        vec![
            LargeValueUpdateSplice::text(0, 2, "ü"),
            LargeValueUpdateSplice::text(1, 0, "x"),
        ],
    ))
    .expect_err("an offset inside an earlier insert's code point is refused");
    assert!(error.to_string().contains(jazz::db::NOT_CHAR_BOUNDARY));
    assert_eq!(body(&db, 1), original, "refused splices change nothing");

    // On boundaries: "é" → "ü", then the emoji after it → "🚀!".
    update(splice(
        middle..middle + 6,
        vec![
            LargeValueUpdateSplice::text(0, 2, "ü"),
            LargeValueUpdateSplice::text(2, 4, "\u{1F680}!"),
        ],
    ))
    .unwrap();
    let mut expected = original.clone();
    expected.replace_range(middle..middle + 6, "ü\u{1F680}!");
    assert_eq!(body(&db, 1), expected);

    // Later offsets map back through earlier splices that change the
    // length: a shrinking splice (a 90 KB delete across chunks), then one
    // after it; a growing one, then one inside the next "é"; and empty
    // inserts at 0 and at the end.
    let start = 6 * 1_000;
    let cut = 6 * 15_000;
    let whole = |len: usize| 0..len;
    let after_cut = start + 2; // right after "ab"
    let error = update(splice(
        whole(expected.len()),
        vec![
            LargeValueUpdateSplice::text(start, cut, "ab"),
            // Byte 6 after "ab" is byte 4 of a "😀" in the stored value,
            // though byte 6 of the stored value is a boundary.
            LargeValueUpdateSplice::text(start + 6, 0, "x"),
        ],
    ))
    .expect_err("an offset inside a code point after a shrinking splice is refused");
    assert!(error.to_string().contains(jazz::db::NOT_CHAR_BOUNDARY));
    let error = update(splice(
        whole(expected.len()),
        vec![
            LargeValueUpdateSplice::text(start, 0, "grown"),
            // Byte 6 after "grown" is byte 1 of an "é" in the stored value.
            LargeValueUpdateSplice::text(start + 6, 0, "x"),
        ],
    ))
    .expect_err("an offset inside a code point after a growing splice is refused");
    assert!(error.to_string().contains(jazz::db::NOT_CHAR_BOUNDARY));
    let error = update(splice(
        whole(expected.len()),
        vec![LargeValueUpdateSplice::text(start, cut + 3, "")],
    ))
    .expect_err("a delete across chunks ending inside a code point is refused");
    assert!(error.to_string().contains(jazz::db::NOT_CHAR_BOUNDARY));
    assert_eq!(body(&db, 1), expected, "refused splices change nothing");

    let len = expected.len();
    update(splice(
        whole(len),
        vec![
            LargeValueUpdateSplice::text(start, cut, "ab"),
            LargeValueUpdateSplice::text(after_cut, 0, "-"),
            LargeValueUpdateSplice::text(0, 0, "<"),
            LargeValueUpdateSplice::text(len - cut + 2 + 1 + 1, 0, ">"),
        ],
    ))
    .unwrap();
    expected.replace_range(start..start + cut, "ab");
    expected.insert(after_cut, '-');
    expected.insert(0, '<');
    expected.push('>');
    assert_eq!(body(&db, 1), expected);
}

#[test]
fn partial_updates_splice_utf16_pages_and_set_json_members() {
    let db = db();
    let text16 = format!("{}{}", "é\u{1F600}".repeat(30_000), "tail");
    insert(&db, 1, &text16, b"");
    let units: Vec<u16> = text16.encode_utf16().collect();
    block_on(db.update_with_large_value_mutations(
        "docs",
        row(1),
        BTreeMap::new(),
        vec![LargeValueUpdate::Splice {
            column: "body".into(),
            within: LargeValueUpdatePage::TextUtf16 { from: 30, to: 60 },
            splices: vec![
                LargeValueUpdateSplice {
                    at: 0,
                    delete: 3,
                    insert: b"AB".to_vec(),
                },
                LargeValueUpdateSplice {
                    at: 2,
                    delete: 1,
                    insert: "\u{1F680}".as_bytes().to_vec(),
                },
            ],
        }],
        Default::default(),
    ))
    .unwrap();
    let mut edited: Vec<u16> = units[..30].to_vec();
    edited.extend("AB".encode_utf16());
    edited.extend("\u{1F680}".encode_utf16());
    // "AB" replaced units 30..33; the second splice then replaced the
    // unit after "AB", which was unit 33 of the original.
    edited.extend(&units[34..]);
    assert_eq!(body(&db, 1), String::from_utf16(&edited).unwrap());

    let items: Vec<serde_json::Value> = (0..4000)
        .map(|n| serde_json::json!({ "n": n, "label": text(n, 20) }))
        .collect();
    let doc = serde_json::json!({ "items": items, "title": "draft" }).to_string();
    assert!(doc.len() > 64 * 1024);
    block_on(db.insert(
        "notes",
        BTreeMap::from([("doc".to_owned(), Value::String(doc))]),
        InsertOptions {
            row_id: Some(row(9)),
            ..Default::default()
        },
    ))
    .unwrap();
    block_on(db.update_with_large_value_mutations(
        "notes",
        row(9),
        BTreeMap::new(),
        vec![LargeValueUpdate::JsonSet {
            column: "doc".into(),
            edits: vec![
                JsonSetEdit {
                    at: "/title".into(),
                    value: serde_json::json!("final"),
                },
                JsonSetEdit {
                    at: "/items/2/n".into(),
                    value: serde_json::json!(-2),
                },
            ],
        }],
        Default::default(),
    ))
    .unwrap();
    let read =
        |pointer: &str| block_on(db.read_json_pointer("notes", row(9), "doc", pointer)).unwrap();
    assert_eq!(read("/title"), Some(serde_json::json!("final")));
    assert_eq!(read("/items/2/n"), Some(serde_json::json!(-2)));
    assert_eq!(read("/items/3999/n"), Some(serde_json::json!(3999)));
    assert_eq!(read("/missing"), None);
    assert!(
        block_on(db.update_with_large_value_mutations(
            "notes",
            row(9),
            BTreeMap::new(),
            vec![LargeValueUpdate::JsonSet {
                column: "doc".into(),
                edits: vec![JsonSetEdit {
                    at: "/nope/deeper".into(),
                    value: serde_json::json!(1),
                }],
            }],
            Default::default(),
        ))
        .is_err(),
        "missing parents are never created"
    );
}

/// A query that selects an array item by JSON pointer reads the document
/// 16 KiB at a time, and returns the whole of a number that such a step cuts.
///
/// ```
/// ["xxx…",1│23456,"xxx…"]   /1 ──► 123456   (not 1)
///          └── the first 16 KiB end here
/// ```
#[test]
fn a_json_pointer_select_returns_a_number_whole_across_reads() {
    let db = db();
    let step = jazz::large_values::LEAF_MIN_BYTES;
    // An integer too large for a float until its exponent is read.
    let long = format!("1{}e-390", "0".repeat(400));
    // Each number, and how many of its bytes the first step holds.
    for (n, (number, held)) in [
        ("123456", 1),
        ("-12", 2),
        ("1.5", 1),
        ("2e5", 1),
        (long.as_str(), 390),
    ]
    .into_iter()
    .enumerate()
    {
        let before = format!("[\"{}\",", "x".repeat(step - held - 4));
        assert_eq!(before.len() + held, step);
        let doc = format!("{before}{number},\"{}\"]", "x".repeat(LARGE));
        let whole: serde_json::Value = serde_json::from_str(&doc).unwrap();
        let id = row(n as u8 + 1);
        block_on(db.insert(
            "notes",
            BTreeMap::from([("doc".to_owned(), Value::String(doc))]),
            InsertOptions {
                row_id: Some(id),
                ..Default::default()
            },
        ))
        .unwrap();
        assert!(db.large_value_nodes_for_test().unwrap().0 > 0, "chunked");
        let query = Query::from("notes")
            .filter(eq(col("id"), lit(Value::Uuid(id.0))))
            .select(["doc"])
            .select_part("doc", Part::JsonPointer("/1".into()));
        let rows = block_on(db.all(&db.prepare_query(&query).unwrap(), ReadOpts::default()));
        assert_eq!(
            cell(&rows.unwrap()[0], "doc"),
            Value::String(whole[1].to_string()),
            "{number}"
        );
    }
}

#[test]
fn streaming_inserts_chunk_as_they_read() {
    let db = db();
    let blob: Vec<u8> = (0..LARGE * 3).map(|n| (n * 13 % 253) as u8).collect();
    block_on(db.insert_streaming_value_with_id(
        "docs",
        row(1),
        BTreeMap::from([("body".to_owned(), Value::String("streamed".into()))]),
        "blob",
        std::io::Cursor::new(blob.clone()),
    ))
    .unwrap();
    let (nodes, roots) = db.large_value_nodes_for_test().unwrap();
    assert!(nodes > 4);
    assert_eq!(roots, 1);
    assert_eq!(
        block_on(db.read_value_range("docs", row(1), "blob", 500_000..500_100)).unwrap(),
        blob[500_000..500_100]
    );

    // A failed insert spends its receipt; the streamed tree is reclaimed.
    assert!(
        block_on(db.insert_streaming_value_with_id(
            "docs",
            row(2),
            BTreeMap::from([("nonexistent".to_owned(), Value::String("x".into()))]),
            "blob",
            std::io::Cursor::new(blob.clone()),
        ))
        .is_err()
    );
    for _ in 0..8 {
        block_on(db.tick()).unwrap();
    }
    assert_eq!(db.large_value_nodes_for_test().unwrap(), (nodes, roots));
}

#[test]
fn a_file_store_streams_edits_and_reads_back_after_reopening() {
    let path = scratch("stream-edit");
    let blob: Vec<u8> = (0..LARGE * 2).map(|n| (n * 31 % 241) as u8).collect();
    let mut expected = text(40, LARGE);
    {
        let db = block_on(Db::open_at(config(false), &path, FileOptions::default())).unwrap();
        block_on(db.insert_streaming_value_with_id(
            "docs",
            row(1),
            BTreeMap::from([("body".to_owned(), Value::String(expected.clone()))]),
            "blob",
            std::io::Cursor::new(blob.clone()),
        ))
        .unwrap();
        for n in 0..70 {
            let suffix = format!("+{n}");
            block_on(db.append_value("docs", row(1), "body", suffix.clone().into_bytes())).unwrap();
            expected.push_str(&suffix);
        }
        assert_eq!(
            block_on(db.read_value_range("docs", row(1), "blob", 300_000..300_050)).unwrap(),
            blob[300_000..300_050]
        );
    }
    let db = block_on(Db::open_at(config(false), &path, FileOptions::default())).unwrap();
    assert_eq!(body(&db, 1), expected);
    assert_eq!(
        block_on(db.read_value_range("docs", row(1), "blob", 0..blob.len() as u64)).unwrap(),
        blob
    );
}

/// Partial updates staged in an open transaction read the row with the
/// transaction's earlier writes applied, are visible to its own reads, and
/// land in one commit; an abandoned transaction leaves the row unchanged.
#[test]
fn partial_updates_inside_a_transaction_build_on_its_earlier_writes() {
    let db = db();
    let original = text(7, LARGE);
    insert(&db, 1, &original, b"");
    let appended = |n: usize| LargeValueUpdate::Splice {
        column: "body".into(),
        within: LargeValueUpdatePage::TextUtf8 {
            from: (LARGE + n) as u64,
            to: (LARGE + n) as u64,
        },
        splices: vec![LargeValueUpdateSplice {
            at: 0,
            delete: 0,
            insert: vec![b'0' + (n % 10) as u8],
        }],
    };
    let expected: String = original.clone()
        + &(0..64)
            .map(|n| char::from(b'0' + (n % 10) as u8))
            .collect::<String>();

    // Abandoned: nothing lands.
    let batch = OpenTransactionId::new();
    block_on(db.begin_mergeable(batch)).unwrap();
    block_on(db.tx_ref(batch).update_with_large_value_mutations(
        "docs",
        row(1),
        BTreeMap::new(),
        vec![appended(0)],
        Default::default(),
    ))
    .unwrap();
    db.abandon_transaction_handle(batch).unwrap();
    assert_eq!(body(&db, 1), original);

    // Each edit builds on the previous one; enough of them that the edit
    // tail fills and consolidates inside the transaction.
    let batch = OpenTransactionId::new();
    block_on(db.begin_mergeable(batch)).unwrap();
    let tx = db.tx_ref(batch);
    for n in 0..64 {
        block_on(tx.update_with_large_value_mutations(
            "docs",
            row(1),
            BTreeMap::new(),
            vec![appended(n)],
            Default::default(),
        ))
        .unwrap();
    }
    let point = db
        .prepare_query(&Query::from("docs").filter(eq(col("id"), lit(Value::Uuid(row(1).0)))))
        .unwrap();
    let seen = block_on(tx.all_prepared(&point)).unwrap();
    assert_eq!(cell(&seen[0], "body"), Value::String(expected.clone()));
    assert_eq!(body(&db, 1), original, "nothing lands before the commit");
    block_on(db.commit_mergeable_handle(batch)).unwrap();
    assert_eq!(body(&db, 1), expected);

    // A JSON member set inside a transaction.
    let doc = serde_json::json!({
        "items": (0..4000).map(|n| serde_json::json!({ "n": n, "label": text(n, 20) })).collect::<Vec<_>>(),
        "title": "draft",
    })
    .to_string();
    assert!(doc.len() > 64 * 1024);
    block_on(db.insert(
        "notes",
        BTreeMap::from([("doc".to_owned(), Value::String(doc))]),
        InsertOptions {
            row_id: Some(row(9)),
            ..Default::default()
        },
    ))
    .unwrap();
    let batch = OpenTransactionId::new();
    block_on(db.begin_mergeable(batch)).unwrap();
    for title in ["second", "final"] {
        block_on(db.tx_ref(batch).update_with_large_value_mutations(
            "notes",
            row(9),
            BTreeMap::new(),
            vec![LargeValueUpdate::JsonSet {
                column: "doc".into(),
                edits: vec![JsonSetEdit {
                    at: "/title".into(),
                    value: serde_json::json!(title),
                }],
            }],
            Default::default(),
        ))
        .unwrap();
    }
    block_on(db.commit_mergeable_handle(batch)).unwrap();
    let read =
        |pointer: &str| block_on(db.read_json_pointer("notes", row(9), "doc", pointer)).unwrap();
    assert_eq!(read("/title"), Some(serde_json::json!("final")));
    assert_eq!(read("/items/3999/n"), Some(serde_json::json!(3999)));
}

/// Reclaiming large values costs a tick nothing while nothing changed: a
/// pass runs only after a write (or a dropped upload) could have left a
/// node unreferenced, and keeps running on later idle ticks until the
/// queue is empty, however many nodes one write released.
///
/// ```
/// tick, tick, ...              no pass: nothing changed
/// failed streaming insert ──►  its tree is unreferenced
/// tick, tick, ...              passes until the whole tree is gone,
///                              then none again
/// ```
///
/// White-box on purpose: the pass count is the contract (idle ticks do no
/// reclaim work), which no read observes.
#[test]
fn idle_ticks_run_no_reclaim_pass_until_something_is_released() {
    let db = db();
    insert(&db, 1, &text(50, LARGE), b"");
    block_on(db.tick()).unwrap();
    let kept = db.large_value_nodes_for_test().unwrap();
    let passes = db.large_value_reclaim_passes_for_test();
    for _ in 0..20 {
        block_on(db.tick()).unwrap();
    }
    assert_eq!(
        db.large_value_reclaim_passes_for_test(),
        passes,
        "idle ticks run no reclaim pass"
    );

    // A tree larger than one tick's budget (256 nodes), left unreferenced
    // at once.
    let blob = text(51, LARGE * 120).into_bytes();
    assert!(
        block_on(db.insert_streaming_value_with_id(
            "docs",
            row(2),
            BTreeMap::from([("nonexistent".to_owned(), Value::String("x".into()))]),
            "blob",
            std::io::Cursor::new(blob),
        ))
        .is_err()
    );
    let (released, _) = db.large_value_nodes_for_test().unwrap();
    assert!(
        released - kept.0 > 256,
        "the tree outlasts one pass: {released} nodes"
    );
    let mut ticks = 0;
    while db.large_value_nodes_for_test().unwrap() != kept {
        block_on(db.tick()).unwrap();
        ticks += 1;
        assert!(ticks < 100, "reclaim stalled");
    }
    assert!(ticks > 1, "one pass reclaims at most its budget");
    let passes = db.large_value_reclaim_passes_for_test();
    for _ in 0..20 {
        block_on(db.tick()).unwrap();
    }
    assert!(
        db.large_value_reclaim_passes_for_test() <= passes + 1,
        "once the queue is empty, idle ticks run no pass"
    );
}

/// Writes that hold no large value run no reclaim pass, though each
/// changes rows: a pass opens a transaction and runs several statements,
/// which a server would otherwise pay after every such write. A large
/// value released later is still reclaimed: see
/// `idle_ticks_run_no_reclaim_pass_until_something_is_released`.
///
/// ```
/// alice writes small notes, tick after each   no pass: nothing to free
/// ```
///
/// White-box on purpose: the pass count is the contract, which no read
/// observes.
#[test]
fn writes_without_large_values_run_no_reclaim_pass() {
    let db = db();
    insert(&db, 1, &text(60, LARGE), b"");
    block_on(db.tick()).unwrap();
    let passes = db.large_value_reclaim_passes_for_test();
    for n in 0..10u8 {
        block_on(db.insert(
            "notes",
            BTreeMap::from([(
                "doc".to_owned(),
                Value::String(serde_json::json!({ "n": n }).to_string()),
            )]),
            InsertOptions {
                row_id: Some(row(100 + n)),
                ..Default::default()
            },
        ))
        .unwrap();
        block_on(db.tick()).unwrap();
    }
    assert_eq!(
        db.large_value_reclaim_passes_for_test(),
        passes,
        "small writes leave nothing to reclaim"
    );
}

/// UTF-8 splice ends are checked in the value the earlier splices of the
/// batch left (also when they changed its length), and the value's end is a
/// boundary.
#[test]
fn utf8_offsets_follow_earlier_splices_and_end_is_a_boundary() {
    let db = db();
    let original = format!("{}{}", "é\u{1F600}".repeat(30_000), "tail");
    insert(&db, 1, &original, b"");
    let update = |within: std::ops::Range<usize>, splices: Vec<LargeValueUpdateSplice>| {
        block_on(db.update_with_large_value_mutations(
            "docs",
            row(1),
            BTreeMap::new(),
            vec![LargeValueUpdate::Splice {
                column: "body".into(),
                within: LargeValueUpdatePage::text(within),
                splices,
            }],
            Default::default(),
        ))
    };
    let middle = 6 * 20_000;
    // "é" (2 bytes) -> "a" (1 byte); the emoji now starts at page offset 1.
    // Accepted only if offsets are mapped back through the first splice.
    update(
        middle..middle + 6,
        vec![
            LargeValueUpdateSplice::text(0, 2, "a"),
            LargeValueUpdateSplice::text(1, 4, "b"),
        ],
    )
    .expect("on a boundary after a shrinking splice");
    let mut expected = original.clone();
    expected.replace_range(middle..middle + 6, "ab");
    assert_eq!(body(&db, 1), expected);
    // Grow: "a" -> "ééé" (6 bytes), so the page reads "éééb" then "é" at
    // 7..9: offset 8 is inside that "é", which only the mapping back through
    // the first splice tells.
    let next = middle + 2; // after "ab" comes "é😀..."
    let error = update(
        middle..next + 6,
        vec![
            LargeValueUpdateSplice::text(0, 1, "ééé"),
            LargeValueUpdateSplice::text(6 + 1 + 1, 0, "x"),
        ],
    )
    .expect_err("inside é after a growing splice");
    assert!(
        error.to_string().contains(jazz::db::NOT_CHAR_BOUNDARY),
        "{error:?}"
    );
    // Delete spanning many chunks, ending on a boundary, then an empty insert
    // at the very end and at 0.
    let len = body(&db, 1).len();
    update(
        0..len,
        vec![
            LargeValueUpdateSplice::text(0, 6 * 15_000, ""),
            LargeValueUpdateSplice::text(len - 6 * 15_000, 0, ""),
            LargeValueUpdateSplice::text(0, 0, ""),
        ],
    )
    .expect("boundaries at 0 and len");
    // Delete spanning chunks whose end is inside a code point.
    let error = update(
        0..body(&db, 1).len(),
        vec![LargeValueUpdateSplice::text(0, 6 * 9_000 + 3, "")],
    )
    .expect_err("end inside 😀");
    assert!(
        error.to_string().contains(jazz::db::NOT_CHAR_BOUNDARY),
        "{error:?}"
    );
}

/// `value` with one more edit, replayed as Core replays it, over the nodes
/// `prepared` staged.
fn with_edit(
    prepared: &jazz::large_values::PreparedLargeValue,
    value: &jazz::large_values::LargeValueRef,
    at: u64,
    delete: u64,
    insert: &str,
) -> jazz::large_values::LargeValueRef {
    use jazz::large_values::{AttemptError, ChunkInputs, TailOutcome, replace_tail_attempt};
    let mut inputs = ChunkInputs::default();
    loop {
        match replace_tail_attempt(value, at, delete, insert.as_bytes().to_vec(), &mut inputs) {
            Ok(TailOutcome::Updated(next)) => return next,
            Ok(TailOutcome::ConsolidationRequired(_)) => panic!("the tail has room"),
            Err(AttemptError::Blocked) => {
                for request in inputs.take_missing_chunks() {
                    let chunk = prepared
                        .staged_chunks
                        .iter()
                        .find(|chunk| chunk.node_ref.object_hash.0 == request.object_hash)
                        .expect("a node of the value");
                    inputs.install_chunk(request, chunk.encoded.clone().into());
                }
            }
            Err(error) => panic!("{error}"),
        }
    }
}

fn write_body(db: &Db, n: u8, value: &jazz::large_values::LargeValueRef) -> Result<(), String> {
    block_on(db.update(
        "docs",
        row(n),
        BTreeMap::from([("body".to_owned(), Value::Large(Box::new(value.clone())))]),
        Default::default(),
    ))
    .map(|_| ())
    .map_err(|error| format!("{error:?}"))
}

/// Contract: a value written by reference is admitted only if every edit of
/// its tail replays over its tree, also when its tail extends a value this
/// store already checked (which it then does not replay again): an edit
/// forged after that point is refused, and a value whose first edit differs
/// from the checked one is replayed from its base. Genuine edits apply.
///
/// ```text
/// alice ──insert(300 KiB)──► db
/// alice ──write(body + e1)──► db ✓ (checked: base, e1)
/// mallory ──write(body + e1 + e2')──► db ✗ (e2' lies about its UTF-16 offset)
/// mallory ──write(body + e1' + e2)──► db ✗ (e1' lies; e2 genuine after it)
/// mallory ──write(body + e1'' + e2)──► db ✗ (e1'' and the value's length
///                                          lie so the base still matches)
/// alice ──write(body + e1 + e2)──► db ✓
/// ```
#[test]
fn a_tail_extending_a_checked_one_is_still_checked_past_it() {
    let db = db();
    let original = text(41, LARGE);
    insert(&db, 1, &original, b"");
    let prepared = jazz::large_values::prepare(
        jazz::large_values::LargeValueKind::String,
        original.as_bytes(),
    )
    .unwrap();
    let base = prepared.value_ref.clone();

    let e1 = with_edit(&prepared, &base, 1000, 3, "one");
    write_body(&db, 1, &e1).expect("a genuine edit applies");
    let mut expected = original.clone();
    expected.replace_range(1000..1003, "one");
    assert_eq!(body(&db, 1), expected);

    let e2 = with_edit(&prepared, &e1, 200_000, 0, "two");
    let mut forged = e2.clone();
    forged.edit_tail[1].utf16_offset += 1;
    assert!(write_body(&db, 1, &forged).is_err(), "a forged second edit");
    assert_eq!(body(&db, 1), expected, "unchanged");

    let mut forged_first = e2.clone();
    forged_first.edit_tail[0].utf16_offset += 1;
    assert!(
        write_body(&db, 1, &forged_first).is_err(),
        "a forged first edit"
    );
    assert_eq!(body(&db, 1), expected, "unchanged");

    // Lies that cancel out, in the edit a checked prefix would cover: the
    // first edit claims to delete one more UTF-16 unit than it does and the
    // value one fewer, so undoing the tail by the claimed numbers gives the
    // checked base all the same. Only a digest that covers every field of
    // the edit keeps it from matching the checked first edit.
    let mut cancelling = e2.clone();
    cancelling.edit_tail[0].delete_utf16_length += 1;
    cancelling.utf16_length = cancelling.utf16_length.map(|units| units - 1);
    assert!(
        write_body(&db, 1, &cancelling).is_err(),
        "lies that cancel out"
    );
    assert_eq!(body(&db, 1), expected, "unchanged");

    write_body(&db, 1, &e2).expect("the genuine second edit applies");
    expected.insert_str(200_000, "two");
    assert_eq!(body(&db, 1), expected);
}
