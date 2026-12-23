//! What a history truncation does to values stored in chunks (SPEC 4 §4.10,
//! SPEC 19): it stores a value kept as edits over a tree as a tree of its
//! own, and edits made offline on the earlier form still apply. Rows given
//! the same value share its record; they keep what they hold.
//!
//! How a value is stored has no effect a public read shows, so the tests
//! that pin it look for a mark in the SQLite file, as
//! `history_truncation.rs` counts rows there.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};

use jazz::db::read_pool::{ReadOutcome, ReadPool, ReadPoolConfig, ReadPoolTuning, ReadTicket};
use jazz::db::{
    Db, DbConfig, DbIdentity, Error, ErrorCode, FileOptions, InsertOptions, ReadOpts, ReadTier,
    Reason, RowRemoval, SubscriptionStream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{
    CmpOp, ColumnMergeStrategy, ColumnType, PolicyExpr, PolicyValue, SchemaBuilder, TableName,
    TablePolicies, TableSchemaBuilder,
};

use crate::common::{
    allow_all_policies, compile_schema, duplex_transport::duplex, read_and_allow_all_writes,
};

/// A mark some versions have, to look for in the file.
pub(crate) const MARK: &str = "#REPLACED#";
/// Above the size from which values are stored in chunks.
pub(crate) const LONG: usize = 100 * 1024;

/// How `notes.body` is stored.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Body {
    Text,
    MergedText,
    Bytes,
}
pub(crate) const BODIES: [Body; 3] = [Body::Text, Body::MergedText, Body::Bytes];

/// `notes(body, n)` and `copies(body, n)`, full history.
fn config(node: u8, author: AuthorSubject, kind: Body) -> DbConfig {
    config_with(node, author, kind, allow_all_policies())
}

pub(crate) fn config_with(
    node: u8,
    author: AuthorSubject,
    kind: Body,
    policies: TablePolicies,
) -> DbConfig {
    let table = |name: &str| {
        let ty = match kind {
            Body::Bytes => ColumnType::Bytea,
            _ => ColumnType::Text,
        };
        TableSchemaBuilder::new(name)
            .column("body", ty)
            .column("n", ColumnType::BigInt)
            .policies(policies.clone())
    };
    let mut schema = SchemaBuilder::new()
        .table(table("notes"))
        .table(table("copies"))
        .build();
    if kind == Body::MergedText {
        let notes = schema.get_mut(&TableName::new("notes")).unwrap();
        let body = &mut notes.columns.columns[0];
        *body = body.clone().merge_strategy(ColumnMergeStrategy::Text);
    }
    DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn open(node: u8, author: AuthorSubject, kind: Body) -> Db {
    let db = block_on(Db::open(config(node, author, kind))).unwrap();
    db.track_upstream_rejections();
    db
}

pub(crate) fn server(kind: Body) -> Db {
    let db = open(0, AuthorSubject::SYSTEM, kind);
    block_on(db.set_authority()).unwrap();
    db
}

/// The server's store in the file at `path`.
fn server_at(path: &Path) -> Db {
    let db = block_on(Db::open_at(
        config(0, AuthorSubject::SYSTEM, Body::Text),
        path,
        FileOptions::default(),
    ))
    .unwrap();
    block_on(db.set_authority()).unwrap();
    db
}

pub(crate) fn user(n: u8) -> AuthorSubject {
    AuthorSubject::for_test_bytes([n; 16])
}

pub(crate) fn row(n: u32) -> RowUuid {
    let mut id = [0; 16];
    id[..4].copy_from_slice(&n.to_be_bytes());
    RowUuid::from_bytes(id)
}

fn value(kind: Body, text: &str) -> Value {
    match kind {
        Body::Bytes => Value::Bytes(text.as_bytes().to_vec()),
        _ => Value::String(text.to_owned()),
    }
}

pub(crate) fn insert_into(db: &Db, table: &str, kind: Body, n: u32, text: &str) {
    block_on(db.insert(
        table,
        BTreeMap::from([
            ("body".to_owned(), value(kind, text)),
            ("n".to_owned(), Value::I64(0)),
        ]),
        InsertOptions {
            row_id: Some(row(n)),
            ..Default::default()
        },
    ))
    .unwrap();
}

pub(crate) fn set_in(db: &Db, table: &str, kind: Body, n: u32, text: &str) {
    block_on(db.update(
        table,
        row(n),
        BTreeMap::from([("body".to_owned(), value(kind, text))]),
        Default::default(),
    ))
    .unwrap();
}

/// The body of row `n` as this store holds it; `None` without the row.
pub(crate) fn read_from(db: &Db, table: &str, n: u32) -> Option<String> {
    let query = Query::from(table).filter(eq(col("id"), lit(Value::Uuid(row(n).0))));
    let rows = block_on(db.all(
        &db.prepare_query(&query).unwrap(),
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..Default::default()
        },
    ))
    .unwrap();
    rows.first().map(|row| match row.cell("body") {
        Some(Value::String(text)) => text,
        Some(Value::Bytes(bytes)) => String::from_utf8(bytes.to_vec()).unwrap(),
        other => panic!("body: {other:?}"),
    })
}

pub(crate) fn subscribe(db: &Db) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.subscribe(&query, ReadOpts::default())).unwrap()
}

/// Connect `client` to `server` as `who`; a client connected before
/// reconnects.
fn join(server: &Db, client: &Db, who: AuthorSubject) {
    let (up, down) = duplex();
    let _ = block_on(client.connect_upstream(up));
    server.accept_subscriber(down, who).unwrap();
}

pub(crate) fn pump(server: &Db, clients: &[&Db]) {
    for _ in 0..24 {
        for client in clients {
            block_on(client.tick()).unwrap();
        }
        block_on(server.tick()).unwrap();
    }
    for client in clients {
        block_on(client.tick()).unwrap();
    }
}

pub(crate) fn settle(db: &Db) {
    for _ in 0..3 {
        block_on(db.tick()).unwrap();
    }
}

pub(crate) fn truncate(server: &Db, n: u32) {
    block_on(server.truncate_history("notes", &[row(n)])).unwrap();
    settle(server);
}

/// Deterministic text without repeats.
pub(crate) fn text(seed: u64, len: usize) -> String {
    let mut s = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            (b'a' + (s % 26) as u8) as char
        })
        .collect()
}

/// `text` with `insertion` at byte `at`, or at the character it is in.
pub(crate) fn with(text: &str, at: usize, insertion: &str) -> String {
    let at = boundary(text, at);
    format!("{}{insertion}{}", &text[..at], &text[at..])
}

fn boundary(text: &str, mut at: usize) -> usize {
    while !text.is_char_boundary(at) {
        at -= 1;
    }
    at
}

/// The tables of the store at `path` that hold [`MARK`] somewhere.
pub(crate) fn tables_with_mark(path: &Path) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut tables = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
        .unwrap();
    let tables: Vec<String> = tables
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let holds = |table: &String| {
        let mut statement = conn.prepare(&format!("SELECT * FROM \"{table}\"")).unwrap();
        let columns = statement.column_count();
        let mut rows = statement.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            for column in 0..columns {
                let bytes = match row.get_ref(column).unwrap() {
                    rusqlite::types::ValueRef::Text(bytes)
                    | rusqlite::types::ValueRef::Blob(bytes) => bytes,
                    _ => continue,
                };
                if bytes
                    .windows(MARK.len())
                    .any(|part| part == MARK.as_bytes())
                {
                    return true;
                }
            }
        }
        false
    };
    tables.into_iter().filter(holds).collect()
}

/// The cell the store at `path` keeps for the body of note `n`.
fn body_cell(path: &Path, n: u32) -> i64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    let (table, column): (String, String) = conn
        .query_row(
            "SELECT stored_tbl, stored_col FROM _jazz_names WHERE tbl = 'notes' AND col = 'body'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    conn.query_row(
        &format!("SELECT \"{column}\" FROM \"{table}\" WHERE id = ?1"),
        [row(n).0.as_bytes().to_vec()],
        |row| row.get(0),
    )
    .unwrap()
}

/// The position of note `n`'s current version in the store at `path`.
fn version(path: &Path, n: u32) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT _clock FROM notes WHERE id = ?1",
            [row(n).0.as_bytes().to_vec()],
            |row| row.get(0),
        )
        .unwrap()
}

/// Alice edits a long note twice. The backend truncates its history: the
/// note reads as before and is stored fresh, as a value without edits, and
/// a repeated call finds nothing left to do.
#[test]
fn a_truncation_stores_a_long_value_fresh() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("jazz.sqlite");
    let db = server_at(&path);
    let note = text(1, LONG);
    insert_into(&db, "notes", Body::Text, 1, &note);
    set_in(&db, "notes", Body::Text, 1, &with(&note, 500, MARK));
    set_in(&db, "notes", Body::Text, 1, &note);
    settle(&db);
    assert!(!tables_with_mark(&path).is_empty());

    let done = block_on(db.truncate_history("notes", &[row(1)])).unwrap();
    settle(&db);
    assert_eq!(done.versions_deleted, 2);
    assert_eq!(tables_with_mark(&path), Vec::<String>::new());
    assert_eq!(read_from(&db, "notes", 1).as_ref(), Some(&note));

    let again = block_on(db.truncate_history("notes", &[row(1)])).unwrap();
    assert_eq!((again.at, again.versions_deleted), (done.at, 0));
    drop(db);
    assert_eq!(read_from(&server_at(&path), "notes", 1), Some(note));
}

/// Alice is offline with a long note when the backend truncates its history,
/// twice. Bob then edits it, if the column merges text. The edits she made
/// meanwhile were built on the form before, and still apply; so do later
/// ones, and everyone reads the same.
///
/// ```
/// alice ──insert, 3 edits──► server ──► bob
/// alice ──✗ (offline) 2 edits        server: truncate, truncate, (bob's edit)
/// alice ──reconnect, 2 edits──► server ──► bob
/// ```
#[test]
fn edits_made_offline_apply_over_a_truncated_value() {
    for kind in BODIES {
        let server = server(kind);
        let (alice, bob) = (open(1, user(1), kind), open(2, user(2), kind));
        join(&server, &alice, user(1));
        join(&server, &bob, user(2));
        let _views = (subscribe(&alice), subscribe(&bob));
        let mut note = text(2, LONG);
        insert_into(&alice, "notes", kind, 1, &note);
        for n in 0..3 {
            note = with(&note, 700 + n * 20_000, "(early)");
            set_in(&alice, "notes", kind, 1, &note);
        }
        pump(&server, &[&alice, &bob]);

        for n in 0..2 {
            note = with(&note, 90_000 - n * 40_000, "(offline)");
            set_in(&alice, "notes", kind, 1, &note);
        }
        truncate(&server, 1);
        truncate(&server, 1);
        if kind == Body::MergedText {
            let bobs = with(&read_from(&server, "notes", 1).unwrap(), 100, "(bob)");
            set_in(&server, "notes", kind, 1, &bobs);
            settle(&server);
            note = with(&note, 100, "(bob)");
        }

        join(&server, &alice, user(1));
        pump(&server, &[&alice, &bob]);
        assert_eq!(alice.take_upstream_rejections().len(), 0, "{kind:?}");
        for db in [&server, &alice, &bob] {
            assert!(
                read_from(db, "notes", 1).as_ref() == Some(&note),
                "{kind:?}"
            );
        }
        note = with(&note, 60_000, "(after)");
        set_in(&bob, "notes", kind, 1, &note);
        pump(&server, &[&alice, &bob]);
        for db in [&server, &alice, &bob] {
            assert!(
                read_from(db, "notes", 1).as_ref() == Some(&note),
                "{kind:?}"
            );
        }
    }
}

/// Alice, offline, makes a small edit, pastes a text that only removed
/// versions had, and edits once more. The paste leaves out chunks she knows
/// the server had: it is refused with `base_truncated`, and the edit built
/// on it with it. The edit before it stays.
#[test]
fn a_write_reusing_a_removed_part_is_refused_and_earlier_edits_stay() {
    for kind in [Body::Text, Body::MergedText] {
        let server = server(kind);
        let alice = open(1, user(1), kind);
        join(&server, &alice, user(1));
        let _view = subscribe(&alice);
        let short = text(3, LONG);
        let part = text(4, LONG);
        let whole = format!("{short}{part}");
        insert_into(&alice, "notes", kind, 1, &whole);
        pump(&server, &[&alice]);
        set_in(&alice, "notes", kind, 1, &short);
        pump(&server, &[&alice]);

        let edited = with(&short, 200, "(small)");
        set_in(&alice, "notes", kind, 1, &edited);
        set_in(&alice, "notes", kind, 1, &format!("{edited}{part}"));
        set_in(&alice, "notes", kind, 1, &format!("{edited}{part}(end)"));
        truncate(&server, 1);
        join(&server, &alice, user(1));
        pump(&server, &[&alice]);

        let refused: Vec<_> = alice
            .take_upstream_rejections()
            .iter()
            .map(|rejection| rejection.error.reason)
            .collect();
        assert_eq!(
            refused,
            [
                Some(Reason::BaseTruncated),
                Some(Reason::PredecessorRejected)
            ],
            "{kind:?}"
        );
        for db in [&server, &alice] {
            assert!(
                read_from(db, "notes", 1).as_ref() == Some(&edited),
                "{kind:?}"
            );
        }
    }
}

/// A tab's offline edits pass through an edge that was connected all along
/// or away too: they apply on the server, which truncated meanwhile.
///
/// ```
/// tab ──► edge ──► server (truncate)
/// ```
#[test]
fn edits_made_offline_apply_through_an_edge() {
    for edge_away in [false, true] {
        let kind = Body::MergedText;
        let server = server(kind);
        let (edge, tab) = (open(5, AuthorSubject::SYSTEM, kind), open(6, user(1), kind));
        join(&server, &edge, AuthorSubject::SYSTEM);
        join(&edge, &tab, user(1));
        let _view = subscribe(&tab);
        let sync = || {
            for _ in 0..3 {
                pump(&edge, &[&tab]);
                pump(&server, &[&edge]);
            }
            pump(&edge, &[&tab]);
        };
        let mut note = text(5, LONG);
        insert_into(&tab, "notes", kind, 1, &note);
        sync();
        set_in(&tab, "notes", kind, 1, &with(&note, 500, MARK));
        sync();
        set_in(&tab, "notes", kind, 1, &note);
        sync();
        for n in 0..3 {
            note = with(&note, 4000 + n * 9, "(offline)");
            set_in(&tab, "notes", kind, 1, &note);
        }
        if edge_away {
            pump(&edge, &[&tab]);
        }
        truncate(&server, 1);
        if !edge_away {
            pump(&server, &[&edge]);
        }
        join(&edge, &tab, user(1));
        sync();
        for db in [&server, &edge, &tab] {
            assert!(
                read_from(db, "notes", 1).as_ref() == Some(&note),
                "edge away {edge_away}"
            );
        }
    }
}

/// Three rows, in two tables, are given one text and share its record. One
/// is edited; then its history is truncated, or the row erased. The others
/// read as before, also after their own edits and a reopen, and the record
/// has only the edits rows use.
#[test]
fn rows_given_the_same_text_keep_it_when_one_is_truncated_or_erased() {
    for erase in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jazz.sqlite");
        let db = server_at(&path);
        let kind = Body::Text;
        let note = text(6, LONG);
        insert_into(&db, "notes", kind, 1, &note);
        insert_into(&db, "notes", kind, 2, &note);
        insert_into(&db, "copies", kind, 3, &note);
        let kept = with(&note, 700, "(kept)");
        set_in(&db, "notes", kind, 1, &kept);
        set_in(&db, "copies", kind, 3, &kept);
        set_in(&db, "notes", kind, 1, &with(&kept, 500, MARK));
        set_in(&db, "notes", kind, 1, &note);
        settle(&db);
        assert!(!tables_with_mark(&path).is_empty());

        if erase {
            block_on(db.erase_rows("notes", &[row(1)])).unwrap();
        } else {
            block_on(db.truncate_history("notes", &[row(1)])).unwrap();
        }
        settle(&db);
        assert_eq!(tables_with_mark(&path), Vec::<String>::new());
        if !erase {
            // Queries compare long values by cell (SPEC 19 §19.5).
            assert_eq!(body_cell(&path, 1), body_cell(&path, 2));
        }
        let kept_note = (!erase).then(|| note.clone());
        let read = |db: &Db| {
            (
                read_from(db, "notes", 1),
                read_from(db, "notes", 2),
                read_from(db, "copies", 3),
            )
        };
        assert!(read(&db) == (kept_note.clone(), Some(note.clone()), Some(kept.clone())));

        let (second, third) = (with(&note, 90, "(own)"), with(&kept, 90, "(own)"));
        set_in(&db, "notes", kind, 2, &second);
        set_in(&db, "copies", kind, 3, &third);
        settle(&db);
        drop(db);
        let db = server_at(&path);
        assert!(read(&db) == (kept_note, Some(second), Some(third)));
    }
}

/// One transaction inserts a note with a text another note has, and edits it
/// more than once, so the note has one version, with edits in the shared record. Its
/// history is truncated, in one go or after a call that stopped at any
/// step: both notes read as before and the record has only the edits they
/// use.
#[test]
fn a_note_edited_in_its_first_transaction_is_truncated() {
    let kind = Body::Text;
    let note = text(15, LONG);
    let own = with(&note, 90, "(own)");
    for (stop_after, written) in (0..6).flat_map(|n| [(n, &note), (n, &own)]) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jazz.sqlite");
        let db = server_at(&path);
        insert_into(&db, "notes", kind, 2, &note);
        let cells = |text: &str| BTreeMap::from([("body".to_owned(), value(kind, text))]);
        block_on(async {
            let tx = db.mergeable_tx().await.unwrap();
            let mut first = cells(&note);
            first.insert("n".to_owned(), Value::I64(0));
            let options = InsertOptions {
                row_id: Some(row(1)),
                ..Default::default()
            };
            tx.insert("notes", first, options).await.unwrap();
            for text in [&with(&note, 500, MARK), &note, written] {
                tx.update("notes", row(1), cells(text), Default::default())
                    .await
                    .unwrap();
            }
            tx.commit().await.unwrap();
        });
        settle(&db);
        assert!(!tables_with_mark(&path).is_empty());

        let mut work = db.truncation("notes", &[row(1)]);
        for _ in 0..stop_after {
            if block_on(db.removal_step(&mut work)).unwrap().is_some() {
                break;
            }
        }
        settle(&db);
        truncate(&db, 1);
        assert_eq!(tables_with_mark(&path), Vec::<String>::new());
        assert!(read_from(&db, "notes", 1).as_ref() == Some(written));
        assert!(read_from(&db, "notes", 2).as_ref() == Some(&note));
    }
}

/// What happens between two steps of a removal in
/// [`writes_between_the_steps_of_a_removal_keep_their_content`].
#[derive(Clone, Copy, Debug, PartialEq)]
enum Meanwhile {
    /// A new row is given the text.
    Insert,
    /// A row that shares the record is edited.
    Edit,
    /// It makes an edit that only the row removed had.
    TakeRemoved,
    /// It gets a text of its own.
    Leave,
    /// It is deleted.
    Delete,
    /// The row removed is edited.
    EditRemoved,
    /// The call is dropped, and made again.
    StartOver,
    /// A new row is given the text at every step from here on.
    KeepInserting,
}

/// The backend truncates or erases a row while the server goes on writing,
/// between any two steps: rows that share its record keep what they hold,
/// and the record has only the edits rows use. This holds with few such rows, which the last
/// step reads again, and with many, where it goes by the search's count. If
/// new rows keep taking the text the call may give up with `backpressure`,
/// having removed nothing, and works once they stop.
#[test]
fn writes_between_the_steps_of_a_removal_keep_their_content() {
    use Meanwhile::*;
    let kind = Body::Text;
    let note = text(7, LONG);
    let kept = with(&note, 700, "(kept)");
    let mut gave_up = 0;
    let dir = tempfile::tempdir().unwrap();
    for many in [false, true] {
        let start = dir.path().join(format!("start-{many}.sqlite"));
        let db = server_at(&start);
        insert_into(&db, "notes", kind, 1, &note);
        set_in(&db, "notes", kind, 1, &kept);
        set_in(&db, "notes", kind, 1, &with(&kept, 500, MARK));
        set_in(&db, "notes", kind, 1, &note);
        insert_into(&db, "notes", kind, 2, &note);
        set_in(&db, "notes", kind, 2, &kept);
        if many {
            for n in 0..1_100 {
                insert_into(&db, "copies", kind, 100 + n, &note);
            }
        }
        settle(&db);
        drop(db);
        for erase in [false, true] {
            for meanwhile in [
                Insert,
                Edit,
                TakeRemoved,
                Leave,
                Delete,
                EditRemoved,
                StartOver,
                KeepInserting,
            ] {
                // With many rows a few places are enough.
                let every = if many && meanwhile != TakeRemoved {
                    3
                } else {
                    1
                };
                for at in (0..9).step_by(every) {
                    let case = format!("many {many} erase {erase} {meanwhile:?} at {at}");
                    let path = dir.path().join("jazz.sqlite");
                    std::fs::copy(&start, &path).unwrap();
                    let db = server_at(&path);
                    let begin = || -> RowRemoval {
                        if erase {
                            db.erasure("notes", &[row(1)])
                        } else {
                            db.truncation("notes", &[row(1)])
                        }
                    };
                    let mut work = begin();
                    let (mut first, mut second, mut third) =
                        (Some(note.clone()), Some(kept.clone()), None);
                    let mut steps = 0;
                    loop {
                        if steps == at || (steps > at && meanwhile == KeepInserting) {
                            match meanwhile {
                                Insert => {
                                    insert_into(&db, "notes", kind, 3, &note);
                                    third = Some(note.clone());
                                }
                                Edit => {
                                    second = Some(with(&kept, 90, "(own)"));
                                    set_in(&db, "notes", kind, 2, second.as_ref().unwrap());
                                }
                                TakeRemoved => {
                                    second = Some(with(&kept, 500, MARK));
                                    set_in(&db, "notes", kind, 2, second.as_ref().unwrap());
                                    settle(&db);
                                }
                                Leave => {
                                    second = Some("short".to_owned());
                                    set_in(&db, "notes", kind, 2, "short");
                                }
                                Delete => {
                                    second = None;
                                    block_on(db.delete("notes", row(2), Default::default()))
                                        .unwrap();
                                }
                                EditRemoved => {
                                    first = Some(with(&note, 90, "(own)"));
                                    set_in(&db, "notes", kind, 1, first.as_ref().unwrap());
                                    settle(&db);
                                }
                                StartOver => work = begin(),
                                KeepInserting => {
                                    insert_into(&db, "copies", kind, 10_000 + steps, &note);
                                }
                            }
                        }
                        steps += 1;
                        match block_on(db.removal_step(&mut work)) {
                            Ok(None) => {}
                            Ok(Some(_)) => break,
                            Err(error) => {
                                assert_eq!(error.code, ErrorCode::Backpressure, "{case}");
                                assert_eq!(meanwhile, KeepInserting, "{case}");
                                assert!(!tables_with_mark(&path).is_empty(), "{case}");
                                assert!(read_from(&db, "notes", 1) == first, "{case}");
                                gave_up += 1;
                                if erase {
                                    block_on(db.erase_rows("notes", &[row(1)])).unwrap();
                                } else {
                                    block_on(db.truncate_history("notes", &[row(1)])).unwrap();
                                }
                                break;
                            }
                        }
                    }
                    if steps <= at {
                        break;
                    }
                    if erase {
                        first = None;
                    }
                    settle(&db);
                    assert!(read_from(&db, "notes", 1) == first, "{case}");
                    assert!(read_from(&db, "notes", 2) == second, "{case}");
                    assert!(read_from(&db, "notes", 3) == third, "{case}");
                    drop(db);
                    assert!(read_from(&server_at(&path), "notes", 2) == second, "{case}");
                    // Row 2 has the mark itself.
                    if meanwhile != TakeRemoved {
                        assert_eq!(tables_with_mark(&path), Vec::<String>::new(), "{case}");
                    }
                }
            }
        }
    }
    assert!(gave_up > 0, "no case showed a call that gives up");
}

/// A pool of one read worker beside `db`, the store at `path`.
struct Pool {
    pool: ReadPool,
    woken: Receiver<()>,
}

impl Pool {
    fn new(db: &Db, path: &Path) -> Self {
        let (wake, woken) = channel();
        let wake = Mutex::new(wake);
        let pool = ReadPool::start_with(
            path,
            None,
            db.track_cache_generation().unwrap(),
            ReadPoolConfig {
                workers: 1,
                cache_kib: 1024,
                name: "jazz-read-test".to_owned(),
            },
            ReadPoolTuning::default(),
            Arc::new(|file| {
                block_on(Db::open_file(
                    config(0, AuthorSubject::SYSTEM, Body::Text),
                    file,
                ))
            }),
            Arc::new(move || {
                let _ = wake.lock().unwrap().send(());
            }),
        )
        .unwrap();
        Self { pool, woken }
    }

    fn ask(&self, n: u32) -> ReadTicket<Result<Option<String>, Error>> {
        self.pool.submit(move |db| try_read(db, n))
    }

    /// The note `ticket` read; `None` when the writer has to answer.
    fn answer(&self, ticket: &ReadTicket<Result<Option<String>, Error>>) -> Option<String> {
        loop {
            match ticket.take() {
                Some(ReadOutcome::Done { value, .. }) => return value.unwrap(),
                Some(ReadOutcome::NeedsWriter) => return None,
                Some(ReadOutcome::Failed(error) | ReadOutcome::Unavailable(error)) => {
                    panic!("the read failed: {error}")
                }
                None => self.woken.recv().unwrap(),
            }
        }
    }
}

fn try_read(db: &Db, n: u32) -> Result<Option<String>, Error> {
    let query = Query::from("notes").filter(eq(col("id"), lit(Value::Uuid(row(n).0))));
    let rows = block_on(db.all(
        &db.prepare_query(&query)?,
        ReadOpts {
            tier: ReadTier::LocalOnly,
            ..Default::default()
        },
    ))?;
    Ok(rows.first().map(|row| match row.cell("body") {
        Some(Value::String(text)) => text,
        other => panic!("body: {other:?}"),
    }))
}

/// A read worker reads Alice's note, which is then edited and truncated, or
/// erased. Bob edits his note, given the same text, or writes a new one: the
/// worker reads it as written, and each edit after that.
#[test]
fn a_read_worker_reads_edits_made_after_a_removal() {
    let note = text(12, LONG);
    for shared in [true, false] {
        for erase in [false, true] {
            let case = format!("shared {shared} erase {erase}");
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("jazz.sqlite");
            let db = server_at(&path);
            // Another note truncated before, so the schema stays as it is.
            let other = text(13, LONG);
            insert_into(&db, "notes", Body::Text, 9, &other);
            set_in(&db, "notes", Body::Text, 9, &with(&other, 9, "x"));
            settle(&db);
            truncate(&db, 9);
            if shared {
                insert_into(&db, "notes", Body::Text, 2, &note);
            }
            insert_into(&db, "notes", Body::Text, 1, &note);
            set_in(&db, "notes", Body::Text, 1, &with(&note, 500, MARK));
            settle(&db);
            let pool = Pool::new(&db, &path);
            let read = |n| pool.answer(&pool.ask(n));
            assert!(read(1).unwrap().contains(MARK), "{case}");

            set_in(&db, "notes", Body::Text, 1, &note);
            settle(&db);
            if erase {
                block_on(db.erase_rows("notes", &[row(1)])).unwrap();
            } else {
                truncate(&db, 1);
            }
            settle(&db);
            let written = if shared {
                with(&note, 90, "(own)")
            } else {
                text(14, LONG)
            };
            if shared {
                set_in(&db, "notes", Body::Text, 2, &written);
            } else {
                insert_into(&db, "notes", Body::Text, 2, &written);
            }
            settle(&db);
            assert!(read(2).as_ref() == Some(&written), "{case}");
            // The worker keeps up with edits after what it has read.
            for n in 0..3 {
                let written = with(&written, 700, &format!("<{n}>"));
                set_in(&db, "notes", Body::Text, 2, &written);
                settle(&db);
                assert!(read(2).as_ref() == Some(&written), "{case}, edit {n}");
            }
        }
    }
}

/// A worker's snapshot is pinned as Alice's note is truncated or erased and
/// Bob edits his, given the same text. Released, the read answers with
/// Alice's note as of its snapshot, or leaves the answer to the writer.
#[test]
fn a_pinned_read_answers_as_of_its_snapshot_or_leaves_it_to_the_writer() {
    let note = text(12, LONG);
    let edited = with(&note, 500, MARK);
    for erase in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jazz.sqlite");
        let db = server_at(&path);
        insert_into(&db, "notes", Body::Text, 1, &note);
        insert_into(&db, "notes", Body::Text, 2, &note);
        set_in(&db, "notes", Body::Text, 1, &edited);
        settle(&db);
        let pool = Pool::new(&db, &path);
        let (pinned, is_pinned) = channel();
        let (release, released) = channel::<()>();
        let first = Mutex::new(Some((pinned, released)));
        pool.pool.set_pinned_hook_for_test(Some(Arc::new(move || {
            let held = first.lock().unwrap().take();
            if let Some((pinned, released)) = held {
                pinned.send(()).unwrap();
                let _ = released.recv();
            }
        })));
        let held = pool.ask(1);
        is_pinned.recv().unwrap();

        if erase {
            block_on(db.erase_rows("notes", &[row(1)])).unwrap();
        } else {
            set_in(&db, "notes", Body::Text, 1, &note);
            settle(&db);
            truncate(&db, 1);
        }
        settle(&db);
        set_in(&db, "notes", Body::Text, 2, &with(&note, 90, "(own)"));
        settle(&db);
        release.send(()).unwrap();
        let answer = pool.answer(&held);
        assert!(answer.is_none() || answer == Some(edited.clone()));
    }
}

/// A removal dropped before its last step, as when the process stops,
/// removed nothing: the row still has its history.
#[test]
fn an_unfinished_removal_removes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("jazz.sqlite");
    let db = server_at(&path);
    let note = text(8, LONG);
    insert_into(&db, "notes", Body::Text, 1, &note);
    insert_into(&db, "notes", Body::Text, 2, &note);
    set_in(&db, "notes", Body::Text, 1, &with(&note, 500, MARK));
    set_in(&db, "notes", Body::Text, 1, &note);
    settle(&db);
    let mut work = db.truncation("notes", &[row(1)]);
    assert_eq!(block_on(db.removal_step(&mut work)).unwrap(), None);
    drop((work, db));

    let db = server_at(&path);
    assert!(!tables_with_mark(&path).is_empty());
    let done = block_on(db.truncate_history("notes", &[row(1)])).unwrap();
    assert_eq!(done.versions_deleted, 2);
    settle(&db);
    assert_eq!(tables_with_mark(&path), Vec::<String>::new());
    assert_eq!(read_from(&db, "notes", 1), Some(note));
}

/// `_jazz_lv_form` is read by later versions: one row per form a replica may
/// still hold, with the edits it has and where the last one ended, in bytes
/// and in UTF-16 units, keyed by the tree the edits were worked into. `é`
/// is two bytes and one unit.
#[test]
fn the_stored_record_of_earlier_forms_is_pinned() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("jazz.sqlite");
    let db = server_at(&path);
    let mut note = text(9, LONG);
    insert_into(&db, "notes", Body::Text, 1, &note);
    let forms = || -> Vec<(i64, i64, i64, String)> {
        let conn = rusqlite::Connection::open(&path).unwrap();
        let mut statement = conn
            .prepare(
                "SELECT count, last, last16, lower(hex(root)) FROM _jazz_lv_form \
                 WHERE id = ?1 AND key = X'' ORDER BY count",
            )
            .unwrap();
        statement
            .query_map([row(1).0.as_bytes().to_vec()], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
    for (at, insertion) in [(100, "éé"), (300, "x")] {
        note = with(&note, at, insertion);
        set_in(&db, "notes", Body::Text, 1, &note);
    }
    settle(&db);
    truncate(&db, 1);
    let once = forms();
    note = with(&note, 1000, "é");
    set_in(&db, "notes", Body::Text, 1, &note);
    settle(&db);
    truncate(&db, 1);
    assert_eq!((once, forms()), pinned_forms());
}

type Forms = Vec<(i64, i64, i64, String)>;

fn pinned_forms() -> (Forms, Forms) {
    let first = "e016991b075b615dfee4a0ce0a1f63273849fc6e7307c1924e4308b8a0b6a6f0";
    let second = "0000a95029c04113470e574f14f8dc9a7c1c118042e0bad6f1cf7532284fb116";
    (
        vec![(2, 301, 299, first.to_owned())],
        vec![
            (1, 1002, 999, second.to_owned()),
            (3, 1002, 999, second.to_owned()),
        ],
    )
}

/// The file is one the published 2.0.0-beta.11 wrote, with a note it
/// truncated and one that shares a record with a note it erased. Truncating
/// each stores it fresh, as a new version, which replicas receive, and both
/// read the same. Truncating once more changes nothing.
#[test]
fn a_store_truncated_by_beta_11_is_rewritten_by_the_next_truncation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("jazz.sqlite");
    std::fs::copy(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/truncated_by_beta_11/jazz.sqlite"),
        &path,
    )
    .unwrap();
    let (alices, bobs) = (text(10, 70 * 1024), text(11, 70 * 1024));
    let db = server_at(&path);
    let read = || (read_from(&db, "notes", 1), read_from(&db, "notes", 3));
    let notes = (Some(alices), Some(bobs));
    assert!(read() == notes);
    for n in [1, 3] {
        let before = version(&path, n);
        truncate(&db, n);
        let after = version(&path, n);
        assert!(after > before, "note {n}");
        truncate(&db, n);
        assert_eq!(version(&path, n), after, "note {n}");
    }
    assert_eq!(tables_with_mark(&path), Vec::<String>::new());
    assert!(read() == notes);
}

/// A read worker of a reopened store reads Alice's note, which is then
/// erased. Bob writes a note: the worker reads it as written, or leaves it
/// to the writer.
#[test]
fn a_read_worker_of_a_reopened_store_reads_new_notes() {
    for truncated in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jazz.sqlite");
        let (alices, bobs) = (text(23, LONG), text(24, LONG));
        let db = server_at(&path);
        insert_into(&db, "notes", Body::Text, 1, &alices);
        settle(&db);
        drop(db);

        let db = server_at(&path);
        let pool = Pool::new(&db, &path);
        assert!(pool.answer(&pool.ask(1)).as_ref() == Some(&alices));
        if truncated {
            truncate(&db, 1);
        }
        block_on(db.erase_rows("notes", &[row(1)])).unwrap();
        settle(&db);
        insert_into(&db, "notes", Body::Text, 2, &bobs);
        settle(&db);
        for n in 0..4 {
            let answer = pool.answer(&pool.ask(2));
            assert!(
                answer.is_none() || answer.as_ref() == Some(&bobs),
                "read {n}"
            );
            insert_into(&db, "notes", Body::Text, 50 + n, "short");
            settle(&db);
        }
    }
}

/// A note's history is truncated; then an edit takes a passage out, which
/// the text had from the start or got by an edit; then the history is
/// truncated again. The note reads as it does now, from the store and
/// through a read worker.
#[test]
fn a_truncation_after_an_edit_keeps_only_the_current_text() {
    for from_the_start in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jazz.sqlite");
        let db = server_at(&path);
        let note = text(28, LONG);
        let marked = with(&note, 500, MARK);
        if from_the_start {
            insert_into(&db, "notes", Body::Text, 1, &marked);
        } else {
            insert_into(&db, "notes", Body::Text, 1, &note);
            set_in(&db, "notes", Body::Text, 1, &marked);
        }
        settle(&db);
        let pool = Pool::new(&db, &path);
        truncate(&db, 1);
        assert!(pool.answer(&pool.ask(1)).is_none_or(|read| read == marked));
        assert!(!tables_with_mark(&path).is_empty());

        set_in(&db, "notes", Body::Text, 1, &note);
        settle(&db);
        truncate(&db, 1);
        settle(&db);
        assert_eq!(tables_with_mark(&path), Vec::<String>::new());
        for _ in 0..3 {
            assert!(pool.answer(&pool.ask(1)).is_none_or(|read| read == note));
        }
        drop((pool, db));
        assert!(read_from(&server_at(&path), "notes", 1) == Some(note));
    }
}

/// Alice builds an edit on a version offline, which a truncation removes.
/// She is told so if she may read the note; otherwise the refusal has no
/// reason, as without a truncation.
#[test]
fn a_refused_edit_gives_its_reason_to_a_writer_who_reads_the_row() {
    for (n, reason) in [(0, Some(Reason::BaseTruncated)), (1, None)] {
        let rules = read_and_allow_all_writes(PolicyExpr::Cmp {
            column: "n".to_owned(),
            op: CmpOp::Eq,
            value: PolicyValue::Literal(jazz::tools::Value::BigInt(0)),
        });
        let open = |node, who| {
            let config = config_with(node, who, Body::Text, rules.clone());
            block_on(Db::open(config)).unwrap()
        };
        let server = open(0, AuthorSubject::SYSTEM);
        block_on(server.set_authority()).unwrap();
        let alice = open(1, user(1));
        alice.track_upstream_rejections();
        join(&server, &alice, user(1));
        let _view = subscribe(&alice);
        let note = text(29, LONG);
        insert_into(&alice, "notes", Body::Text, 1, &note);
        pump(&server, &[&alice]);
        set_in(
            &alice,
            "notes",
            Body::Text,
            1,
            &with(&note, 500, "(offline)"),
        );

        set_in(&server, "notes", Body::Text, 1, &with(&note, 90, "(bob)"));
        block_on(server.update(
            "notes",
            row(1),
            BTreeMap::from([("n".to_owned(), Value::I64(n))]),
            Default::default(),
        ))
        .unwrap();
        settle(&server);
        truncate(&server, 1);
        join(&server, &alice, user(1));
        pump(&server, &[&alice]);
        let refused = alice.take_upstream_rejections();
        assert_eq!(refused.len(), 1);
        assert_eq!(refused[0].error.code, ErrorCode::WriteRejected);
        assert_eq!(refused[0].error.reason, reason);
    }
}

/// A note is truncated, deleted and truncated again, then restored and
/// truncated again. Each truncation after a deletion or a restoration keeps
/// one version besides its own.
#[test]
fn a_truncation_after_a_deletion_or_a_restoration_keeps_one_other_version() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("jazz.sqlite");
    let db = server_at(&path);
    let note = text(32, LONG);
    insert_into(&db, "notes", Body::Text, 1, &note);
    set_in(&db, "notes", Body::Text, 1, &with(&note, 90, "(edit)"));
    settle(&db);
    let kept = || -> i64 {
        rusqlite::Connection::open(&path)
            .unwrap()
            .query_row("SELECT count(*) FROM notes__h", [], |row| row.get(0))
            .unwrap()
    };
    truncate(&db, 1);
    assert_eq!(kept(), 1);
    block_on(db.delete("notes", row(1), Default::default())).unwrap();
    settle(&db);
    truncate(&db, 1);
    assert_eq!(kept(), 1);
    block_on(db.restore("notes", row(1), None, Default::default())).unwrap();
    settle(&db);
    truncate(&db, 1);
    assert_eq!(kept(), 1);
    assert!(read_from(&db, "notes", 1) == Some(with(&note, 90, "(edit)")));
}

/// A row is given the shared text and an edit the truncated row had, after
/// the search for the rows that name the record: it reads as before.
#[test]
fn a_row_given_a_removed_edit_after_the_search_keeps_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("jazz.sqlite");
    let db = server_at(&path);
    let note = text(25, LONG);
    let edited = with(&note, 500, MARK);
    insert_into(&db, "notes", Body::Text, 1, &note);
    set_in(&db, "notes", Body::Text, 1, &edited);
    set_in(&db, "notes", Body::Text, 1, &note);
    insert_into(&db, "notes", Body::Text, 2, &note);
    settle(&db);
    let mut work = db.truncation("notes", &[row(1)]);
    // Every step before the last: more, and the call would be done.
    for _ in 0..5 {
        assert_eq!(block_on(db.removal_step(&mut work)).unwrap(), None);
    }
    insert_into(&db, "notes", Body::Text, 3, &note);
    set_in(&db, "notes", Body::Text, 3, &edited);
    settle(&db);
    while block_on(db.removal_step(&mut work)).unwrap().is_none() {}
    settle(&db);
    drop(db);
    let db = server_at(&path);
    assert!(read_from(&db, "notes", 3) == Some(edited));
    for n in [1, 2] {
        assert!(read_from(&db, "notes", n).as_ref() == Some(&note));
    }
}

/// The published 2.0.0-beta.11 wrote both files: Alice went offline, edited
/// her note twice, and the server truncated its history. Truncating it once
/// or twice more keeps the version she built on: her edits apply.
#[test]
fn edits_made_offline_before_beta_11_truncated_apply_after_another_truncation() {
    let from =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/truncated_by_beta_11/offline");
    let mut note = text(26, 70 * 1024);
    for n in 0..3 {
        note = with(&note, 700 + n * 20_000, "(early)");
    }
    for n in 0..2 {
        note = with(&note, 60_000 - n * 40_000, "(offline)");
    }
    for times in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let [server, alice] = ["server.sqlite", "alice.sqlite"].map(|name| {
            std::fs::copy(from.join(name), dir.path().join(name)).unwrap();
            dir.path().join(name)
        });
        let db = server_at(&server);
        let config = config(1, user(1), Body::Text);
        let alice = block_on(Db::open_at(config, &alice, FileOptions::default())).unwrap();
        alice.track_upstream_rejections();
        let mut versions = vec![version(&server, 1)];
        for _ in 0..times {
            truncate(&db, 1);
            versions.push(version(&server, 1));
        }
        // The first call stores the note fresh; the second has nothing to do.
        versions.dedup();
        assert_eq!(versions.len(), 1 + times.min(1), "{times}");

        join(&db, &alice, user(1));
        let _view = subscribe(&alice);
        pump(&db, &[&alice]);
        assert_eq!(alice.take_upstream_rejections().len(), 0, "{times}");
        for db in [&db, &alice] {
            assert!(read_from(db, "notes", 1).as_ref() == Some(&note), "{times}");
        }
    }
}

/// Alice builds an edit on a version offline. Bob's edit and a truncation
/// remove that version: hers is refused with `base_truncated`.
#[test]
fn an_edit_built_on_a_removed_version_is_refused_with_its_reason() {
    let kind = Body::Text;
    let server = server(kind);
    let alice = open(1, user(1), kind);
    join(&server, &alice, user(1));
    let _view = subscribe(&alice);
    let note = text(27, LONG);
    insert_into(&alice, "notes", kind, 1, &note);
    pump(&server, &[&alice]);
    set_in(&alice, "notes", kind, 1, &with(&note, 500, "(offline)"));
    let bobs = with(&note, 90, "(bob)");
    set_in(&server, "notes", kind, 1, &bobs);
    settle(&server);
    truncate(&server, 1);
    join(&server, &alice, user(1));
    pump(&server, &[&alice]);
    let refused = alice.take_upstream_rejections();
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].error.reason, Some(Reason::BaseTruncated));
    for db in [&server, &alice] {
        assert!(read_from(db, "notes", 1).as_ref() == Some(&bobs));
    }
}

/// Numbers for one seed, the same on every run.
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        let s = &mut self.0;
        *s ^= *s << 13;
        *s ^= *s >> 7;
        *s ^= *s << 17;
        (*s >> 11) as usize % n.max(1)
    }

    /// Text with characters of one to four bytes.
    fn text(&mut self, len: usize) -> String {
        let mut text = String::new();
        while text.len() < len {
            text.push(['a', 'q', 'z', ' ', 'é', '漢', '🙂', '\n'][self.below(8)]);
        }
        text
    }

    /// `text` after an insertion, a deletion, a replacement, or a copy of
    /// one of its own parts.
    fn edit(&mut self, text: &str) -> String {
        let at = self.below(text.len() - 9000);
        let cut = |from: usize, len: usize, by: &str| {
            let (from, to) = (boundary(text, from), boundary(text, from + 5 + len));
            format!("{}{by}{}", &text[..from], &text[to..])
        };
        match self.below(6) {
            0 | 1 => {
                let len = 1 + self.below(20);
                with(text, at, &self.text(len))
            }
            2 => {
                let len = 300 + self.below(6000);
                with(text, at, &self.text(len))
            }
            3 => cut(at, 1 + self.below(200), ""),
            4 => {
                let len = self.below(4000);
                cut(at, len, &self.text(4000 - len))
            }
            _ => {
                let from = self.below(text.len() - 9000);
                let part = &text[boundary(text, from)..boundary(text, from + 3000)];
                with(text, at, part)
            }
        }
    }
}

/// Alice and, in some rounds, Bob edit a long note offline while its history
/// is truncated once or twice, before and after live edits. No edit is
/// refused, everyone ends with the same note, and it has the edits. Rounds
/// are random but fixed by their seed; in 21033 Alice's edits split a chunk
/// at a place an edit worked into the tree would not have.
#[test]
fn random_offline_edits_apply_over_a_truncated_value() {
    for seed in (0..24).chain([21033]) {
        random_round(seed, join);
    }
}

/// One round, with clients that connect through `join`.
pub(crate) fn random_round(seed: u64, join: fn(&Db, &Db, AuthorSubject)) {
    let mut random = Random((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let kind = BODIES[random.below(3)];
    let len = [20, 70, 150, 600][random.below(4)] * 1024;
    let (reconnect, both, live_after) =
        (random.below(2) == 0, random.below(3) == 0, random.below(4));
    let server = server(kind);
    let (alice, bob) = (open(1, user(1), kind), open(2, user(2), kind));
    join(&server, &alice, user(1));
    join(&server, &bob, user(2));
    let _views = (subscribe(&alice), subscribe(&bob));
    let sync = || pump(&server, &[&alice, &bob]);
    let set = |db: &Db, note: &str| set_in(db, "notes", kind, 1, note);
    let read = |db: &Db| read_from(db, "notes", 1).unwrap();

    let mut note = random.text(len);
    insert_into(&alice, "notes", kind, 1, &note);
    sync();
    for _ in 0..random.below(12) {
        note = with(&note, random.below(note.len()), "pre");
        set(&alice, &note);
        sync();
    }
    let at = random.below(note.len());
    set(&alice, &with(&note, at, MARK));
    sync();
    set(&alice, &note);
    sync();
    let truncations = 1 + random.below(2);
    if random.below(2) == 0 {
        truncate(&server, 1);
        if random.below(2) == 0 {
            sync();
        }
        for _ in 0..random.below(3) {
            note = with(&note, random.below(note.len()), "mid");
            set(&alice, &note);
            sync();
        }
        sync();
    }

    for _ in 0..1 + random.below(7) {
        note = random.edit(&note);
        set(&alice, &note);
    }
    let mut bobs = Vec::new();
    if both {
        let mut note = read(&bob);
        for n in 0..1 + random.below(4) {
            let token = format!("<bob{n}>");
            note = with(&note, random.below(note.len()), &token);
            set(&bob, &note);
            bobs.push(token);
        }
    }
    for _ in 0..truncations {
        truncate(&server, 1);
    }
    if reconnect {
        join(&server, &alice, user(1));
        join(&server, &bob, user(2));
    }
    sync();

    let case = format!("seed {seed} {kind:?} {len} bytes");
    for client in [&alice, &bob] {
        assert_eq!(client.take_upstream_rejections().len(), 0, "{case}");
    }
    let result = read(&server);
    let agree = || read(&server) == read(&alice) && read(&alice) == read(&bob);
    assert!(agree(), "{case}");
    // One person's note wins whole, unless the column merges text.
    let has_bobs = bobs.iter().all(|token| result.contains(token));
    assert!(
        if !both {
            result == note
        } else if kind == Body::MergedText {
            has_bobs
        } else {
            result == note || has_bobs
        },
        "{case}"
    );
    let mut note = result;
    for n in 0..live_after {
        note = random.edit(&note);
        set(if n % 2 == 0 { &alice } else { &bob }, &note);
        sync();
        assert!(agree() && read(&server) == note, "{case}, live edit {n}");
    }
}
