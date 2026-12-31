//! A long text or file travels in pieces: an edit of a part sends only the
//! changed ones and names the version the others are in. A relay that
//! lacks that version uploads the edit all the same, and nothing written
//! after it waits (jazz#6847).

use crate::common;
use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};
use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, LargeValueStagingPolicy, LargeValueUpdateSplice,
    ReadOpts, RemoteLinkHint, SubscriptionStream, Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{ColumnDescriptor, ColumnType, RowDescriptor, Schema, TableName, TableSchema};
use std::collections::BTreeMap;
use std::path::Path;

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn open(node: u8, author: AuthorSubject, path: &Path) -> Db {
    let columns = RowDescriptor::new(vec![
        ColumnDescriptor::new("text", ColumnType::Text),
        ColumnDescriptor::new("file", ColumnType::Bytea),
    ]);
    let table = TableSchema::with_policies(columns, allow_all_policies());
    let schema = compile_schema(
        &[(TableName::new("notes"), table)]
            .into_iter()
            .collect::<Schema>(),
    );
    let node = NodeUuid::from_bytes([node; 16]);
    let config = DbConfig::new(schema, DbIdentity { node, author });
    let db = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    db.track_upstream_rejections();
    db
}

/// Alice's relay, which keeps pushed pieces no write needs for no time.
fn open_relay(path: &Path) -> Db {
    let relay = open(3, alice(), path);
    relay.set_large_value_staging_policy(LargeValueStagingPolicy {
        max_age_ms: 0,
        ..Default::default()
    });
    relay
}

fn connect(client: &Db, server: &Db) -> Upstream {
    let (a, b) = duplex();
    let up = block_on(client.connect_upstream(a));
    block_on(server.accept_subscriber(b, alice())).unwrap();
    up
}

fn pump(dbs: &[&Db]) {
    for _ in 0..40 {
        for db in dbs.iter().chain(dbs.iter().rev()) {
            block_on(db.tick()).unwrap();
        }
    }
}

fn hold(db: &Db) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.subscribe(&query, ReadOpts::default())).unwrap()
}

/// `length` letters that repeat nowhere, so no two pieces are alike.
fn letters(seed: u64, length: usize) -> String {
    let mut x = seed;
    (0..length)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (b'a' + (x % 26) as u8) as char
        })
        .collect()
}

fn value(column: &str, content: &str) -> Value {
    match column {
        "text" => Value::String(content.to_owned()),
        _ => Value::Bytes(content.as_bytes().to_vec()),
    }
}

fn note(text: &str, file: &str) -> BTreeMap<String, Value> {
    BTreeMap::from(["text", "file"].map(|column| {
        let content = if column == "text" { text } else { file };
        (column.to_owned(), value(column, content))
    }))
}

fn cell(db: &Db, row: RowUuid, column: &str) -> Option<Value> {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    let found = rows.iter().find(|r| r.row_uuid() == row)?;
    found.cell(column)
}

/// What Alice's relay has of the note she edited.
#[derive(Clone, Copy, Debug, Default)]
enum RelayHas {
    #[default]
    Nothing,
    /// The note as it was before its long value last changed.
    Older,
    /// The note, but none of its long value's pieces: nobody read it there.
    NoPieces,
}

/// How Alice changes the long value.
#[derive(Clone, Copy, Debug, Default)]
enum Edit {
    /// Another 100,000 letters in its middle, written as a whole value.
    #[default]
    Middle,
    /// 200,000 letters at its end.
    Append,
    /// Forty short insertions, each its own write.
    Splices,
    /// She deletes the note, restores it, then changes the middle.
    AfterRestore,
}

impl Edit {
    /// Makes the edit on `old` in `tab`; the value it leaves.
    fn make(self, tab: &Db, row: RowUuid, column: &str, old: &str) -> String {
        let middle = || [&old[..150_000], &letters(9, 100_000), &old[250_000..]].concat();
        let write = |new: &str| {
            let cells = BTreeMap::from([(column.to_owned(), value(column, new))]);
            block_on(tab.update("notes", row, cells, Default::default())).unwrap();
        };
        match self {
            Edit::Middle => write(&middle()),
            Edit::Append => {
                let more = letters(9, 200_000);
                block_on(tab.append_value("notes", row, column, more.as_bytes().to_vec())).unwrap();
                return [old, &more].concat();
            }
            Edit::Splices => {
                let mut new = old.to_owned();
                for n in 0..40 {
                    let (at, insert) = (n * 9_000, format!("<{n}>"));
                    new.insert_str(at, &insert);
                    let splice = LargeValueUpdateSplice {
                        at: at as u64,
                        delete: 0,
                        insert: insert.into_bytes(),
                    };
                    block_on(tab.splice_value("notes", row, column, splice, Default::default()))
                        .unwrap();
                }
                return new;
            }
            Edit::AfterRestore => {
                block_on(tab.delete("notes", row, Default::default())).unwrap();
                block_on(tab.restore("notes", row, None, Default::default())).unwrap();
                write(&middle());
            }
        }
        middle()
    }
}

/// What Alice's edit goes through before the server answers.
#[derive(Clone, Copy, Debug, Default)]
struct Meanwhile {
    edit: Edit,
    relay_has: RelayHas,
    /// Her tab never returns to the relay.
    writer_gone: bool,
    /// The relay restarts before it reaches the server.
    restarts: bool,
    /// The server erases the note.
    erased: bool,
}

/// Alice edits a long value offline. Her relay lacks the
/// version she edited, or its pieces; another of her tabs then writes a short,
/// unrelated note:
///
/// ```text
/// Alice's tab ── changed pieces, edit ──► relay (lacks it) ──► server
/// other tab   ── a short note ──────────► relay ────────────► server
/// ```
///
/// Returns whether the server ends with her edit, and how often she was told
/// it was refused. The short note always lands.
fn edit_a_long_value(column: &str, meanwhile: Meanwhile) -> (bool, usize) {
    let case = format!("{column}, {meanwhile:?}");
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let server = open(0xc0, AuthorSubject::SYSTEM, &at("server"));
    block_on(server.set_authority()).unwrap();
    let tab = open(1, alice(), &at("tab"));
    block_on(tab.set_non_durable_client());
    let direct = connect(&tab, &server);
    let _view = hold(&tab);
    let first = letters(5, 400_000);
    let row = block_on(server.insert("notes", note(&first, &first), Default::default()))
        .unwrap()
        .row_uuid();
    let mut relay = open_relay(&at("relay"));
    let sync_relay = |relay: &Db, reads: bool| {
        let up = connect(relay, &server);
        let view = hold(relay);
        pump(&[relay, &server]);
        if reads {
            assert_eq!(cell(relay, row, column), Some(value(column, &first)));
        }
        drop(view);
        assert!(relay.detach_connection(&up));
    };
    if let RelayHas::Older = meanwhile.relay_has {
        sync_relay(&relay, true);
    }
    let old = [&letters(31, 150_000), &first[150_000..]].concat();
    block_on(server.update("notes", row, note(&old, &old), Default::default())).unwrap();
    if let RelayHas::NoPieces = meanwhile.relay_has {
        sync_relay(&relay, false);
    }
    pump(&[&tab, &server]);
    assert_eq!(cell(&tab, row, column), Some(value(column, &old)));
    assert!(tab.detach_connection(&direct));

    let new = meanwhile.edit.make(&tab, row, column, &old);

    block_on(relay.set_remote_link_hint(RemoteLinkHint::Failed));
    let to_relay = connect(&tab, &relay);
    pump(&[&tab, &relay]);
    let writes = match meanwhile.edit {
        Edit::Middle | Edit::Append => 1,
        Edit::Splices => 40,
        Edit::AfterRestore => 3,
    };
    assert_eq!(relay.pending_upload_count(), writes, "{case}: saved");
    block_on(relay.evict_expired_staged_large_values()).unwrap();
    if meanwhile.writer_gone {
        assert!(tab.detach_connection(&to_relay));
    }
    if meanwhile.restarts {
        block_on(relay.close()).unwrap();
        drop(relay);
        relay = open_relay(&at("relay"));
        block_on(relay.set_remote_link_hint(RemoteLinkHint::Failed));
        block_on(relay.evict_expired_staged_large_values()).unwrap();
        if !meanwhile.writer_gone {
            connect(&tab, &relay);
        }
    }
    if meanwhile.erased {
        block_on(server.erase_rows("notes", &[row])).unwrap();
    }

    let other = open(5, alice(), &at("other"));
    block_on(other.set_non_durable_client());
    let _to_relay = connect(&other, &relay);
    let short = block_on(other.insert("notes", note("short", "x"), Default::default()))
        .unwrap()
        .row_uuid();
    let _up = connect(&relay, &server);
    block_on(relay.set_remote_link_hint(RemoteLinkHint::Live));
    pump(&[&tab, &other, &relay, &server]);

    assert_eq!(relay.pending_upload_count(), 0, "{case}: nothing waits");
    let landed = cell(&server, short, "text");
    assert_eq!(
        landed,
        Some(value("text", "short")),
        "{case}: the short note"
    );
    let edited = cell(&server, row, column) == Some(value(column, &new));
    (edited, tab.take_upstream_rejections().len())
}

/// Alice's edit lands whole, whether her tab stays or the relay restarts, and
/// however long the server was out of reach.
#[test]
fn an_edit_in_the_middle_of_a_long_value_lands() {
    for column in ["text", "file"] {
        for relay_has in [RelayHas::Nothing, RelayHas::Older, RelayHas::NoPieces] {
            for (writer_gone, restarts) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                let meanwhile = Meanwhile {
                    relay_has,
                    writer_gone,
                    restarts,
                    ..Default::default()
                };
                let end = edit_a_long_value(column, meanwhile);
                assert_eq!(end, (true, 0), "{column}, {meanwhile:?}");
            }
        }
    }
}

/// So do an append, many small insertions, and an edit of a note she deleted
/// and restored, with her tab gone.
#[test]
fn every_kind_of_edit_of_a_long_value_lands() {
    for column in ["text", "file"] {
        for edit in [Edit::Append, Edit::Splices, Edit::AfterRestore] {
            for relay_has in [RelayHas::Nothing, RelayHas::Older, RelayHas::NoPieces] {
                for restarts in [false, true] {
                    let meanwhile = Meanwhile {
                        edit,
                        relay_has,
                        writer_gone: true,
                        restarts,
                        ..Default::default()
                    };
                    let end = edit_a_long_value(column, meanwhile);
                    assert_eq!(end, (true, 0), "{column}, {meanwhile:?}");
                }
            }
        }
    }
}

/// The server erased the note, and the pieces Alice did not change with it:
/// it refuses her edit, she hears of it, and nothing waits behind it.
#[test]
fn an_edit_of_an_erased_long_value_is_refused_and_told() {
    for column in ["text", "file"] {
        for relay_has in [RelayHas::Nothing, RelayHas::Older, RelayHas::NoPieces] {
            let meanwhile = Meanwhile {
                relay_has,
                erased: true,
                ..Default::default()
            };
            let end = edit_a_long_value(column, meanwhile);
            assert_eq!(end, (false, 1), "{column}, {meanwhile:?}");
        }
    }
}

/// Bob replaces a note's long value while Alice replaces it too; hers lands
/// last. Her tab, which has not heard that yet, puts Bob's value back. Her
/// relay knows his version, but nobody read its pieces there. With `then`,
/// her next edit changes that note again, or another one.
///
/// ```text
/// bob    ──his value──▶ server ──his version, no pieces──▶ relay ──▶ tab
/// tab    ──her value──▶ relay ──▶ server, which tells the relay
/// tab    ──his value back──▶ relay ──▶ server
/// ```
fn put_back(column: &str, hers: &str, hers_first: bool, then: Option<&str>) {
    let case = format!(
        "{column}, her {} characters written first: {hers_first}, then {then:?}",
        hers.len()
    );
    let dir = tempfile::tempdir().unwrap();
    let server = open(0xc0, AuthorSubject::SYSTEM, &dir.path().join("server"));
    block_on(server.set_authority()).unwrap();
    let relay = open_relay(&dir.path().join("relay"));
    let tab = open(1, alice(), &dir.path().join("tab"));
    block_on(tab.set_non_durable_client());
    let _up = connect(&relay, &server);
    let _down = connect(&tab, &relay);
    let _shown = hold(&tab);
    let [edited, other] = [letters(5, 150_000), "short".to_owned()].map(|content| {
        let cells = note(&content, &content);
        block_on(server.insert("notes", cells, Default::default()))
            .unwrap()
            .row_uuid()
    });
    pump(&[&tab, &relay, &server]);
    let set = |db: &Db, row: RowUuid, content: &str| {
        let cells = BTreeMap::from([(column.to_owned(), value(column, content))]);
        block_on(db.update("notes", row, cells, Default::default())).unwrap();
    };

    let his = letters(77, 150_000);
    if hers_first {
        set(&tab, edited, hers);
    }
    set(&server, edited, &his);
    if !hers_first {
        set(&tab, edited, hers);
    }
    block_on(server.tick()).unwrap();
    pump(&[&tab, &relay]);
    pump(&[&relay, &server]);
    assert_eq!(cell(&server, edited, column), Some(value(column, hers)));

    set(&tab, edited, &his);
    match then {
        Some("the same note") => set(&tab, edited, "later"),
        Some(_) => set(&tab, other, "later"),
        None => {}
    }
    pump(&[&tab, &relay, &server]);

    let refused = tab.take_upstream_rejections();
    assert!(refused.is_empty(), "{case}: refused {refused:?}");
    let same = then == Some("the same note");
    let expected = [
        if same { "later" } else { &his },
        if then == Some("another note") {
            "later"
        } else {
            "short"
        },
    ];
    for db in [&server, &tab] {
        let ends = [edited, other].map(|row| cell(db, row, column));
        let expected = expected.map(|content| Some(value(column, content)));
        assert!(ends == expected, "{case}: ends differently");
    }
    assert_eq!(relay.pending_upload_count(), 0, "{case}");
}

/// Alice's tab puts back a long value Bob wrote. It lands, and so does what
/// she writes next, though her relay has none of its pieces.
#[test]
fn a_long_value_put_back_lands_through_a_relay_that_never_read_it() {
    for column in ["text", "file"] {
        for hers in ["short", &letters(9, 150_000)] {
            for hers_first in [true, false] {
                for then in [None, Some("the same note"), Some("another note")] {
                    put_back(column, hers, hers_first, then);
                }
            }
        }
    }
}
