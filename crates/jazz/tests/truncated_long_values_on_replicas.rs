//! What replicas keep of a long value after a history truncation (SPEC 4
//! §4.10, SPEC 19): they store it fresh, as the authority does
//! (`truncated_long_values.rs`), and edits built on the earlier form still
//! apply.
//!
//! How a value is stored has no effect a public read shows, so these tests
//! look for a mark in the replica's SQLite file.

use jazz_types::legacy_test_future::ResultFutureExt;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::rc::Rc;

use jazz::db::{
    Db, FileOptions, FrameJoiner, ReadOpts, ReadTier, Reason, SyncMessage, Transport,
    TransportError, block_on, encode_frames_for_peer,
};
use jazz::ids::AuthorSubject;
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{CmpOp, PolicyExpr, PolicyValue, TablePolicies};
use jazz::wire::{WireFeatures, current_wire_features};

use crate::common::allow_all_policies;
use crate::truncated_long_values::{
    BODIES, Body, LONG, MARK, config_with, insert_into, pump, random_round, read_from, row, server,
    set_in, settle, subscribe, tables_with_mark, text, truncate, user, with,
};

/// A link that encodes what it carries, with every current wire feature.
struct Link {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
}

impl Transport for Link {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        let mut joiner = FrameJoiner::default();
        for frame in encode_frames_for_peer(message, self.features())? {
            if let Some(message) = joiner.push(&frame)? {
                self.out.borrow_mut().push_back(message);
            }
        }
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> WireFeatures {
        current_wire_features()
    }
}

/// Connect `client` to `server` as `who`; a client connected before
/// reconnects.
fn join(server: &Db, client: &Db, who: AuthorSubject) {
    let (up, down) = (Rc::default(), Rc::default());
    let link = |out: &Rc<_>, inbound: &Rc<_>| {
        Box::new(Link {
            out: Rc::clone(out),
            inbound: Rc::clone(inbound),
        })
    };
    let _ = block_on(client.connect_upstream(link(&up, &down)));
    server.accept_subscriber(link(&down, &up), who).unwrap();
}

/// The replica of `who` in the file at `path`.
fn replica_with(path: &Path, node: u8, who: AuthorSubject, kind: Body, rules: TablePolicies) -> Db {
    let config = config_with(node, who, kind, rules);
    let db = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    db.track_upstream_rejections();
    db
}

fn replica(path: &Path, node: u8, who: AuthorSubject, kind: Body) -> Db {
    replica_with(path, node, who, kind, allow_all_policies())
}

/// Give note `n` the mark and take it out again, synced each time.
fn edit_twice(server: &Db, clients: &[&Db], kind: Body, n: u32, note: &str) {
    set_in(server, "notes", kind, n, &with(note, 500, MARK));
    pump(server, clients);
    set_in(server, "notes", kind, n, note);
    pump(server, clients);
}

fn clean(path: &Path) -> bool {
    tables_with_mark(path).is_empty()
}

/// The rows the replica at `path` has yet to store fresh.
fn queued(path: &Path) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row("SELECT count(*) FROM _jazz_lv_tidy_row", [], |r| r.get(0))
        .unwrap_or(0)
}

/// Bob has a long note when the backend truncates its history: he is
/// connected; or away, and back before or after the note's next edit. His
/// replica then has the note as the server has it, stored fresh, and edits
/// of either side go on over it, also after he reopens it.
#[test]
fn a_replica_stores_a_truncated_value_fresh() {
    for kind in BODIES {
        for case in ["connected", "away", "away until the next edit"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("bob.sqlite");
            let server = server(kind);
            let bob = replica(&path, 2, user(2), kind);
            join(&server, &bob, user(2));
            let view = subscribe(&bob);
            let mut note = text(20, LONG);
            insert_into(&server, "notes", kind, 1, &note);
            pump(&server, &[&bob]);
            edit_twice(&server, &[&bob], kind, 1, &note);
            assert!(!clean(&path));

            truncate(&server, 1);
            if case == "away until the next edit" {
                note = with(&note, 900, "(next)");
                set_in(&server, "notes", kind, 1, &note);
                settle(&server);
            }
            if case != "connected" {
                join(&server, &bob, user(2));
            }
            pump(&server, &[&bob]);
            assert_eq!(
                tables_with_mark(&path),
                Vec::<String>::new(),
                "{kind:?} {case}"
            );
            assert!(read_from(&bob, "notes", 1).as_ref() == Some(&note));

            drop((view, bob));
            let bob = replica(&path, 2, user(2), kind);
            join(&server, &bob, user(2));
            let _view = subscribe(&bob);
            for n in 0..4 {
                note = with(&note, 70_000 - n * 9_000, "(later)");
                set_in(
                    if n % 2 == 0 { &bob } else { &server },
                    "notes",
                    kind,
                    1,
                    &note,
                );
                pump(&server, &[&bob]);
            }
            assert_eq!(bob.take_upstream_rejections().len(), 0);
            for db in [&server, &bob] {
                assert!(read_from(db, "notes", 1).as_ref() == Some(&note));
            }
        }
    }
}

/// A tab reads through an edge, in rounds that leave the tab, both, or
/// neither away while the backend truncates the note's history. The tab made
/// edits offline over the form before: they apply on the edge and the
/// server, and tab and edge store the note fresh.
///
/// ```
/// tab ──► edge ──► server (truncate)
/// ```
#[test]
fn edits_made_offline_apply_through_an_edge_that_stored_the_value_fresh() {
    for kind in BODIES {
        for (tab_away, edge_away) in [(false, false), (true, false), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let paths = ["edge", "tab"].map(|name| dir.path().join(name));
            let server = server(kind);
            let edge = replica(&paths[0], 5, AuthorSubject::SYSTEM, kind);
            let tab = replica(&paths[1], 6, user(1), kind);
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
            let mut note = text(21, LONG);
            insert_into(&tab, "notes", kind, 1, &note);
            sync();
            for body in [with(&note, 500, MARK), note.clone()] {
                set_in(&tab, "notes", kind, 1, &body);
                sync();
            }
            if tab_away {
                for n in 0..3 {
                    note = with(&note, 4000 + n * 9, "(offline)");
                    set_in(&tab, "notes", kind, 1, &note);
                }
            }
            truncate(&server, 1);
            if !edge_away {
                pump(&server, &[&edge]);
                assert!(clean(&paths[0]) || tab_away);
            }
            if tab_away {
                join(&edge, &tab, user(1));
            }
            sync();
            let case = format!("{kind:?}, tab away {tab_away}, edge away {edge_away}");
            assert_eq!(tab.take_upstream_rejections().len(), 0, "{case}");
            for path in &paths {
                assert_eq!(tables_with_mark(path), Vec::<String>::new(), "{case}");
            }
            note = with(&note, 60_000, "(after)");
            set_in(&tab, "notes", kind, 1, &note);
            sync();
            for db in [&server, &edge, &tab] {
                assert!(read_from(db, "notes", 1).as_ref() == Some(&note), "{case}");
            }
        }
    }
}

/// A tab has an edit it has not sent when the backend truncates the note's
/// history: over the note as it is, or over a version that the truncation
/// removes, so that the edit is refused. Once it settles, the tab and its
/// edge have the note stored fresh, also when the tab closes in between, and when another
/// note was given the same text.
///
/// ```
/// tab ──► edge ──► server (truncate)
/// ```
#[test]
fn a_replica_with_an_unsent_edit_stores_the_value_fresh_once_it_settles() {
    for kind in BODIES {
        for (shared, reopened, theirs) in [
            (false, false, false),
            (false, true, false),
            (true, false, false),
            (false, false, true),
            (true, true, true),
        ] {
            let case = format!("{kind:?}, shared {shared}, reopened {reopened}, theirs {theirs}");
            let dir = tempfile::tempdir().unwrap();
            let paths = ["edge", "tab"].map(|name| dir.path().join(name));
            let server = server(kind);
            let edge = replica(&paths[0], 5, AuthorSubject::SYSTEM, kind);
            let mut tab = replica(&paths[1], 6, user(1), kind);
            join(&server, &edge, AuthorSubject::SYSTEM);
            join(&edge, &tab, user(1));
            let mut view = subscribe(&tab);
            let sync = |tab: &Db| {
                for _ in 0..3 {
                    pump(&edge, &[tab]);
                    pump(&server, &[&edge]);
                }
                pump(&edge, &[tab]);
            };
            let note = text(24, LONG);
            let notes: &[u32] = if shared { &[1, 2] } else { &[1] };
            for n in notes {
                insert_into(&tab, "notes", kind, *n, &note);
            }
            sync(&tab);
            for body in [with(&note, 500, MARK), note.clone()] {
                for n in notes {
                    set_in(&tab, "notes", kind, *n, &body);
                }
                sync(&tab);
            }

            let own = with(&note, 4000, "(own)");
            set_in(&tab, "notes", kind, 1, &own);
            if theirs {
                set_in(&server, "notes", kind, 1, &with(&note, 90, "(theirs)"));
                settle(&server);
            }
            for n in notes {
                truncate(&server, *n);
            }
            if reopened {
                drop(view);
                drop(tab);
                tab = replica(&paths[1], 6, user(1), kind);
                join(&edge, &tab, user(1));
                view = subscribe(&tab);
            }
            sync(&tab);
            sync(&tab);
            for path in &paths {
                assert_eq!(tables_with_mark(path), Vec::<String>::new(), "{case}");
            }
            let expected = read_from(&server, "notes", 1).unwrap();
            assert!(theirs || expected == own, "{case}");
            for db in [&edge, &tab] {
                assert!(
                    read_from(db, "notes", 1).as_ref() == Some(&expected),
                    "{case}"
                );
            }
            let after = with(&expected, 60_000, "(after)");
            set_in(&tab, "notes", kind, 1, &after);
            sync(&tab);
            // With a later version on the server, the truncation removed the
            // one the tab's edit was built on.
            let refused = tab.take_upstream_rejections().len();
            assert_eq!(refused, usize::from(theirs), "{case}");
            assert!(
                read_from(&server, "notes", 1).as_ref() == Some(&after),
                "{case}"
            );
            drop(view);
        }
    }
}

/// Bob edits a note offline that has no edits yet, while the server edits
/// it too. All arrive, and then the history is truncated: his replica has
/// the note stored fresh, without the edits only it held.
#[test]
fn a_replica_with_edits_made_at_the_same_time_stores_the_value_fresh() {
    for kind in BODIES {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bob.sqlite");
        let server = server(kind);
        let bob = replica(&path, 2, user(2), kind);
        join(&server, &bob, user(2));
        let _view = subscribe(&bob);
        let note = text(27, LONG);
        for n in [1, 2] {
            insert_into(&server, "notes", kind, n, &note);
        }
        pump(&server, &[&bob]);
        for body in [with(&note, 500, MARK), note.clone()] {
            set_in(&bob, "notes", kind, 1, &body);
        }
        set_in(&server, "notes", kind, 1, &with(&note, 90, "(server)"));
        pump(&server, &[&bob]);
        truncate(&server, 1);
        pump(&server, &[&bob]);
        assert_eq!(tables_with_mark(&path), Vec::<String>::new(), "{kind:?}");
        for n in [1, 2] {
            assert!(read_from(&bob, "notes", n) == read_from(&server, "notes", n));
        }
        assert!(read_from(&bob, "notes", 2) == Some(note), "{kind:?}");
    }
}

/// The server refuses an edit Bob made to a note, and then its history is
/// truncated: his replica has the note stored fresh. So it does when the
/// note had no edits before, and another note has the same text.
#[test]
fn a_replica_with_a_refused_edit_stores_the_value_fresh() {
    let kind = Body::Text;
    for edited_before in [true, false] {
        let rules = allow_all_policies().with_update(
            Some(PolicyExpr::Cmp {
                column: "n".to_owned(),
                op: CmpOp::Eq,
                value: PolicyValue::Literal(jazz::tools::Value::BigInt(0)),
            }),
            PolicyExpr::True,
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bob.sqlite");
        let server = config_with(0, AuthorSubject::SYSTEM, kind, rules);
        let server = block_on(Db::open(server)).unwrap();
        block_on(server.set_authority()).unwrap();
        let bob = replica(&path, 2, user(2), kind);
        join(&server, &bob, user(2));
        let _view = subscribe(&bob);
        let note = text(25, LONG);
        for n in [1, 2] {
            insert_into(&server, "notes", kind, n, &note);
        }
        pump(&server, &[&bob]);
        if edited_before {
            edit_twice(&server, &[&bob], kind, 1, &note);
        }
        let closed = BTreeMap::from([("n".to_owned(), Value::I64(1))]);
        block_on(server.update("notes", row(1), closed, Default::default())).unwrap();
        pump(&server, &[&bob]);

        set_in(&bob, "notes", kind, 1, &with(&note, 4000, MARK));
        pump(&server, &[&bob]);
        assert_eq!(bob.take_upstream_rejections().len(), 1);
        truncate(&server, 1);
        pump(&server, &[&bob]);
        // Bob's app can still look at the refused edit itself.
        assert_eq!(
            tables_with_mark(&path),
            ["_jazz_rejected_deltas"],
            "edited before: {edited_before}"
        );
        for n in [1, 2] {
            assert!(read_from(&bob, "notes", n).as_ref() == Some(&note));
        }
    }
}

/// A tab puts a note's earlier text back offline, while the backend
/// truncates the note's history and the edge takes that in. The edit reuses
/// content of a version that is gone: it is refused with a reason, as on
/// the server, and tab and edge have the note as the server does. Another
/// edit then applies.
#[test]
fn an_edit_reusing_a_removed_version_is_refused_through_an_edge() {
    for kind in BODIES {
        let dir = tempfile::tempdir().unwrap();
        let paths = ["edge", "tab"].map(|name| dir.path().join(name));
        let server = server(kind);
        let edge = replica(&paths[0], 5, AuthorSubject::SYSTEM, kind);
        let tab = replica(&paths[1], 6, user(1), kind);
        join(&server, &edge, AuthorSubject::SYSTEM);
        join(&edge, &tab, user(1));
        let _views = (subscribe(&edge), subscribe(&tab));
        let sync = || {
            for _ in 0..3 {
                pump(&edge, &[&tab]);
                pump(&server, &[&edge]);
            }
            pump(&edge, &[&tab]);
        };
        let first = text(26, LONG);
        insert_into(&server, "notes", kind, 1, &first);
        sync();
        let mut note = first.clone();
        for at in [500, 60_000] {
            note = with(&note, at, "(typed)");
            set_in(&server, "notes", kind, 1, &note);
            sync();
        }

        set_in(&tab, "notes", kind, 1, &first);
        truncate(&server, 1);
        pump(&server, &[&edge]);
        join(&edge, &tab, user(1));
        sync();
        let refused = tab.take_upstream_rejections();
        assert_eq!(refused.len(), 1, "{kind:?}");
        assert_eq!(refused[0].error.reason, Some(Reason::BaseTruncated));
        for db in [&server, &edge, &tab] {
            assert!(
                read_from(db, "notes", 1).as_ref() == Some(&note),
                "{kind:?}"
            );
        }
        note = with(&note, 9_000, "(after)");
        set_in(&tab, "notes", kind, 1, &note);
        sync();
        assert!(read_from(&server, "notes", 1) == Some(note), "{kind:?}");
    }
}

/// Two notes were given one text, and share its record on Bob's replica
/// too. One is edited, then its history is truncated, it is erased, or it
/// leaves Bob's replica. The other stays as it was.
#[test]
fn a_value_shared_with_a_row_that_changes_or_leaves_stays() {
    for leaves in ["truncated", "erased", "evicted"] {
        let kind = Body::Text;
        let rules = allow_all_policies().with_select(PolicyExpr::Cmp {
            column: "n".to_owned(),
            op: CmpOp::Eq,
            value: PolicyValue::Literal(jazz::tools::Value::BigInt(0)),
        });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bob.sqlite");
        let server = block_on(Db::open(config_with(
            0,
            AuthorSubject::SYSTEM,
            kind,
            rules.clone(),
        )))
        .unwrap();
        block_on(server.set_authority()).unwrap();
        let bob = replica_with(&path, 2, user(2), kind, rules);
        join(&server, &bob, user(2));
        let _view = subscribe(&bob);
        let note = text(22, LONG);
        insert_into(&server, "notes", kind, 1, &note);
        insert_into(&server, "notes", kind, 2, &note);
        pump(&server, &[&bob]);
        let kept = with(&note, 700, "(kept)");
        for n in [1, 2] {
            set_in(&server, "notes", kind, n, &kept);
            pump(&server, &[&bob]);
        }
        edit_twice(&server, &[&bob], kind, 1, &kept);
        assert!(!clean(&path));

        match leaves {
            "truncated" => truncate(&server, 1),
            "erased" => drop(block_on(server.erase_rows("notes", &[row(1)])).unwrap()),
            _ => drop(
                block_on(server.update(
                    "notes",
                    row(1),
                    BTreeMap::from([("n".to_owned(), Value::I64(1))]),
                    Default::default(),
                ))
                .unwrap(),
            ),
        }
        pump(&server, &[&bob]);
        assert_eq!(tables_with_mark(&path), Vec::<String>::new(), "{leaves}");
        let first = (leaves == "truncated").then_some(&kept);
        assert!(read_from(&bob, "notes", 1).as_ref() == first, "{leaves}");
        assert!(
            read_from(&bob, "notes", 2).as_ref() == Some(&kept),
            "{leaves}"
        );
        let own = with(&kept, 90, "(own)");
        set_in(&bob, "notes", kind, 2, &own);
        pump(&server, &[&bob]);
        for db in [&server, &bob] {
            assert!(read_from(db, "notes", 2).as_ref() == Some(&own), "{leaves}");
        }
    }
}

/// Bob never opened the note, so his replica does not have its chunks when
/// the truncation arrives. It reads the note once he opens it, and an edit
/// he makes to another field meanwhile is kept.
#[test]
fn a_replica_without_the_chunks_of_a_truncated_value_reads_it() {
    for kind in BODIES {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bob.sqlite");
        let server = server(kind);
        let bob = replica(&path, 2, user(2), kind);
        join(&server, &bob, user(2));
        let numbers = Query::from("notes").select(["n"]);
        let numbers = bob.prepare_query(&numbers).unwrap();
        let _view = block_on(bob.subscribe(&numbers, ReadOpts::default())).unwrap();
        let note = text(33, LONG);
        insert_into(&server, "notes", kind, 1, &note);
        let edited = with(&note, 500, MARK);
        set_in(&server, "notes", kind, 1, &edited);
        pump(&server, &[&bob]);
        set_in(&server, "notes", kind, 1, &note);
        pump(&server, &[&bob]);
        assert_eq!(chunks(&path), 0, "{kind:?}");
        assert!(!clean(&path), "{kind:?}");

        truncate(&server, 1);
        block_on(bob.update(
            "notes",
            row(1),
            BTreeMap::from([("n".to_owned(), Value::I64(7))]),
            Default::default(),
        ))
        .unwrap();
        pump(&server, &[&bob]);
        assert_eq!(tables_with_mark(&path), Vec::<String>::new(), "{kind:?}");
        let query = bob.prepare_query(&Query::from("notes")).unwrap();
        for _ in 0..20 {
            // The first read asks the server for the chunks.
            let _ = block_on(bob.all(&query, local_read()));
            pump(&server, &[&bob]);
        }
        for db in [&server, &bob] {
            let read = read_from(db, "notes", 1);
            assert!(read.as_ref() == Some(&note), "{kind:?}");
            let rows = block_on(db.all(
                &db.prepare_query(&Query::from("notes")).unwrap(),
                local_read(),
            ))
            .unwrap();
            assert_eq!(rows[0].cell("n"), Some(Value::I64(7)), "{kind:?}");
        }
    }
}

/// The chunks the replica at `path` has.
fn chunks(path: &Path) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row("SELECT count(*) FROM _jazz_lv_node", [], |r| r.get(0))
        .unwrap()
}

fn local_read() -> ReadOpts {
    ReadOpts {
        tier: ReadTier::LocalOnly,
        ..Default::default()
    }
}

/// More rows share a text than a replica reads one by one. The history of
/// one is truncated while Bob makes edits to another, which the server does
/// not take yet. Once it has, the record has only the edits rows use, and
/// every row reads as on the server.
#[test]
fn a_value_many_rows_share_is_stored_fresh_after_unsent_edits() {
    let kind = Body::Text;
    for rows in [3, 1_100] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bob.sqlite");
        let server = server(kind);
        let bob = replica(&path, 2, user(2), kind);
        join(&server, &bob, user(2));
        let _view = subscribe(&bob);
        let note = text(23, LONG);
        for n in 1..=rows {
            insert_into(&server, "notes", kind, n, &note);
        }
        pump(&server, &[&bob]);
        edit_twice(&server, &[&bob], kind, 1, &note);
        assert!(!clean(&path));

        truncate(&server, 1);
        let mut own = note.clone();
        for _ in 0..20 {
            own = with(&own, 90, "(own)");
            set_in(&bob, "notes", kind, 2, &own);
            block_on(bob.tick()).unwrap();
        }
        assert!(read_from(&bob, "notes", 2).as_ref() == Some(&own));
        pump(&server, &[&bob]);
        assert_eq!(tables_with_mark(&path), Vec::<String>::new(), "{rows} rows");
        for db in [&server, &bob] {
            assert!(read_from(db, "notes", 2).as_ref() == Some(&own));
            for n in [1, 3, rows] {
                assert!(read_from(db, "notes", n).as_ref() == Some(&note), "row {n}");
            }
        }
    }
}

/// Bob closes his replica when it received the truncation of many notes but
/// has stored few of them fresh. It goes on when he opens it again, without
/// a connection.
#[test]
fn a_replica_that_closed_early_goes_on_when_it_reopens() {
    const NOTES: u32 = 24;
    let kind = Body::Text;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let server = server(kind);
    let bob = replica(&path, 2, user(2), kind);
    join(&server, &bob, user(2));
    let view = subscribe(&bob);
    let note = |n: u32| text(30 + u64::from(n), LONG);
    for n in 0..NOTES {
        insert_into(&server, "notes", kind, n, &note(n));
        set_in(&server, "notes", kind, n, &with(&note(n), 500, MARK));
        pump(&server, &[&bob]);
        set_in(&server, "notes", kind, n, &note(n));
    }
    pump(&server, &[&bob]);
    let ids: Vec<_> = (0..NOTES).map(row).collect();
    block_on(server.truncate_history("notes", &ids)).unwrap();
    settle(&server);
    for _ in 0..100 {
        if queued(&path) > 0 {
            break;
        }
        block_on(bob.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
    assert!(queued(&path) > 0 && !clean(&path));
    drop((view, bob));

    let bob = replica(&path, 2, user(2), kind);
    for _ in 0..NOTES {
        block_on(bob.tick()).unwrap();
    }
    assert_eq!(tables_with_mark(&path), Vec::<String>::new());
    for n in 0..NOTES {
        assert!(read_from(&bob, "notes", n) == Some(note(n)));
    }
}

/// Later versions go on with what a replica stored as left to do: the rows
/// by stored table, id and branch key, and the shared records by their id,
/// with a row that named each.
#[test]
fn the_stored_list_of_what_is_left_to_do_is_pinned() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bob.sqlite");
    let kind = Body::Text;
    let server = server(kind);
    let bob = replica(&path, 2, user(2), kind);
    join(&server, &bob, user(2));
    let view = subscribe(&bob);
    for n in [1, 2] {
        insert_into(&server, "notes", kind, n, &text(34, LONG));
    }
    edit_twice(&server, &[&bob], kind, 1, &text(34, LONG));
    truncate(&server, 1);
    pump(&server, &[&bob]);
    drop((view, bob));
    let conn = rusqlite::Connection::open(&path).unwrap();
    let tables: Vec<String> = conn
        .prepare(
            "SELECT sql FROM sqlite_master WHERE name LIKE '\\_jazz\\_lv\\_tidy%' ESCAPE '\\' \
             ORDER BY name",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(
        tables,
        [
            "CREATE TABLE _jazz_lv_tidy_epoch (id INTEGER PRIMARY KEY, tbl TEXT NOT NULL, \
             row BLOB NOT NULL)",
            "CREATE TABLE _jazz_lv_tidy_row (tbl TEXT NOT NULL, id BLOB NOT NULL, \
             key BLOB NOT NULL, PRIMARY KEY (tbl, id, key)) WITHOUT ROWID",
        ]
    );
    // As an earlier session left it: a row and a record, both done since.
    conn.execute(
        "INSERT INTO _jazz_lv_tidy_row (tbl, id, key) VALUES ('notes', ?1, X'')",
        [row(1).0.as_bytes().to_vec()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO _jazz_lv_tidy_epoch (id, tbl, row) VALUES (1, 'notes', ?1)",
        [row(2).0.as_bytes().to_vec()],
    )
    .unwrap();
    drop(conn);
    let bob = replica(&path, 2, user(2), kind);
    settle(&bob);
    assert_eq!(queued(&path), 0);
    let records: i64 = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row("SELECT count(*) FROM _jazz_lv_tidy_epoch", [], |r| r.get(0))
        .unwrap();
    assert_eq!(records, 0);
    assert!(read_from(&bob, "notes", 2) == Some(text(34, LONG)));
}

/// Bob's replica has truncated notes and nothing queued. It stores a note
/// fresh when it reads the note from the server again.
#[test]
fn a_replica_with_nothing_queued_stores_a_value_fresh_as_it_reads_it() {
    const NOTES: u32 = 24;
    for kind in BODIES {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bob.sqlite");
        let server = server(kind);
        let bob = replica(&path, 2, user(2), kind);
        join(&server, &bob, user(2));
        let view = subscribe(&bob);
        // The last one a tick comes to has the mark.
        let note = |n: u32| text(60 + u64::from(n), LONG);
        for n in 1..=NOTES {
            let part = if n == NOTES { MARK } else { "(part)" };
            insert_into(&server, "notes", kind, n, &note(n));
            pump(&server, &[&bob]);
            set_in(&server, "notes", kind, n, &with(&note(n), 500, part));
            pump(&server, &[&bob]);
            set_in(&server, "notes", kind, n, &note(n));
        }
        pump(&server, &[&bob]);
        let ids: Vec<_> = (1..=NOTES).map(row).collect();
        block_on(server.truncate_history("notes", &ids)).unwrap();
        settle(&server);
        for _ in 0..100 {
            if queued(&path) > 0 {
                break;
            }
            block_on(bob.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        drop((view, bob));
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("DROP TABLE _jazz_lv_tidy_row; DROP TABLE _jazz_lv_tidy_epoch;")
            .unwrap();

        assert!(!clean(&path), "{kind:?}");

        let bob = replica(&path, 2, user(2), kind);
        join(&server, &bob, user(2));
        let _view = subscribe(&bob);
        pump(&server, &[&bob]);
        assert_eq!(tables_with_mark(&path), Vec::<String>::new(), "{kind:?}");
        for n in 1..=NOTES {
            assert!(read_from(&bob, "notes", n) == Some(note(n)));
        }
    }
}

/// Alice and, in some rounds, Bob edit a long note offline while its history
/// is truncated, as in `truncated_long_values.rs`, over links on which
/// replicas store the value fresh too.
#[test]
fn random_offline_edits_apply_over_a_value_stored_fresh() {
    for seed in 0..24 {
        random_round(seed, join);
    }
}
