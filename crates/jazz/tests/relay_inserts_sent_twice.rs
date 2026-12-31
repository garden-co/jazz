//! A browser's shared worker (a relay) is replaced before it told a tab how
//! its new row ended. The tab sends the row again, and the new worker may
//! have it from the server by then. Only the server knows whether it is the
//! same commit, so the worker passes it on instead of refusing it.

use crate::common;
use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};
use jazz::db::*;
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{ColumnDescriptor, ColumnType, RowDescriptor, Schema, TableName, TableSchema};
use std::collections::BTreeMap;
use std::path::Path;

fn row() -> RowUuid {
    RowUuid::from_bytes([5; 16])
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn config(node: u8, author: AuthorSubject) -> DbConfig {
    let columns = RowDescriptor::new(vec![ColumnDescriptor::new("title", ColumnType::Text)]);
    let table = TableSchema::with_policies(columns, allow_all_policies());
    let schema = compile_schema(
        &[(TableName::new("notes"), table)]
            .into_iter()
            .collect::<Schema>(),
    );
    let node = NodeUuid::from_bytes([node; 16]);
    DbConfig::new(schema, DbIdentity { node, author })
}

fn open(node: u8, author: AuthorSubject, path: &Path) -> Db {
    block_on(Db::open_at(
        config(node, author),
        path,
        FileOptions::default(),
    ))
    .unwrap()
}

fn relay(node: u8, author: AuthorSubject, path: &Path) -> Db {
    // Its clock is past every write made before.
    std::thread::sleep(std::time::Duration::from_millis(3));
    let db = open(node, author, path);
    block_on(db.become_replica()).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(3));
    db
}

fn tab(node: u8) -> Db {
    let db = block_on(Db::open(config(node, alice()))).unwrap();
    block_on(db.set_non_durable_client());
    db.track_upstream_rejections();
    db
}

fn connect(client: &Db, server: &Db) -> Upstream {
    let (a, b) = duplex();
    let up = block_on(client.connect_upstream(a));
    block_on(server.accept_subscriber(b, alice())).unwrap();
    up
}

fn pump(dbs: &[&Db]) {
    for _ in 0..30 {
        for db in dbs.iter().chain(dbs.iter().rev()) {
            block_on(db.tick()).unwrap();
        }
    }
}

fn insert(db: &Db, title: &str) {
    let opts = InsertOptions {
        row_id: Some(row()),
        ..Default::default()
    };
    block_on(db.insert("notes", cell(title), opts)).unwrap();
}

fn update(db: &Db, title: &str) {
    block_on(db.update("notes", row(), cell(title), Default::default())).unwrap();
}

fn cell(title: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("title".to_owned(), Value::String(title.to_owned()))])
}

fn hold(db: &Db) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.subscribe(&query, ReadOpts::default())).unwrap()
}

fn title(db: &Db) -> Option<String> {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    assert!(rows.len() <= 1);
    match rows.first()?.cell("title")? {
        Value::String(title) => Some(title),
        other => panic!("{other:?}"),
    }
}

fn told(db: &Db) -> Vec<Option<Reason>> {
    (db.take_upstream_rejections().iter())
        .map(|r| r.error.reason)
        .collect()
}

/// A server, a tab that wrote `writes` of one row, and the relay that took
/// its first one's place, which has the server's rows.
struct Replaced {
    dir: tempfile::TempDir,
    server: Db,
    tab: Db,
    relay: Db,
    links: Vec<Upstream>,
    _lists: [SubscriptionStream; 2],
}

/// `saved`: the first relay uploaded the tab's writes, and was gone before
/// it could tell the tab. Else the server got `theirs` from someone else.
fn replaced(writes: &[&str], saved: bool, theirs: Option<&str>, author: AuthorSubject) -> Replaced {
    let dir = tempfile::tempdir().unwrap();
    let server = open(0, AuthorSubject::SYSTEM, &dir.path().join("server"));
    block_on(server.set_authority()).unwrap();
    let tab = tab(1);
    let held = hold(&tab);
    let first = relay(7, author, &dir.path().join("first"));
    let links = (connect(&first, &server), connect(&tab, &first));
    pump(&[&tab, &first, &server]);
    for (at, title) in writes.iter().enumerate() {
        if at == 0 {
            insert(&tab, title);
        } else {
            update(&tab, title);
        }
    }
    if saved {
        block_on(tab.tick()).unwrap();
        block_on(first.tick()).unwrap();
        block_on(server.tick()).unwrap();
        assert_eq!(title(&server).as_deref(), writes.last().copied());
    }
    drop(links);
    drop(first);
    if let Some(theirs) = theirs {
        insert(&server, theirs);
    }
    let relay = relay(8, author, &dir.path().join("second"));
    let list = hold(&relay);
    let links = vec![connect(&relay, &server)];
    pump(&[&relay, &server]);
    assert_eq!(title(&relay), title(&server));
    Replaced {
        dir,
        server,
        tab,
        relay,
        links,
        _lists: [held, list],
    }
}

impl Replaced {
    fn connect_tab(&mut self) {
        self.links.push(connect(&self.tab, &self.relay));
        pump(&[&self.tab, &self.relay, &self.server]);
    }

    /// Closes the relay's store and opens it again.
    fn reopen(&mut self) {
        self.relay = open(9, alice(), &self.dir.path().join("none"));
        self._lists[1] = hold(&self.relay);
        self.relay = relay(8, alice(), &self.dir.path().join("second"));
        self._lists[1] = hold(&self.relay);
    }

    #[track_caller]
    fn all_show(&self, expected: &str) {
        for db in [&self.server, &self.relay, &self.tab] {
            assert_eq!(title(db).as_deref(), Some(expected));
        }
    }
}

#[test]
fn a_saved_row_sent_again_is_not_refused() {
    for writes in [&["mine"][..], &["mine", "edited"], &["a", "b", "mine"]] {
        let mut r = replaced(writes, true, None, alice());
        r.connect_tab();
        assert_eq!(told(&r.tab), [], "{writes:?}");
        r.all_show(writes.last().unwrap());
        // Nothing is left waiting: later writes go through.
        update(&r.tab, "later");
        pump(&[&r.tab, &r.relay, &r.server]);
        assert_eq!(told(&r.tab), []);
        r.all_show("later");
    }
}

#[test]
fn a_long_text_sent_again_is_not_refused() {
    let long: String = (0..60_000).map(|n| format!("{n} ")).collect();
    let mut r = replaced(&[&long], true, None, alice());
    r.connect_tab();
    assert_eq!(told(&r.tab), []);
    r.all_show(&long);
}

#[test]
fn someone_elses_row_of_the_same_id_is_kept() {
    let long: String = (0..60_000).map(|n| format!("{n} ")).collect();
    for mine in ["mine", &long] {
        let mut r = replaced(&[mine], false, Some("theirs"), alice());
        r.connect_tab();
        assert_eq!(told(&r.tab), [Some(Reason::RowAlreadyExists)]);
        r.all_show("theirs");
        update(&r.tab, "later");
        pump(&[&r.tab, &r.relay, &r.server]);
        assert_eq!(told(&r.tab), []);
        r.all_show("later");
    }
}

#[test]
fn a_row_sent_again_offline_waits_for_the_server() {
    for (saved, theirs) in [(true, None), (false, Some("theirs"))] {
        let mut r = replaced(&["mine"], saved, theirs, alice());
        r.links.clear();
        r.links.push(connect(&r.tab, &r.relay));
        pump(&[&r.tab, &r.relay]);
        assert_eq!(told(&r.tab), []);
        assert_eq!(title(&r.tab).as_deref(), Some("mine"));
        // The relay restarts with it still waiting.
        r.links.clear();
        r.reopen();
        r.links.push(connect(&r.relay, &r.server));
        r.connect_tab();
        let refused = theirs.map(|_| Some(Reason::RowAlreadyExists));
        assert_eq!(told(&r.tab), Vec::from_iter(refused));
        r.all_show(theirs.unwrap_or("mine"));
    }
}

/// Another tab changed the row meanwhile, and the server has not heard yet.
#[test]
fn a_saved_row_another_tab_edits_is_not_refused() {
    let mut r = replaced(&["mine"], true, None, alice());
    let other = tab(2);
    let other_link = connect(&other, &r.relay);
    let _list = hold(&other);
    pump(&[&other, &r.relay, &r.server]);
    assert_eq!(title(&other), title(&r.server));
    r.links.clear();
    update(&other, "theirs");
    pump(&[&other, &r.relay]);
    r.links = vec![connect(&r.tab, &r.relay)];
    pump(&[&r.tab, &r.relay, &other]);
    r.links.push(connect(&r.relay, &r.server));
    pump(&[&r.tab, &r.relay, &other, &r.server]);
    assert_eq!(told(&r.tab), []);
    assert_eq!(told(&other), []);
    r.all_show("theirs");
    assert_eq!(title(&other).as_deref(), Some("theirs"));
    drop(other_link);
}

/// What the tab wrote over its row goes the same way: the relay does not
/// write it over someone else's row, nor show it to another tab.
#[test]
fn an_edit_of_a_row_passed_on_is_passed_on() {
    let mut r = replaced(&["mine", "edited"], false, Some("theirs"), alice());
    let other = tab(2);
    let _other_link = connect(&other, &r.relay);
    let _list = hold(&other);
    pump(&[&other, &r.relay, &r.server]);
    assert_eq!(title(&other), title(&r.server));
    r.links = vec![connect(&r.tab, &r.relay)];
    pump(&[&r.tab, &r.relay, &other]);
    assert_eq!(title(&r.relay).as_deref(), Some("theirs"));
    assert_eq!(title(&other).as_deref(), Some("theirs"));
    r.links.push(connect(&r.relay, &r.server));
    pump(&[&r.tab, &r.relay, &other, &r.server]);
    let refused = [Reason::RowAlreadyExists, Reason::PredecessorRejected];
    assert_eq!(told(&r.tab), refused.map(Some));
    r.all_show("theirs");
    assert_eq!(title(&other).as_deref(), Some("theirs"));
}

/// Offline, two tabs edit a row, and the earlier edit reaches the relay last:
/// it loses, but the relay has applied it. Later edits show in both tabs.
#[test]
fn an_edit_after_one_that_lost_shows_offline() {
    for reopened in [false, true] {
        let mut r = replaced(&["mine"], true, None, alice());
        r.connect_tab();
        r._lists[0] = hold(&r.tab);
        let other = tab(2);
        let mut other_link = connect(&other, &r.relay);
        let _list = hold(&other);
        pump(&[&r.tab, &other, &r.relay, &r.server]);
        r.links.clear();
        drop(other_link);
        update(&r.tab, "first");
        std::thread::sleep(std::time::Duration::from_millis(3));
        update(&other, "second");
        other_link = connect(&other, &r.relay);
        pump(&[&other, &r.relay]);
        r.links = vec![connect(&r.tab, &r.relay)];
        pump(&[&r.tab, &r.relay, &other]);
        if reopened {
            r.links.clear();
            drop(other_link);
            r.reopen();
            r.links = vec![connect(&r.tab, &r.relay)];
            other_link = connect(&other, &r.relay);
            pump(&[&r.tab, &r.relay, &other]);
        }
        for (writer, new) in [(&r.tab, "third"), (&other, "fourth")] {
            update(writer, new);
            pump(&[&r.tab, &r.relay, &other]);
            for db in [&r.tab, &r.relay, &other] {
                assert_eq!(title(db).as_deref(), Some(new), "reopened {reopened}");
            }
        }
        drop(other_link);
    }
}

/// An ordinary create of an id the relay has is still refused at once.
#[test]
fn a_new_row_of_a_taken_id_is_refused_at_once() {
    let mut r = replaced(&[], false, Some("theirs"), alice());
    insert(&r.tab, "mine");
    r.links.clear();
    r.links.push(connect(&r.tab, &r.relay));
    pump(&[&r.tab, &r.relay]);
    assert_eq!(told(&r.tab), [Some(Reason::RowAlreadyExists)]);
    assert_eq!(title(&r.tab).as_deref(), Some("theirs"));
}

/// A relay of several users checks what it passes on, so it still refuses.
#[test]
fn a_shared_relay_still_refuses_it() {
    let mut r = replaced(&["mine"], false, Some("theirs"), AuthorSubject::SYSTEM);
    r.links.clear();
    r.links.push(connect(&r.tab, &r.relay));
    pump(&[&r.tab, &r.relay]);
    assert_eq!(told(&r.tab), [Some(Reason::RowAlreadyExists)]);
}
