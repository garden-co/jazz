//! A device keeps a write's long text for as long as the write waits on its
//! disk. If the disk fails to save the server's answer, the running app goes
//! on as if it had, but sends the write again after a restart: it still needs
//! the text then.

use std::collections::BTreeMap;
use std::path::Path;

use jazz::db::{Db, DbConfig, DbIdentity, FileOptions, ReadOpts, Upstream, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder};

use crate::common::{compile_schema, duplex_transport::duplex, failing_disk};

/// `notes(title, taken)`: the server refuses a note that isn't `taken`.
fn open(path: &Path, node: u8, author: AuthorSubject) -> Db {
    let taken = PolicyExpr::eq_literal("taken", jazz::tools::Value::Boolean(true));
    let notes = TableSchemaBuilder::new("notes")
        .column("title", ColumnType::Text)
        .column("taken", ColumnType::Boolean)
        .policies(
            TablePolicies::new()
                .with_select(PolicyExpr::True)
                .with_insert(taken)
                .with_update(Some(PolicyExpr::True), PolicyExpr::True),
        );
    let config = DbConfig::new(
        compile_schema(&SchemaBuilder::new().table(notes).build()),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    );
    failing_disk::register();
    let options = FileOptions {
        vfs: Some(failing_disk::NAME),
        ..FileOptions::default()
    };
    block_on(Db::open_at(config, path, options)).unwrap()
}

fn server(path: &Path) -> Db {
    let db = open(path, 0xee, AuthorSubject::SYSTEM);
    block_on(db.set_authority()).unwrap();
    db
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn device(path: &Path) -> Db {
    let db = open(path, 1, alice());
    block_on(db.become_replica()).unwrap();
    db
}

fn connect(device: &Db, server: &Db) -> Upstream {
    let (near, far) = duplex();
    let link = block_on(device.connect_upstream(near));
    block_on(server.accept_subscriber(far, alice())).unwrap();
    link
}

fn settle(device: &Db, server: &Db) {
    for _ in 0..12 {
        block_on(device.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
}

fn long() -> String {
    (0..40_000).map(|n| format!("{n} ")).collect()
}

fn titled(title: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("title".to_owned(), Value::String(title.to_owned()))])
}

fn note(title: &str, taken: bool) -> BTreeMap<String, Value> {
    let mut cells = titled(title);
    cells.insert("taken".to_owned(), Value::Bool(taken));
    cells
}

fn insert(db: &Db, title: &str) -> RowUuid {
    block_on(db.insert("notes", note(title, true), Default::default()))
        .unwrap()
        .row_uuid()
}

fn titles(db: &Db) -> Vec<String> {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    let mut titles: Vec<_> = rows
        .iter()
        .map(|row| match row.cell("title") {
            Some(Value::String(title)) => title,
            other => panic!("{other:?}"),
        })
        .collect();
    titles.sort();
    titles
}

fn edit(db: &Db, row: RowUuid, title: &str) {
    block_on(db.update("notes", row, titled(title), Default::default())).unwrap();
}

/// Gives `row` a long text in a transaction the server refuses, for its other
/// note.
fn refused_edit(db: &Db, row: RowUuid) {
    block_on(async {
        let tx = db.mergeable_tx().await.unwrap();
        tx.update("notes", row, titled(&long()), Default::default())
            .await
            .unwrap();
        tx.insert("notes", note("refused", false), Default::default())
            .await
            .unwrap();
        tx.commit().await.unwrap();
    });
}

/// Alice does each of `writes`, and the server answers them one by one. As her
/// device takes the last answer, its disk fails once: at each operation in
/// turn. She edits the note in the running app. After a restart the write goes
/// out again if its answer wasn't saved, and so does what she writes next.
///
/// ```text
/// alice ──long text──► server
///       ◄──answer───── server     ✗ the disk fails
/// alice edits the note, restarts
///       ──long text, later──► server
/// ```
fn the_disk_fails_at_the_last_answer(writes: &[fn(&Db, RowUuid)]) {
    let mut unsaved = 0;
    for nth in 1.. {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device");
        let server = server(&dir.path().join("server"));
        let app = device(&path);
        let link = connect(&app, &server);
        let row = insert(&app, "note");
        settle(&app, &server);
        for write in writes {
            block_on(app.tick()).unwrap();
            write(&app, row);
            block_on(app.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        failing_disk::fail(nth, false);
        let _ = block_on(app.tick());
        if !failing_disk::stop() {
            break;
        }
        edit(&app, row, "edited");
        settle(&app, &server);
        drop((link, app));

        let app = device(&path);
        unsaved += app.pending_upload_count();
        let _link = connect(&app, &server);
        insert(&app, "later");
        settle(&app, &server);
        assert_eq!(app.pending_upload_count(), 0, "failed operation {nth}");
        assert_eq!(titles(&server), ["edited", "later"]);
        assert_eq!(titles(&app), ["edited", "later"]);
    }
    assert!(unsaved > 5, "only {unsaved} answers weren't saved");
}

#[test]
fn an_accepted_writes_text_is_kept_until_the_answer_is_saved() {
    the_disk_fails_at_the_last_answer(&[|app, row| edit(app, row, &long())]);
}

#[test]
fn a_refused_writes_text_is_kept_until_the_answer_is_saved() {
    the_disk_fails_at_the_last_answer(&[refused_edit]);
}

/// The first refusal is saved, and with it that the server needs no more of
/// its text. The second write still names the same text.
#[test]
fn a_text_two_refused_writes_share_is_kept_until_both_answers_are_saved() {
    the_disk_fails_at_the_last_answer(&[refused_edit, refused_edit]);
}
