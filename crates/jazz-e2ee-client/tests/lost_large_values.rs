//! A waiting write of a long encrypted text that the device's store no
//! longer holds: it settles by the history of its row, as a plain one does,
//! and the device reads the text from what the server has.

mod common;

use std::collections::BTreeMap;
use std::rc::Rc;

use common::*;
use jazz::db::block_on;
use jazz::ids::{AuthorSubject, RowUuid};
use jazz::query::Query;
use jazz_e2ee_client::MemoryStore;

/// Alice writes a long encrypted note. Her device's file is as it was before
/// the server's answer, but without the sealed text. She changes the note's
/// title and writes another note: both arrive, the note once, and she reads
/// its text again.
#[test]
fn a_lost_encrypted_text_settles_by_its_rows_history() {
    let dir = tempfile::tempdir().unwrap();
    let (path, earlier) = (dir.path().join("alice"), dir.path().join("earlier"));
    let server = authority();
    let client = open_client(Rc::new(MemoryStore::new()));
    let (db, link, _) = online(&client, &server, Some(&path));
    let space = project(&db, "plans");
    hold_new_space(&client, &db, space);
    pump(&server, &db);
    let body = format!("secret {}", "word ".repeat(16_000));
    let row = block_on(db.insert("notes", note(space, &body), Default::default()))
        .unwrap()
        .row_uuid();
    block_on(db.tick()).unwrap();
    copy_database(&path, &earlier);
    pump(&server, &db);
    assert_eq!(count(&server, "notes"), 1);
    drop((link, db));
    let lost = rusqlite::Connection::open(&earlier)
        .unwrap()
        .execute(
            "DELETE FROM _jazz_lv_node WHERE hash IN (SELECT hash FROM _jazz_lv_unpushed)",
            [],
        )
        .unwrap();
    assert!(lost > 0, "the text was not there to lose");

    let db = client_db(&client, Some(&earlier));
    assert!(block_on(client.prepare(&db)).unwrap());
    let title = |title: &str| BTreeMap::from([("title".to_owned(), text(title))]);
    block_on(db.update("notes", row, title("renamed"), Default::default())).unwrap();
    block_on(db.insert("notes", note(space, "later"), Default::default())).unwrap();
    assert_eq!(db.pending_upload_count(), 3);
    let _link = link_with_features(
        &db,
        &server,
        AuthorSubject::SYSTEM,
        None,
        jazz::wire::current_wire_features(),
    );
    pump(&server, &db);
    pump(&server, &db);

    assert_eq!(db.pending_upload_count(), 0);
    assert_eq!(count(&server, "notes"), 2);
    // The first read asks the server for the text.
    all(&db, Query::from("notes")).unwrap_err();
    pump(&server, &db);
    let notes = all(&db, Query::from("notes")).unwrap();
    let read = |id: RowUuid| notes.iter().find(|note| note.row_uuid() == id).unwrap();
    assert_eq!(read(row).cell("title"), Some(text("renamed")));
    assert_eq!(read(row).cell("body"), Some(text(&body)));
}
