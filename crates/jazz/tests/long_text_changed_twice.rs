//! A device sends a transaction that changed a long text twice, also when the
//! transaction had to wait for a connection or for the server's answer. Its
//! rows hold only the last text by then, but the transaction still needs the
//! first.

use std::collections::BTreeMap;
use std::path::Path;

use jazz::db::{Db, DbConfig, DbIdentity, FileOptions, ReadOpts, Upstream, block_on};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{ColumnMergeStrategy, ColumnType, SchemaBuilder, TableName, TableSchemaBuilder};

use crate::common::{allow_all_policies, compile_schema, duplex_transport::duplex};

/// `notes(body)`; `merged`: `body` merges concurrent text edits.
fn open(path: &Path, node: u8, author: AuthorSubject, merged: bool) -> Db {
    let notes = TableSchemaBuilder::new("notes")
        .nullable_column("body", ColumnType::Text)
        .policies(allow_all_policies());
    let mut schema = SchemaBuilder::new().table(notes).build();
    if merged {
        let notes = schema.get_mut(&TableName::new("notes")).unwrap();
        let body = &mut notes.columns.columns[0];
        *body = body.clone().merge_strategy(ColumnMergeStrategy::Text);
    }
    let config = DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    );
    block_on(Db::open_at(config, path, FileOptions::default())).unwrap()
}

fn server(path: &Path, merged: bool) -> Db {
    let db = open(path, 0xee, AuthorSubject::SYSTEM, merged);
    block_on(db.set_authority()).unwrap();
    db
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn device(path: &Path, merged: bool) -> Db {
    let db = open(path, 1, alice(), merged);
    block_on(db.become_replica()).unwrap();
    db.track_upstream_rejections();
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

/// Over the size from which texts are stored in parts.
fn long(word: &str) -> String {
    (0..20_000).map(|n| format!("{word}{n} ")).collect()
}

fn body(text: Option<&str>) -> BTreeMap<String, Value> {
    let text = text.map(|text| Box::new(Value::String(text.to_owned())));
    BTreeMap::from([("body".to_owned(), Value::Nullable(text))])
}

fn insert(db: &Db, text: &str) -> RowUuid {
    block_on(db.insert("notes", body(Some(text)), Default::default()))
        .unwrap()
        .row_uuid()
}

fn edit(db: &Db, row: RowUuid, text: &str) {
    block_on(db.update("notes", row, body(Some(text)), Default::default())).unwrap();
}

fn bodies(db: &Db) -> BTreeMap<RowUuid, Option<String>> {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    rows.iter()
        .map(|row| {
            let text = match row.cell("body") {
                Some(Value::Nullable(Some(text))) => match *text {
                    Value::String(text) => Some(text),
                    other => panic!("{other:?}"),
                },
                Some(Value::Nullable(None)) | None => None,
                other => panic!("{other:?}"),
            };
            (row.row_uuid(), text)
        })
        .collect()
}

/// When the device goes offline.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Offline {
    /// Before the transaction.
    Before,
    /// After it sent the transaction, before the server's answer reached it.
    BeforeTheAnswer,
}

/// Alice gives a note a long text and then `last`, in one transaction. Her
/// device connects again, after a restart if `restarts`, and she edits another
/// note. After one more restart, both have arrived, and the device stores only
/// the texts its notes hold.
///
/// ```text
/// alice ──long text, last──✗  server
///       ──long text, last───► server
///       ──other note────────► server
/// ```
fn a_transaction_that_replaced_its_long_text_arrives(offline: Offline) {
    let last = long("last");
    for merged in [false, true] {
        for last in [Some(last.as_str()), Some("short"), None] {
            for restarts in [false, true] {
                let case = format!(
                    "merged: {merged}, last: {:?}, restarts: {restarts}",
                    last.map(str::len)
                );
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("device");
                let server = server(&dir.path().join("server"), merged);
                let mut app = device(&path, merged);
                let link = connect(&app, &server);
                let [note, other] = ["note", "other"].map(|text| insert(&app, text));
                settle(&app, &server);

                if offline == Offline::Before {
                    app.detach_connection(&link);
                }
                block_on(async {
                    let tx = app.mergeable_tx().await.unwrap();
                    for text in [Some(long("first").as_str()), last] {
                        tx.update("notes", note, body(text), Default::default())
                            .await
                            .unwrap();
                    }
                    tx.commit().await.unwrap();
                });
                for _ in 0..3 {
                    block_on(app.tick()).unwrap();
                }
                drop(link);
                assert_eq!(app.pending_upload_count(), 1, "{case}");

                if restarts {
                    drop(app);
                    app = device(&path, merged);
                    block_on(app.tick()).unwrap();
                }
                let link = connect(&app, &server);
                settle(&app, &server);
                edit(&app, other, "edited");
                settle(&app, &server);
                drop((link, app));

                let app = device(&path, merged);
                let _link = connect(&app, &server);
                settle(&app, &server);
                assert_eq!(app.pending_upload_count(), 0, "{case}");
                assert!(app.take_upstream_rejections().is_empty(), "{case}");
                let expected = BTreeMap::from([
                    (note, last.map(str::to_owned)),
                    (other, Some("edited".to_owned())),
                ]);
                assert!(bodies(&server) == expected, "the server's notes, {case}");
                assert!(bodies(&app) == expected, "the device's notes, {case}");
                let (stored, held) = block_on(app.large_value_nodes_for_test()).unwrap();
                let is_long = last.is_some_and(|text| text.len() > 100_000);
                assert_eq!((stored > 0, held > 0), (is_long, is_long), "{case}");
            }
        }
    }
}

#[test]
fn a_long_text_changed_twice_while_offline_arrives() {
    a_transaction_that_replaced_its_long_text_arrives(Offline::Before);
}

#[test]
fn a_long_text_changed_twice_arrives_if_the_answer_was_lost() {
    a_transaction_that_replaced_its_long_text_arrives(Offline::BeforeTheAnswer);
}
