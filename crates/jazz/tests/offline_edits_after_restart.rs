//! An offline edit of a large value stays on the device through a restart, also
//! if another change of the note arrives before the edit gets through.

use std::collections::BTreeMap;
use std::path::Path;

use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, InsertOptions, ReadOpts, SubscriptionStream,
    SyncMessage, Transport, TransportError, Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{ColumnMergeStrategy, ColumnType, SchemaBuilder, TableName, TableSchemaBuilder};

use crate::common::{allow_all_policies, compile_schema, duplex_transport::duplex};

fn the_note() -> RowUuid {
    RowUuid::from_bytes([1; 16])
}

/// What the note's body is.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Body {
    Text,
    /// Text that merges concurrent edits.
    MergedText,
    Bytes,
}

/// `notes(body, title)`.
fn open(path: &Path, node: u8, author: AuthorSubject, body: Body) -> Db {
    let column = match body {
        Body::Text | Body::MergedText => ColumnType::Text,
        Body::Bytes => ColumnType::Bytea,
    };
    let mut schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("notes")
                .column("body", column)
                .column("title", ColumnType::Text)
                .policies(allow_all_policies()),
        )
        .build();
    if body == Body::MergedText {
        let notes = schema.get_mut(&TableName::new("notes")).unwrap();
        let column = &mut notes.columns.columns[0];
        *column = column.clone().merge_strategy(ColumnMergeStrategy::Text);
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

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

/// A connection on which the device's writes are lost.
struct WritesLost(Box<dyn Transport>);

impl Transport for WritesLost {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if matches!(message, SyncMessage::Commit { .. }) {
            return Ok(());
        }
        self.0.send(message)
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.0.try_recv()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        self.0.features()
    }
}

fn connect(device: &Db, server: &Db, writes_lost: bool) -> Upstream {
    let (near, far) = duplex();
    let near: Box<dyn Transport> = if writes_lost {
        Box::new(WritesLost(near))
    } else {
        near
    };
    let link = block_on(device.connect_upstream(near));
    block_on(server.accept_subscriber(far, alice())).unwrap();
    link
}

fn watch(db: &Db) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.subscribe(&query, ReadOpts::default())).unwrap()
}

fn settle(device: &Db, server: &Db) {
    for _ in 0..16 {
        block_on(device.tick()).unwrap();
        block_on(server.tick()).unwrap();
    }
}

fn cell(column: &str, value: Value) -> BTreeMap<String, Value> {
    BTreeMap::from([(column.to_owned(), value)])
}

fn title(title: &str) -> BTreeMap<String, Value> {
    cell("title", Value::String(title.to_owned()))
}

/// A long list, as a body of any kind, whose items `1..=edits` were changed.
fn list(body: Body, edits: usize) -> Value {
    let item = |n| if (1..=edits).contains(&n) { 0 } else { n };
    let items: Vec<String> = (0..40_000).map(|n| item(n).to_string()).collect();
    let list = format!("[{}]", items.join(","));
    match body {
        Body::Bytes => Value::Bytes(list.into_bytes()),
        _ => Value::String(list),
    }
}

/// The note's title, and whether its body is the list with `edits` changes.
fn note(db: &Db, body: Body, edits: usize) -> (String, bool) {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    let Some(Value::String(title)) = rows[0].cell("title") else {
        panic!("no title");
    };
    (title, rows[0].cell("body") == Some(list(body, edits)))
}

/// Change item `n`, after the ones before it.
fn change(db: &Db, body: Body, n: usize) {
    let cells = cell("body", list(body, n));
    block_on(db.update("notes", the_note(), cells, Default::default())).unwrap();
}

/// Alice changes an item of a long list offline and restarts her device. Someone
/// renames the note, and she receives that before her own edit gets through.
/// She still sees her change, makes another, and everything arrives.
///
/// ```text
/// alice (offline) changes item 1, restarts
/// alice ◄──title────── server       (her write is lost on the way)
/// alice restarts again, or not, and changes item 2
/// alice ──both changes──► server
/// ```
#[test]
fn an_offline_edit_of_a_large_value_outlives_a_restart() {
    for body in [Body::Text, Body::MergedText, Body::Bytes] {
        for restarts_again in [false, true] {
            let case = format!("{body:?}, restarts again: {restarts_again}");
            let old = ("note".to_owned(), true);
            let new = ("new".to_owned(), true);
            let dir = tempfile::tempdir().unwrap();
            let server = open(
                &dir.path().join("server"),
                0xee,
                AuthorSubject::SYSTEM,
                body,
            );
            block_on(server.set_authority()).unwrap();
            let path = dir.path().join("device");
            let start = || open(&path, 1, alice(), body);
            let mut device = start();
            let link = connect(&device, &server, false);
            let mut cells = title("note");
            cells.extend(cell("body", list(body, 0)));
            let options = InsertOptions {
                row_id: Some(the_note()),
                ..Default::default()
            };
            block_on(device.insert("notes", cells, options)).unwrap();

            settle(&device, &server);
            assert_eq!(note(&server, body, 0), old, "{case}");
            drop((link, device));

            device = start();
            change(&device, body, 1);
            block_on(device.tick()).unwrap();
            drop(device);
            device = start();
            assert_eq!(note(&device, body, 1), old, "{case}");

            block_on(server.update("notes", the_note(), title("new"), Default::default())).unwrap();
            let view = watch(&device);
            let link = connect(&device, &server, true);
            settle(&device, &server);
            assert_eq!(note(&device, body, 1), new, "{case}");
            drop((view, link));

            if restarts_again {
                drop(device);
                device = start();
                assert_eq!(note(&device, body, 1), new, "{case}");
            }
            change(&device, body, 2);
            let _link = connect(&device, &server, false);
            settle(&device, &server);
            assert_eq!(note(&server, body, 2), new, "{case}");
            assert_eq!(note(&device, body, 2), new, "{case}");
            assert_eq!(device.pending_upload_count(), 0, "{case}");
        }
    }
}
