//! An edit a relay stored without applying it (it lacks the row the edit was
//! built on) always ends: the server decides it, the relay then keeps
//! nothing of it, and the writer hears a refusal (jazz#6847).

use crate::common;
use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema};
use jazz::db::{
    Db, DbConfig, DbIdentity, ErrorCode, FileOptions, ReadOpts, RemoteLinkHint, SubscriptionStream,
    Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::{
    CmpOp, ColumnDescriptor, ColumnMergeStrategy, ColumnType, PolicyExpr, PolicyValue,
    RowDescriptor, Schema, TableName, TablePolicies, TableSchema,
};
use std::collections::BTreeMap;
use std::path::Path;

fn schema(policies: &TablePolicies) -> JazzSchema {
    let columns = RowDescriptor::new(vec![
        ColumnDescriptor::new("title", ColumnType::Text),
        ColumnDescriptor::new("body", ColumnType::Text).merge_strategy(ColumnMergeStrategy::Text),
    ]);
    let table = TableSchema::with_policies(columns, policies.clone());
    compile_schema(
        &[(TableName::new("notes"), table)]
            .into_iter()
            .collect::<Schema>(),
    )
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn open(node: u8, author: AuthorSubject, policies: &TablePolicies, path: &Path) -> Db {
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author,
    };
    let config = DbConfig::new(schema(policies), identity);
    let db = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    db.track_upstream_rejections();
    db
}

fn connect(client: &Db, server: &Db, who: AuthorSubject) -> Upstream {
    let (a, b) = duplex();
    let up = block_on(client.connect_upstream(a));
    block_on(server.accept_subscriber(b, who)).unwrap();
    up
}

fn pump(dbs: &[&Db]) {
    for _ in 0..14 {
        for db in dbs.iter().chain(dbs.iter().rev()) {
            block_on(db.tick()).unwrap();
        }
    }
}

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn set(db: &Db, row: RowUuid, column: &str, value: &str) {
    let cells = BTreeMap::from([(column.to_owned(), text(value))]);
    block_on(db.update("notes", row, cells, Default::default())).unwrap();
}

fn hold(db: &Db) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.subscribe(&query, ReadOpts::default())).unwrap()
}

fn title(db: &Db, row: RowUuid) -> Option<Value> {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    rows.iter()
        .find(|r| r.row_uuid() == row)
        .and_then(|r| r.cell("title"))
}

fn title_is_not(value: &str) -> PolicyExpr {
    PolicyExpr::Cmp {
        column: "title".into(),
        op: CmpOp::Ne,
        value: PolicyValue::Literal(jazz::tools::Value::Text(value.to_owned())),
    }
}

/// How the edit ended.
#[derive(Debug, PartialEq)]
struct End {
    /// What the writer heard: code and reason.
    told: Vec<(ErrorCode, String)>,
    on_server: Option<Value>,
}

/// Alice holds a note and goes offline; `meanwhile` happens on the server and
/// she makes `edit`. Her new relay lacks the note, takes the edit while the
/// server is out of reach, and restarts before it is back. With `writer_gone`
/// her tab never returns to the relay.
fn settle(
    policies: &TablePolicies,
    writer_gone: bool,
    meanwhile: impl FnOnce(&Db, RowUuid),
    edit: impl FnOnce(&Db, RowUuid),
) -> End {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let server = open(0, AuthorSubject::SYSTEM, policies, &at("server"));
    block_on(server.set_authority()).unwrap();
    let cells = BTreeMap::from([
        ("title".to_owned(), text("old")),
        ("body".to_owned(), text("hello")),
    ]);
    let row = block_on(server.insert("notes", cells, Default::default()))
        .unwrap()
        .row_uuid();
    let tab = open(1, alice(), policies, &at("tab"));
    let direct = connect(&tab, &server, alice());
    let _held = hold(&tab);
    pump(&[&tab, &server]);
    assert_eq!(title(&tab, row), Some(text("old")));
    assert!(tab.detach_connection(&direct));
    meanwhile(&server, row);
    pump(&[&server]);
    edit(&tab, row);

    let relay = open(3, alice(), policies, &at("relay"));
    block_on(relay.set_remote_link_hint(RemoteLinkHint::Failed));
    let to_relay = connect(&tab, &relay, alice());
    pump(&[&tab, &relay]);
    assert_eq!(relay.pending_upload_count(), 1, "the relay saved the edit");
    assert!(tab.detach_connection(&to_relay));
    block_on(relay.close()).unwrap();
    drop(relay);

    let relay = open(3, alice(), policies, &at("relay"));
    assert_eq!(relay.pending_upload_count(), 1, "it outlives a restart");
    let _back = (!writer_gone).then(|| connect(&tab, &relay, alice()));
    let _up = connect(&relay, &server, alice());
    block_on(relay.set_remote_link_hint(RemoteLinkHint::Live));
    pump(&[&tab, &relay, &server]);

    assert_eq!(relay.pending_upload_count(), 0, "the relay is done with it");
    if !writer_gone {
        assert_eq!(tab.pending_upload_count(), 0, "so is the writer");
    }
    let told = tab.take_upstream_rejections();
    let end = End {
        told: (told.iter())
            .map(|r| (r.error.code, format!("{:?}", r.error.reason)))
            .collect(),
        on_server: title(&server, row),
    };
    // Nothing comes back with the next start, and later edits still work.
    block_on(relay.close()).unwrap();
    drop(relay);
    let relay = open(3, alice(), policies, &at("relay"));
    assert_eq!(relay.pending_upload_count(), 0, "nothing is left on disk");
    let _up = connect(&relay, &server, alice());
    let other = BTreeMap::from([
        ("title".to_owned(), text("next")),
        ("body".to_owned(), text("")),
    ]);
    let next = block_on(relay.insert("notes", other, Default::default()))
        .unwrap()
        .row_uuid();
    pump(&[&relay, &server]);
    assert_eq!(title(&server, next), Some(text("next")));
    assert_eq!(relay.pending_upload_count(), 0);
    end
}

fn each(case: impl Fn(bool) -> End) -> [End; 2] {
    [case(false), case(true)]
}

#[test]
fn an_edit_of_an_erased_row_is_refused_and_cleared() {
    let [back, gone] = each(|writer_gone| {
        settle(
            &allow_all_policies(),
            writer_gone,
            |server, row| drop(block_on(server.erase_rows("notes", &[row])).unwrap()),
            |tab, row| set(tab, row, "title", "new"),
        )
    });
    let refused = (ErrorCode::WriteRejected, "Some(RowErased)".to_owned());
    assert_eq!(back.told, [refused]);
    assert_eq!(back.on_server, None);
    assert_eq!(gone.on_server, None);
}

#[test]
fn a_text_edit_over_truncated_history_is_refused_and_cleared() {
    let [back, gone] = each(|writer_gone| {
        settle(
            &allow_all_policies(),
            writer_gone,
            |server, row| {
                set(server, row, "body", "scrubbed");
                block_on(server.tick()).unwrap();
                block_on(server.truncate_history("notes", &[row])).unwrap();
            },
            |tab, row| set(tab, row, "body", "hello alice"),
        )
    });
    let refused = (ErrorCode::WriteRejected, "Some(BaseTruncated)".to_owned());
    assert_eq!(back.told, [refused]);
    assert_eq!(gone.on_server, Some(text("old")));
}

/// She may still read the note but no longer change it, or not even read it.
#[test]
fn an_edit_after_losing_access_is_refused_and_cleared() {
    let policies = TablePolicies::new()
        .with_select(title_is_not("hidden"))
        .with_insert(PolicyExpr::True)
        .with_update(
            Some(PolicyExpr::And(vec![
                title_is_not("locked"),
                title_is_not("hidden"),
            ])),
            PolicyExpr::True,
        );
    for now in ["locked", "hidden"] {
        let [back, gone] = each(|writer_gone| {
            settle(
                &policies,
                writer_gone,
                |server, row| set(server, row, "title", now),
                |tab, row| set(tab, row, "title", "new"),
            )
        });
        assert_eq!(back.told.len(), 1, "{now}: {back:?}");
        assert_eq!(back.on_server, Some(text(now)));
        assert_eq!(gone.on_server, Some(text(now)));
    }
}

/// The edit itself hides the note from her, so the relay never gets the row:
/// the accepted edit is cleared all the same.
#[test]
fn an_accepted_edit_of_a_row_that_never_arrives_is_cleared() {
    let policies = TablePolicies::new()
        .with_select(title_is_not("sealed"))
        .with_insert(PolicyExpr::True)
        .with_update(Some(PolicyExpr::True), PolicyExpr::True);
    let ends = each(|writer_gone| {
        settle(
            &policies,
            writer_gone,
            |_, _| {},
            |tab, row| set(tab, row, "title", "sealed"),
        )
    });
    for end in ends {
        assert_eq!(end.told, []);
        assert_eq!(end.on_server, Some(text("sealed")));
    }
}

/// An edit of a note she may change but no longer read ends as it does over a
/// direct connection.
#[test]
fn an_edit_of_a_row_she_cannot_read_ends_as_without_a_relay() {
    let policies = TablePolicies::new()
        .with_select(title_is_not("sealed"))
        .with_insert(PolicyExpr::True)
        .with_update(Some(PolicyExpr::True), PolicyExpr::True);
    let dir = tempfile::tempdir().unwrap();
    let server = open(
        0,
        AuthorSubject::SYSTEM,
        &policies,
        &dir.path().join("server"),
    );
    block_on(server.set_authority()).unwrap();
    let cells = BTreeMap::from([
        ("title".to_owned(), text("old")),
        ("body".to_owned(), text("hello")),
    ]);
    let row = block_on(server.insert("notes", cells, Default::default()))
        .unwrap()
        .row_uuid();
    let tab = open(1, alice(), &policies, &dir.path().join("tab"));
    let first = connect(&tab, &server, alice());
    let _held = hold(&tab);
    pump(&[&tab, &server]);
    assert!(tab.detach_connection(&first));
    set(&server, row, "title", "sealed");
    set(&tab, row, "body", "hello alice");
    let _again = connect(&tab, &server, alice());
    pump(&[&tab, &server]);
    let direct: Vec<_> = (tab.take_upstream_rejections().iter())
        .map(|r| (r.error.code, format!("{:?}", r.error.reason)))
        .collect();

    let [back, _] = each(|writer_gone| {
        settle(
            &policies,
            writer_gone,
            |server, row| set(server, row, "title", "sealed"),
            |tab, row| set(tab, row, "body", "hello alice"),
        )
    });
    assert_eq!(back.told, direct);
}
