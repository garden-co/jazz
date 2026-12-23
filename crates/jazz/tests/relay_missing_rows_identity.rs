//! Whose edit it is, when a relay lacks the row the edit was built on
//! (jazz#6847). A user's own relay stores and uploads it for the server to
//! decide. A relay that serves several users refuses it, as it always has.

use crate::common;
use common::duplex_transport::duplex;
use common::{allow_all_policies, compile_schema, session_eq};
use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, ReadOpts, RemoteLinkHint, SubscriptionStream, Upstream,
    block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::ColumnDescriptor;
use jazz::tools::{
    ColumnType, PolicyExpr, RowDescriptor, Schema, TableName, TablePolicies, TableSchema,
};
use std::collections::BTreeMap;
use std::path::Path;

type Claims = Option<BTreeMap<String, Value>>;

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn mallory() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xee; 16])
}

fn open(node: u8, author: AuthorSubject, policies: &TablePolicies, path: &Path) -> Db {
    let columns = RowDescriptor::new(vec![
        ColumnDescriptor::new("title", ColumnType::Text),
        ColumnDescriptor::new("team", ColumnType::Text),
    ]);
    let table = TableSchema::with_policies(columns, policies.clone());
    let schema = compile_schema(
        &[(TableName::new("notes"), table)]
            .into_iter()
            .collect::<Schema>(),
    );
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author,
    };
    let config = DbConfig::new(schema, identity);
    let db = block_on(Db::open_at(config, path, FileOptions::default())).unwrap();
    db.track_upstream_rejections();
    db
}

fn connect(client: &Db, server: &Db, who: AuthorSubject, claims: Claims) -> Upstream {
    let (a, b) = duplex();
    let up = block_on(client.connect_upstream(a));
    block_on(server.accept_subscriber_with_claims(b, who, claims)).unwrap();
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

fn hold(db: &Db) -> SubscriptionStream {
    let query = db.prepare_query(&Query::from("notes")).unwrap();
    block_on(db.subscribe(&query, ReadOpts::default())).unwrap()
}

/// The note's title and who last changed it.
fn note(db: &Db, row: RowUuid) -> Option<(Value, String)> {
    let query = Query::from("notes").select(["title", "$updatedBy.identity.subject"]);
    let query = db.prepare_query(&query).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    let found = rows.iter().find(|r| r.row_uuid() == row)?;
    let by = found.cell("$updatedBy.identity.subject");
    Some((found.cell("title")?, format!("{by:?}")))
}

fn team(name: &str) -> Claims {
    Some(BTreeMap::from([(
        jazz::query::provider_claim_key("team"),
        text(name),
    )]))
}

/// A server with one note of team "red", and `who`'s tab that read it and
/// then, offline, retitled it "new".
fn offline_edit(policies: &TablePolicies, who: AuthorSubject, dir: &Path) -> (Db, Db, RowUuid) {
    let server = open(0, AuthorSubject::SYSTEM, policies, &dir.join("server"));
    block_on(server.set_authority()).unwrap();
    let cells = BTreeMap::from([
        ("title".to_owned(), text("old")),
        ("team".to_owned(), text("red")),
    ]);
    let row = block_on(server.insert("notes", cells, Default::default()))
        .unwrap()
        .row_uuid();
    let tab = open(1, who, policies, &dir.join("tab"));
    let direct = connect(&tab, &server, who, team("red"));
    let held = hold(&tab);
    pump(&[&tab, &server]);
    assert!(note(&tab, row).is_some());
    drop(held);
    assert!(tab.detach_connection(&direct));
    let cells = BTreeMap::from([("title".to_owned(), text("new"))]);
    block_on(tab.update("notes", row, cells, Default::default())).unwrap();
    (server, tab, row)
}

/// Only members of a note's team may change it, by their session's claims.
fn team_only() -> TablePolicies {
    allow_all_policies().with_update(
        Some(session_eq("team", &["claims", "team"])),
        PolicyExpr::True,
    )
}

/// A relay that serves several users refuses an edit of a row it lacks,
/// whoever sends it, and saves nothing.
#[test]
fn a_relay_of_several_users_refuses_an_edit_of_a_row_it_lacks() {
    let sessions: [(&str, AuthorSubject, Claims); 4] = [
        ("the right team", alice(), team("red")),
        ("no claims", alice(), None),
        ("another team", alice(), team("blue")),
        ("another user", mallory(), None),
    ];
    for (name, who, claims) in sessions {
        for restarts in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (server, tab, row) = offline_edit(&team_only(), who, dir.path());
            let at = dir.path().join("relay");
            let system = AuthorSubject::SYSTEM;
            let mut relay = open(3, system, &team_only(), &at);
            block_on(relay.set_remote_link_hint(RemoteLinkHint::Failed));
            let to_relay = connect(&tab, &relay, who, claims.clone());
            pump(&[&tab, &relay]);
            assert_eq!(relay.pending_upload_count(), 0, "{name}: nothing is saved");
            if restarts {
                assert!(tab.detach_connection(&to_relay));
                block_on(relay.close()).unwrap();
                drop(relay);
                relay = open(3, system, &team_only(), &at);
            }
            let _up = connect(&relay, &server, system, None);
            block_on(relay.set_remote_link_hint(RemoteLinkHint::Live));
            pump(&[&tab, &relay, &server]);
            let (title, _) = note(&server, row).unwrap();
            assert_eq!(title, text("old"), "{name}, restarts {restarts}");
            assert_eq!(tab.take_upstream_rejections().len(), 1, "{name}: told once");
        }
    }
}

/// Alice's relay saved her edit; then the relay's link signs in with less
/// than she had when she made it. The server decides by the link's sign-in,
/// so the saved edit is refused and cleared.
#[test]
fn the_server_decides_a_saved_edit_by_the_links_own_claims() {
    for (name, claims, lands) in [
        ("the right team", team("red"), true),
        ("another team", team("blue"), false),
        ("withdrawn claims", Some(BTreeMap::new()), false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (server, tab, row) = offline_edit(&team_only(), alice(), dir.path());
        let relay = open(3, alice(), &team_only(), &dir.path().join("relay"));
        block_on(relay.set_remote_link_hint(RemoteLinkHint::Failed));
        // What the tab claims to its own relay proves nothing to the server.
        let _down = connect(&tab, &relay, alice(), team("red"));
        pump(&[&tab, &relay]);
        assert_eq!(relay.pending_upload_count(), 1, "{name}: saved");
        let _up = connect(&relay, &server, alice(), claims);
        block_on(relay.set_remote_link_hint(RemoteLinkHint::Live));
        pump(&[&tab, &relay, &server]);
        assert_eq!(relay.pending_upload_count(), 0, "{name}: cleared");
        let (title, by) = note(&server, row).unwrap();
        assert_eq!(title, text(if lands { "new" } else { "old" }), "{name}");
        let hers = by.contains(&alice().principal_parts().1);
        assert_eq!(hers, lands, "{name}: {by}");
        let told = tab.take_upstream_rejections().len();
        assert_eq!(told, usize::from(!lands), "{name}: told");
    }
}

/// A store that saved Alice's edit is opened again by someone else. Apps keep
/// a store per account, so this takes a host that shares one: the edit still
/// ends, exactly as one saved by a relay that held the row does.
#[test]
fn a_saved_edit_ends_when_someone_else_opens_the_store() {
    let end = |holds: bool| {
        let dir = tempfile::tempdir().unwrap();
        let policies = allow_all_policies();
        let (server, tab, row) = offline_edit(&policies, alice(), dir.path());
        let at = dir.path().join("relay");
        let relay = open(3, alice(), &policies, &at);
        if holds {
            let up = connect(&relay, &server, alice(), team("red"));
            let held = hold(&relay);
            pump(&[&relay, &server]);
            drop(held);
            assert!(relay.detach_connection(&up));
        }
        block_on(relay.set_remote_link_hint(RemoteLinkHint::Failed));
        let to_relay = connect(&tab, &relay, alice(), team("red"));
        pump(&[&tab, &relay]);
        assert_eq!(relay.pending_upload_count(), 1);
        assert!(tab.detach_connection(&to_relay));
        block_on(relay.close()).unwrap();
        drop(relay);

        let relay = open(3, mallory(), &policies, &at);
        let _up = connect(&relay, &server, mallory(), team("red"));
        block_on(relay.set_remote_link_hint(RemoteLinkHint::Live));
        pump(&[&relay, &server]);
        let left = relay.pending_upload_count();
        let told = relay.take_upstream_rejections().len();
        let (title, by) = note(&server, row).unwrap();
        assert_eq!(left, 0, "nothing stays behind");
        (title, by, told)
    };
    assert_eq!(end(false), end(true));
}
