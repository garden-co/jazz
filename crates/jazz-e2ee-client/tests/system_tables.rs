//! A client reads and writes only the system tables the app's schema
//! version has. A newer client on an app still at the first release's
//! system tables works as the first release's does and never names a later
//! table; a feature that needs a later version says it is unsupported.
//!
//! ```text
//! app at version 1        ── accounts, spaces, notes ✓   test events: unsupported
//! app at fixture version  ── accounts, spaces, notes ✓   test events ✓
//! app without system tables ─────────────────────────    test events: unsupported
//! ```

mod common;

use std::collections::BTreeMap;
use std::rc::Rc;

use common::*;
use jazz::db::{Db, block_on};
use jazz::e2ee::EncryptionSettings;
use jazz::ids::AuthorSubject;
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::deployment::artifact::system_tables::{
    MEMBERS, TEST_EVENTS, test_fixture_system_tables_version,
};
use jazz_e2ee_client::{AccountStatus, ClientError, E2eeClient, MemoryStore};

struct Device {
    client: E2eeClient,
    db: Db,
    _link: jazz::db::Upstream,
    wire: Rc<std::cell::RefCell<Vec<u8>>>,
}

/// Alice's device on `server`, on the app's schema at system tables
/// `version`, with her account active.
fn alice(server: &Db, version: usize) -> Device {
    let settings = EncryptionSettings::default();
    let who = account(0xa1);
    let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
    let schema = secure_schema_at(&settings, version);
    let (db, link, wire) = recorded_session_with(&client, server, who, schema, 1, None);
    let status = drive(server, &[&db], client.ensure_account(&db)).unwrap();
    assert_eq!(status, AccountStatus::Active);
    Device {
        client,
        db,
        _link: link,
        wire,
    }
}

/// Alice makes a space, writes a note into it and reads it back.
fn write_and_read_a_note(server: &Db, alice: &Device, who: AuthorSubject) {
    let space = project(&alice.db, "plans");
    pump(server, &alice.db);
    let scope = block_on(alice.db.table_identity("projects"))
        .unwrap()
        .unwrap()
        .0;
    let member = BTreeMap::from([
        ("scopeId".to_owned(), Value::Uuid(scope)),
        ("identifier".to_owned(), Value::Uuid(space)),
        (
            "accountId".to_owned(),
            Value::Uuid(who.account_id().unwrap().0),
        ),
    ]);
    block_on(alice.db.insert(MEMBERS, member, Default::default())).unwrap();
    pump(server, &alice.db);
    drive(
        server,
        &[&alice.db],
        host_write(&alice.client, &alice.db, async || {
            alice
                .db
                .insert("notes", note(space, SECRET), Default::default())
                .await
        }),
    )
    .unwrap();
    pump(server, &alice.db);
    let query = Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(space))));
    let rows = drive(
        server,
        &[&alice.db],
        host_read(&alice.client, &alice.db, async || {
            let prepared = alice.db.prepare_query(&query)?;
            alice.db.all(&prepared, local()).await
        }),
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].cell("body"), Some(text(SECRET)));
}

/// Alice's app is still on the first release's system tables: everything
/// she does works, nothing she sends names the later table, and the
/// feature that needs it says so instead of reading it.
#[test]
fn a_first_version_app_uses_no_later_system_table() {
    let settings = EncryptionSettings::default();
    let server = secure_authority_at(&settings, 1, None);
    let alice = alice(&server, 1);
    assert_eq!(alice.client.system_tables_version(), Some(1));
    write_and_read_a_note(&server, &alice, account(0xa1));

    let fixture = test_fixture_system_tables_version();
    match block_on(alice.client.test_events(&alice.db)) {
        Err(ClientError::Unsupported(message)) => assert!(
            message.contains(&format!("needs Jazz's system tables version {fixture}"))
                && message.contains("has version 1"),
            "{message}"
        ),
        other => panic!("expected unsupported, got {other:?}"),
    }
    assert!(!contains(&alice.wire.borrow(), TEST_EVENTS.as_bytes()));
}

/// Alice's app moved to the later system tables: the same flows work, and
/// the feature that needs the later table reads it.
#[test]
fn a_later_version_app_uses_the_later_system_table() {
    let fixture = test_fixture_system_tables_version();
    let server = secure_authority_at(&EncryptionSettings::default(), fixture, None);
    let alice = alice(&server, fixture);
    assert_eq!(alice.client.system_tables_version(), Some(fixture));
    write_and_read_a_note(&server, &alice, account(0xa1));
    assert_eq!(block_on(alice.client.test_events(&alice.db)).unwrap(), 0);
}

/// An app whose schema has no system tables gets no system feature.
#[test]
fn an_app_without_system_tables_has_no_system_feature() {
    let (_server, client, db, _link, _space) = client_in_space();
    assert_eq!(client.system_tables_version(), None);
    match block_on(client.test_events(&db)) {
        Err(ClientError::Unsupported(message)) => {
            assert!(message.contains("has none"), "{message}")
        }
        other => panic!("expected unsupported, got {other:?}"),
    }
}
