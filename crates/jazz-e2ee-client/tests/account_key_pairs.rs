//! The account sealing key pairs a device derives from its account epoch
//! keys (`E2EE_PROTOCOL.md` §2.12) are derived once per read of the account
//! and kept with those keys, not once per space: they are let go with them
//! when the account's private state is wiped and when the app signs out.

mod common;

use std::rc::Rc;

use common::*;
use jazz::db::{Db, EncryptionStage, Upstream};
use jazz::e2ee::EncryptionSettings;
use jazz::ids::AuthorSubject;
use jazz_e2ee_client::host::bridge::JsStore;
use jazz_e2ee_client::host::runtime::{Built, Encryption};
use jazz_e2ee_client::{AccountStatus, E2eeClient, MemoryStore};

/// One app session of a device, with its encryption runtime.
struct Session {
    client: Rc<E2eeClient>,
    db: Rc<Db>,
    _link: Upstream,
    runtime: Rc<Encryption>,
}

/// A core that holds the `refuse` stage from its start, so accounts seal
/// to X-Wing keys and sign with composite keys (§2.13).
fn post_quantum_core() -> Db {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let cut = server.accepted_through();
    server.set_encryption_stage(EncryptionStage::Refuse {
        unpublished_from: cut,
        from: cut,
    });
    server
}

/// Opens the app for `who` over `store` and runs it until it is idle.
fn open(server: &Db, store: &MemoryStore, who: AuthorSubject) -> Session {
    let settings = EncryptionSettings::default();
    let client = Rc::new(open_account(
        Rc::new(store.clone()),
        who,
        settings.clone(),
        None,
    ));
    let (db, link, _) = session_with_features(
        &client,
        server,
        who,
        &settings,
        1,
        None,
        jazz::wire::FEATURE_ENCRYPTION_STAGE,
    );
    let status = drive(server, &[&db], client.ensure_account(&db));
    assert_eq!(status.unwrap(), AccountStatus::Active);
    let db = Rc::new(db);
    let runtime = Encryption::new(
        Built {
            spaces: serde_json::json!({}),
            client: client.clone(),
            reports: Rc::default(),
        },
        Rc::new(JsStore::default()),
        db.clone(),
    );
    let session = Session {
        client,
        db,
        _link: link,
        runtime,
    };
    session.settle(server);
    session
}

impl Session {
    fn settle(&self, server: &Db) {
        for _ in 0..10 {
            pump(server, &self.db);
            drive(server, &[&self.db], async {
                loop {
                    self.runtime.drive();
                    let state = self.runtime.state();
                    assert!(state["error"].is_null(), "{state}");
                    if state["status"] == "active" && state["stage"] == "idle" {
                        break;
                    }
                    futures::pending!();
                }
            });
        }
    }

    /// A space of this account with one note: its key is held.
    fn space(&self, server: &Db) {
        let space = project(&self.db, "plans");
        pump(server, &self.db);
        drive(
            server,
            &[&self.db],
            host_write(&self.client, &self.db, async || {
                self.db
                    .insert("notes", note(space, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(server, &self.db);
    }
}

/// A device holding three spaces, opened again: its background pass
/// reads each space, and the pairs it derives are kept.
fn reopened_with_spaces(server: &Db, store: &MemoryStore) -> Session {
    let who = account(0xc1);
    let first = open(server, store, who);
    for _ in 0..3 {
        first.space(server);
    }
    first.settle(server);
    first.runtime.stop();
    drop(first);
    let session = open(server, store, who);
    let kept = session.client.kept_account_key_pairs();
    // One epoch, at most a pair per sealing mechanism: not one per space.
    assert!(
        matches!(kept, Some(1..=2)),
        "the pass keeps a pair per mechanism of the epoch: {kept:?}"
    );
    session
}

/// Contract: the pairs are let go when the account's private state is
/// wiped.
///
/// ```text
/// device ──3 spaces──► reopen: pass keeps ≤ 2 pairs ──wipe──► none
/// ```
#[test]
fn a_wipe_lets_the_kept_account_key_pairs_go() {
    let server = post_quantum_core();
    let store = MemoryStore::new();
    let session = reopened_with_spaces(&server, &store);
    drive(&server, &[&session.db], session.client.wipe()).unwrap();
    assert_eq!(session.client.kept_account_key_pairs(), None);
}

/// Contract: the pairs are let go when the app signs out (the host shuts
/// the runtime down).
///
/// ```text
/// device ──3 spaces──► reopen: pass keeps ≤ 2 pairs ──shutdown──► none
/// ```
#[test]
fn signing_out_lets_the_kept_account_key_pairs_go() {
    let server = post_quantum_core();
    let store = MemoryStore::new();
    let session = reopened_with_spaces(&server, &store);
    drive(
        &server,
        &[&session.db],
        session
            .runtime
            .call("shutdown".to_owned(), serde_json::json!({})),
    )
    .unwrap();
    assert_eq!(session.client.kept_account_key_pairs(), None);
}
