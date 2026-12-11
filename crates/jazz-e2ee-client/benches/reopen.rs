//! Wall-clock cost of opening an app again on a device that holds many
//! encrypted spaces, under post-quantum keys (the `refuse` stage): the
//! client loading its held-space documents, and the whole reopen through
//! the background pass over every space.

#[path = "../tests/common/mod.rs"]
mod common;

use std::rc::Rc;

use common::*;
use jazz::db::{Db, EncryptionStage};
use jazz::e2ee::EncryptionSettings;
use jazz::ids::AuthorSubject;
use jazz_e2ee_client::host::bridge::JsStore;
use jazz_e2ee_client::host::runtime::{Built, Encryption};
use jazz_e2ee_client::{AccountStatus, MemoryStore};

fn main() {
    divan::main();
}

const SPACES: usize = 30;

/// A device holding `SPACES` spaces with a note each, on a core at
/// `refuse`, its app closed.
struct Holding {
    server: Db,
    store: MemoryStore,
    who: AuthorSubject,
}

impl Holding {
    fn new() -> Self {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let cut = server.accepted_through();
        server.set_encryption_stage(EncryptionStage::Refuse {
            unpublished_from: cut,
            from: cut,
        });
        let holding = Self {
            server,
            store: MemoryStore::new(),
            who: account(0xd1),
        };
        let (client, db, _link, runtime) = holding.open();
        for _ in 0..SPACES {
            let space = project(&db, "plans");
            pump(&holding.server, &db);
            drive(
                &holding.server,
                &[&db],
                host_write(&client, &db, async || {
                    db.insert("notes", note(space, SECRET), Default::default())
                        .await
                }),
            )
            .unwrap();
            pump(&holding.server, &db);
        }
        settle(&holding.server, &db, &runtime);
        runtime.stop();
        // One reopen, so each held-space document is in the form every
        // later reopen finds.
        let (_, db, _link, runtime) = holding.open();
        settle(&holding.server, &db, &runtime);
        runtime.stop();
        holding
    }

    /// Opens the app: the client, its link and its runtime, not yet run.
    fn open(
        &self,
    ) -> (
        Rc<jazz_e2ee_client::E2eeClient>,
        Rc<Db>,
        jazz::db::Upstream,
        Rc<Encryption>,
    ) {
        let settings = EncryptionSettings::default();
        let client = Rc::new(open_account(
            Rc::new(self.store.clone()),
            self.who,
            settings.clone(),
            None,
        ));
        let (db, link, _) = session_with_features(
            &client,
            &self.server,
            self.who,
            &settings,
            1,
            None,
            jazz::wire::FEATURE_ENCRYPTION_STAGE,
        );
        let status = drive(&self.server, &[&db], client.ensure_account(&db));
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
        (client, db, link, runtime)
    }
}

/// Runs the runtime and the sync until both are idle.
fn settle(server: &Db, db: &Db, runtime: &Encryption) {
    for _ in 0..10 {
        pump(server, db);
        drive(server, &[db], async {
            loop {
                runtime.drive();
                let state = runtime.state();
                assert!(state["error"].is_null(), "{state}");
                if state["status"] == "active" && state["stage"] == "idle" {
                    break;
                }
                futures::pending!();
            }
        });
    }
}

/// The client opening over the store: every held-space document loaded
/// and checked (`E2eeClient::open`), before the app can read.
#[divan::bench(sample_count = 10)]
fn e2ee_open_client_holding_30_spaces(bencher: divan::Bencher<'_, '_>) {
    let holding = Holding::new();
    bencher.bench_local(|| {
        divan::black_box(open_account(
            Rc::new(holding.store.clone()),
            holding.who,
            EncryptionSettings::default(),
            None,
        ))
    });
}

/// The whole reopen: the client, the account read, and the background
/// pass over every space, until the runtime is idle.
#[divan::bench(sample_count = 5)]
fn e2ee_reopen_and_settle_30_spaces(bencher: divan::Bencher<'_, '_>) {
    let holding = Holding::new();
    bencher.bench_local(|| {
        let (client, db, link, runtime) = holding.open();
        settle(&holding.server, &db, &runtime);
        runtime.stop();
        drop((client, link));
    });
}
