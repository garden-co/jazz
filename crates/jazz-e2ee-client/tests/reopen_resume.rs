//! What a returning device's reopen ships back from the authority: a space
//! root the device already holds, unchanged since its last session, is not
//! shipped again when the background pass reads it, whether its session
//! signed in with claims or without.

mod common;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::rc::Rc;

use common::*;
use jazz::db::{
    Db, DbConfig, DbIdentity, FileOptions, SyncMessage, Transport, TransportError, Upstream,
    block_on,
};
use jazz::e2ee::EncryptionSettings;
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::records::Value;
use jazz_e2ee_client::host::bridge::JsStore;
use jazz_e2ee_client::host::runtime::{Built, Encryption};
use jazz_e2ee_client::{AccountStatus, E2eeClient, MemoryStore};

const MEMBERS: &str = "__e2ee_members";
const SPACES: &str = "__e2ee_spaces";

/// Runs `test` on its own thread; a hang fails after two minutes.
fn within(test: impl FnOnce() + Send + 'static) {
    let (done, finished) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    match finished.recv_timeout(std::time::Duration::from_secs(120)) {
        Ok(()) => thread.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => thread.join().unwrap(),
        Err(_) => panic!("the test did not finish in two minutes"),
    }
}

/// A transport that keeps every message it sends.
struct Tapped {
    out: Rc<RefCell<VecDeque<SyncMessage>>>,
    inbound: Rc<RefCell<VecDeque<SyncMessage>>>,
    sent: Option<Rc<RefCell<Vec<SyncMessage>>>>,
}

impl Transport for Tapped {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        if let Some(sent) = &self.sent {
            sent.borrow_mut().push(message.clone());
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::FEATURE_NONE
    }

    fn features_known(&self) -> bool {
        true
    }
}

/// A device the app opens again and again, signed in as `who` with
/// `claims`: its private store and its database file outlive each session.
struct Returning {
    who: AuthorSubject,
    claims: Option<BTreeMap<String, Value>>,
    store: MemoryStore,
    path: PathBuf,
}

/// One app session: its encryption runtime, and what the authority sent it.
struct Opened {
    client: Rc<E2eeClient>,
    db: Rc<Db>,
    _link: Upstream,
    who: AuthorSubject,
    runtime: Rc<Encryption>,
    shipped: Rc<RefCell<Vec<SyncMessage>>>,
}

impl Returning {
    fn new(dir: &Path, who: AuthorSubject, claims: Option<BTreeMap<String, Value>>) -> Self {
        Self {
            who,
            claims,
            store: MemoryStore::new(),
            path: dir.join("device.db"),
        }
    }

    fn open(&self, server: &Db) -> Opened {
        let settings = EncryptionSettings::default();
        let client = Rc::new(open_account(
            Rc::new(self.store.clone()),
            self.who,
            settings.clone(),
            None,
        ));
        let config = DbConfig::new(
            secure_schema_with(&settings),
            DbIdentity {
                node: NodeUuid::from_bytes([7; 16]),
                author: self.who,
            },
        )
        .with_e2ee(client.hooks());
        let db = block_on(Db::open_at(config, &self.path, FileOptions::default())).unwrap();
        let up = Rc::new(RefCell::new(VecDeque::new()));
        let down = Rc::new(RefCell::new(VecDeque::new()));
        let shipped = Rc::new(RefCell::new(Vec::new()));
        let link = block_on(db.connect_upstream(Box::new(Tapped {
            out: up.clone(),
            inbound: down.clone(),
            sent: None,
        })));
        block_on(server.accept_subscriber_with_claims(
            Box::new(Tapped {
                out: down,
                inbound: up,
                sent: Some(shipped.clone()),
            }),
            self.who,
            self.claims.clone(),
        ))
        .unwrap();
        pump(server, &db);
        assert!(block_on(client.prepare(&db)).unwrap());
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
        let opened = Opened {
            client,
            db,
            _link: link,
            who: self.who,
            runtime,
            shipped,
        };
        opened.settle(server);
        opened
    }
}

impl Opened {
    /// Runs the runtime and the sync until both are idle.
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

    /// A project of which this account is the only member, with one note.
    fn space(&self, server: &Db) -> uuid::Uuid {
        let space = project(&self.db, "plans");
        pump(server, &self.db);
        let scope = block_on(self.db.table_identity("projects"))
            .unwrap()
            .unwrap()
            .0;
        let cells = BTreeMap::from([
            (
                "scopeId".to_owned(),
                Value::Uuid(scope.to_string().parse().unwrap()),
            ),
            ("identifier".to_owned(), Value::Uuid(space)),
            (
                "accountId".to_owned(),
                Value::Uuid(account_id(self.who).parse().unwrap()),
            ),
        ]);
        block_on(self.db.insert(MEMBERS, cells, Default::default())).unwrap();
        pump(server, &self.db);
        drive(
            server,
            &[&self.db],
            host_write(&self.client, &self.db, async || {
                self.db
                    .insert("notes", note(space, "secret"), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(server, &self.db);
        space
    }

    /// The row images of `table` the authority shipped this session so far.
    fn images_of(&self, table: &str) -> usize {
        self.shipped
            .borrow()
            .iter()
            .map(|message| match message {
                SyncMessage::Rows { images, .. } => {
                    images.iter().filter(|image| image.table == table).count()
                }
                _ => 0,
            })
            .sum()
    }

    fn close(self) {
        self.runtime.stop();
        drop(self);
    }
}

/// Opens a device signed in with `claims`, makes `spaces` spaces it alone
/// is a member of, then reopens it twice with nothing changed, and returns
/// the space root images each reopen was shipped.
fn root_images_per_reopen(claims: Option<BTreeMap<String, Value>>, spaces: usize) -> Vec<usize> {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let dir = tempfile::tempdir().unwrap();
    let device = Returning::new(dir.path(), account(0xa1), claims);
    let first = device.open(&server);
    for _ in 0..spaces {
        first.space(&server);
    }
    first.settle(&server);
    first.close();
    (0..2)
        .map(|_| {
            let session = device.open(&server);
            let shipped = session.images_of(SPACES);
            session.close();
            shipped
        })
        .collect()
}

/// Contract: a reopen with nothing new ships no space root again, for a
/// session without claims.
///
/// ```text
/// alice ──first open: 5 spaces──► reopen ×2: 0 root images each
/// ```
#[test]
fn a_reopen_ships_no_unchanged_space_root() {
    within(|| {
        assert_eq!(root_images_per_reopen(None, 5), vec![0, 0]);
    });
}

/// Contract: the same for a session that signed in with claims (an app's
/// `authenticate` returning `claims: {}`): its claims are the same at each
/// reopen, so its reads resume as one without claims does.
///
/// ```text
/// alice (claims {}) ──first open: 5 spaces──► reopen ×2: 0 root images each
/// ```
#[test]
fn a_reopen_with_claims_ships_no_unchanged_space_root() {
    within(|| {
        assert_eq!(root_images_per_reopen(Some(BTreeMap::new()), 5), vec![0, 0]);
    });
}

/// Opens a device signed in without claims, makes `spaces` spaces it
/// alone is a member of, then reopens it twice with nothing changed, and
/// returns, for each reopen, the row images of every table the authority
/// shipped and the bytes of every message it sent.
fn shipped_per_reopen(spaces: usize) -> Vec<(usize, usize)> {
    let server = secure_authority_with(&EncryptionSettings::default(), None);
    let dir = tempfile::tempdir().unwrap();
    let device = Returning::new(dir.path(), account(0xa1), None);
    let first = device.open(&server);
    for _ in 0..spaces {
        first.space(&server);
    }
    first.settle(&server);
    first.close();
    (0..2)
        .map(|_| {
            let session = device.open(&server);
            let shipped = session.shipped.borrow();
            let images = shipped
                .iter()
                .map(|message| match message {
                    SyncMessage::Rows { images, .. } => images.len(),
                    _ => 0,
                })
                .sum();
            let bytes = shipped
                .iter()
                .map(|message| postcard::to_allocvec(message).unwrap().len())
                .sum();
            drop(shipped);
            session.close();
            (images, bytes)
        })
        .collect()
}

/// Contract: a reopen with nothing new ships no row of any table again,
/// though each space's background pass reads its members, deliveries
/// and the accounts they name in a transaction, after the read that pins
/// its snapshot: those reads resume as the first one does. What is left
/// is the reads' own messages, a few hundred bytes per space.
///
/// ```text
/// alice ──first open: 10 spaces──► reopen ×2: 0 row images, < 600 bytes per space
/// ```
#[test]
fn a_reopen_ships_no_row_of_any_table_again() {
    within(|| {
        const SPACES: usize = 10;
        for (images, bytes) in shipped_per_reopen(SPACES) {
            assert_eq!(images, 0, "no row ships again");
            assert!(
                bytes / SPACES < 600,
                "{} bytes per space shipped",
                bytes / SPACES
            );
        }
    });
}
