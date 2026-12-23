//! A device that verified a space's chain keeps a signed record of how far
//! it got (`E2EE_PROTOCOL.md` §3.3, §6.2) and later reads and checks only
//! what follows: against a real authority with the system tables, through
//! the runtime's public calls. What the server shows is altered only
//! through the runtime's test view of the rows it reads.

mod common;
#[allow(dead_code)]
#[path = "../../jazz-e2ee/tests/common/mechanisms.rs"]
mod mechanisms;

use std::collections::BTreeMap;
use std::rc::Rc;

use common::*;
use jazz::db::{Db, DbConfig, DbIdentity, RemoteLinkHint, block_on};
use jazz::e2ee::EncryptionSettings;
use jazz::ids::{AuthorSubject, NodeUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz_e2ee::OsRandom;
use jazz_e2ee::agility::MechanismConfig;
use jazz_e2ee::protocol::content::local::HeldChainRecord;
use jazz_e2ee::protocol::domain::AppDomain;
use jazz_e2ee::protocol::records::space::{SpaceRoot, SpaceSuccessor};
use jazz_e2ee::protocol::space::AccountDirectory;
use jazz_e2ee::protocol::space::build::{Author, SpaceWriter, space_root};
use jazz_e2ee::protocol::{Accepted, Position, ProtocolError};
use jazz_e2ee::registry::Registry;
use jazz_e2ee_client::{
    ChainReadCounts, ClientError, E2eeClient, KeylessHooks, MemoryStore, PrivateStore, Report,
    SpaceKeyState,
};

const MEMBERS: &str = "__e2ee_members";

/// Runs `test` on its own thread; a hang fails after five minutes.
fn within(test: impl FnOnce() + Send + 'static) {
    let (done, finished) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    match finished.recv_timeout(std::time::Duration::from_secs(300)) {
        Ok(()) => thread.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => thread.join().unwrap(),
        Err(_) => panic!("the test did not finish in five minutes"),
    }
}

/// One account's runtime and client database on `server`.
struct Device {
    who: AuthorSubject,
    client: E2eeClient,
    db: Db,
    store: MemoryStore,
    _link: jazz::db::Upstream,
}

impl Device {
    fn open(server: &Db, who: AuthorSubject, store: MemoryStore, node: u8) -> Self {
        Self::open_with(
            server,
            who,
            store,
            node,
            &EncryptionSettings::default(),
            Registry::builtin(),
        )
    }

    /// [`Self::open`], over a link that negotiated `features`.
    fn open_over(
        server: &Db,
        who: AuthorSubject,
        store: MemoryStore,
        node: u8,
        features: jazz::wire::WireFeatures,
    ) -> Self {
        let settings = EncryptionSettings::default();
        let client = block_on(E2eeClient::open(jazz_e2ee_client::ClientConfig {
            store: Rc::new(store.clone()),
            declarations: declarations_with(settings.clone()),
            account_id: account_id(who),
            registry: Registry::builtin(),
            random: Box::new(OsRandom),
            device_account: None,
        }))
        .unwrap();
        let (db, link, _) =
            session_with_features(&client, server, who, &settings, node, None, features);
        let device = Self {
            who,
            client,
            db,
            store,
            _link: link,
        };
        device.activate(server);
        device
    }

    /// A device of an application with `settings`, on a host registry.
    fn open_with(
        server: &Db,
        who: AuthorSubject,
        store: MemoryStore,
        node: u8,
        settings: &EncryptionSettings,
        registry: Registry,
    ) -> Self {
        let client = block_on(E2eeClient::open(jazz_e2ee_client::ClientConfig {
            store: Rc::new(store.clone()),
            declarations: declarations_with(settings.clone()),
            account_id: account_id(who),
            registry,
            random: Box::new(OsRandom),
            device_account: None,
        }))
        .unwrap();
        let (db, link) = session(&client, server, who, settings, node, None);
        let device = Self {
            who,
            client,
            db,
            store,
            _link: link,
        };
        let status = drive(
            server,
            &[&device.db],
            device.client.ensure_account(&device.db),
        );
        assert_eq!(status.unwrap(), jazz_e2ee_client::AccountStatus::Active);
        device
    }

    fn id(&self) -> String {
        account_id(self.who)
    }

    fn activate(&self, server: &Db) {
        let status = drive(server, &[&self.db], self.client.ensure_account(&self.db));
        assert_eq!(status.unwrap(), jazz_e2ee_client::AccountStatus::Active);
    }

    fn address(&self, space: uuid::Uuid) -> jazz::e2ee::SpaceAddress {
        let scope = block_on(self.db.table_identity("projects"))
            .unwrap()
            .unwrap()
            .0;
        jazz::e2ee::SpaceAddress {
            scope_id: scope.to_string(),
            identifier: space.to_string(),
        }
    }

    fn acquire(&self, server: &Db, space: uuid::Uuid) -> Result<SpaceKeyState, ClientError> {
        pump(server, &self.db);
        drive(
            server,
            &[&self.db],
            self.client.acquire(&self.db, &self.address(space)),
        )
    }

    fn rotate(&self, server: &Db, space: uuid::Uuid) {
        pump(server, &self.db);
        drive(
            server,
            &[&self.db],
            self.client.rotate(&self.db, &self.address(space)),
        )
        .unwrap();
    }

    /// The depths of the keys held for `space`.
    fn held_depths(&self, space: uuid::Uuid) -> Vec<usize> {
        let address = address(&self.db, space);
        self.client.with_held(|held| {
            held.roots_of(&address)
                .into_iter()
                .flat_map(|root| root.held().map(|(depth, _)| depth))
                .collect()
        })
    }

    /// The epoch at `depth` of the lineage held for `space`.
    fn epoch_at(&self, space: uuid::Uuid, depth: usize) -> String {
        let address = address(&self.db, space);
        self.client.with_held(|held| {
            held.roots_of(&address)[0]
                .epoch_at(depth)
                .unwrap()
                .to_owned()
        })
    }

    /// The held-chain record of the space's root, as stored.
    fn record(&self) -> (String, String, Vec<u8>) {
        let scope = self.store.scopes().pop().unwrap();
        let name = block_on(self.store.list(&scope))
            .unwrap()
            .into_iter()
            .find(|name| name.starts_with("chain-"))
            .expect("a held-chain record");
        let bytes = block_on(self.store.load(&scope, &name))
            .unwrap()
            .unwrap()
            .bytes;
        (scope, name, bytes)
    }
}

fn add_member(server: &Db, by: &Device, space: uuid::Uuid, account: &str) {
    let scope = block_on(by.db.table_identity("projects"))
        .unwrap()
        .unwrap()
        .0;
    let cells = BTreeMap::from([
        ("scopeId".to_owned(), Value::Uuid(scope)),
        ("identifier".to_owned(), Value::Uuid(space)),
        (
            "accountId".to_owned(),
            Value::Uuid(uuid::Uuid::parse_str(account).unwrap()),
        ),
    ]);
    block_on(server.insert(MEMBERS, cells, Default::default())).unwrap();
    pump(server, &by.db);
}

fn member_row(server: &Db, account: &str) -> jazz::ids::RowUuid {
    all(server, Query::from(MEMBERS))
        .unwrap()
        .into_iter()
        .find(|row| {
            row.cell("accountId") == Some(Value::Uuid(uuid::Uuid::parse_str(account).unwrap()))
        })
        .unwrap()
        .row_uuid()
}

fn remove_member(server: &Db, account: &str) {
    block_on(server.delete(MEMBERS, member_row(server, account), Default::default())).unwrap();
}

fn deliver(server: &Db, holder: &Device, others: &[&Device], space: uuid::Uuid) -> usize {
    let mut dbs: Vec<&Db> = vec![&holder.db];
    dbs.extend(others.iter().map(|device| &device.db));
    pump(server, &holder.db);
    drive(
        server,
        &dbs,
        deliver_for(&holder.client, &holder.db, &holder.address(space)),
    )
    .unwrap()
}

/// Alice's space with one note, Bob a member holding its root key.
fn shared_space(server: &Db) -> (Device, Device, uuid::Uuid) {
    shared_space_with(server, &|who, store, node| {
        Device::open(server, who, store, node)
    })
}

/// [`shared_space`], with devices `open` makes.
fn shared_space_with(
    server: &Db,
    open: &dyn Fn(AuthorSubject, MemoryStore, u8) -> Device,
) -> (Device, Device, uuid::Uuid) {
    let alice = open(account(0xa1), MemoryStore::new(), 1);
    let bob = open(account(0xb0), MemoryStore::new(), 2);
    let space = project(&alice.db, "plans");
    pump(server, &alice.db);
    add_member(server, &alice, space, &alice.id());
    add_member(server, &alice, space, &bob.id());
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
    drive(server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
    deliver(server, &alice, &[&bob], space);
    (alice, bob, space)
}

fn counts(device: &Device) -> ChainReadCounts {
    device.client.take_chain_read_counts()
}

fn forks(reports: &[Report]) -> Vec<Report> {
    reports
        .iter()
        .filter(|report| matches!(report, Report::ChainFork { .. }))
        .cloned()
        .collect()
}

/// Contract: once bob's device has verified alice's space to version 100,
/// a later acquisition reads every root, the last successor it verified
/// and what follows it, and nothing of the 99 successors before: one
/// rotation later it reads two successor rows where a full replay reads
/// 101, holds the new key, and records the deeper prefix. A device 16 or
/// more versions behind (17 predecessor reads) replays in full instead.
///
/// ```text
/// alice ──rotate ×100──► server ──acquire (full replay, record 100)──► bob
/// alice ──rotate──► server ──acquire (tip 100 + successor 101)──► bob
/// alice ──rotate ×17──► server ──acquire (full replay, record 118)──► bob
/// ```
#[test]
fn a_later_acquisition_reads_only_what_follows_the_verified_prefix() {
    within(|| {
        const DEPTH: usize = 100;
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        for _ in 0..DEPTH {
            alice.rotate(&server, space);
        }
        counts(&bob);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let first = counts(&bob);
        assert_eq!(
            (first.replayed, first.resumed, first.successor_rows),
            (1, 0, DEPTH)
        );
        assert_eq!(first.records_written, 1);

        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let later = counts(&bob);
        assert_eq!(
            later,
            ChainReadCounts {
                resumed: 1,
                replayed: 0,
                successor_rows: 2,
                records_written: 1,
            }
        );
        assert_eq!(bob.held_depths(space).last(), Some(&(DEPTH + 1)));

        // Nothing new: the record is not written again.
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(counts(&bob).records_written, 0);

        for _ in 0..17 {
            alice.rotate(&server, space);
        }
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let behind = counts(&bob);
        assert_eq!(
            (behind.replayed, behind.resumed, behind.records_written),
            (1, 0, 1)
        );
        assert_eq!(bob.held_depths(space).last(), Some(&(DEPTH + 18)));
    });
}

/// Contract: a held-chain record that is missing, altered, another
/// device's, or over another lineage is skipped (reported, except a
/// missing one), and bob's next acquisition replays the chain in full,
/// succeeds, and writes a new record that the one after resumes from.
///
/// ```text
/// bob's store: chain record ──{deleted, flipped signature byte, alice's
///   record, re-signed over another prefix}──► reopen ──acquire──► full
///   replay, held, record written ──acquire──► resumed
/// ```
#[test]
fn a_missing_or_altered_chain_record_is_skipped_and_written_again() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (scope, name, bytes) = bob.record();
        let (_, alice_name, alice_bytes) = alice.record();
        assert_eq!(alice_name, name, "both record the same root");
        let resign = |change: &dyn Fn(&mut HeldChainRecord)| {
            let mut record = HeldChainRecord::decode(&bytes).unwrap();
            change(&mut record);
            let device = bob.client.device().unwrap().clone();
            let registry = Registry::builtin();
            let signer = registry
                .signer(device.signing.public.mechanism.as_mechanism())
                .unwrap();
            record.signature = signer
                .sign(&device.signing, &record.signed_bytes().unwrap())
                .unwrap();
            record.encode().unwrap()
        };
        let mut flipped = HeldChainRecord::decode(&bytes).unwrap();
        flipped.signature[0] ^= 1;
        let cases: Vec<(&str, Option<Vec<u8>>)> = vec![
            ("deleted", None),
            ("flipped", Some(flipped.encode().unwrap())),
            ("another device's", Some(alice_bytes)),
            (
                "another lineage's",
                Some(resign(&|record| record.prefix = "0".repeat(64))),
            ),
        ];
        for (node, (case, replaced)) in (3..).zip(cases) {
            let store = MemoryStore::new();
            for doc in block_on(bob.store.list(&scope)).unwrap() {
                let stored = block_on(bob.store.load(&scope, &doc)).unwrap().unwrap();
                if doc != name {
                    store.overwrite(&scope, &doc, stored.bytes);
                } else if let Some(replaced) = &replaced {
                    store.overwrite(&scope, &doc, replaced.clone());
                }
            }
            let reopened = Device::open(&server, bob.who, store, node);
            assert_eq!(
                reopened.acquire(&server, space).unwrap(),
                SpaceKeyState::Held,
                "{case}"
            );
            let skipped: Vec<_> = reopened
                .client
                .take_reports()
                .into_iter()
                .filter(|report| {
                    matches!(report, Report::SkippedRecord { document, .. } if *document == name)
                })
                .collect();
            assert_eq!(skipped.len(), usize::from(replaced.is_some()), "{case}");
            let counts = counts(&reopened);
            assert_eq!(
                (counts.replayed, counts.resumed, counts.records_written),
                (1, 0, 1),
                "{case}"
            );
            assert_eq!(
                reopened.acquire(&server, space).unwrap(),
                SpaceKeyState::Held
            );
            assert_eq!(
                reopened.client.take_chain_read_counts().resumed,
                1,
                "{case}"
            );
        }
    });
}

/// A root of `space` by alice's device, valid at `position`, that is not
/// the space's root.
fn another_valid_root(
    alice: &Device,
    space: uuid::Uuid,
    position: Position,
) -> Accepted<SpaceRoot> {
    let registry = &Registry::builtin();
    let domain = AppDomain::new(
        &app_id().as_object_id().uuid().to_string(),
        Some(ENVIRONMENT),
    )
    .unwrap();
    let address = address(&alice.db, space);
    let records = alice
        .client
        .with_account(|account| {
            let ledgers = vec![account.public.clone()];
            let directory =
                AccountDirectory::new(&ledgers, &domain, registry, account.public.through).unwrap();
            let device = alice.client.device().unwrap().clone();
            let author =
                Author::new(&directory, alice.client.account_id(), &account.key, &device).unwrap();
            let writer = SpaceWriter {
                suite: registry.select(&MechanismConfig::default()).unwrap(),
                registry,
                domain: &domain,
                account_id: alice.client.account_id(),
            };
            space_root(&writer, &address, &author, &mut OsRandom).unwrap()
        })
        .unwrap();
    Accepted::new(position, records.root)
}

type View = dyn Fn(&mut Vec<Accepted<SpaceRoot>>, &mut Vec<Accepted<SpaceSuccessor>>);

/// Contract: once bob verified alice's space to version 3, a server that
/// shows him another chain is reported once, as `chain-fork`, and refused:
/// the acquisition fails, his held keys and his record do not change, and
/// a server that shows the verified chain again is read as before. The
/// server here moves version 3, shows a valid root ordered before the
/// space's, or (to a device 17 versions behind, which replays in full)
/// moves version 2. A server that hides version 3 from a read whose cut
/// is past it shows no other chain, so no fork, but withholds a version
/// it accepted: the read is refused as `stale-state`.
///
/// ```text
/// bob verified R ── s1 ── s2 ── s3
/// server shows     R ── s1 ── s2 ── s3'   (s3 moved)       ──► fork at 3
///             R' < R                      (earlier root)   ──► fork at 0
///                  R ── s1 ── s2' …       (s2 moved)       ──► fork at 2
///                  R ── s1 ── s2          (s3 hidden)      ──► stale, no fork
/// ```
#[test]
fn a_server_that_shows_another_chain_is_reported_once_and_refused() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        for _ in 0..3 {
            alice.rotate(&server, space);
        }
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let seen = observe_reports(&bob.client);
        let successor_id = |depth: usize| {
            bob.client.with_held(|held| {
                held.roots_of(&address(&bob.db, space))[0].successors()[depth - 1]
                    .id
                    .clone()
            })
        };
        let moved = |id: String| -> Rc<View> {
            Rc::new(move |_, successors| {
                for row in successors.iter_mut().filter(|row| row.row.id == id) {
                    row.position = Position(row.position.0 + 1);
                }
            })
        };
        let (_, _, record) = bob.record();
        let root_at = HeldChainRecord::decode(&record).unwrap().positions[0];
        let earlier = another_valid_root(&alice, space, Position(root_at.0 - 1));
        let earlier_epoch = earlier.row.epoch_id.clone();
        // A later write, so a read's cut is past the last successor.
        project(&alice.db, "later");
        pump(&server, &alice.db);

        let held = bob.held_depths(space);
        let refused = |case: &str, view: Rc<View>, depth: usize, shown: String| {
            seen.borrow_mut().clear();
            bob.client.set_server_view_for_test(Some(view));
            for _ in 0..2 {
                let refused = bob.acquire(&server, space);
                assert!(
                    matches!(refused, Err(ClientError::ChainFork)),
                    "{case}: {refused:?}"
                );
            }
            assert_eq!(
                forks(&seen.borrow()),
                [Report::ChainFork {
                    space: bob.address(space),
                    depth,
                    held_epoch_id: bob.epoch_at(space, depth),
                    shown_epoch_id: shown,
                }],
                "{case}: one report for two refused acquisitions"
            );
            assert_eq!(bob.held_depths(space), held, "{case}: nothing used");
            assert_eq!(bob.record().2, record, "{case}: the record is kept");
            bob.client.set_server_view_for_test(None);
            assert_eq!(
                bob.acquire(&server, space).unwrap(),
                SpaceKeyState::Held,
                "{case}"
            );
        };
        refused(
            "moved tip",
            moved(successor_id(3)),
            3,
            bob.epoch_at(space, 3),
        );
        refused(
            "earlier root",
            Rc::new(move |roots, _| roots.push(earlier.clone())),
            0,
            earlier_epoch,
        );

        let tip = successor_id(3);
        seen.borrow_mut().clear();
        bob.client
            .set_server_view_for_test(Some(Rc::new(move |_, successors| {
                successors.retain(|row| row.row.id != tip)
            })));
        let stale = bob.acquire(&server, space);
        assert!(
            matches!(stale, Err(ClientError::ChainWithheld)),
            "a hidden tip is stale: {stale:?}"
        );
        assert!(forks(&seen.borrow()).is_empty(), "a hidden tip is no fork");
        assert_eq!(bob.held_depths(space), held);
        assert_eq!(bob.record().2, record);
        bob.client.set_server_view_for_test(None);

        // Seventeen versions on, bob replays in full: a version inside
        // what he verified that moved is a fork.
        for _ in 0..17 {
            alice.rotate(&server, space);
        }
        refused(
            "moved middle",
            moved(successor_id(2)),
            2,
            bob.epoch_at(space, 2),
        );
        assert_eq!(bob.held_depths(space).last(), Some(&20));
    });
}

/// Contract: a read without the recorded root as bob verified it, which
/// shows a valid root ordered after it instead, is a fork like any other:
/// reported once and refused, while his held keys, his record and his
/// verified account stay.
///
/// ```text
/// bob verified R ── s1
/// server shows R' > R alone, or R moved later ──► fork at 0, account kept
/// ```
#[test]
fn a_later_root_in_place_of_the_recorded_one_is_a_fork() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (_, _, record) = bob.record();
        let root_at = HeldChainRecord::decode(&record).unwrap().positions[0];
        let after = Position(root_at.0 + 1);
        let later = another_valid_root(&alice, space, after);
        // A later write, so a read's cut is past the shown root.
        project(&alice.db, "later");
        pump(&server, &alice.db);
        let held = bob.held_depths(space);
        let seen = observe_reports(&bob.client);
        let cases: [(&str, Rc<View>); 2] = [
            (
                "another root",
                Rc::new(move |roots, _| {
                    if !roots.is_empty() {
                        *roots = vec![later.clone()];
                    }
                }),
            ),
            (
                "moved root",
                Rc::new(move |roots, _| {
                    for root in roots.iter_mut() {
                        root.position = after;
                    }
                }),
            ),
        ];
        for (case, view) in cases {
            seen.borrow_mut().clear();
            bob.client.set_server_view_for_test(Some(view));
            for _ in 0..2 {
                let refused = bob.acquire(&server, space);
                assert!(
                    matches!(refused, Err(ClientError::ChainFork)),
                    "{case}: {refused:?}"
                );
                assert!(
                    bob.client.with_account(|_| ()).is_some(),
                    "{case}: the account stays verified"
                );
            }
            let reported = forks(&seen.borrow());
            assert!(
                matches!(&reported[..], [Report::ChainFork { depth: 0, .. }]),
                "{case}: {reported:?}"
            );
            assert_eq!(bob.held_depths(space), held, "{case}");
            assert_eq!(bob.record().2, record, "{case}");
            bob.client.set_server_view_for_test(None);
            assert_eq!(
                bob.acquire(&server, space).unwrap(),
                SpaceKeyState::Held,
                "{case}"
            );
        }
    });
}

/// Contract: a fork refuses only its own space. Bob's account stays
/// verified: after a fork in one space, he acquires another, untouched
/// space without verifying his account again, and the forked space stays
/// refused, reported once.
///
/// ```text
/// bob verified space A; server shows A with an earlier root ──► fork, refused
/// bob: acquire space B ──► held (no re-verification); A ──► refused again
/// ```
#[test]
fn a_fork_refuses_only_its_own_space() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, forked) = shared_space(&server);
        alice.rotate(&server, forked);
        assert_eq!(bob.acquire(&server, forked).unwrap(), SpaceKeyState::Held);
        let (_, _, record) = bob.record();
        let root_at = HeldChainRecord::decode(&record).unwrap().positions[0];
        let earlier = another_valid_root(&alice, forked, Position(root_at.0 - 1));
        let forked_root = bob.client.with_held(|held| {
            held.roots_of(&address(&bob.db, forked))[0]
                .root()
                .id
                .clone()
        });

        let untouched = project(&alice.db, "notes");
        pump(&server, &alice.db);
        add_member(&server, &alice, untouched, &alice.id());
        add_member(&server, &alice, untouched, &bob.id());
        drive(
            &server,
            &[&alice.db],
            host_write(&alice.client, &alice.db, async || {
                alice
                    .db
                    .insert("notes", note(untouched, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        deliver(&server, &alice, &[&bob], untouched);

        let seen = observe_reports(&bob.client);
        let earlier_root: Rc<View> = Rc::new(move |roots, _| {
            if roots.iter().any(|root| root.row.id == forked_root) {
                roots.push(earlier.clone());
            }
        });
        bob.client.set_server_view_for_test(Some(earlier_root));
        let refused = bob.acquire(&server, forked);
        assert!(
            matches!(refused, Err(ClientError::ChainFork)),
            "{refused:?}"
        );
        assert_eq!(forks(&seen.borrow()).len(), 1);

        assert_eq!(
            bob.acquire(&server, untouched).unwrap(),
            SpaceKeyState::Held,
            "the account stays verified"
        );
        let again = bob.acquire(&server, forked);
        assert!(matches!(again, Err(ClientError::ChainFork)), "{again:?}");
        assert_eq!(forks(&seen.borrow()).len(), 1, "reported once");
    });
}

/// Contract: a chain that conflicts with what bob verified is never used,
/// whoever answered the read; only an answer of the authority is reported.
/// With bob's link failed, his replica answers the chain read at the cut it
/// knows, and may leave out what the authority accepted by then: another
/// root or a moved version is refused quietly, and a version missing from
/// it only shows less. Nothing is retried. The same rows, answered by the
/// authority over a live link, are a reported fork or a withheld version.
///
/// ```text
/// bob verified R ── s1 ── s2 ── s3
///                             link failed           link live
/// earlier root / moved s3 ──► refused, no report    chain-fork
/// hidden s3               ──► shows less: held      stale, refused
/// ```
#[test]
fn a_conflicting_chain_is_refused_and_reported_only_when_the_authority_answered() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        for _ in 0..3 {
            alice.rotate(&server, space);
        }
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let seen = observe_reports(&bob.client);
        let tip = bob.client.with_held(|held| {
            held.roots_of(&address(&bob.db, space))[0].successors()[2]
                .id
                .clone()
        });
        let (_, _, record) = bob.record();
        let root_at = HeldChainRecord::decode(&record).unwrap().positions[0];
        let earlier = another_valid_root(&alice, space, Position(root_at.0 - 1));
        project(&alice.db, "later");
        pump(&server, &alice.db);
        let held = bob.held_depths(space);

        let moved_tip = tip.clone();
        let hidden_tip = tip;
        let cases: [(&str, Rc<View>, Option<usize>); 3] = [
            (
                "earlier root",
                Rc::new(move |roots, _| roots.push(earlier.clone())),
                Some(0),
            ),
            (
                "moved tip",
                Rc::new(move |_, successors| {
                    for row in successors.iter_mut().filter(|row| row.row.id == moved_tip) {
                        row.position = Position(row.position.0 + 1);
                    }
                }),
                Some(3),
            ),
            (
                "hidden tip",
                Rc::new(move |_, successors| successors.retain(|row| row.row.id != hidden_tip)),
                None,
            ),
        ];
        for (case, view, fork) in cases {
            seen.borrow_mut().clear();
            bob.client.set_server_view_for_test(Some(view));
            block_on(bob.db.set_remote_link_hint(RemoteLinkHint::Failed));
            counts(&bob);
            let unanswered = bob.acquire(&server, space);
            if fork.is_some() {
                assert!(
                    matches!(unanswered, Err(ClientError::ChainUnconfirmed)),
                    "{case}: {unanswered:?}"
                );
            } else {
                assert_eq!(
                    unanswered.unwrap(),
                    SpaceKeyState::Held,
                    "{case}: the replica's read only shows less"
                );
            }
            assert!(
                bob.client.with_account(|_| ()).is_some(),
                "{case}: the account stays verified"
            );
            let read = counts(&bob);
            assert_eq!(
                (read.resumed, read.replayed),
                (0, 1),
                "{case}: one read, no retry"
            );
            assert!(seen.borrow().is_empty(), "{case}: nothing reported");
            assert_eq!(bob.held_depths(space), held, "{case}");
            assert_eq!(bob.record().2, record, "{case}: the record is kept");

            block_on(bob.db.set_remote_link_hint(RemoteLinkHint::Live));
            let refused = bob.acquire(&server, space);
            match fork {
                Some(depth) => {
                    assert!(
                        matches!(refused, Err(ClientError::ChainFork)),
                        "{case}: {refused:?}"
                    );
                    let reported = forks(&seen.borrow());
                    assert_eq!(reported.len(), 1, "{case}");
                    assert!(
                        matches!(&reported[0], Report::ChainFork { depth: shown, .. } if *shown == depth),
                        "{case}: {reported:?}"
                    );
                }
                None => {
                    assert!(
                        matches!(refused, Err(ClientError::ChainWithheld)),
                        "{case}: {refused:?}"
                    );
                    assert!(forks(&seen.borrow()).is_empty(), "{case}");
                }
            }
            assert_eq!(bob.held_depths(space), held, "{case}");
            assert_eq!(bob.record().2, record, "{case}");
            bob.client.set_server_view_for_test(None);
            assert_eq!(
                bob.acquire(&server, space).unwrap(),
                SpaceKeyState::Held,
                "{case}"
            );
        }
    });
}

/// Contract: a fork is reported only when the authority answered every read
/// that decides the chain. Bob's link fails for one of them only: the root read,
/// the full read of the versions, or the read of carol's account, who wrote version 1 and is named only by the
/// full read of the versions. Either way an earlier root is refused without
/// a report; with every read answered it is a fork.
///
/// ```text
/// bob verified R ── s1 (carol) ── s2 (alice); shown R' < R
/// roots ✗  successors ✓  carol's account ✓ ──► refused, no report
/// roots ✓  successors ✗  carol's account ✓ ──► refused, no report
/// roots ✓  successors ✓  carol's account ✗ ──► refused, no report
/// roots ✓  successors ✓  carol's account ✓ ──► chain-fork
/// ```
#[test]
fn a_fork_is_reported_only_when_every_read_that_decides_the_chain_was_answered() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = space_with_carols_version(&server);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (_, _, record) = bob.record();
        let record = HeldChainRecord::decode(&record).unwrap();
        assert_eq!(record.depth, 2);
        let earlier = another_valid_root(&alice, space, Position(record.positions[0].0 - 1));
        project(&alice.db, "later");
        pump(&server, &alice.db);
        let address = bob.address(space);
        let Device {
            client, db, _link, ..
        } = bob;
        let db = Rc::new(db);
        let seen = observe_reports(&client);
        let acquire = || drive(&server, &[&db], client.acquire(&db, &address));

        // The view runs after each root or successor read: it switches the
        // link between that read and the next.
        let show = |[after_roots, after_resume, after_all]: [Option<RemoteLinkHint>; 3]| {
            let (db, earlier) = (Rc::clone(&db), earlier.clone());
            let view: Rc<View> = Rc::new(move |roots, successors| {
                if !roots.is_empty() {
                    roots.push(earlier.clone());
                    if let Some(hint) = after_roots {
                        block_on(db.set_remote_link_hint(hint));
                    }
                }
                // The resume's last read finds no version after the tip.
                if roots.is_empty()
                    && successors.is_empty()
                    && let Some(hint) = after_resume
                {
                    block_on(db.set_remote_link_hint(hint));
                }
                // Only the full read shows both versions.
                if successors.len() == 2
                    && let Some(hint) = after_all
                {
                    block_on(db.set_remote_link_hint(hint));
                }
            });
            client.set_server_view_for_test(Some(view));
        };
        let (live, failed) = (RemoteLinkHint::Live, RemoteLinkHint::Failed);
        for (case, first, then) in [
            ("roots", failed, [Some(live), None, None]),
            ("versions", live, [None, Some(failed), Some(live)]),
            ("carol's account", live, [None, None, Some(failed)]),
        ] {
            pump(&server, &db);
            show(then);
            block_on(db.set_remote_link_hint(first));
            let unconfirmed = acquire();
            assert!(
                matches!(unconfirmed, Err(ClientError::ChainUnconfirmed)),
                "{case}: {unconfirmed:?}"
            );
            assert!(seen.borrow().is_empty(), "{case}: nothing reported");
            block_on(db.set_remote_link_hint(live));
        }
        show([None; 3]);
        let refused = acquire();
        assert!(
            matches!(refused, Err(ClientError::ChainFork)),
            "{refused:?}"
        );
        assert_eq!(forks(&seen.borrow()).len(), 1);
    });
}

/// Contract: whether a version was withheld is judged by the full read of
/// the versions alone. Bob's link fails for the read that tries to resume,
/// and again for the read of carol's account, who wrote version 1 and is
/// named only by the full read; the authority answers that full read, which
/// lacks the version he recorded last: refused as stale.
///
/// ```text
/// roots ✓  resume ✗  versions ✓ (s2 missing)  carol's account ✗ ──► stale
/// ```
#[test]
fn only_the_read_of_the_versions_decides_that_one_is_withheld() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = space_with_carols_version(&server);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let tip = bob.client.with_held(|held| {
            held.roots_of(&address(&bob.db, space))[0].successors()[1]
                .id
                .clone()
        });
        project(&alice.db, "later");
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        let address = bob.address(space);
        let Device {
            client, db, _link, ..
        } = bob;
        let db = Rc::new(db);
        let link = Rc::clone(&db);
        client.set_server_view_for_test(Some(Rc::new(move |roots, successors| {
            // After the resume's last read, which finds no version, the
            // link is back for the full read, which shows both.
            let resumed = roots.is_empty() && successors.is_empty();
            if !roots.is_empty() || successors.len() == 2 {
                block_on(link.set_remote_link_hint(RemoteLinkHint::Failed));
            } else if resumed {
                block_on(link.set_remote_link_hint(RemoteLinkHint::Live));
            }
            successors.retain(|row| row.row.id != tip);
        })));
        let withheld = drive(&server, &[&db], client.acquire(&db, &address));
        assert!(
            matches!(withheld, Err(ClientError::ChainWithheld)),
            "{withheld:?}"
        );
    });
}

/// [`shared_space`] at version 2: carol wrote version 1, alice version 2.
fn space_with_carols_version(server: &Db) -> (Device, Device, uuid::Uuid) {
    let (alice, bob, space) = shared_space(server);
    let carol = Device::open(server, account(0xc0), MemoryStore::new(), 3);
    add_member(server, &alice, space, &carol.id());
    deliver(server, &alice, &[&carol], space);
    assert_eq!(carol.acquire(server, space).unwrap(), SpaceKeyState::Held);
    carol.rotate(server, space);
    assert_eq!(alice.acquire(server, space).unwrap(), SpaceKeyState::Held);
    alice.rotate(server, space);
    (alice, bob, space)
}

/// Marks every read as not answered by the authority.
fn unanswered(message: jazz::db::SyncMessage) -> jazz::db::SyncMessage {
    match message {
        jazz::db::SyncMessage::Settled {
            id,
            through,
            members,
            ..
        } => jazz::db::SyncMessage::Settled {
            id,
            through,
            members,
            global: false,
        },
        other => other,
    }
}

/// Contract: bob keeps to the chain he verified when the server later
/// serves another copy of its data, in which carol made the space's root
/// first. Whether or not that copy's answers are the authority's, he uses
/// nothing of them: his held root, his record and his verified account
/// stay, and back on the first copy he acquires as before. The answers
/// decide only whether a fork is reported.
///
/// ```text
/// copy 1: R ── s1 ── s2 (bob verified)      copy 2: R' (carol), R' < R
/// bob ──► copy 2, answered      ──► chain-fork, reported
/// bob ──► copy 2, not answered  ──► refused, no report
/// bob ──► copy 1                ──► held, under R alone
/// ```
#[test]
fn a_verified_chain_stands_against_another_copy_of_the_server() {
    within(|| {
        for (case, rewrite) in [("answered", None), ("not answered", Some(unanswered as _))] {
            verified_chain_against_another_copy(case, rewrite);
        }
    });
}

fn verified_chain_against_another_copy(case: &str, rewrite: Option<Rewrite>) {
    let settings = EncryptionSettings::default();
    let dir = tempfile::tempdir().unwrap();
    let [first, second] = ["first", "second"].map(|name| dir.path().join(name));
    let ids = [account(0xa1), account(0xb0), account(0xc0)];
    let stores = [MemoryStore::new(), MemoryStore::new(), MemoryStore::new()];
    let runtime =
        |i: usize| open_account(Rc::new(stores[i].clone()), ids[i], settings.clone(), None);
    let attach = |server: &Db, client: E2eeClient, i: usize, node, rewrite| {
        let (db, link, _) = session_with(&client, server, ids[i], &settings, node, None, rewrite);
        let device = Device {
            who: ids[i],
            client,
            db,
            store: stores[i].clone(),
            _link: link,
        };
        device.activate(server);
        device
    };
    // The first note of a space makes its root.
    let write_first_note = |server: &Db, device: &Device, space| {
        drive(
            server,
            &[&device.db],
            host_write(&device.client, &device.db, async || {
                device
                    .db
                    .insert("notes", note(space, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(server, &device.db);
        drive(server, &[&device.db], device.client.reconcile(&device.db)).unwrap();
    };

    let space = {
        let server = secure_authority_with(&settings, Some(&first));
        let [alice, _bob, _carol] =
            [0, 1, 2].map(|i| attach(&server, runtime(i), i, i as u8 + 1, None));
        let space = project(&alice.db, "plans");
        pump(&server, &alice.db);
        for who in ids {
            add_member(&server, &alice, space, &account_id(who));
        }
        space
    };
    copy_database(&first, &second);
    {
        let server = secure_authority_with(&settings, Some(&second));
        let carol = attach(&server, runtime(2), 2, 4, None);
        write_first_note(&server, &carol, space);
    }
    let bob = {
        let server = secure_authority_with(&settings, Some(&first));
        let alice = attach(&server, runtime(0), 0, 5, None);
        let bob = attach(&server, runtime(1), 1, 6, None);
        // Positions follow the clock, which counts on within a millisecond:
        // these keep copy 1's root behind copy 2's.
        for _ in 0..60 {
            project(&alice.db, "earlier");
        }
        pump(&server, &alice.db);
        write_first_note(&server, &alice, space);
        deliver(&server, &alice, &[&bob], space);
        for _ in 0..2 {
            alice.rotate(&server, space);
        }
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(bob.held_depths(space), [0, 1, 2], "{case}");
        bob
    };
    let (_, _, record) = bob.record();
    let recorded = HeldChainRecord::decode(&record).unwrap().positions[0];
    let roots = |bob: &Device| {
        bob.client.with_held(|held| {
            held.roots_of(&address(&bob.db, space))
                .iter()
                .map(|root| root.root_id().to_owned())
                .collect::<Vec<_>>()
        })
    };
    let held = roots(&bob);
    assert_eq!(held.len(), 1);
    let Device { client, .. } = bob;

    let bob = {
        let server = secure_authority_with(&settings, Some(&second));
        // A later write, so copy 2's cut is past the one bob saw on copy 1.
        project(&server, "later");
        let bob = attach(&server, client, 1, 8, rewrite);
        let seen = observe_reports(&bob.client);
        let first_shown = Rc::new(std::cell::Cell::new(None));
        let shown_at = Rc::clone(&first_shown);
        bob.client
            .set_server_view_for_test(Some(Rc::new(move |roots, _| {
                if let Some(root) = roots.first() {
                    shown_at.set(Some(root.position));
                }
            })));
        let refused = bob.acquire(&server, space);
        bob.client.set_server_view_for_test(None);
        assert!(first_shown.get().unwrap() < recorded, "{case}: R' < R");
        match rewrite {
            None => assert!(
                matches!(refused, Err(ClientError::ChainFork)),
                "{case}: {refused:?}"
            ),
            Some(_) => assert!(
                matches!(refused, Err(ClientError::ChainUnconfirmed)),
                "{case}: {refused:?}"
            ),
        }
        assert_eq!(
            forks(&seen.borrow()).len(),
            usize::from(rewrite.is_none()),
            "{case}"
        );
        assert_eq!(roots(&bob), held, "{case}: no other root is held");
        assert_eq!(bob.record().2, record, "{case}: the record is kept");
        assert!(bob.client.with_account(|_| ()).is_some(), "{case}");
        bob
    };
    let Device { client, .. } = bob;
    let server = secure_authority_with(&settings, Some(&first));
    // A later write, so copy 1's cut is past the one bob saw on copy 2.
    project(&server, "later");
    let bob = attach(&server, client, 1, 9, None);
    assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
    assert_eq!(roots(&bob), held, "{case}: back on copy 1");
}

/// Contract: while a cross-shard hold stands on the authority and alice's
/// next version is accepted above it, bob's tab acquires through his
/// worker on one chain read at the settled cut, below the hold, without
/// waiting for the hold, and holds what it held. Once the hold goes, the
/// next acquisition takes in the new version. (The authority answers these
/// reads, so this says nothing of reads it did not answer.)
///
/// ```text
/// bob's tab ── worker ── authority (hold at h; alice's version 4 above h)
/// tab: acquire ──one read at the settled cut──► held 0..3
/// hold released: acquire ──► held 0..4
/// ```
#[test]
fn a_chain_read_under_a_hold_reads_once_at_the_settled_cut() {
    within(|| {
        let settings = EncryptionSettings::default();
        let server = secure_authority_with(&settings, None);
        let alice = Device::open(&server, account(0xa1), MemoryStore::new(), 1);
        let who = account(0xb0);
        let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
        let worker = block_on(Db::open(
            DbConfig::new(
                secure_schema_with(&settings),
                DbIdentity {
                    node: NodeUuid::from_bytes([7; 16]),
                    author: who,
                },
            )
            .with_e2ee(KeylessHooks::hooks(declarations_with(settings.clone()))),
        ))
        .unwrap();
        worker.defer_durability_acks();
        block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
        let _worker_link = link_as(&worker, &server, who);
        let tab = block_on(Db::open(
            DbConfig::new(
                secure_schema_with(&settings),
                DbIdentity {
                    node: NodeUuid::from_bytes([8; 16]),
                    author: who,
                },
            )
            .with_e2ee(client.hooks()),
        ))
        .unwrap();
        block_on(tab.set_non_durable_client());
        block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
        let _tab_link = link_as(&tab, &worker, who);
        let bob = [&tab, &worker];
        let run = |dbs: &[&Db]| {
            for _ in 0..10 {
                for db in dbs {
                    block_on(db.tick()).unwrap();
                }
                block_on(server.tick()).unwrap();
            }
        };
        run(&bob);
        assert!(block_on(client.prepare(&tab)).unwrap());
        let status = drive(&server, &bob, client.ensure_account(&tab)).unwrap();
        assert_eq!(status, jazz_e2ee_client::AccountStatus::Active);

        let space = project(&alice.db, "plans");
        pump(&server, &alice.db);
        add_member(&server, &alice, space, &alice.id());
        add_member(&server, &alice, space, &account_id(who));
        drive(
            &server,
            &[&alice.db],
            host_write(&alice.client, &alice.db, async || {
                alice
                    .db
                    .insert("notes", note(space, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        for _ in 0..3 {
            alice.rotate(&server, space);
        }
        let deliver = || {
            pump(&server, &alice.db);
            drive(
                &server,
                &[&alice.db, &tab, &worker],
                deliver_for(&alice.client, &alice.db, &alice.address(space)),
            )
            .unwrap();
        };
        deliver();
        let address = alice.address(space);
        let acquire = || {
            run(&bob);
            drive(&server, &bob, client.acquire(&tab, &address))
        };
        assert_eq!(acquire().unwrap(), SpaceKeyState::Held);
        let depths = || {
            client.with_held(|held| {
                held.roots_of(&self::address(&tab, space))[0]
                    .held()
                    .map(|(depth, _)| depth)
                    .collect::<Vec<_>>()
            })
        };
        assert_eq!(depths(), [0, 1, 2, 3]);
        let seen = observe_reports(&client);
        let part = jazz::db::shard::CommitRef {
            node: [9; 16],
            tx: 1,
        };
        let held_at = match block_on(server.shard().hold(part, &[], b"part")).unwrap() {
            jazz::db::shard::Held::At(at) => at,
            other => panic!("not held: {other:?}"),
        };
        // Alice's rotation is driven only until the authority accepts it:
        // her own next read would wait for the hold.
        pump(&server, &alice.db);
        let versions = || {
            all(&server, Query::from("__e2ee_space_successors"))
                .unwrap()
                .len()
        };
        {
            let mut rotating = std::pin::pin!(alice.client.rotate(&alice.db, &address));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            for _ in 0..2_000 {
                if versions() == 4 {
                    break;
                }
                assert!(rotating.as_mut().poll(&mut cx).is_pending());
                block_on(alice.db.tick()).unwrap();
                block_on(server.tick()).unwrap();
            }
        }
        assert_eq!(versions(), 4, "version 4 is accepted above the hold");
        assert_eq!(server.shard().served_through(), held_at - 1);

        client.take_chain_read_counts();
        assert_eq!(acquire().unwrap(), SpaceKeyState::Held);
        let read = client.take_chain_read_counts();
        assert_eq!(read.resumed + read.replayed, 1, "one chain read: {read:?}");
        assert!(seen.borrow().is_empty(), "nothing reported");
        assert_eq!(depths(), [0, 1, 2, 3], "the read's cut is below the hold");

        block_on(server.shard().release(part)).unwrap();
        pump(&server, &alice.db);
        deliver();
        assert_eq!(acquire().unwrap(), SpaceKeyState::Held);
        assert!(seen.borrow().is_empty());
        assert_eq!(depths(), [0, 1, 2, 3, 4]);
    });
}

/// Contract: carol verified alice's space to version 1 (K1). Bob, who
/// never got K1, recovers: his successor K2 wraps K0, so K1 is skipped.
/// Carol's next acquisition resumes across K2, reads her delivery of the
/// skipped K1 and bob's delivery of K2, saves, and after a restart offline
/// every key she held before is held, with K2.
///
/// ```text
/// K0 ── K1 (alice, bob out) ── K2 (bob's recovery, history K0, K1 skipped)
/// carol: verified to K1 ──resume──► K2 ──save──► reopen offline: K0 K1 K2
/// ```
#[test]
fn a_resume_across_a_recovery_rotation_keeps_every_key_after_an_offline_reopen() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let carol = Device::open(&server, account(0xc0), MemoryStore::new(), 3);
        add_member(&server, &alice, space, &carol.id());
        deliver(&server, &alice, &[&carol], space);
        assert_eq!(carol.acquire(&server, space).unwrap(), SpaceKeyState::Held);

        remove_member(&server, &bob.id());
        alice.rotate(&server, space);
        assert_eq!(carol.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        add_member(&server, &alice, space, &bob.id());
        pump(&server, &bob.db);
        drive(
            &server,
            &[&bob.db],
            bob.client.recover_rotation(&bob.db, &bob.address(space)),
        )
        .unwrap();
        deliver(&server, &bob, &[&carol], space);
        let before = carol.held_depths(space);
        assert_eq!(before, [0, 1]);

        counts(&carol);
        assert_eq!(carol.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(counts(&carol).resumed, 1);
        assert_eq!(carol.held_depths(space), [0, 1, 2]);

        let reopened = open_account(
            Rc::new(carol.store.clone()),
            carol.who,
            EncryptionSettings::default(),
            None,
        );
        reopened.set_online(false);
        let depths = reopened.with_held(|held| {
            held.spaces()
                .iter()
                .flat_map(|space| space.held().map(|(depth, _)| depth))
                .collect::<Vec<_>>()
        });
        assert_eq!(depths, [0, 1, 2], "every key held before is held");
    });
}

fn recorded_depth(device: &Device) -> u64 {
    let (_, _, bytes) = device.record();
    HeldChainRecord::decode(&bytes).unwrap().depth
}

/// Contract: a runtime never replaces a deeper held-chain record with a
/// shallower one. Two runtimes of bob's device share one store. The first
/// has verified version 1 and is shown only that far. Between its `keep`
/// and its record save, the second records version 2. The first runtime's
/// shorter lineage cannot check that record, so it leaves it, on this
/// acquisition and the next. Once its lineage reaches version 2, it adopts
/// the record and resumes from it.
///
/// ```text
/// store: record 0 ◄── bob (lineage 0, shown R ── s1): keep lineage 1
///                 ◄── other runtime saves record 2 (before bob's save)
///        bob's record save conflicts ──► record stays 2, twice
/// bob, shown the whole chain ──► adopts record 2 ──► resumes from it
/// ```
#[test]
fn a_runtime_with_a_shorter_lineage_never_replaces_a_deeper_record() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        let (scope, name, _) = bob.record();

        // Another runtime of bob's device records version 2 in a copy.
        let copy = MemoryStore::new();
        for doc in block_on(bob.store.list(&scope)).unwrap() {
            let stored = block_on(bob.store.load(&scope, &doc)).unwrap().unwrap();
            copy.overwrite(&scope, &doc, stored.bytes);
        }
        let other = Device::open(&server, bob.who, copy, 3);
        assert_eq!(other.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (_, _, deeper) = other.record();
        assert_eq!(HeldChainRecord::decode(&deeper).unwrap().depth, 2);

        // Bob's next record save first meets that record.
        let racing = Rc::new(std::cell::Cell::new(false));
        let hooked = jazz_e2ee_client::testing::StoreWithSaveHook::new(bob.store.clone(), {
            let (store, racing, name) = (bob.store.clone(), racing.clone(), name.clone());
            move |scope, doc, _, _| {
                let (store, deeper) = (store.clone(), deeper.clone());
                let race = doc == name && !racing.replace(true);
                Box::pin(async move {
                    if race {
                        let incarnation = store.open_scope(scope).await.unwrap();
                        let current = store.load(scope, doc).await.unwrap().map(|s| s.revision);
                        store
                            .save(scope, incarnation, doc, &deeper, current)
                            .await
                            .unwrap();
                    }
                    Ok(())
                })
            }
        });
        let settings = EncryptionSettings::default();
        let client = open_account(Rc::new(hooked), bob.who, settings.clone(), None);
        let (db, link) = session(&client, &server, bob.who, &settings, 4, None);
        let stale = Device {
            who: bob.who,
            client,
            db,
            store: bob.store.clone(),
            _link: link,
        };
        stale.activate(&server);
        assert_eq!(stale.held_depths(space), [0]);

        let tip = alice.client.with_held(|held| {
            held.roots_of(&address(&alice.db, space))[0].successors()[1]
                .id
                .clone()
        });
        let to_version_1: Rc<View> = Rc::new(move |_, successors| {
            successors.retain(|row| row.row.id != tip);
        });
        stale.client.set_server_view_for_test(Some(to_version_1));
        for attempt in 0..2 {
            assert_eq!(
                stale.acquire(&server, space).unwrap(),
                SpaceKeyState::Held,
                "attempt {attempt}"
            );
            assert_eq!(stale.held_depths(space), [0, 1], "attempt {attempt}");
            assert_eq!(recorded_depth(&stale), 2, "attempt {attempt}");
        }
        assert!(racing.get());

        stale.client.set_server_view_for_test(None);
        counts(&stale);
        assert_eq!(stale.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(stale.held_depths(space), [0, 1, 2]);
        assert_eq!(recorded_depth(&stale), 2);
        assert_eq!(counts(&stale).records_written, 0, "adopted, not rewritten");
        assert_eq!(stale.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let resumed = counts(&stale);
        assert_eq!((resumed.resumed, resumed.successor_rows), (1, 1));
    });
}

fn reopen_with_another_signer(server: &Db, bob: &Device, node: u8) -> Device {
    open_with_another_signer(server, bob.who, bob.store.clone(), node)
}

/// A device of `who` on `store`, with an application that also allows a
/// second signature mechanism.
fn open_with_another_signer(
    server: &Db,
    who: AuthorSubject,
    store: MemoryStore,
    node: u8,
) -> Device {
    let mut registry = Registry::builtin();
    registry
        .register_signer(std::sync::Arc::new(mechanisms::RelabelledSigner))
        .unwrap();
    let mechanism = |id: &str| serde_json::json!({ "id": id, "version": 1 });
    let settings = EncryptionSettings {
        mechanisms: Some(serde_json::json!({
            "allowed": {
                "signature": [
                    mechanism("jazz.sodium.sign"),
                    mechanism("jazz.sign.mldsa65-ed25519"),
                    mechanism(mechanisms::OTHER_SIGN.id),
                ],
            },
        })),
        ..EncryptionSettings::default()
    };
    Device::open_with(server, who, store, node, &settings, registry)
}

/// Contract: once the signing mechanisms a device routes change, its
/// held-chain record no longer resumes, so the next acquisition replays the
/// chain in full and records it again under the new mechanisms; the
/// acquisitions after it resume.
///
/// ```text
/// bob: acquire, record (built-in signers)
/// bob, another signer routed: acquire (full replay, record again)
///   ──► acquire ──► acquire (both resumed)
/// ```
#[test]
fn a_record_from_other_signing_mechanisms_is_recorded_again() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (_, _, before) = bob.record();

        let wider = reopen_with_another_signer(&server, &bob, 3);
        counts(&wider);
        for _ in 0..3 {
            assert_eq!(wider.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        }
        let after = counts(&wider);
        assert_eq!(
            (after.replayed, after.resumed, after.records_written),
            (1, 2, 1)
        );
        let (_, _, rewritten) = wider.record();
        let (before, rewritten) = (
            HeldChainRecord::decode(&before).unwrap(),
            HeldChainRecord::decode(&rewritten).unwrap(),
        );
        assert_eq!(rewritten.depth, before.depth);
        assert_ne!(rewritten.mechanisms, before.mechanisms);
    });
}

/// Contract: a held-chain record of a format this runtime does not read is
/// a newer runtime's: it is reported, never overwritten, and this runtime
/// replays in full instead, even after verifying further.
///
/// ```text
/// bob's store: chain record of a newer format ──reopen──► reported
/// alice ──rotate──► bob ──acquire ×2──► full replay, held, record untouched
/// ```
#[test]
fn a_newer_runtime_s_chain_record_is_never_overwritten() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (scope, name, _) = bob.record();
        let newer = br#"{"format":"jazz-e2ee-held-chain-v2"}"#.to_vec();
        let store = MemoryStore::new();
        for doc in block_on(bob.store.list(&scope)).unwrap() {
            let stored = block_on(bob.store.load(&scope, &doc)).unwrap().unwrap();
            let bytes = if doc == name {
                newer.clone()
            } else {
                stored.bytes
            };
            store.overwrite(&scope, &doc, bytes);
        }
        let reopened = Device::open(&server, bob.who, store, 3);
        let skipped = reopened
            .client
            .take_reports()
            .into_iter()
            .filter(|report| matches!(report, Report::SkippedRecord { document, .. } if *document == name))
            .count();
        assert_eq!(skipped, 1);

        alice.rotate(&server, space);
        counts(&reopened);
        for _ in 0..2 {
            assert_eq!(
                reopened.acquire(&server, space).unwrap(),
                SpaceKeyState::Held
            );
            assert_eq!(reopened.held_depths(space), [0, 1, 2]);
            let read = counts(&reopened);
            assert_eq!((read.replayed, read.records_written), (1, 0), "{read:?}");
            assert_eq!(reopened.record().2, newer);
        }
    });
}

/// Every document in `store`, with its revision: each save moves one on.
fn revisions(store: &MemoryStore) -> BTreeMap<String, u64> {
    let mut revisions = BTreeMap::new();
    for scope in store.scopes() {
        for doc in block_on(store.list(&scope)).unwrap() {
            let stored = block_on(store.load(&scope, &doc)).unwrap().unwrap();
            revisions.insert(doc, stored.revision);
        }
    }
    revisions
}

/// The saves since `before`, by kind of document (`held`, `chain`, ...).
fn saves_since(before: &BTreeMap<String, u64>, store: &MemoryStore) -> BTreeMap<String, u64> {
    let mut saves = BTreeMap::new();
    for (doc, revision) in revisions(store) {
        let made = revision - before.get(&doc).copied().unwrap_or(0);
        if made > 0 {
            let kind = doc.split('-').next().unwrap().to_owned();
            *saves.entry(kind).or_default() += made;
        }
    }
    saves
}

fn saves(kinds: &[(&str, u64)]) -> BTreeMap<String, u64> {
    kinds
        .iter()
        .map(|(kind, count)| (kind.to_string(), *count))
        .collect()
}

/// Contract: an acquisition that changes nothing bob holds writes nothing
/// to his private store, in the session that acquired the keys and after a
/// restart; one that adds a key writes the held-key document once and the
/// deeper held-chain record once; a restart after each reads back the keys
/// and resumes from the recorded prefix.
///
/// ```text
/// bob ──acquire (K0..K2)──► store ──acquire (nothing new)──► no save
///     ──reopen──acquire (nothing new)──► no save
/// alice ──rotate──► bob ──acquire (K3)──► held ×1, chain ×1
///     ──reopen──acquire (nothing new)──► resumed, no save, K0..K3 held
/// ```
#[test]
fn an_acquisition_that_changes_nothing_writes_nothing() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(bob.held_depths(space), [0, 1, 2]);

        let before = revisions(&bob.store);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(saves_since(&before, &bob.store), saves(&[]), "same session");

        let reopened = Device::open(&server, bob.who, bob.store.clone(), 3);
        assert_eq!(reopened.held_depths(space), [0, 1, 2]);
        let before = revisions(&bob.store);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert_eq!(
            saves_since(&before, &bob.store),
            saves(&[]),
            "after a restart"
        );
        assert_eq!(counts(&reopened).resumed, 1);

        alice.rotate(&server, space);
        let before = revisions(&bob.store);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert_eq!(
            saves_since(&before, &bob.store),
            saves(&[("chain", 1), ("held", 1)]),
            "a new key"
        );

        let again = Device::open(&server, bob.who, bob.store.clone(), 4);
        assert_eq!(again.held_depths(space), [0, 1, 2, 3]);
        let before = revisions(&bob.store);
        assert_eq!(again.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(saves_since(&before, &bob.store), saves(&[]));
        let resumed = counts(&again);
        assert_eq!((resumed.resumed, resumed.successor_rows), (1, 1));
    });
}

/// Contract: an acquisition that saves nothing still notices that another
/// runtime wiped the store, as the save it used to make did: it fails
/// closed and drops the device's secrets. It recreates nothing, and a new
/// device that another runtime opened since is not taken for its own.
///
/// ```text
/// bob: acquire (held) ── another runtime of bob's device: wipe
///   [── and, in the second case, a runtime opens a new device there]
/// bob: acquire (nothing to save) ──► Closed, secrets dropped
/// ```
#[test]
fn an_acquisition_that_saves_nothing_notices_a_wipe() {
    within(|| {
        for reopened in [false, true] {
            let server = secure_authority_with(&EncryptionSettings::default(), None);
            let (alice, bob, space) = shared_space(&server);
            alice.rotate(&server, space);
            assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
            assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);

            let open = || {
                open_account(
                    Rc::new(bob.store.clone()),
                    bob.who,
                    EncryptionSettings::default(),
                    None,
                )
            };
            block_on(open().wipe()).unwrap();
            let fresh = reopened.then(open);
            let closed = bob.acquire(&server, space);
            assert!(
                matches!(closed, Err(ClientError::Closed)),
                "reopened {reopened}: {closed:?}"
            );
            assert!(matches!(bob.client.device(), Err(ClientError::Closed)));
            match fresh {
                None => assert!(bob.store.scopes().is_empty(), "recreated"),
                // The new device is untouched: it stays open and stored.
                Some(fresh) => {
                    assert!(fresh.device().is_ok());
                    let scope = bob.store.scopes().pop().unwrap();
                    assert!(
                        block_on(bob.store.load(&scope, "device"))
                            .unwrap()
                            .is_some()
                    );
                }
            }
        }
    });
}

/// Contract: an acquisition notices another runtime's wipe whatever it
/// finds, not only when it keeps keys: a warm runtime that next acquires a
/// space with no root fails closed and drops the device's secrets, and
/// recreates nothing.
///
/// ```text
/// bob: acquire (held) ── another runtime of bob's device: wipe
/// bob: acquire a space with no root ──► Closed, secrets dropped
/// ```
#[test]
fn an_acquisition_of_a_rootless_space_notices_a_wipe() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let rootless = uuid::Uuid::new_v4();
        assert_eq!(
            bob.acquire(&server, rootless).unwrap(),
            SpaceKeyState::NoRoot
        );

        let other = open_account(
            Rc::new(bob.store.clone()),
            bob.who,
            EncryptionSettings::default(),
            None,
        );
        block_on(other.wipe()).unwrap();
        let closed = bob.acquire(&server, rootless);
        assert!(matches!(closed, Err(ClientError::Closed)), "{closed:?}");
        assert!(matches!(bob.client.device(), Err(ClientError::Closed)));
        assert!(bob.store.scopes().is_empty(), "recreated");
    });
}

/// A link whose transport never reports its features, as a plain
/// `connectUpstream` link in wasm or napi: the core's stage never arrives
/// over it (§2.13).
struct Unreported {
    out: Rc<std::cell::RefCell<std::collections::VecDeque<jazz::db::SyncMessage>>>,
    inbound: Rc<std::cell::RefCell<std::collections::VecDeque<jazz::db::SyncMessage>>>,
    known: bool,
}

impl jazz::db::Transport for Unreported {
    fn send(&mut self, message: jazz::db::SyncMessage) -> Result<(), jazz::db::TransportError> {
        self.out.borrow_mut().push_back(message);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<jazz::db::SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> jazz::wire::WireFeatures {
        jazz::wire::FEATURE_NONE
    }

    fn features_known(&self) -> bool {
        self.known
    }
}

/// A device of `who` on `store` over an [`Unreported`] link.
fn open_unreported(server: &Db, who: AuthorSubject, store: MemoryStore, node: u8) -> Device {
    let settings = EncryptionSettings::default();
    let client = block_on(E2eeClient::open(jazz_e2ee_client::ClientConfig {
        store: Rc::new(store.clone()),
        declarations: declarations_with(settings.clone()),
        account_id: account_id(who),
        registry: Registry::builtin(),
        random: Box::new(OsRandom),
        device_account: None,
    }))
    .unwrap();
    let db = block_on(Db::open(
        jazz::db::DbConfig::new(
            secure_schema_with(&settings),
            jazz::db::DbIdentity {
                node: jazz::ids::NodeUuid::from_bytes([node; 16]),
                author: who,
            },
        )
        .with_e2ee(client.hooks()),
    ))
    .unwrap();
    let up = Rc::new(std::cell::RefCell::new(std::collections::VecDeque::new()));
    let down = Rc::new(std::cell::RefCell::new(std::collections::VecDeque::new()));
    let link = block_on(db.connect_upstream(Box::new(Unreported {
        out: up.clone(),
        inbound: down.clone(),
        known: false,
    })));
    block_on(server.accept_subscriber(
        Box::new(Unreported {
            out: down,
            inbound: up,
            known: true,
        }),
        who,
    ))
    .unwrap();
    pump(server, &db);
    assert!(
        block_on(client.prepare(&db)).unwrap(),
        "identities after one sync"
    );
    assert_eq!(db.upstream_sends_encryption_stage(), None);
    assert_eq!(db.encryption_stage(), None);
    let device = Device {
        who,
        client,
        db,
        store,
        _link: link,
    };
    device.activate(server);
    device
}

/// Whether `store` holds a held-chain record.
fn has_record(store: &MemoryStore) -> bool {
    store.scopes().into_iter().any(|scope| {
        block_on(store.list(&scope))
            .unwrap()
            .iter()
            .any(|name| name.starts_with("chain-"))
    })
}

/// Contract: a device writes no held-chain record before the core's stage
/// has arrived (§2.13, §6.2): it verifies the chain in full each time, under
/// the provisional stage, and records it once the stage is there.
///
/// ```text
/// bob, link that never brings the stage: acquire ×2 ──► full replays, no record
/// bob, link that brings it: acquire ──► recorded
/// ```
#[test]
fn no_record_is_written_before_the_stage_arrives() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        let waiting = open_unreported(&server, bob.who, bob.store.clone(), 3);
        counts(&waiting);
        for _ in 0..2 {
            assert_eq!(
                waiting.acquire(&server, space).unwrap(),
                SpaceKeyState::Held
            );
        }
        let read = counts(&waiting);
        assert_eq!(
            (read.replayed, read.resumed, read.records_written),
            (2, 0, 0),
            "{read:?}"
        );
        assert!(!has_record(&bob.store));

        let told = Device::open_over(
            &server,
            bob.who,
            bob.store.clone(),
            4,
            jazz::wire::FEATURE_ENCRYPTION_STAGE,
        );
        assert!(told.db.encryption_stage().is_some());
        counts(&told);
        assert_eq!(told.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(counts(&told).records_written, 1);
        assert!(has_record(&bob.store));
    });
}

/// Contract: a record names the stages it was verified under, and resumes
/// only under them (§2.13, §3.3). Once the core moves to a stricter stage,
/// the next acquisition replays in full and records again under the new
/// stage; the ones after it resume.
///
/// ```text
/// bob (stage accept): acquire ──► recorded under accept
/// core ──► unpublished-only; bob: acquire (full replay, recorded again)
///   ──► acquire (resumed)
/// ```
#[test]
fn a_record_from_another_stage_is_replayed_in_full_and_recorded_again() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        server.set_encryption_stage(jazz::db::EncryptionStage::Accept);
        let (alice, bob, space) = shared_space_with(&server, &|who, store, node| {
            Device::open_over(
                &server,
                who,
                store,
                node,
                jazz::wire::FEATURE_ENCRYPTION_STAGE,
            )
        });
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (_, _, before) = bob.record();
        let before = HeldChainRecord::decode(&before).unwrap();
        assert_eq!(
            before.stage.current,
            jazz_e2ee::protocol::post_quantum::ClassicalKeys::Accept
        );

        let cut = server.accepted_through();
        server.set_encryption_stage(jazz::db::EncryptionStage::UnpublishedOnly { from: cut });
        pump(&server, &bob.db);
        counts(&bob);
        for _ in 0..2 {
            assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        }
        let read = counts(&bob);
        assert_eq!(
            (read.replayed, read.resumed, read.records_written),
            (1, 1, 1),
            "{read:?}"
        );
        let (_, _, after) = bob.record();
        let after = HeldChainRecord::decode(&after).unwrap();
        assert_eq!(after.depth, before.depth);
        assert_ne!(after.stage, before.stage);
        assert!(matches!(
            after.stage.current,
            jazz_e2ee::protocol::post_quantum::ClassicalKeys::UnpublishedOnly { .. }
        ));
    });
}

/// Contract: a chain is recorded only under the stages the core holds when
/// the record is written, compared with those its own read checked it
/// under (§2.13, §6.2), not with whatever stage the client took last. Here
/// the core moves to a stricter stage after bob's read, and another call
/// takes it, before bob records the chain: no record is written, and the
/// next acquisition replays in full under the new stage and records it.
///
/// ```text
/// bob: acquire ── read under accept ── (core ──► unpublished-only, taken)
///   ── record? no ──► acquire: full replay, recorded under unpublished-only
/// ```
#[test]
fn a_chain_read_under_a_stage_the_core_has_left_is_not_recorded() {
    within(|| {
        let server = Rc::new(secure_authority_with(&EncryptionSettings::default(), None));
        server.set_encryption_stage(jazz::db::EncryptionStage::Accept);
        let (alice, bob, space) = shared_space_with(&server, &|who, store, node| {
            Device::open_over(
                &server,
                who,
                store,
                node,
                jazz::wire::FEATURE_ENCRYPTION_STAGE,
            )
        });
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert!(!has_record(&bob.store));

        // Bob's store, with a hook on the first held-key save, which falls
        // between the chain's read and its record.
        type Slot = Rc<std::cell::RefCell<Option<(Rc<Db>, Rc<E2eeClient>)>>>;
        let slot: Slot = Rc::default();
        let armed = Rc::new(std::cell::Cell::new(false));
        let hooked = {
            let (slot, armed, server) = (slot.clone(), armed.clone(), server.clone());
            jazz_e2ee_client::testing::StoreWithSaveHook::new(
                bob.store.clone(),
                move |_scope, doc, _bytes, _expected| {
                    let fire = doc.starts_with("held-") && armed.replace(false);
                    let (slot, server) = (slot.clone(), server.clone());
                    Box::pin(async move {
                        if fire {
                            let (db, client) = slot.borrow().clone().unwrap();
                            let cut = server.accepted_through();
                            server.set_encryption_stage(
                                jazz::db::EncryptionStage::UnpublishedOnly { from: cut },
                            );
                            for _ in 0..10 {
                                db.tick().await.unwrap();
                                server.tick().await.unwrap();
                            }
                            db.tick().await.unwrap();
                            assert!(matches!(
                                db.encryption_stage(),
                                Some(jazz::db::EncryptionStage::UnpublishedOnly { .. })
                            ));
                            // Another call takes the new stage.
                            let _ = client.may_write_under_stage(&db);
                        }
                        Ok(())
                    })
                },
            )
        };
        let settings = EncryptionSettings::default();
        let client = Rc::new(
            block_on(E2eeClient::open(jazz_e2ee_client::ClientConfig {
                store: Rc::new(hooked),
                declarations: declarations_with(settings.clone()),
                account_id: account_id(bob.who),
                registry: Registry::builtin(),
                random: Box::new(OsRandom),
                device_account: None,
            }))
            .unwrap(),
        );
        let (db, _link, _) = session_with_features(
            &client,
            &server,
            bob.who,
            &settings,
            5,
            None,
            jazz::wire::FEATURE_ENCRYPTION_STAGE,
        );
        let db = Rc::new(db);
        *slot.borrow_mut() = Some((db.clone(), client.clone()));
        let status = drive(&server, &[&db], client.ensure_account(&db));
        assert_eq!(status.unwrap(), jazz_e2ee_client::AccountStatus::Active);
        let address = bob.address(space);
        client.take_chain_read_counts();

        armed.set(true);
        pump(&server, &db);
        let acquired = drive(&server, &[&db], client.acquire(&db, &address));
        assert_eq!(acquired.unwrap(), SpaceKeyState::Held);
        assert!(!armed.get(), "the hook ran");
        let read = client.take_chain_read_counts();
        assert_eq!((read.replayed, read.records_written), (1, 0), "{read:?}");
        assert!(!has_record(&bob.store));

        pump(&server, &db);
        let acquired = drive(&server, &[&db], client.acquire(&db, &address));
        assert_eq!(acquired.unwrap(), SpaceKeyState::Held);
        let read = client.take_chain_read_counts();
        assert_eq!((read.replayed, read.records_written), (1, 1), "{read:?}");
        let (_, _, recorded) = bob.record();
        assert!(matches!(
            HeldChainRecord::decode(&recorded).unwrap().stage.current,
            jazz_e2ee::protocol::post_quantum::ClassicalKeys::UnpublishedOnly { .. }
        ));
    });
}

/// Contract: a held-chain record that is not JSON, or names no format, is
/// damaged, not a newer runtime's: it is skipped and reported, bob's next
/// acquisition replays in full and writes a new record over it, and the one
/// after resumes (§6.2). A record that names another format is kept
/// (`a_newer_runtime_s_chain_record_is_never_overwritten`).
///
/// ```text
/// bob's store: chain record ──{not JSON, JSON with no format}──► reopen
///   ──acquire──► full replay, record written ──acquire──► resumed
/// ```
#[test]
fn a_chain_record_that_is_not_json_is_skipped_and_written_again() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (scope, name, _) = bob.record();
        let cases: [(&str, &[u8]); 2] = [
            ("not JSON", b"\x00not a record"),
            ("no format", br#"{"depth":"1"}"#),
        ];
        for (node, (case, damaged)) in (3..).zip(cases) {
            let store = MemoryStore::new();
            for doc in block_on(bob.store.list(&scope)).unwrap() {
                let stored = block_on(bob.store.load(&scope, &doc)).unwrap().unwrap();
                let bytes = if doc == name {
                    damaged.to_vec()
                } else {
                    stored.bytes
                };
                store.overwrite(&scope, &doc, bytes);
            }
            let reopened = Device::open(&server, bob.who, store, node);
            let skipped = reopened
                .client
                .take_reports()
                .into_iter()
                .filter(|report| matches!(report, Report::SkippedRecord { document, .. } if *document == name))
                .count();
            assert_eq!(skipped, 1, "{case}");
            counts(&reopened);
            assert_eq!(
                reopened.acquire(&server, space).unwrap(),
                SpaceKeyState::Held,
                "{case}"
            );
            let read = counts(&reopened);
            assert_eq!(
                (read.replayed, read.records_written),
                (1, 1),
                "{case}: {read:?}"
            );
            assert!(
                HeldChainRecord::decode(&reopened.record().2).is_ok(),
                "{case}: a new record"
            );
            assert_eq!(
                reopened.acquire(&server, space).unwrap(),
                SpaceKeyState::Held,
                "{case}"
            );
            assert_eq!(counts(&reopened).resumed, 1, "{case}");
        }
    });
}

/// Contract: the walk cap at its boundary. A resume reads, one read per
/// version, the successors that follow the recorded tip, and one more read
/// that finds nothing after the last: 15 versions behind takes 16 reads
/// and resumes; 16 behind needs a 17th and replays in full (§3.3).
///
/// ```text
/// alice ──rotate ×15──► server ──acquire (16 reads)──► bob: resumed
/// alice ──rotate ×16──► server ──acquire (17th read needed)──► bob: replayed
/// ```
#[test]
fn the_suffix_cap_at_its_boundary() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        counts(&bob);

        for _ in 0..15 {
            alice.rotate(&server, space);
        }
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let behind = counts(&bob);
        assert_eq!((behind.resumed, behind.replayed), (1, 0), "15 behind");
        assert_eq!(bob.held_depths(space).last(), Some(&16));

        for _ in 0..16 {
            alice.rotate(&server, space);
        }
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let behind = counts(&bob);
        assert_eq!((behind.resumed, behind.replayed), (0, 1), "16 behind");
        assert_eq!(bob.held_depths(space).last(), Some(&32));
    });
}

/// A device document of a format this runtime does not read, as a newer
/// runtime would store it.
const NEWER_DEVICE_DOCUMENT: &[u8] = br#"{"devices":[],"format":"jazz-e2ee-local-devices-v99"}"#;

/// Contract: a device document this runtime cannot read (a newer
/// runtime's format) is its own device's only in the scope's incarnation
/// it opened. A newer runtime of the same device rewriting the document
/// changes nothing; one that wiped the store and enrolled again made a
/// new incarnation, and bob's next acquisition fails closed and drops his
/// secrets, leaving the new store alone.
///
/// ```text
/// bob open ── newer runtime rewrites the device document ──► acquire: held
/// bob open ── newer runtime: wipe, enrol (new incarnation, newer document)
///   ──► acquire: closed, secrets dropped, the new document untouched
/// ```
#[test]
fn a_newer_runtime_s_device_document_is_ours_only_in_our_incarnation() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);

        let scope = bob.store.scopes().pop().unwrap();
        let incarnation = block_on(bob.store.open_scope(&scope)).unwrap();
        let stored = block_on(bob.store.load(&scope, "device")).unwrap().unwrap();
        block_on(bob.store.save(
            &scope,
            incarnation,
            "device",
            NEWER_DEVICE_DOCUMENT,
            Some(stored.revision),
        ))
        .unwrap();
        assert_eq!(
            bob.acquire(&server, space).unwrap(),
            SpaceKeyState::Held,
            "the same incarnation"
        );
        assert!(bob.client.device().is_ok());
        let newer = block_on(bob.store.load(&scope, "device")).unwrap().unwrap();
        block_on(bob.store.save(
            &scope,
            incarnation,
            "device",
            &stored.bytes,
            Some(newer.revision),
        ))
        .unwrap();

        let other = open_account(
            Rc::new(bob.store.clone()),
            bob.who,
            EncryptionSettings::default(),
            None,
        );
        block_on(other.wipe()).unwrap();
        drop(other);
        let fresh = open_account(
            Rc::new(bob.store.clone()),
            bob.who,
            EncryptionSettings::default(),
            None,
        );
        let renewed = block_on(bob.store.open_scope(&scope)).unwrap();
        assert_ne!(renewed, incarnation, "a new incarnation");
        bob.store
            .overwrite(&scope, "device", NEWER_DEVICE_DOCUMENT.to_vec());
        let closed = bob.acquire(&server, space);
        assert!(matches!(closed, Err(ClientError::Closed)), "{closed:?}");
        assert!(matches!(bob.client.device(), Err(ClientError::Closed)));
        assert_eq!(
            block_on(bob.store.open_scope(&scope)).unwrap(),
            renewed,
            "the new scope is kept"
        );
        assert_eq!(
            block_on(bob.store.load(&scope, "device"))
                .unwrap()
                .unwrap()
                .bytes,
            NEWER_DEVICE_DOCUMENT
        );
        drop(fresh);
    });
}

/// The held-key document of `store`'s only space root: its name and the
/// removal counter it stores.
fn held_document(store: &MemoryStore) -> (String, String, u64) {
    let scope = store.scopes().pop().unwrap();
    let name = block_on(store.list(&scope))
        .unwrap()
        .into_iter()
        .find(|name| name.starts_with("held-"))
        .unwrap();
    let bytes = block_on(store.load(&scope, &name)).unwrap().unwrap().bytes;
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let removals = value["revision"].as_u64().unwrap();
    (scope, name, removals)
}

/// Contract: a keep that changes nothing writes nothing, so it no longer
/// takes in another runtime's change to the held-key document; nothing of
/// that change is lost. Here another runtime of bob's device stores the
/// document with a higher removal counter. Bob's next acquisition, which
/// brings nothing new, saves nothing; the one after, which brings a key,
/// meets that runtime's revision, reads the document again and stores
/// both: the counter and every key, which a restart holds (§6.4).
///
/// ```text
/// bob holds K0..K2 ── another runtime: document saved, counter 7
/// bob ──acquire (nothing new)──► no save
/// alice ──rotate──► bob ──acquire (K3)──► conflict, read again, save
///   ──► stored: counter 7, K0..K3 ──reopen──► K0..K3 held
/// ```
#[test]
fn another_runtime_s_held_document_change_survives_a_keep_that_writes_nothing() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(bob.held_depths(space), [0, 1, 2]);

        let (scope, name, removals) = held_document(&bob.store);
        let stored = block_on(bob.store.load(&scope, &name)).unwrap().unwrap();
        let text = String::from_utf8(stored.bytes).unwrap();
        let from = format!(r#""revision":{removals}"#);
        assert_eq!(text.matches(&from).count(), 1);
        let changed = text.replacen(&from, r#""revision":7"#, 1);
        let incarnation = block_on(bob.store.open_scope(&scope)).unwrap();
        block_on(bob.store.save(
            &scope,
            incarnation,
            &name,
            changed.as_bytes(),
            Some(stored.revision),
        ))
        .unwrap();

        let before = revisions(&bob.store);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(saves_since(&before, &bob.store), saves(&[]), "nothing new");
        assert_eq!(held_document(&bob.store).2, 7);

        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(bob.held_depths(space), [0, 1, 2, 3]);
        assert_eq!(held_document(&bob.store).2, 7, "the counter is kept");

        let reopened = Device::open(&server, bob.who, bob.store.clone(), 3);
        assert_eq!(reopened.held_depths(space), [0, 1, 2, 3]);
    });
}

/// Contract: once bob verified alice's space to version 3, a full replay
/// at a cut past version 3 that leaves version 3 out is stale: the read
/// shows every row accepted by then, so the server withheld it. The
/// acquisition fails `stale-state`; his held keys and record stay, and it
/// is no fork. A version after the recorded ones that a read leaves out
/// is only less shown.
///
/// ```text
/// bob verified R ── s1 ── s2 ── s3; later write (cut past s3)
/// server shows R ── s1 ── s2          (s3 withheld) ──► stale-state
/// alice ──rotate──► s4; server hides s4 ──► held through s3
/// ```
#[test]
fn a_full_replay_that_withholds_a_recorded_version_is_stale() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        for _ in 0..3 {
            alice.rotate(&server, space);
        }
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let seen = observe_reports(&bob.client);
        let tip = bob.client.with_held(|held| {
            held.roots_of(&address(&bob.db, space))[0].successors()[2]
                .id
                .clone()
        });
        // A later write, so a read's cut is past the last successor.
        project(&alice.db, "later");
        pump(&server, &alice.db);
        let held = bob.held_depths(space);
        let (_, _, record) = bob.record();

        bob.client
            .set_server_view_for_test(Some(Rc::new(move |_, successors| {
                successors.retain(|row| row.row.id != tip)
            })));
        let stale = bob.acquire(&server, space);
        assert!(
            matches!(stale, Err(ClientError::ChainWithheld)),
            "{stale:?}"
        );
        assert!(stale.unwrap_err().describe().starts_with("stale-state:"));
        assert!(forks(&seen.borrow()).is_empty(), "no fork");
        assert_eq!(bob.held_depths(space), held, "nothing used");
        assert_eq!(bob.record().2, record, "the record is kept");
        bob.client.set_server_view_for_test(None);

        alice.rotate(&server, space);
        pump(&server, &bob.db);
        let newest: Vec<String> = all(&server, Query::from("__e2ee_space_successors"))
            .unwrap()
            .into_iter()
            .filter_map(|row| match row.cell("epochId") {
                Some(Value::Uuid(epoch)) => Some(epoch.to_string()),
                _ => None,
            })
            .filter(|epoch| (1..=3).all(|depth| *epoch != bob.epoch_at(space, depth)))
            .collect();
        assert_eq!(newest.len(), 1);
        let newest = newest[0].clone();
        bob.client
            .set_server_view_for_test(Some(Rc::new(move |_, successors| {
                successors.retain(|row| row.row.epoch_id != newest)
            })));
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(bob.held_depths(space), held, "less shown, nothing refused");
        bob.client.set_server_view_for_test(None);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(bob.held_depths(space).last(), Some(&4));
    });
}

/// Contract: a refusal of a withheld version refuses only its own space.
/// Bob's account stays verified: after alice's space withholds a version
/// bob recorded, he acquires another, untouched space without verifying
/// his account again, and the first space is refused again while the
/// version stays withheld.
///
/// ```text
/// bob verified space A to s1; server withholds s1 from A ──► stale-state
/// bob: acquire space B ──► held (no re-verification); A ──► refused again
/// ```
#[test]
fn a_withheld_version_refuses_only_its_own_space() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, withheld) = shared_space(&server);
        alice.rotate(&server, withheld);
        assert_eq!(bob.acquire(&server, withheld).unwrap(), SpaceKeyState::Held);
        let tip = bob.client.with_held(|held| {
            held.roots_of(&address(&bob.db, withheld))[0].successors()[0]
                .id
                .clone()
        });

        let untouched = project(&alice.db, "notes");
        pump(&server, &alice.db);
        add_member(&server, &alice, untouched, &alice.id());
        add_member(&server, &alice, untouched, &bob.id());
        drive(
            &server,
            &[&alice.db],
            host_write(&alice.client, &alice.db, async || {
                alice
                    .db
                    .insert("notes", note(untouched, SECRET), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(&server, &alice.db);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        deliver(&server, &alice, &[&bob], untouched);

        bob.client
            .set_server_view_for_test(Some(Rc::new(move |_, successors| {
                successors.retain(|row| row.row.id != tip)
            })));
        let refused = bob.acquire(&server, withheld);
        assert!(
            matches!(refused, Err(ClientError::ChainWithheld)),
            "{refused:?}"
        );
        assert!(
            bob.client.with_account(|_| ()).is_some(),
            "the account stays verified"
        );
        assert_eq!(
            bob.acquire(&server, untouched).unwrap(),
            SpaceKeyState::Held,
            "another space is unaffected"
        );
        let again = bob.acquire(&server, withheld);
        assert!(
            matches!(again, Err(ClientError::ChainWithheld)),
            "{again:?}"
        );
    });
}

/// Contract: the held-chain record only spares later reads work, so a
/// record that cannot be stored fails no acquisition: bob holds the new
/// key, and the next acquisition, with the store working again, records
/// the deeper prefix.
///
/// ```text
/// bob verified to K1; alice ──rotate──► K2
/// bob ──acquire, the record's save fails──► held K2, no record written
/// bob ──acquire──► record written
/// ```
#[test]
fn a_record_that_cannot_be_stored_fails_no_acquisition() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let failing = Rc::new(std::cell::Cell::new(false));
        let hooked = jazz_e2ee_client::testing::StoreWithSaveHook::new(bob.store.clone(), {
            let failing = failing.clone();
            move |_, doc, _, _| {
                let fail = failing.get() && doc.starts_with("chain-");
                Box::pin(async move {
                    if fail {
                        return Err(jazz_e2ee_client::StoreError::Failed(
                            "the disk is full".to_owned(),
                        ));
                    }
                    Ok(())
                })
            }
        });
        let settings = EncryptionSettings::default();
        let client = block_on(E2eeClient::open(jazz_e2ee_client::ClientConfig {
            store: Rc::new(hooked),
            declarations: declarations_with(settings.clone()),
            account_id: account_id(bob.who),
            registry: Registry::builtin(),
            random: Box::new(OsRandom),
            device_account: None,
        }))
        .unwrap();
        let (db, link) = session(&client, &server, bob.who, &settings, 3, None);
        let reopened = Device {
            who: bob.who,
            client,
            db,
            store: bob.store.clone(),
            _link: link,
        };
        reopened.activate(&server);

        alice.rotate(&server, space);
        failing.set(true);
        counts(&reopened);
        reopened.client.take_reports();
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert_eq!(reopened.held_depths(space).last(), Some(&2));
        assert_eq!(counts(&reopened).records_written, 0);
        assert_eq!(recorded_depth(&reopened), 1);
        let (_, name, _) = reopened.record();
        let skipped: Vec<_> = reopened
            .client
            .take_reports()
            .into_iter()
            .filter(|report| {
                matches!(report, Report::SkippedRecord { document, .. } if *document == name)
            })
            .collect();
        assert_eq!(skipped.len(), 1, "the record not stored is reported");

        failing.set(false);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert_eq!(counts(&reopened).records_written, 1);
        assert_eq!(recorded_depth(&reopened), 2);
    });
}

/// Contract: only storing the held-chain record is best effort. A record
/// that fails before it reaches the store (here its signing, as a failed
/// provider would) fails the acquisition, as any other local failure
/// does; once it seals again, the next acquisition records it.
///
/// ```text
/// bob verified to K1; alice ──rotate──► K2
/// bob ──acquire, the record cannot be sealed──► error, no record
/// bob ──acquire──► held K2, record written
/// ```
#[test]
fn a_record_that_cannot_be_sealed_fails_the_acquisition() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        alice.rotate(&server, space);
        bob.client.fail_record_seals_for_test(true);
        counts(&bob);
        let failed = bob.acquire(&server, space);
        assert!(
            matches!(
                failed,
                Err(ClientError::Protocol(ProtocolError::InvalidRecord(_)))
            ),
            "{failed:?}"
        );
        assert_eq!(counts(&bob).records_written, 0);
        assert_eq!(recorded_depth(&bob), 1);

        bob.client.fail_record_seals_for_test(false);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(counts(&bob).records_written, 1);
        assert_eq!(recorded_depth(&bob), 2);
    });
}
