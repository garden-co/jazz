//! A device that verified a space's chain keeps a signed record of how far
//! it got (`E2EE_PROTOCOL.md` §3.3, §6.2) and later reads and checks only
//! what follows: against a real authority with the system tables, through
//! the runtime's public calls. What the server shows is altered only
//! through the runtime's test view of the rows it reads.

mod common;
#[allow(dead_code)]
#[path = "../../jazz-e2ee/tests/common/mechanisms.rs"]
mod mechanisms;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use common::*;
use jazz::db::{Db, block_on};
use jazz::e2ee::EncryptionSettings;
use jazz::ids::AuthorSubject;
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
    ChainReadCounts, ClientError, E2eeClient, MemoryStore, PrivateStore, Report, SpaceKeyState,
    StoreError,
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
/// 101, holds the new key, and records the deeper prefix.
///
/// ```text
/// alice ──rotate ×100──► server ──acquire (full replay, record 100)──► bob
/// alice ──rotate──► server ──acquire (tip 100 + successor 101)──► bob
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
                successor_reads: 3,
                records_written: 1,
            }
        );
        assert_eq!(bob.held_depths(space).last(), Some(&(DEPTH + 1)));

        // Nothing new: the record is not written again.
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(counts(&bob).records_written, 0);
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
    another_valid_root_with(
        alice,
        space,
        position,
        &Registry::builtin(),
        &MechanismConfig::default(),
    )
}

/// [`another_valid_root`], signed with the mechanisms `config` selects.
fn another_valid_root_with(
    alice: &Device,
    space: uuid::Uuid,
    position: Position,
    registry: &Registry,
    config: &MechanismConfig,
) -> Accepted<SpaceRoot> {
    valid_root_from(alice, space, position, registry, config, &mut OsRandom)
}

/// Randomness whose first 16-byte draw is `first`: a root built from it
/// takes `first` as its ID.
struct FirstBytes(Option<[u8; 16]>);

impl jazz_e2ee::RandomSource for FirstBytes {
    fn fill(&mut self, dest: &mut [u8]) -> jazz_e2ee::Result<()> {
        match self.0 {
            Some(first) if dest.len() == 16 => {
                self.0 = None;
                dest.copy_from_slice(&first);
                Ok(())
            }
            _ => OsRandom.fill(dest),
        }
    }
}

/// A root of `space` by alice's device, valid at `position`, with `rng`.
fn valid_root_from(
    alice: &Device,
    space: uuid::Uuid,
    position: Position,
    registry: &Registry,
    config: &MechanismConfig,
    rng: &mut dyn jazz_e2ee::RandomSource,
) -> Accepted<SpaceRoot> {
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
                suite: registry.select(config).unwrap(),
                registry,
                domain: &domain,
                account_id: alice.client.account_id(),
            };
            space_root(&writer, &address, &author, rng).unwrap()
        })
        .unwrap();
    Accepted::new(position, records.root)
}

type View = dyn Fn(&mut Vec<Accepted<SpaceRoot>>, &mut Vec<Accepted<SpaceSuccessor>>);

/// Contract: once bob verified alice's space to version 3, a server that
/// shows him another chain is reported once, as `chain-fork`, and refused:
/// the acquisition fails, his held keys and his record do not change, and
/// a server that shows the verified chain again is read as before. The
/// server here hides version 3, moves it, shows a valid root ordered before
/// the space's, or (to a device 17 versions behind, which reads every
/// successor) changes version 2.
///
/// ```text
/// bob verified R ── s1 ── s2 ── s3
/// server shows     R ── s1 ── s2          (s3 hidden)      ──► fork at 3
///                  R ── s1 ── s2 ── s3'   (s3 moved)       ──► fork at 3
///             R' < R                      (earlier root)   ──► fork at 0
///                  R ── s1 ── s2' …       (s2 altered)     ──► fork at 2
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
        let tip_id = bob.client.with_held(|held| {
            held.roots_of(&address(&bob.db, space))[0].successors()[2]
                .id
                .clone()
        });
        let root = bob
            .client
            .with_held(|held| held.roots_of(&address(&bob.db, space))[0].root().id.clone());
        let root_position = Rc::new(RefCell::new(None));
        let watched = root_position.clone();
        let view = |view: Rc<View>| Some(view);
        let earlier = Rc::new(RefCell::new(None::<Accepted<SpaceRoot>>));
        let injected = earlier.clone();
        let cases: Vec<(&str, Rc<View>, usize, Option<usize>)> = vec![
            (
                "hidden tip",
                Rc::new({
                    let tip_id = tip_id.clone();
                    move |_: &mut Vec<Accepted<SpaceRoot>>,
                          successors: &mut Vec<Accepted<SpaceSuccessor>>| {
                        successors.retain(|row| row.row.id != tip_id)
                    }
                }),
                3,
                None,
            ),
            (
                "moved tip",
                Rc::new({
                    let tip_id = tip_id.clone();
                    move |_: &mut Vec<Accepted<SpaceRoot>>,
                          successors: &mut Vec<Accepted<SpaceSuccessor>>| {
                        for row in successors.iter_mut().filter(|row| row.row.id == tip_id) {
                            row.position = Position(row.position.0 + 1);
                        }
                    }
                }),
                3,
                Some(3),
            ),
            (
                "earlier root",
                Rc::new(
                    move |roots: &mut Vec<Accepted<SpaceRoot>>,
                          _: &mut Vec<Accepted<SpaceSuccessor>>| {
                        if let Some(root) = roots.iter().find(|row| row.row.id == root) {
                            *watched.borrow_mut() = Some(root.position);
                        }
                        if let Some(earlier) = injected.borrow().clone() {
                            roots.push(earlier);
                        }
                    },
                ),
                0,
                Some(0),
            ),
        ];
        // The forged root sits just before the space's own.
        bob.client
            .set_server_view_for_test(view(cases[2].1.clone()));
        bob.acquire(&server, space).unwrap();
        let position = root_position.borrow().unwrap();
        *earlier.borrow_mut() = Some(another_valid_root(&alice, space, Position(position.0 - 1)));
        bob.client.set_server_view_for_test(None);

        // A later write, so a read's cut is past the last successor.
        project(&alice.db, "later");
        pump(&server, &alice.db);
        let held = bob.held_depths(space);
        let (_, _, record) = bob.record();
        for (case, alteration, depth, shown) in cases {
            seen.borrow_mut().clear();
            bob.client.set_server_view_for_test(Some(alteration));
            for _ in 0..2 {
                let refused = bob.acquire(&server, space);
                assert!(
                    matches!(refused, Err(ClientError::ChainFork)),
                    "{case}: {refused:?}"
                );
            }
            let reported = forks(&seen.borrow());
            let shown_epoch = shown.map(|depth| match depth {
                0 => earlier.borrow().as_ref().unwrap().row.epoch_id.clone(),
                _ => bob.epoch_at(space, depth),
            });
            assert_eq!(
                reported,
                [Report::ChainFork {
                    space: bob.address(space),
                    depth,
                    held_epoch_id: bob.epoch_at(space, depth),
                    shown_epoch_id: shown_epoch,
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
        }

        // Seventeen versions on, bob reads every successor: one altered
        // inside what he verified is a fork.
        for _ in 0..17 {
            alice.rotate(&server, space);
        }
        let altered = bob.client.with_held(|held| {
            held.roots_of(&address(&bob.db, space))[0].successors()[1]
                .id
                .clone()
        });
        seen.borrow_mut().clear();
        bob.client.set_server_view_for_test(Some(Rc::new(
            move |_: &mut Vec<Accepted<SpaceRoot>>,
                  successors: &mut Vec<Accepted<SpaceSuccessor>>| {
                for row in successors.iter_mut().filter(|row| row.row.id == altered) {
                    row.row.signature[0] ^= 1;
                }
            },
        )));
        assert!(bob.acquire(&server, space).is_err());
        assert_eq!(
            forks(&seen.borrow()),
            [Report::ChainFork {
                space: bob.address(space),
                depth: 2,
                held_epoch_id: bob.epoch_at(space, 2),
                shown_epoch_id: None,
            }]
        );
        assert_eq!(bob.held_depths(space), held);
        bob.client.set_server_view_for_test(None);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(bob.held_depths(space).last(), Some(&20));
    });
}

/// Contract: bob, removed from alice's space, reads no chain rows at all:
/// that is no fork. Once he is a member again, his next acquisition
/// resumes from what he verified.
#[test]
fn a_device_that_is_no_longer_a_member_sees_no_fork() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        remove_member(&server, &bob.id());
        let seen = observe_reports(&bob.client);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::NoRoot);
        assert!(forks(&seen.borrow()).is_empty());
        add_member(&server, &alice, space, &bob.id());
        counts(&bob);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(counts(&bob).resumed, 1);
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

/// Contract: once alice verified her space, a rotation reads only what
/// follows what she verified, in the rotation's transaction and in the
/// acquisition that follows it: no full replay, a handful of successor
/// rows however long the chain.
///
/// ```text
/// alice (verified to 20) ──rotate: tip 20, no successor──► s21
///                        ──acquire: tip 20 + s21──► record 21
/// ```
#[test]
fn a_rotation_reads_only_what_follows_the_verified_prefix() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, _bob, space) = shared_space(&server);
        for _ in 0..20 {
            alice.rotate(&server, space);
        }
        counts(&alice);
        alice.rotate(&server, space);
        assert_eq!(
            counts(&alice),
            ChainReadCounts {
                resumed: 2,
                replayed: 0,
                successor_rows: 3,
                successor_reads: 5,
                records_written: 1,
            }
        );
    });
}

/// Contract: a delivery pass of a space its device verified resumes too:
/// alice delivers the current version to carol, a new member, without
/// replaying the chain.
#[test]
fn a_delivery_pass_reads_only_what_follows_the_verified_prefix() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, _bob, space) = shared_space(&server);
        for _ in 0..20 {
            alice.rotate(&server, space);
        }
        let carol = Device::open(&server, account(0xc0), MemoryStore::new(), 3);
        add_member(&server, &alice, space, &carol.id());
        counts(&alice);
        assert_eq!(deliver(&server, &alice, &[&carol], space), 1);
        let pass = counts(&alice);
        assert_eq!(pass.replayed, 0, "{pass:?}");
        assert!(pass.resumed >= 1, "{pass:?}");
        assert!(pass.successor_rows <= 2 * pass.resumed, "{pass:?}");
        assert_eq!(carol.acquire(&server, space).unwrap(), SpaceKeyState::Held);
    });
}

/// Contract: the rest of a rotation, delivered in later batches, resumes
/// too: alice rotates for 101 other members, and the batch that serves
/// the last one reads only what follows what she verified.
#[test]
fn a_later_delivery_batch_reads_only_what_follows_the_verified_prefix() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, _bob, space) = shared_space(&server);
        for seed in 1..=100 {
            let member = Device::open(&server, account(seed), MemoryStore::new(), seed + 100);
            add_member(&server, &alice, space, &member.id());
        }
        alice.rotate(&server, space);
        counts(&alice);
        let address = alice.address(space);
        assert_eq!(
            drive(
                &server,
                &[&alice.db],
                alice.client.finish_rotation_for_test(&alice.db, &address)
            )
            .unwrap(),
            1
        );
        let batch = counts(&alice);
        assert_eq!((batch.resumed, batch.replayed), (1, 0), "{batch:?}");
    });
}

/// Contract: alice and bob, both verified to the same version, rotate at
/// once. Each rotation reads the successors of that version in its own
/// transaction, so the one that commits second conflicts, reads again and
/// rotates on top of the first: no two successors name the same version,
/// and both devices end up holding the newest.
///
/// ```text
/// alice ──read tip s1 (no successor)──┐        ┌──► s2 (predecessor s1)
/// bob   ──read tip s1 (no successor)──┴─commit─┴──✗ conflict ──read again──► s3 (predecessor s2)
/// ```
#[test]
fn two_devices_rotating_from_one_version_make_one_successor_of_it() {
    within(|| {
        const SUCCESSORS: &str = "__e2ee_space_successors";
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        pump(&server, &alice.db);
        let (a, b) = drive(
            &server,
            &[&alice.db, &bob.db],
            futures::future::join(
                alice.client.rotate(&alice.db, &alice.address(space)),
                bob.client.rotate(&bob.db, &bob.address(space)),
            ),
        );
        a.unwrap();
        b.unwrap();
        let predecessors: Vec<Value> = all(&server, Query::from(SUCCESSORS))
            .unwrap()
            .iter()
            .map(|row| row.cell("predecessor").unwrap())
            .collect();
        assert_eq!(predecessors.len(), 3);
        let distinct: std::collections::BTreeSet<String> = predecessors
            .iter()
            .map(|value| format!("{value:?}"))
            .collect();
        assert_eq!(distinct.len(), 3, "one successor per version");
        assert_eq!(alice.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(alice.held_depths(space).last(), Some(&3));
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

/// Contract: an acquisition that moves only the recorded prefix (bob's
/// held-chain record is gone, his keys are not) writes the record once
/// and leaves the held-key document alone; after a restart the next
/// acquisition resumes from it.
///
/// ```text
/// bob's store, chain record deleted ──reopen──acquire (full replay)──►
///   chain ×1, held ×0 ──reopen──acquire──► resumed, no save
/// ```
#[test]
fn an_acquisition_that_moves_only_the_prefix_writes_only_the_record() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (scope, name, _) = bob.record();
        let store = MemoryStore::new();
        for doc in block_on(bob.store.list(&scope)).unwrap() {
            if doc != name {
                let stored = block_on(bob.store.load(&scope, &doc)).unwrap().unwrap();
                store.overwrite(&scope, &doc, stored.bytes);
            }
        }

        let reopened = Device::open(&server, bob.who, store.clone(), 3);
        let before = revisions(&store);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        let replayed = counts(&reopened);
        assert_eq!((replayed.replayed, replayed.records_written), (1, 1));
        assert_eq!(saves_since(&before, &store), saves(&[("chain", 1)]));

        let again = Device::open(&server, bob.who, store.clone(), 4);
        assert_eq!(again.held_depths(space), [0, 1, 2]);
        let before = revisions(&store);
        assert_eq!(again.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(saves_since(&before, &store), saves(&[]));
        assert_eq!(counts(&again).resumed, 1);
    });
}

/// The depth of the held-chain record in `device`'s store.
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

/// Contract: a record save that meets a deeper record this runtime cannot
/// check yet keeps the prefix it already verified pinned until it can: a
/// later read that hides a version inside that prefix is still a fork.
///
/// ```text
/// bob verified R ── s1 (record 1); alice adds s2, s3
/// other runtime of bob's device records 3
/// bob's runtime, shown R ── s1 ── s2: its record save meets record 3,
///   which its lineage (to s2) cannot check yet
/// bob's runtime, shown R without s1 ──► fork at 1
/// ```
#[test]
fn a_deeper_record_met_on_save_keeps_the_verified_pin() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(recorded_depth(&bob), 1);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        let (scope, name, _) = bob.record();

        let copy = MemoryStore::new();
        for doc in block_on(bob.store.list(&scope)).unwrap() {
            let stored = block_on(bob.store.load(&scope, &doc)).unwrap().unwrap();
            copy.overwrite(&scope, &doc, stored.bytes);
        }
        let other = Device::open(&server, bob.who, copy, 3);
        assert_eq!(other.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (_, _, deeper) = other.record();
        assert_eq!(HeldChainRecord::decode(&deeper).unwrap().depth, 3);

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
        let behind = Device {
            who: bob.who,
            client,
            db,
            store: bob.store.clone(),
            _link: link,
        };
        behind.activate(&server);
        assert_eq!(behind.held_depths(space), [0, 1]);
        let seen = observe_reports(&behind.client);

        let successors = alice.client.with_held(|held| {
            held.roots_of(&address(&alice.db, space))[0]
                .successors()
                .iter()
                .map(|successor| successor.id.clone())
                .collect::<Vec<_>>()
        });
        let (first, last) = (successors[0].clone(), successors[2].clone());
        let to_version_2: Rc<View> = Rc::new(move |_, successors| {
            successors.retain(|row| row.row.id != last);
        });
        behind.client.set_server_view_for_test(Some(to_version_2));
        assert_eq!(behind.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert!(racing.get());
        assert_eq!(behind.held_depths(space), [0, 1, 2]);
        assert_eq!(recorded_depth(&behind), 3, "the deeper record stays");

        let without_first: Rc<View> = Rc::new(move |_, successors| {
            successors.retain(|row| row.row.id != first);
        });
        behind.client.set_server_view_for_test(Some(without_first));
        let refused = behind.acquire(&server, space);
        assert!(
            matches!(refused, Err(ClientError::ChainFork)),
            "{refused:?}"
        );
        let reported = forks(&seen.borrow());
        assert!(
            matches!(reported.as_slice(), [Report::ChainFork { depth: 1, .. }]),
            "{reported:?}"
        );
    });
}

/// A copy of `device`'s store without its held-key documents: a runtime
/// opened on it reads the held-chain record before it holds the root.
fn copy_without_held_documents(device: &Device, record: Option<Vec<u8>>) -> MemoryStore {
    let scope = device.store.scopes().pop().unwrap();
    let store = MemoryStore::new();
    for doc in block_on(device.store.list(&scope)).unwrap() {
        if doc.starts_with("held-") {
            continue;
        }
        let mut bytes = block_on(device.store.load(&scope, &doc))
            .unwrap()
            .unwrap()
            .bytes;
        if doc.starts_with("chain-")
            && let Some(record) = &record
        {
            bytes = record.clone();
        }
        store.overwrite(&scope, &doc, bytes);
    }
    store
}

/// A view of `space`'s chain that hides alice's version at `depth`.
fn hiding_version(alice: &Device, space: uuid::Uuid, depth: usize) -> Rc<View> {
    let hidden = alice.client.with_held(|held| {
        held.roots_of(&address(&alice.db, space))[0].successors()[depth - 1]
            .id
            .clone()
    });
    Rc::new(move |_, successors| successors.retain(|row| row.row.id != hidden))
}

/// Contract: a held-chain record read before its root is held (here the
/// held-key document is missing) is checked before anything is written
/// over it, so a runtime shown a shorter lineage never replaces the deeper
/// record: it leaves it, on this acquisition and the next, unreported.
/// Once its lineage reaches the record, it adopts it and resumes from it.
///
/// ```text
/// bob verified R ── s1 ── s2 (record 2)
/// reopen without the held-key document: record 2 read, not checked
/// shown R ── s1 ──► lineage 1, record stays 2, twice
/// shown the whole chain ──► adopts record 2 ──► resumes from it
/// ```
#[test]
fn a_record_read_before_its_root_is_held_is_never_replaced_by_a_shallower_one() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(recorded_depth(&bob), 2);
        let (_, name, _) = bob.record();

        let reopened = Device::open(&server, bob.who, copy_without_held_documents(&bob, None), 3);
        assert!(reopened.held_depths(space).is_empty());
        reopened
            .client
            .set_server_view_for_test(Some(hiding_version(&alice, space, 2)));
        counts(&reopened);
        for attempt in 0..2 {
            assert_eq!(
                reopened.acquire(&server, space).unwrap(),
                SpaceKeyState::Held,
                "attempt {attempt}"
            );
            assert_eq!(reopened.held_depths(space), [0, 1], "attempt {attempt}");
            assert_eq!(recorded_depth(&reopened), 2, "attempt {attempt}");
        }
        assert_eq!(counts(&reopened).records_written, 0);
        assert_eq!(skipped_documents(&reopened, &name), 0);

        reopened.client.set_server_view_for_test(None);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert_eq!(reopened.held_depths(space), [0, 1, 2]);
        assert_eq!(recorded_depth(&reopened), 2);
        assert_eq!(
            counts(&reopened).records_written,
            0,
            "adopted, not rewritten"
        );
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert_eq!(counts(&reopened).resumed, 1);
    });
}

/// Contract: a held-chain record read before its root is held that fails
/// its checks once the root is held is skipped and reported before the
/// record is written again, here at the shorter lineage shown.
///
/// ```text
/// bob verified R ── s1 ── s2 (record 2, signature byte flipped)
/// reopen without the held-key document; shown R ── s1
///   ──► record skipped (reported), record 1 written
/// ```
#[test]
fn a_failing_record_read_before_its_root_is_held_is_reported_before_it_is_replaced() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (_, name, bytes) = bob.record();
        let mut flipped = HeldChainRecord::decode(&bytes).unwrap();
        flipped.signature[0] ^= 1;
        let store = copy_without_held_documents(&bob, Some(flipped.encode().unwrap()));

        let reopened = Device::open(&server, bob.who, store, 3);
        reopened
            .client
            .set_server_view_for_test(Some(hiding_version(&alice, space, 2)));
        counts(&reopened);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert_eq!(skipped_documents(&reopened, &name), 1);
        assert_eq!(counts(&reopened).records_written, 1);
        assert_eq!(recorded_depth(&reopened), 1);
    });
}

/// How a record save that met another writer's shallower record ends.
#[derive(Clone, Copy, PartialEq)]
enum SaveEnd {
    /// Its retry fails: the record it met has been checked.
    RetryFails,
    /// Every attempt meets the shallower record again, and the save gives
    /// up: the record last met waits to be checked.
    GivesUp,
}

/// Bob's runtime after a record save met another writer's shallower
/// record and did not succeed: bob verified R ── s1 ── s2 (record 2,
/// pinned), alice added s3, and bob's save of record 3 met record 1, put
/// there by the other writer, then ended as `end` says. The store holds
/// record 1. Returns alice, bob's runtime, the space and his reports.
fn after_a_failed_save_over_a_shallower_record(
    server: &Db,
    end: SaveEnd,
) -> (Device, Device, uuid::Uuid, Rc<RefCell<Vec<Report>>>) {
    let (alice, bob, space) = shared_space(server);
    alice.rotate(server, space);
    assert_eq!(bob.acquire(server, space).unwrap(), SpaceKeyState::Held);
    let (_, name, shallower) = bob.record();
    assert_eq!(HeldChainRecord::decode(&shallower).unwrap().depth, 1);
    alice.rotate(server, space);
    assert_eq!(bob.acquire(server, space).unwrap(), SpaceKeyState::Held);
    assert_eq!(recorded_depth(&bob), 2);

    // Armed, the next record save first meets record 1, and the retry
    // fails or meets it again.
    let saves = Rc::new(std::cell::Cell::new(None::<u32>));
    let hooked = jazz_e2ee_client::testing::StoreWithSaveHook::new(bob.store.clone(), {
        let (store, saves, name) = (bob.store.clone(), saves.clone(), name.clone());
        move |scope, doc, _, _| {
            let (store, shallower) = (store.clone(), shallower.clone());
            let step = (doc == name).then(|| saves.get()).flatten();
            if let Some(step) = step {
                saves.set(Some(step + 1));
            }
            Box::pin(async move {
                match step {
                    Some(step) if step == 0 || (end == SaveEnd::GivesUp && step < 3) => {
                        let incarnation = store.open_scope(scope).await.unwrap();
                        let current = store.load(scope, doc).await.unwrap().map(|s| s.revision);
                        store
                            .save(scope, incarnation, doc, &shallower, current)
                            .await
                            .unwrap();
                        Ok(())
                    }
                    Some(1) if end == SaveEnd::RetryFails => {
                        Err(StoreError::Failed("the retry fails".to_owned()))
                    }
                    _ => Ok(()),
                }
            })
        }
    });
    let settings = EncryptionSettings::default();
    let client = open_account(Rc::new(hooked), bob.who, settings.clone(), None);
    let (db, link) = session(&client, server, bob.who, &settings, 3, None);
    let runtime = Device {
        who: bob.who,
        client,
        db,
        store: bob.store.clone(),
        _link: link,
    };
    runtime.activate(server);
    assert_eq!(runtime.acquire(server, space).unwrap(), SpaceKeyState::Held);
    let seen = observe_reports(&runtime.client);

    alice.rotate(server, space);
    saves.set(Some(0));
    let failed = runtime.acquire(server, space);
    assert!(failed.is_err(), "{failed:?}");
    let (attempts, ended) = match end {
        SaveEnd::RetryFails => (
            2,
            matches!(&failed, Err(ClientError::Store(StoreError::Failed(_)))),
        ),
        SaveEnd::GivesUp => (
            3,
            matches!(&failed, Err(ClientError::Store(StoreError::Conflict))),
        ),
    };
    assert_eq!(saves.get(), Some(attempts), "every attempt ran");
    assert!(ended, "{failed:?}");
    assert_eq!(recorded_depth(&runtime), 1);
    (alice, runtime, space, seen)
}

/// Contract: a record of this device met on a save that conflicts, valid
/// but shallower than the prefix the runtime verified, never replaces
/// that prefix as the pin: when the save of the deeper record then fails,
/// a read that hides a version inside the verified prefix is still a
/// fork.
///
/// ```text
/// bob verified R ── s1 (record 1, kept aside) ── s2 (record 2, pinned)
/// alice adds s3; bob's record save meets record 1, the retry fails
/// bob, shown R ── s1 ── s3 (s2 hidden) ──► fork at 2
/// ```
#[test]
fn a_shallower_record_met_on_save_never_replaces_the_verified_pin() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, runtime, space, seen) =
            after_a_failed_save_over_a_shallower_record(&server, SaveEnd::RetryFails);

        runtime
            .client
            .set_server_view_for_test(Some(hiding_version(&alice, space, 2)));
        let refused = runtime.acquire(&server, space);
        assert!(
            matches!(refused, Err(ClientError::ChainFork)),
            "{refused:?}"
        );
        let reported = forks(&seen.borrow());
        assert!(
            matches!(reported.as_slice(), [Report::ChainFork { depth: 2, .. }]),
            "{reported:?}"
        );
    });
}

/// Contract: what the store holds, not the pin, decides whether a record
/// is written. After a save met another writer's shallower record and its
/// retry failed, the pin stays at the prefix bob verified while the store
/// holds the shallower record; the next acquisition that verifies as far
/// as the pin writes it, so the device reopens with that prefix pinned.
///
/// ```text
/// bob verified R ── s1 ── s2 (pinned); store: record 1 (failed save of 3)
/// bob, shown R ── s1 ── s2 (s3 hidden) ──► record 2 written
/// reopen ──► record 2; shown R ── s1 ── s3 (s2 hidden) ──► fork at 2
/// ```
#[test]
fn a_record_save_is_decided_by_the_stored_record_not_the_pin() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, runtime, space, seen) =
            after_a_failed_save_over_a_shallower_record(&server, SaveEnd::RetryFails);

        runtime
            .client
            .set_server_view_for_test(Some(hiding_version(&alice, space, 3)));
        let read = runtime.acquire(&server, space);
        assert!(matches!(read, Ok(SpaceKeyState::Held)), "{read:?}");
        assert_eq!(forks(&seen.borrow()), []);
        assert_eq!(
            recorded_depth(&runtime),
            2,
            "the store kept the shallower record"
        );

        let reopened = Device::open(&server, runtime.who, runtime.store.clone(), 4);
        assert_eq!(recorded_depth(&reopened), 2);
        let seen = observe_reports(&reopened.client);
        reopened
            .client
            .set_server_view_for_test(Some(hiding_version(&alice, space, 2)));
        let refused = reopened.acquire(&server, space);
        assert!(
            matches!(refused, Err(ClientError::ChainFork)),
            "{refused:?}"
        );
        let reported = forks(&seen.borrow());
        assert!(
            matches!(reported.as_slice(), [Report::ChainFork { depth: 2, .. }]),
            "{reported:?}"
        );
    });
}

/// Contract: the pin does not go back when the runtime reads a record
/// either. A save that met another writer's shallower record on every
/// attempt gives up, and that record waits to be checked; the next
/// acquisition checks it, valid but shallower than the prefix the runtime
/// verified, and keeps that prefix pinned: a read that hides a version
/// inside it is still a fork.
///
/// ```text
/// bob verified R ── s1 ── s2 (record 2, pinned)
/// alice adds s3; bob's record save meets record 1 on every attempt
/// bob, shown R ── s1 ── s3 (s2 hidden): record 1 read ──► fork at 2
/// ```
#[test]
fn a_shallower_record_read_never_replaces_the_verified_pin() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, runtime, space, seen) =
            after_a_failed_save_over_a_shallower_record(&server, SaveEnd::GivesUp);

        runtime
            .client
            .set_server_view_for_test(Some(hiding_version(&alice, space, 2)));
        let refused = runtime.acquire(&server, space);
        assert!(
            matches!(refused, Err(ClientError::ChainFork)),
            "{refused:?}"
        );
        let reported = forks(&seen.borrow());
        assert!(
            matches!(reported.as_slice(), [Report::ChainFork { depth: 2, .. }]),
            "{reported:?}"
        );
    });
}

/// `bytes`, a held-chain record of `device`, with its cut moved `by`
/// later (positions are the authority's clock, in microseconds) and signed
/// again by the device: reads count as stale against that prefix until the
/// authority's clock passes the cut.
fn with_later_cut(device: &Device, bytes: &[u8], by: u64) -> Vec<u8> {
    let mut record = HeldChainRecord::decode(bytes).unwrap();
    record.through = Position(record.through.0 + by);
    let signing = device.client.device().unwrap().signing.clone();
    let registry = Registry::builtin();
    let signer = registry
        .signer(signing.public.mechanism.as_mechanism())
        .unwrap();
    record.signature = signer
        .sign(&signing, &record.signed_bytes().unwrap())
        .unwrap();
    record.encode().unwrap()
}

/// Contract: a record save that succeeds never moves the pin back. The
/// pin is deeper than the read the save records, and the store shallower
/// than both: the save writes the read's prefix, and the pin stays the
/// deeper prefix, so a later read that hides a version inside it is a
/// fork.
///
/// ```text
/// bob verified R ── s1 ── s2 ── s3 (record 3, pinned; its cut a little later)
/// alice adds s4; bob's save meets record 1, the retry fails (store: 1)
/// bob, an earlier read without s3 ──► record 2 written, pin stays 3
/// the server passes the pin's cut; shown without s3 ──► fork at 3
/// ```
#[test]
fn a_saved_record_shallower_than_the_pin_never_replaces_it() {
    /// How much later than its read the pin's cut is moved: past the
    /// reads up to the in-between save, which then waits it out.
    const LATER: u64 = 10_000_000;
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (scope, name, shallower) = bob.record();
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (_, _, deeper) = bob.record();
        assert_eq!(HeldChainRecord::decode(&deeper).unwrap().depth, 3);
        let pinned_cut = HeldChainRecord::decode(&deeper).unwrap().through.0 + LATER;
        bob.store
            .overwrite(&scope, &name, with_later_cut(&bob, &deeper, LATER));

        // Armed, the next record save first meets record 1 and the retry
        // fails.
        let saves = Rc::new(std::cell::Cell::new(None::<u32>));
        let hooked = jazz_e2ee_client::testing::StoreWithSaveHook::new(bob.store.clone(), {
            let (store, saves, name) = (bob.store.clone(), saves.clone(), name.clone());
            move |scope, doc, _, _| {
                let (store, shallower) = (store.clone(), shallower.clone());
                let step = (doc == name).then(|| saves.get()).flatten();
                if let Some(step) = step {
                    saves.set(Some(step + 1));
                }
                Box::pin(async move {
                    match step {
                        Some(0) => {
                            let incarnation = store.open_scope(scope).await.unwrap();
                            let current = store.load(scope, doc).await.unwrap().map(|s| s.revision);
                            store
                                .save(scope, incarnation, doc, &shallower, current)
                                .await
                                .unwrap();
                            Ok(())
                        }
                        Some(1) => Err(StoreError::Failed("the retry fails".to_owned())),
                        _ => Ok(()),
                    }
                })
            }
        });
        let settings = EncryptionSettings::default();
        let client = open_account(Rc::new(hooked), bob.who, settings.clone(), None);
        let (db, link) = session(&client, &server, bob.who, &settings, 3, None);
        let runtime = Device {
            who: bob.who,
            client,
            db,
            store: bob.store.clone(),
            _link: link,
        };
        runtime.activate(&server);
        assert_eq!(
            runtime.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        let seen = observe_reports(&runtime.client);

        alice.rotate(&server, space);
        saves.set(Some(0));
        let failed = runtime.acquire(&server, space);
        assert!(failed.is_err(), "{failed:?}");
        assert_eq!(
            saves.get(),
            Some(2),
            "the conflict and the failed retry ran"
        );
        assert_eq!(recorded_depth(&runtime), 1);

        runtime
            .client
            .set_server_view_for_test(Some(hiding_version(&alice, space, 3)));
        let read = runtime.acquire(&server, space);
        assert!(matches!(read, Ok(SpaceKeyState::Held)), "{read:?}");
        assert_eq!(forks(&seen.borrow()), []);
        assert_eq!(
            recorded_depth(&runtime),
            2,
            "the in-between prefix is written"
        );
        let (_, _, between) = runtime.record();
        let between_cut = HeldChainRecord::decode(&between).unwrap().through.0;
        assert!(between_cut < pinned_cut, "the read was not earlier");

        std::thread::sleep(std::time::Duration::from_micros(
            pinned_cut - between_cut + 100_000,
        ));
        project(&alice.db, "later");
        pump(&server, &alice.db);
        let refused = runtime.acquire(&server, space);
        assert!(
            matches!(refused, Err(ClientError::ChainFork)),
            "{refused:?}"
        );
        let reported = forks(&seen.borrow());
        assert!(
            matches!(reported.as_slice(), [Report::ChainFork { depth: 3, .. }]),
            "{reported:?}"
        );
    });
}

/// Bob's device again on his store, with an application that also allows
/// a second signature mechanism: the signing mechanisms it routes differ
/// from those its held-chain record was verified with.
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

/// Contract: a device that routes other signing mechanisms than its
/// held-chain record was verified with replays the chain in full, and that
/// replay is still compared with the record: a server that now shows a
/// valid root ordered before the recorded one is reported as `chain-fork`
/// at depth 0 and refused.
///
/// ```text
/// bob verified R ── s1 ── s2 (built-in signers)
/// bob, another signer routed; server shows R' < R ──► fork at 0
/// ```
#[test]
fn a_fork_is_reported_after_the_signing_mechanisms_change() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (_, _, record) = bob.record();
        let root_at = HeldChainRecord::decode(&record).unwrap().positions[0];
        let earlier = another_valid_root(&alice, space, Position(root_at.0 - 1));
        // A later write, so a read's cut is past the last successor.
        project(&alice.db, "later");
        pump(&server, &alice.db);

        let wider = reopen_with_another_signer(&server, &bob, 3);
        let seen = observe_reports(&wider.client);
        let earlier_root: Rc<View> = Rc::new(move |roots, _| roots.push(earlier.clone()));
        wider.client.set_server_view_for_test(Some(earlier_root));
        let refused = wider.acquire(&server, space);
        assert!(
            matches!(refused, Err(ClientError::ChainFork)),
            "{refused:?}"
        );
        let reported = forks(&seen.borrow());
        assert!(
            matches!(reported.as_slice(), [Report::ChainFork { depth: 0, .. }]),
            "{reported:?}"
        );
        let (_, _, kept) = wider.record();
        assert_eq!(kept, record, "the record is kept");
    });
}

/// Contract: a read verified with other signing mechanisms than the kept
/// record replaces it only when it is at least as deep: a stale read that
/// shows fewer versions keeps the deeper record, so the versions past the
/// stale read stay pinned and a later read that still hides one is a fork.
///
/// ```text
/// bob records R ── s1 ── s2 (built-in signers; cut moved one later)
/// bob, another signer routed: read at an earlier cut without s2
///   ──► held, no fork, record kept at depth 2
/// a write moves the cut past the record's ── read without s2 ──► fork at 2
/// ```
#[test]
fn a_shallower_read_with_other_signing_mechanisms_keeps_the_record() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (scope, name, bytes) = bob.record();
        let mut record = HeldChainRecord::decode(&bytes).unwrap();
        assert_eq!(record.depth, 2);
        record.through = Position(record.through.0 + 1);
        let device = bob.client.device().unwrap().clone();
        let registry = Registry::builtin();
        let signer = registry
            .signer(device.signing.public.mechanism.as_mechanism())
            .unwrap();
        record.signature = signer
            .sign(&device.signing, &record.signed_bytes().unwrap())
            .unwrap();
        let later = record.encode().unwrap();
        let store = MemoryStore::new();
        for doc in block_on(bob.store.list(&scope)).unwrap() {
            let stored = block_on(bob.store.load(&scope, &doc)).unwrap().unwrap();
            let bytes = if doc == name {
                later.clone()
            } else {
                stored.bytes
            };
            store.overwrite(&scope, &doc, bytes);
        }

        let wider = open_with_another_signer(&server, bob.who, store, 3);
        let seen = observe_reports(&wider.client);
        let tip = bob.client.with_held(|held| {
            held.roots_of(&address(&bob.db, space))[0].successors()[1]
                .id
                .clone()
        });
        let without_tip: Rc<View> = Rc::new(move |_, successors| {
            successors.retain(|row| row.row.id != tip);
        });
        wider.client.set_server_view_for_test(Some(without_tip));
        let stale = wider.acquire(&server, space);
        assert!(matches!(stale, Ok(SpaceKeyState::Held)), "{stale:?}");
        assert_eq!(forks(&seen.borrow()), []);
        assert_eq!(recorded_depth(&wider), 2, "the deeper record is kept");
        assert_eq!(wider.record().2, later, "the record is not rewritten");

        // A later write, so the next read's cut is past the record's.
        project(&alice.db, "later");
        pump(&server, &alice.db);
        let refused = wider.acquire(&server, space);
        assert!(
            matches!(refused, Err(ClientError::ChainFork)),
            "{refused:?}"
        );
        let reported = forks(&seen.borrow());
        assert!(
            matches!(reported.as_slice(), [Report::ChainFork { depth: 2, .. }]),
            "{reported:?}"
        );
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

/// An application whose devices sign with the flaky signer: with `fails`
/// set, checking a held-chain record's signature is a provider failure
/// (every other signature verifies).
fn flaky_record_signer(
    fails: &std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> (EncryptionSettings, Registry, MechanismConfig) {
    let signing = serde_json::json!({
        "id": mechanisms::FLAKY_SIGN.id,
        "version": mechanisms::FLAKY_SIGN.version,
    });
    let settings = EncryptionSettings {
        mechanisms: Some(serde_json::json!({
            "selected": { "signature": signing }, "allowed": { "signature": [signing] }
        })),
        ..EncryptionSettings::default()
    };
    let mut registry = Registry::builtin();
    registry
        .register_signer(std::sync::Arc::new(mechanisms::FlakySigner {
            fails: fails.clone(),
            record_marker: Some(b"jazz-e2ee-held-chain-v1"),
        }))
        .unwrap();
    let config = MechanismConfig {
        signature: mechanisms::FLAKY_SIGN.into(),
        ..MechanismConfig::default()
    };
    (settings, registry, config)
}

/// Contract: a provider failure while checking the held-chain record fails
/// that acquisition and leaves the record, and the pin it holds, in place:
/// a retry against a server that now shows a valid root ordered before the
/// recorded one reports `chain-fork` and refuses, rather than taking the
/// other root as if nothing had been verified.
///
/// ```text
/// bob verified R ── s1 ── s2; reopen (record not checked yet)
/// acquire: checking the record fails (provider) ──► error
/// server shows R' < R; acquire ──► fork at 0, refused
/// ```
#[test]
fn a_provider_failure_checking_the_record_keeps_its_pin() {
    use std::sync::atomic::{AtomicBool, Ordering};
    within(|| {
        let fails = std::sync::Arc::new(AtomicBool::new(false));
        let (settings, registry, config) = flaky_record_signer(&fails);
        let server = secure_authority_with(&settings, None);
        let open = |who, store, node| {
            Device::open_with(&server, who, store, node, &settings, registry.clone())
        };
        let (alice, bob, space) = shared_space_with(&server, &open);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (_, _, record) = bob.record();
        let root_at = HeldChainRecord::decode(&record).unwrap().positions[0];
        let earlier =
            another_valid_root_with(&alice, space, Position(root_at.0 - 1), &registry, &config);
        project(&alice.db, "later");
        pump(&server, &alice.db);

        let reopened = open(bob.who, bob.store.clone(), 3);
        let seen = observe_reports(&reopened.client);
        fails.store(true, Ordering::SeqCst);
        let failed = reopened.acquire(&server, space);
        assert!(
            matches!(
                failed,
                Err(ClientError::Protocol(ProtocolError::ProviderFailure))
            ),
            "{failed:?}"
        );
        fails.store(false, Ordering::SeqCst);

        let earlier_root: Rc<View> = Rc::new(move |roots, _| roots.push(earlier.clone()));
        reopened.client.set_server_view_for_test(Some(earlier_root));
        let refused = reopened.acquire(&server, space);
        assert!(
            matches!(refused, Err(ClientError::ChainFork)),
            "{refused:?}"
        );
        let reported = forks(&seen.borrow());
        assert!(
            matches!(reported.as_slice(), [Report::ChainFork { depth: 0, .. }]),
            "{reported:?}"
        );
    });
}

/// Run with a save's scope and document name before the save.
type BeforeSave = Box<dyn Fn(&str, &str)>;

/// A memory store whose next load of `doc` fails once `fail_next_load` is
/// set, and that runs `before_save` before each save.
struct FailingLoadStore {
    inner: MemoryStore,
    fail_next_load: Rc<RefCell<Option<String>>>,
    before_save: BeforeSave,
}

impl PrivateStore for FailingLoadStore {
    fn load<'a>(
        &'a self,
        scope: &'a str,
        doc: &'a str,
    ) -> futures::future::LocalBoxFuture<
        'a,
        Result<Option<jazz_e2ee_client::Stored>, jazz_e2ee_client::StoreError>,
    > {
        let failing = self.fail_next_load.borrow().as_deref() == Some(doc);
        if failing {
            self.fail_next_load.borrow_mut().take();
            return Box::pin(async {
                Err(jazz_e2ee_client::StoreError::Failed("injected".to_owned()))
            });
        }
        self.inner.load(scope, doc)
    }

    fn open_scope<'a>(
        &'a self,
        scope: &'a str,
    ) -> futures::future::LocalBoxFuture<'a, Result<u64, jazz_e2ee_client::StoreError>> {
        self.inner.open_scope(scope)
    }

    fn save<'a>(
        &'a self,
        scope: &'a str,
        incarnation: u64,
        doc: &'a str,
        bytes: &'a [u8],
        expected: Option<u64>,
    ) -> futures::future::LocalBoxFuture<'a, Result<u64, jazz_e2ee_client::StoreError>> {
        (self.before_save)(scope, doc);
        self.inner.save(scope, incarnation, doc, bytes, expected)
    }

    fn list<'a>(
        &'a self,
        scope: &'a str,
    ) -> futures::future::LocalBoxFuture<'a, Result<Vec<String>, jazz_e2ee_client::StoreError>>
    {
        self.inner.list(scope)
    }

    fn delete<'a>(
        &'a self,
        scope: &'a str,
    ) -> futures::future::LocalBoxFuture<'a, Result<(), jazz_e2ee_client::StoreError>> {
        self.inner.delete(scope)
    }

    fn protect<'a>(
        &'a self,
        secret: &'a [u8],
    ) -> futures::future::LocalBoxFuture<'a, Result<Vec<u8>, jazz_e2ee_client::StoreError>> {
        self.inner.protect(secret)
    }

    fn unprotect<'a>(
        &'a self,
        blob: &'a [u8],
    ) -> futures::future::LocalBoxFuture<
        'a,
        Result<jazz_e2ee::Zeroizing<Vec<u8>>, jazz_e2ee_client::StoreError>,
    > {
        self.inner.unprotect(blob)
    }
}

/// Contract: when a record save meets another writer's record and reading
/// that record back fails, the runtime keeps the pin it held: a retry
/// against a server that now shows a valid root ordered before the
/// recorded one reports `chain-fork` and refuses.
///
/// ```text
/// bob verified R ── s1 ── s2 (record 2, checked)
/// alice rotates; bob's record save conflicts, reading it back fails ──► error
/// server shows R' < R; acquire ──► fork at 0, refused
/// ```
#[test]
fn a_failed_read_after_a_record_conflict_keeps_the_pin() {
    use futures::FutureExt;
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (_, _, record) = bob.record();
        let root_at = HeldChainRecord::decode(&record).unwrap().positions[0];
        let earlier = another_valid_root(&alice, space, Position(root_at.0 - 1));

        // A runtime on a store that, armed, lets another writer touch the
        // record before this runtime's save and then fails reading it back.
        let fail_next_load = Rc::new(RefCell::new(None::<String>));
        let armed = Rc::new(std::cell::Cell::new(false));
        let store = FailingLoadStore {
            inner: bob.store.clone(),
            fail_next_load: fail_next_load.clone(),
            before_save: Box::new({
                let (inner, armed, fail, record) = (
                    bob.store.clone(),
                    armed.clone(),
                    fail_next_load.clone(),
                    record.clone(),
                );
                move |scope, doc| {
                    if doc.starts_with("chain-") && armed.replace(false) {
                        let incarnation = inner.open_scope(scope).now_or_never().unwrap().unwrap();
                        let current = inner.load(scope, doc).now_or_never().unwrap().unwrap();
                        inner
                            .save(
                                scope,
                                incarnation,
                                doc,
                                &record,
                                current.map(|s| s.revision),
                            )
                            .now_or_never()
                            .unwrap()
                            .unwrap();
                        *fail.borrow_mut() = Some(doc.to_owned());
                    }
                }
            }),
        };
        let settings = EncryptionSettings::default();
        let client = open_account(Rc::new(store), bob.who, settings.clone(), None);
        let (db, link) = session(&client, &server, bob.who, &settings, 3, None);
        let runtime = Device {
            who: bob.who,
            client,
            db,
            store: bob.store.clone(),
            _link: link,
        };
        runtime.activate(&server);
        assert_eq!(
            runtime.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        let seen = observe_reports(&runtime.client);

        alice.rotate(&server, space);
        project(&alice.db, "later");
        pump(&server, &alice.db);
        armed.set(true);
        let failed = runtime.acquire(&server, space);
        assert!(failed.is_err(), "{failed:?}");
        assert!(
            fail_next_load.borrow().is_none(),
            "the injected failure ran"
        );

        let earlier_root: Rc<View> = Rc::new(move |roots, _| roots.push(earlier.clone()));
        runtime.client.set_server_view_for_test(Some(earlier_root));
        let refused = runtime.acquire(&server, space);
        assert!(
            matches!(refused, Err(ClientError::ChainFork)),
            "{refused:?}"
        );
        let reported = forks(&seen.borrow());
        assert!(
            matches!(reported.as_slice(), [Report::ChainFork { depth: 0, .. }]),
            "{reported:?}"
        );
    });
}

/// Contract: a device far enough behind to read every successor runs the
/// chain rule over its recorded versions too. Bob recorded version 1 while
/// the server hid an earlier valid successor of the root; once the server
/// shows it, bob's read of every successor (17 versions behind) does not
/// resume past it: the full replay takes it, bob reports `chain-fork` at
/// depth 1 and refuses.
///
/// ```text
/// server: R ── a (alice)          R ── b ── … ── b17 (carol, a hidden)
/// bob, a hidden: acquire ──► records R ── b
/// bob, a shown, 17 behind: reads every successor ──► fork at 1, refused
/// ```
#[test]
fn a_read_of_every_successor_notices_an_earlier_sibling_of_a_recorded_version() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        let carol = Device::open(&server, account(0xc0), MemoryStore::new(), 3);
        add_member(&server, &alice, space, &carol.id());
        deliver(&server, &alice, &[&bob, &carol], space);
        assert_eq!(carol.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);

        alice.rotate(&server, space);
        let earlier = alice.client.with_held(|held| {
            held.roots_of(&address(&alice.db, space))[0].successors()[0]
                .id
                .clone()
        });
        let hide: Rc<View> = Rc::new(move |_, successors| {
            successors.retain(|row| row.row.id != earlier);
        });
        carol.client.set_server_view_for_test(Some(hide.clone()));
        bob.client.set_server_view_for_test(Some(hide));
        carol.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(bob.held_depths(space).last(), Some(&1));
        assert_eq!(recorded_depth(&bob), 1);
        for _ in 0..16 {
            carol.rotate(&server, space);
        }

        bob.client.set_server_view_for_test(None);
        let seen = observe_reports(&bob.client);
        counts(&bob);
        let refused = bob.acquire(&server, space);
        assert!(
            matches!(refused, Err(ClientError::ChainFork)),
            "{refused:?}"
        );
        let reported = forks(&seen.borrow());
        assert!(
            matches!(reported.as_slice(), [Report::ChainFork { depth: 1, .. }]),
            "{reported:?}"
        );
        assert_eq!(recorded_depth(&bob), 1, "the record is kept");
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

/// Contract: a read at an earlier cut than the one bob's prefix was
/// verified in honestly shows less: a recorded version it lacks is no fork.
/// His record's cut is moved past every read here, so each read is at an
/// earlier cut, as one served by a replica behind the one he verified
/// against would be, and the read lacks his last recorded version. He is
/// shown no fork, keeps his keys and record, and acquires again once the
/// read shows it.
///
/// ```text
/// bob records v2 (cut moved later) ── read without v2 ──► held, no fork
/// ```
#[test]
fn a_read_at_an_earlier_cut_is_not_a_fork() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (scope, name, bytes) = bob.record();
        let mut record = HeldChainRecord::decode(&bytes).unwrap();
        record.through = Position(record.through.0 + 1_000_000);
        let device = bob.client.device().unwrap().clone();
        let registry = Registry::builtin();
        let signer = registry
            .signer(device.signing.public.mechanism.as_mechanism())
            .unwrap();
        record.signature = signer
            .sign(&device.signing, &record.signed_bytes().unwrap())
            .unwrap();
        let later = record.encode().unwrap();
        let store = MemoryStore::new();
        for doc in block_on(bob.store.list(&scope)).unwrap() {
            let stored = block_on(bob.store.load(&scope, &doc)).unwrap().unwrap();
            let bytes = if doc == name {
                later.clone()
            } else {
                stored.bytes
            };
            store.overwrite(&scope, &doc, bytes);
        }
        let reopened = Device::open(&server, bob.who, store, 3);
        let tip = bob.client.with_held(|held| {
            held.roots_of(&address(&bob.db, space))[0].successors()[1]
                .id
                .clone()
        });
        let seen = observe_reports(&reopened.client);
        let without_tip: Rc<View> = Rc::new(move |_, successors| {
            successors.retain(|row| row.row.id != tip);
        });
        reopened.client.set_server_view_for_test(Some(without_tip));
        for _ in 0..2 {
            let read = reopened.acquire(&server, space);
            assert!(matches!(read, Ok(SpaceKeyState::Held)), "{read:?}");
            assert_eq!(forks(&seen.borrow()), []);
            assert_eq!(reopened.held_depths(space), [0, 1, 2]);
            assert_eq!(reopened.record().2, later, "the record is kept");
        }
        reopened.client.set_server_view_for_test(None);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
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

/// Contract: bob records only the chain of a root he holds. A server shows
/// him, with no record to compare against, another valid root of the space
/// that carries his held root's ID, in its place: that chain is not his
/// held root's, he waits for its key, and no record is written for it.
/// Shown his root again, he records it and resumes from it.
///
/// ```text
/// bob holds R (ID X), no record ── server shows R' (ID X) for R ──► no record
/// server shows R ──► record written ──► next acquisition resumed
/// ```
#[test]
fn a_record_is_written_only_for_the_held_root() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (scope, name, bytes) = bob.record();
        let root_at = HeldChainRecord::decode(&bytes).unwrap().positions[0];
        let store = MemoryStore::new();
        for doc in block_on(bob.store.list(&scope)).unwrap() {
            if doc != name {
                let stored = block_on(bob.store.load(&scope, &doc)).unwrap().unwrap();
                store.overwrite(&scope, &doc, stored.bytes);
            }
        }
        let reopened = Device::open(&server, bob.who, store.clone(), 3);
        let held_id = name.strip_prefix("chain-").unwrap().to_owned();
        let same_id = valid_root_from(
            &alice,
            space,
            root_at,
            &Registry::builtin(),
            &MechanismConfig::default(),
            &mut FirstBytes(Some(*uuid::Uuid::parse_str(&held_id).unwrap().as_bytes())),
        );
        assert_eq!(same_id.row.id, held_id);
        let shown: Rc<View> = Rc::new(move |roots, _| {
            for root in roots
                .iter_mut()
                .filter(|root| root.row.id == same_id.row.id)
            {
                *root = same_id.clone();
            }
        });
        reopened.client.set_server_view_for_test(Some(shown));
        counts(&reopened);
        let shown_read = reopened.acquire(&server, space);
        assert!(
            matches!(shown_read, Ok(SpaceKeyState::KeyPending)),
            "{shown_read:?}"
        );
        assert_eq!(counts(&reopened).records_written, 0);
        assert!(block_on(store.load(&scope, &name)).unwrap().is_none());

        reopened.client.set_server_view_for_test(None);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert_eq!(counts(&reopened).records_written, 1);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert_eq!(counts(&reopened).resumed, 1);
    });
}

/// A copy of `device`'s store, byte for byte.
fn copy_of(device: &Device) -> MemoryStore {
    let scope = device.store.scopes().pop().unwrap();
    let store = MemoryStore::new();
    for doc in block_on(device.store.list(&scope)).unwrap() {
        let stored = block_on(device.store.load(&scope, &doc)).unwrap().unwrap();
        store.overwrite(&scope, &doc, stored.bytes);
    }
    store
}

/// A copy of `device`'s store with `change` applied to its held-key
/// document of `space`'s root.
fn with_held_document(
    device: &Device,
    change: impl Fn(&mut serde_json::Value),
) -> (MemoryStore, String, String) {
    let scope = device.store.scopes().pop().unwrap();
    let store = MemoryStore::new();
    let mut held = None;
    for doc in block_on(device.store.list(&scope)).unwrap() {
        let mut bytes = block_on(device.store.load(&scope, &doc))
            .unwrap()
            .unwrap()
            .bytes;
        if doc.starts_with("held-") {
            let mut document: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            change(&mut document);
            bytes = serde_json::to_vec(&document).unwrap();
            held = Some(doc.clone());
        }
        store.overwrite(&scope, &doc, bytes);
    }
    (store, scope, held.expect("a held-key document"))
}

fn skipped_documents(device: &Device, name: &str) -> usize {
    device
        .client
        .take_reports()
        .into_iter()
        .filter(
            |report| matches!(report, Report::SkippedRecord { document, .. } if document == name),
        )
        .count()
}

/// Contract: a held-key document that holds a record skipped on open is
/// not what memory holds, so the next acquisition writes it again, even
/// with nothing new; reopened after that, nothing is skipped.
///
/// ```text
/// bob's held document: key 2 + a damaged copy ──reopen──► skipped, held 0..2
/// bob ──acquire (nothing new)──► held document written ──reopen──► no skip
/// ```
#[test]
fn a_held_document_with_a_skipped_record_is_written_again() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let (store, _, name) = with_held_document(&bob, |document| {
            let keys = document["keys"].as_array_mut().unwrap();
            let mut damaged = keys[0].clone();
            damaged["depth"] = serde_json::Value::String("3".to_owned());
            keys.push(damaged);
        });
        let reopened = Device::open(&server, bob.who, store.clone(), 3);
        assert_eq!(skipped_documents(&reopened, &name), 1);
        assert_eq!(reopened.held_depths(space), [0, 1, 2]);

        let before = revisions(&store);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert_eq!(saves_since(&before, &store), saves(&[("held", 1)]));
        let again = Device::open(&server, bob.who, store, 4);
        assert_eq!(skipped_documents(&again, &name), 0);
        assert_eq!(again.held_depths(space), [0, 1, 2]);
    });
}

/// Bob's device on `store`, every save of which first runs `hook`.
fn open_with_save_hook(
    server: &Db,
    bob: &Device,
    store: MemoryStore,
    node: u8,
    hook: impl for<'a> Fn(
        &'a str,
        &'a str,
        &'a [u8],
        Option<u64>,
    ) -> futures::future::LocalBoxFuture<'a, Result<(), StoreError>>
    + 'static,
) -> Device {
    let hooked = jazz_e2ee_client::testing::StoreWithSaveHook::new(store.clone(), hook);
    let settings = EncryptionSettings::default();
    let client = open_account(Rc::new(hooked), bob.who, settings.clone(), None);
    let (db, link) = session(&client, server, bob.who, &settings, node, None);
    let device = Device {
        who: bob.who,
        client,
        db,
        store,
        _link: link,
    };
    device.activate(server);
    device
}

/// Bob's device on `store`, whose next save of a held-key document fails.
/// The returned flag is set once that save was refused.
fn open_failing_one_held_save(
    server: &Db,
    bob: &Device,
    store: MemoryStore,
    node: u8,
) -> (Device, Rc<std::cell::Cell<bool>>) {
    let failed = Rc::new(std::cell::Cell::new(false));
    let hook_failed = failed.clone();
    let device = open_with_save_hook(server, bob, store, node, move |_, doc, _, _| {
        let fail = doc.starts_with("held-") && !hook_failed.replace(true);
        Box::pin(async move {
            if fail {
                Err(StoreError::Failed("refused once".to_owned()))
            } else {
                Ok(())
            }
        })
    });
    (device, failed)
}

/// Contract: on open, bob's runtime saves the verification it advanced in
/// a held-key document; when that save fails, the stored document is not
/// what memory holds, so the next acquisition writes it, even with
/// nothing new.
///
/// ```text
/// bob ──acquire──► held document (verification not yet advanced)
/// reopen: advanced verification ──save ✗──► acquire (nothing new) ──► written
/// ```
#[test]
fn a_held_document_whose_save_failed_on_open_is_written_again() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let store = copy_of(&bob);
        let (reopened, failed) = open_failing_one_held_save(&server, &bob, store.clone(), 3);
        assert!(failed.get(), "the open saved the advanced verification");
        assert_eq!(reopened.held_depths(space), [0, 1]);

        let before = revisions(&store);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert_eq!(saves_since(&before, &store), saves(&[("held", 1)]));
    });
}

/// Contract: a held-key save that meets another writer's document merges
/// it and saves both; the stored document is then not exactly what memory
/// holds, so the next acquisition writes it, even with nothing new.
///
/// ```text
/// alice ──rotate──► bob ──acquire (K2)──► save meets another writer's ──► merged
/// bob ──acquire (nothing new)──► held document written
/// ```
#[test]
fn a_held_document_saved_by_merging_is_written_again() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let store = copy_of(&bob);
        let armed = Rc::new(std::cell::Cell::new(false));
        let raced = Rc::new(std::cell::Cell::new(false));
        let reopened = open_with_save_hook(&server, &bob, store.clone(), 3, {
            let (store, armed, raced) = (store.clone(), armed.clone(), raced.clone());
            move |scope, doc, _, _| {
                let race = doc.starts_with("held-") && armed.replace(false);
                raced.set(raced.get() || race);
                let store = store.clone();
                let (scope, doc) = (scope.to_owned(), doc.to_owned());
                Box::pin(async move {
                    if race {
                        let incarnation = store.open_scope(&scope).await.unwrap();
                        let current = store.load(&scope, &doc).await.unwrap().unwrap();
                        store
                            .save(
                                &scope,
                                incarnation,
                                &doc,
                                &current.bytes,
                                Some(current.revision),
                            )
                            .await
                            .unwrap();
                    }
                    Ok(())
                })
            }
        });
        armed.set(true);
        alice.rotate(&server, space);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert!(raced.get(), "the save met another writer's");
        assert_eq!(reopened.held_depths(space), [0, 1, 2]);

        let before = revisions(&store);
        assert_eq!(
            reopened.acquire(&server, space).unwrap(),
            SpaceKeyState::Held
        );
        assert_eq!(saves_since(&before, &store), saves(&[("held", 1)]));
    });
}

/// `count` successor rows that do not check, each naming the version
/// before it, the first naming `predecessor`: copies of `model` with fresh
/// epochs, as a member allowed to rotate (R16) can write them. Returns the
/// last one's epoch.
fn plant_junk_chain(
    server: &Db,
    model: &jazz::db::CurrentRow,
    predecessor: uuid::Uuid,
    count: usize,
) -> uuid::Uuid {
    let mut predecessor = predecessor;
    for _ in 0..count {
        let epoch = uuid::Uuid::new_v4();
        let mut cells: BTreeMap<String, Value> = model
            .cells()
            .filter_map(|(column, value)| Some((column.to_owned(), value?.clone())))
            .filter(|(column, _)| column != "id")
            .collect();
        cells.insert("epochId".to_owned(), Value::Uuid(epoch));
        cells.insert("predecessor".to_owned(), Value::Uuid(predecessor));
        block_on(server.insert("__e2ee_space_successors", cells, Default::default())).unwrap();
        predecessor = epoch;
    }
    predecessor
}

/// Known limit, pinned and listed in §8: a device follows the chain from
/// its recorded version in at most 16 predecessor reads after reading its
/// recorded last successor. Fifteen junk successors chained from bob's
/// recorded version are read on the way; a sixteenth takes the walk past
/// its reads, so each acquisition gives the walk up after 17 lookups and
/// reads every successor of the space, as a full replay does, and keeps
/// what he verified. The cost is bounded by that full read plus the 17
/// lookups, which read no successor twice. It lasts until he records a
/// later valid version: the walk then starts there, and the junk, which
/// names the older version, is not read.
///
/// ```text
/// alice ──rotate ×40──► bob records 40; junk j1..j15 (j1 names v40)
/// bob ──acquire──► walk: v40 + j1..j15 (16 rows, 17 lookups)
/// junk j16 ──► bob ──acquire──► walk given up (v40 + j1..j16, 17 lookups)
///   + every successor (56), held to 40, twice
/// alice ──rotate (v41)──► bob ──acquire──► walk given up + every
///   successor (57), records 41
/// alice ──rotate (v42)──► bob ──acquire──► v41 + v42 only
/// ```
#[test]
fn junk_successors_past_the_walk_cost_a_full_read_until_a_later_version() {
    within(|| {
        const DEPTH: usize = 40;
        const STEPS: usize = 16;
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let (alice, bob, space) = shared_space(&server);
        for _ in 0..DEPTH {
            alice.rotate(&server, space);
        }
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let tip = uuid::Uuid::parse_str(&bob.epoch_at(space, DEPTH)).unwrap();
        let successors = all(&server, Query::from("__e2ee_space_successors")).unwrap();
        let model = successors
            .iter()
            .find(|row| row.cell("epochId") == Some(Value::Uuid(tip)))
            .unwrap();
        let last = plant_junk_chain(&server, model, tip, STEPS - 1);
        counts(&bob);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let read = counts(&bob);
        assert_eq!(
            (read.successor_rows, read.successor_reads),
            (STEPS, STEPS + 1),
            "the walk: {read:?}"
        );

        // A full read of every successor, plus at most 17 lookups that
        // read no successor twice.
        let within_bound = |read: &ChainReadCounts, all: usize| {
            read.successor_reads <= 1 + STEPS + 1
                && read.successor_rows <= all + all
                && read.successor_rows > all
        };
        plant_junk_chain(&server, model, last, 1);
        for _ in 0..2 {
            assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
            let read = counts(&bob);
            assert_eq!(
                (read.successor_rows, read.successor_reads),
                ((DEPTH + STEPS) + (STEPS + 1), 1 + (STEPS + 1)),
                "the walk given up, then every successor: {read:?}"
            );
            assert!(within_bound(&read, DEPTH + STEPS), "{read:?}");
            assert_eq!(read.records_written, 0, "{read:?}");
            assert_eq!(bob.held_depths(space).last(), Some(&DEPTH));
        }

        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        let read = counts(&bob);
        assert_eq!(
            (
                read.successor_rows,
                read.successor_reads,
                read.records_written
            ),
            ((DEPTH + 1 + STEPS) + (STEPS + 2), 1 + (STEPS + 1), 1),
            "{read:?}"
        );
        assert!(within_bound(&read, DEPTH + 1 + STEPS), "{read:?}");

        alice.rotate(&server, space);
        assert_eq!(bob.acquire(&server, space).unwrap(), SpaceKeyState::Held);
        assert_eq!(
            counts(&bob),
            ChainReadCounts {
                resumed: 1,
                replayed: 0,
                successor_rows: 2,
                successor_reads: 3,
                records_written: 1,
            }
        );
        assert_eq!(bob.held_depths(space).last(), Some(&(DEPTH + 2)));
    });
}
