//! The work a returning device does when the app opens (`E2EE_PROTOCOL.md`
//! §3.4, §3.8): the deliveries already in its store are not changes, so an
//! open with nothing new acquires nothing and runs no pass ahead of the
//! app's reads, whatever the number of spaces it holds; a space a read waits
//! for is served first; and once per session a background pass, one space
//! per turn and never ahead of a read, acquires what a stored delivery
//! brings and delivers to every member who lacks a key.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::rc::Rc;

use common::*;
use jazz::db::{Db, Upstream, block_on};
use jazz::e2ee::{EncryptionSettings, SpaceAddress};
use jazz::ids::AuthorSubject;
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz_e2ee_client::host::bridge::{JsStore, StoreWake};
use jazz_e2ee_client::host::runtime::{Built, Encryption};
use jazz_e2ee_client::{AccountStatus, E2eeClient, MemoryStore};

const MEMBERS: &str = "__e2ee_members";
const DELIVERIES: &str = "__e2ee_space_deliveries";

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

/// A device that the app opens again and again: its private store and its
/// database file outlive each session.
struct Returning {
    who: AuthorSubject,
    node: u8,
    store: MemoryStore,
    path: PathBuf,
}

/// One app session of a returning device, with its encryption runtime.
struct Opened {
    client: Rc<E2eeClient>,
    db: Rc<Db>,
    _link: Upstream,
    runtime: Rc<Encryption>,
    /// The bridge store the runtime announces its deadlines through.
    bridge: Rc<JsStore>,
}

impl Returning {
    fn new(dir: &Path, who: AuthorSubject, node: u8) -> Self {
        Self {
            who,
            node,
            store: MemoryStore::new(),
            path: dir.join(format!("device-{node}.db")),
        }
    }

    fn id(&self) -> String {
        account_id(self.who)
    }

    /// Opens the app: the runtime starts and runs until it is idle.
    fn open(&self, server: &Db) -> Opened {
        let session = self.open_quiet(server);
        session.settle(server);
        session
    }

    /// Opens the app without running its runtime yet.
    fn open_quiet(&self, server: &Db) -> Opened {
        let settings = EncryptionSettings::default();
        let client = Rc::new(open_account(
            Rc::new(self.store.clone()),
            self.who,
            settings.clone(),
            None,
        ));
        let (db, link) = session(
            &client,
            server,
            self.who,
            &settings,
            self.node,
            Some(&self.path),
        );
        let status = drive(server, &[&db], client.ensure_account(&db));
        assert_eq!(status.unwrap(), AccountStatus::Active);
        let db = Rc::new(db);
        let bridge = Rc::new(JsStore::default());
        let runtime = Encryption::new(
            Built {
                spaces: serde_json::json!({}),
                client: client.clone(),
                reports: Rc::default(),
            },
            bridge.clone(),
            db.clone(),
        );
        Opened {
            client,
            db,
            _link: link,
            runtime,
            bridge,
        }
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

    /// The acquisitions and passes run since the last call.
    fn work(&self) -> Vec<(&'static str, SpaceAddress)> {
        self.client.take_work_for_test()
    }

    /// The app closes.
    fn close(self) {
        self.runtime.stop();
        drop(self);
    }

    fn address(&self, space: uuid::Uuid) -> SpaceAddress {
        let scope = block_on(self.db.table_identity("projects"))
            .unwrap()
            .unwrap()
            .0;
        SpaceAddress {
            scope_id: scope.to_string(),
            identifier: space.to_string(),
        }
    }

    /// A project with `members`' member rows and one note: the space
    /// exists and this account holds its key.
    fn space_of(&self, server: &Db, members: &[String]) -> uuid::Uuid {
        let space = project(&self.db, "plans");
        pump(server, &self.db);
        for member in members {
            self.add_member(server, space, member);
        }
        self.write_note(server, space);
        space
    }

    fn add_member(&self, server: &Db, space: uuid::Uuid, account: &str) {
        let address = self.address(space);
        let cells = BTreeMap::from([
            (
                "scopeId".to_owned(),
                Value::Uuid(address.scope_id.parse().unwrap()),
            ),
            ("identifier".to_owned(), Value::Uuid(space)),
            (
                "accountId".to_owned(),
                Value::Uuid(uuid::Uuid::parse_str(account).unwrap()),
            ),
        ]);
        block_on(self.db.insert(MEMBERS, cells, Default::default())).unwrap();
        pump(server, &self.db);
    }

    fn write_note(&self, server: &Db, space: uuid::Uuid) {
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

    /// The notes of `space` this device can open, read through the host
    /// read path.
    fn notes(&self, server: &Db, space: uuid::Uuid) -> usize {
        let query = Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(space))));
        let prepared = self.db.prepare_query(&query).unwrap();
        let live = block_on(self.db.subscribe(&prepared, Default::default())).unwrap();
        pump(server, &self.db);
        let rows = drive(
            server,
            &[&self.db],
            host_read(&self.client, &self.db, async || {
                self.db.all(&prepared, local()).await
            }),
        )
        .unwrap();
        drop(live);
        rows.iter()
            .filter(|row| row.cell("body") == Some(text(SECRET)))
            .count()
    }
}

/// The deliveries the authority holds to `account` in `space`.
fn deliveries_to(server: &Db, space: uuid::Uuid, account: &str) -> usize {
    all(
        server,
        Query::from(DELIVERIES)
            .filter(eq(col("identifier"), lit(Value::Uuid(space))))
            .filter(eq(
                col("recipientAccountId"),
                lit(Value::Uuid(account.parse().unwrap())),
            )),
    )
    .unwrap()
    .len()
}

fn kinds(work: &[(&'static str, SpaceAddress)]) -> BTreeMap<&'static str, usize> {
    let mut counts = BTreeMap::new();
    for (kind, _) in work {
        *counts.entry(*kind).or_default() += 1;
    }
    counts
}

/// Alice's spaces, each with Bob as a member, delivered to him; Bob's
/// device opened once and acquired them all.
fn bob_holding(server: &Db, dir: &Path, spaces: usize) -> (Returning, Returning, Vec<uuid::Uuid>) {
    let alice = Returning::new(dir, account(0xa1), 1);
    let bob = Returning::new(dir, account(0xb0), 2);
    bob.open(server).close();
    let session = alice.open(server);
    let created: Vec<_> = (0..spaces)
        .map(|_| session.space_of(server, &[alice.id(), bob.id()]))
        .collect();
    session.settle(server);
    for space in &created {
        assert_eq!(deliveries_to(server, *space, &bob.id()), 1);
    }
    session.close();
    let first = bob.open(server);
    let work = first.work();
    assert_eq!(kinds(&work)["acquire"], spaces, "{work:?}");
    first.close();
    (alice, bob, created)
}

/// The work of a session, split into the rest, which the app's reads may
/// wait for, and the spaces the background pass stepped over (each step's
/// own acquisition and pass belong to it).
fn split(
    work: Vec<(&'static str, SpaceAddress)>,
) -> (Vec<(&'static str, SpaceAddress)>, Vec<SpaceAddress>) {
    let mut blocking = Vec::new();
    let mut background = Vec::new();
    let mut step: Option<SpaceAddress> = None;
    for (kind, space) in work {
        if kind == "background" {
            background.push(space.clone());
            step = Some(space);
        } else if step.as_ref() != Some(&space) {
            step = None;
            blocking.push((kind, space));
        }
    }
    (blocking, background)
}

/// Contract: a returning device whose store already holds the deliveries
/// of every space it holds, reopened with nothing new, acquires nothing and
/// runs no pass outside its background pass: the work the app's reads can
/// wait for does not grow with the spaces it holds. The background pass
/// steps once over each held space and acquires nothing.
///
/// ```text
/// alice ──30 spaces, bob a member, delivered──► server
/// bob   ──first open: 30 acquisitions──► reopen ×5: no blocking work,
///                                        30 background steps, no acquisition
/// ```
#[test]
fn reopening_with_nothing_new_does_no_blocking_work_per_held_space() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, bob, spaces) = bob_holding(&server, dir.path(), 30);
        for reopen in 0..5 {
            let session = bob.open(&server);
            let work = session.work();
            assert_eq!(kinds(&work).get("acquire"), None, "reopen {reopen}");
            let (blocking, background) = split(work);
            assert!(blocking.is_empty(), "reopen {reopen}: {blocking:?}");
            assert_eq!(background.len(), 30, "reopen {reopen}");
            session.close();
        }
        let session = bob.open(&server);
        assert_eq!(session.notes(&server, spaces[29]), 1);
        session.close();
    });
}

/// Contract: a space a read waits for is served before every other space
/// whose deliveries arrived at the same time, even one that sorts first.
///
/// ```text
/// bob   ──reads Z (no key yet: key-pending)
/// alice ──delivers S1…S6 and Z at once──► bob
/// bob   ──sync: acquires Z first, then S1…S6
/// ```
#[test]
fn a_space_a_read_waits_for_is_served_first() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let alice = Returning::new(dir.path(), account(0xa1), 1);
        let bob = Returning::new(dir.path(), account(0xb0), 2);
        bob.open(&server).close();
        // Alice's runtime does not run: nothing is delivered until she
        // delivers explicitly.
        let holder = alice.open_quiet(&server);
        let spaces: Vec<_> = (0..7)
            .map(|_| holder.space_of(&server, &[alice.id(), bob.id()]))
            .collect();
        let waited = *spaces.last().unwrap();

        let reader = bob.open_quiet(&server);
        let mut watch = drive(
            &server,
            &[&reader.db],
            reader.client.watch_spaces(&reader.db),
        )
        .unwrap();
        let sync = |watch: &mut jazz_e2ee_client::SpaceWatch| {
            pump(&server, &reader.db);
            drive(
                &server,
                &[&reader.db],
                reader.client.sync_spaces(&reader.db, watch),
            )
            .unwrap()
        };
        sync(&mut watch);
        assert_eq!(reader.notes(&server, waited), 0, "no key yet");
        sync(&mut watch);
        reader.work();

        drive(
            &server,
            &[&holder.db],
            holder.client.deliver_keys(&holder.db),
        )
        .unwrap();
        pump(&server, &holder.db);
        sync(&mut watch);
        let acquired: Vec<_> = reader
            .work()
            .into_iter()
            .filter(|(kind, _)| *kind == "acquire")
            .map(|(_, space)| space)
            .collect();
        assert_eq!(acquired.len(), 7, "{acquired:?}");
        assert_eq!(acquired[0], reader.address(waited), "{acquired:?}");
        assert_eq!(reader.notes(&server, waited), 1);
        reader.close();
        holder.close();
    });
}

impl Opened {
    /// Runs the runtime and the sync, turn by turn, until `done` says so
    /// of the work so far, which it returns.
    fn drive_until(
        &self,
        server: &Db,
        mut done: impl FnMut(&[(&'static str, SpaceAddress)]) -> bool,
    ) -> Vec<(&'static str, SpaceAddress)> {
        let mut work = Vec::new();
        for _ in 0..20_000 {
            self.runtime.drive();
            work.extend(self.work());
            if done(&work) {
                return work;
            }
            block_on(self.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        panic!("not done: {work:?} {}", self.runtime.state());
    }

    /// Starts pulling the rows of `table` into this device's store, as an
    /// app query does.
    fn follow(&self, server: &Db, query: Query) -> jazz::db::SubscriptionStream {
        let prepared = self.db.prepare_query(&query).unwrap();
        let stream = block_on(self.db.subscribe(&prepared, Default::default())).unwrap();
        pump(server, &self.db);
        stream
    }
}

/// The member row of `account` in `space`, on the authority.
fn member_row(server: &Db, space: uuid::Uuid, account: &str) -> jazz::ids::RowUuid {
    all(server, Query::from(MEMBERS))
        .unwrap()
        .into_iter()
        .find(|row| {
            row.cell("identifier") == Some(Value::Uuid(space))
                && row.cell("accountId") == Some(Value::Uuid(account.parse().unwrap()))
        })
        .unwrap()
        .row_uuid()
}

/// Contract: the background pass never runs ahead of a read: a read that
/// leaves rows out while the pass runs gets its space acquired at the next
/// turn, before the pass steps over more than one more space.
///
/// ```text
/// bob ──open: background step S1──► app reads Z (no key) ──► acquire Z
///     ──► background steps S2…S30
/// ```
#[test]
fn a_read_is_not_delayed_by_the_background_pass() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, _spaces) = bob_holding(&server, dir.path(), 30);
        // A space bob never opened, with no delivery to him yet.
        let holder = alice.open_quiet(&server);
        let unread = holder.space_of(&server, &[alice.id(), bob.id()]);
        holder.close();

        let session = bob.open_quiet(&server);
        let target = session.address(unread);
        session.drive_until(&server, |work| {
            work.iter().any(|(kind, _)| *kind == "background")
        });
        let _read = session.follow(
            &server,
            Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(unread)))),
        );
        let work = session.drive_until(&server, |work| {
            work.iter()
                .any(|(kind, space)| *kind == "acquire" && *space == target)
        });
        let steps = work
            .iter()
            .filter(|(kind, _)| *kind == "background")
            .count();
        assert!(steps <= 1, "{steps} background steps ran ahead of the read");
        session.settle(&server);
        session.close();
    });
}

/// Contract: a member another member's device added, before that device
/// died without delivering and never came back, gets the key from the next
/// session of any holder: Bob's background pass serves Carol.
///
/// ```text
/// alice ──adds carol to S2──► server, then dies (no runtime turn)
/// bob   ──next session: background pass──► carol served
/// ```
#[test]
fn a_member_whose_adder_died_is_served_by_another_holders_next_session() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();

        let adder = alice.open_quiet(&server);
        adder.add_member(&server, spaces[1], &carol.id());
        adder.close();
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 0);

        bob.open(&server).close();
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 1);
        let session = carol.open(&server);
        assert_eq!(session.notes(&server, spaces[1]), 1);
        session.close();
    });
}

/// Contract: a member invited before signing up, whom the adder's pass had
/// to skip, gets the key at the adder's next session once signed up.
///
/// ```text
/// alice ──adds carol (no account yet): pass skips her
/// carol ──signs up
/// alice ──next session: background pass──► carol served
/// ```
#[test]
fn a_member_invited_before_signing_up_is_served_at_the_next_session() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let alice = Returning::new(dir.path(), account(0xa1), 1);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        let session = alice.open(&server);
        let space = session.space_of(&server, &[alice.id(), carol.id()]);
        session.settle(&server);
        session.close();
        assert_eq!(deliveries_to(&server, space, &carol.id()), 0);

        carol.open(&server).close();
        alice.open(&server).close();
        assert_eq!(deliveries_to(&server, space, &carol.id()), 1);
        let session = carol.open(&server);
        assert_eq!(session.notes(&server, space,), 1);
        session.close();
    });
}

/// Contract: a delivery that reached the device's store before its watch
/// started (it synced while the app was closed, or with another query) is
/// not a change of the watch, and the background pass acquires it: the
/// stored delivery is of a version the device does not hold.
///
/// ```text
/// alice ──rotates S1──► delivery to bob
/// bob   ──store syncs the delivery, then the runtime starts
///       ──background step S1: acquire──► holds the new version
/// ```
#[test]
fn a_delivery_stored_before_the_watch_is_acquired_in_the_background() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let session = alice.open(&server);
        let rotated = session.address(spaces[0]);
        drive(
            &server,
            &[&session.db],
            session.client.rotate(&session.db, &rotated),
        )
        .unwrap();
        session.settle(&server);
        session.close();

        let session = bob.open_quiet(&server);
        let _deliveries = session.follow(
            &server,
            Query::from(DELIVERIES).filter(eq(
                col("recipientAccountId"),
                lit(Value::Uuid(bob.id().parse().unwrap())),
            )),
        );
        session.settle(&server);
        let work = session.work();
        let at = work
            .iter()
            .position(|entry| *entry == ("background", rotated.clone()))
            .unwrap();
        assert_eq!(
            work.get(at + 1),
            Some(&("acquire", rotated.clone())),
            "{work:?}"
        );
        let (blocking, _) = split(work);
        assert!(blocking.is_empty(), "{blocking:?}");
        session.close();
    });
}

/// Contract: a pass cut short (the app died during an explicit
/// `deliver_keys`, before Carol's delivery was written) is redone by the
/// next session's background pass.
///
/// ```text
/// alice ──adds carol, deliver_keys starts S2's pass ──✗ (the app dies)
/// alice ──next session: background pass──► carol served
/// ```
#[test]
fn a_pass_cut_short_is_redone_by_the_next_session() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, _bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();

        let session = alice.open_quiet(&server);
        let target = session.address(spaces[1]);
        session.add_member(&server, spaces[1], &carol.id());
        {
            let mut pass = std::pin::pin!(session.client.deliver_keys(&session.db));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            let mut cut = false;
            for _ in 0..2_000 {
                assert!(
                    pass.as_mut().poll(&mut cx).is_pending(),
                    "the pass finished"
                );
                if session
                    .work()
                    .iter()
                    .any(|entry| *entry == ("pass", target.clone()))
                {
                    cut = true;
                    break;
                }
                block_on(session.db.tick()).unwrap();
                block_on(server.tick()).unwrap();
            }
            assert!(cut);
        }
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 0);
        session.close();

        alice.open(&server).close();
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 1);
    });
}

/// Contract: what makes a member lack a key still delivers it across
/// reopens: alice's rotation reaches Bob, a rotation after carol's removal
/// reaches Bob and not carol, and carol's new device reads with its
/// account's keys.
///
/// ```text
/// alice ──rotate S1──► bob reopens: acquires S1's new version, reads
/// alice ──remove carol from S2, write (rotates)──► bob reads; carol does not
/// carol ──new device, approved──► reads S3
/// ```
#[test]
fn rotations_and_new_devices_still_deliver_across_reopens() {
    within(|| {
        let settings = EncryptionSettings::default();
        let server = secure_authority_with(&settings, None);
        let dir = tempfile::tempdir().unwrap();
        let alice = Returning::new(dir.path(), account(0xa1), 1);
        let bob = Returning::new(dir.path(), account(0xb0), 2);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        bob.open(&server).close();
        carol.open(&server).close();
        let holder = alice.open(&server);
        let everyone = [alice.id(), bob.id(), carol.id()];
        let spaces: Vec<_> = (0..3)
            .map(|_| holder.space_of(&server, &everyone))
            .collect();
        holder.settle(&server);
        holder.close();
        for member in [&bob, &carol] {
            let session = member.open(&server);
            for space in &spaces {
                assert_eq!(session.notes(&server, *space), 1);
            }
            session.close();
        }

        // A rotation while Bob's device is closed.
        let holder = alice.open(&server);
        let rotated = holder.address(spaces[0]);
        drive(
            &server,
            &[&holder.db],
            holder.client.rotate(&holder.db, &rotated),
        )
        .unwrap();
        holder.write_note(&server, spaces[0]);
        holder.settle(&server);
        // Carol's removal; alice's next write rotates first.
        let row = member_row(&server, spaces[1], &carol.id());
        block_on(holder.db.delete(MEMBERS, row, Default::default())).unwrap();
        pump(&server, &holder.db);
        holder.settle(&server);
        holder.write_note(&server, spaces[1]);
        holder.settle(&server);
        holder.close();

        let session = bob.open(&server);
        let acquired: BTreeSet<_> = session
            .work()
            .into_iter()
            .filter(|(kind, _)| *kind == "acquire")
            .map(|(_, space)| space)
            .collect();
        assert_eq!(
            acquired,
            BTreeSet::from([session.address(spaces[0]), session.address(spaces[1])])
        );
        assert_eq!(session.notes(&server, spaces[0]), 2);
        assert_eq!(session.notes(&server, spaces[1]), 2);
        session.close();
        let session = carol.open(&server);
        assert_eq!(session.notes(&server, spaces[0]), 2);
        assert_eq!(
            session.notes(&server, spaces[1]),
            1,
            "removed before the rotation"
        );
        session.close();

        // Carol's new device, approved by her first.
        let first = carol.open_quiet(&server);
        let client = open_account(
            Rc::new(MemoryStore::new()),
            carol.who,
            settings.clone(),
            None,
        );
        let (db, _link) = common::session(&client, &server, carol.who, &settings, 4, None);
        let both = [&*first.db, &db];
        drive(&server, &both, client.ensure_account(&db)).unwrap();
        let pending = drive(
            &server,
            &both,
            first
                .client
                .challenge_device(&first.db, &client.device().unwrap().id),
        )
        .unwrap();
        let shown = drive(&server, &both, client.answer_challenge(&db)).unwrap();
        drive(
            &server,
            &both,
            first.client.approve_device(&first.db, &pending, &shown),
        )
        .unwrap();
        assert_eq!(
            drive(&server, &both, client.ensure_account(&db)).unwrap(),
            AccountStatus::Active
        );
        first.close();
        let query = Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(spaces[2]))));
        let prepared = db.prepare_query(&query).unwrap();
        let _live = block_on(db.subscribe(&prepared, Default::default())).unwrap();
        pump(&server, &db);
        let rows = drive(
            &server,
            &[&db],
            host_read(&client, &db, async || db.all(&prepared, local()).await),
        )
        .unwrap();
        assert_eq!(
            rows.iter()
                .filter(|row| row.cell("body") == Some(text(SECRET)))
                .count(),
            1
        );
    });
}

/// Contract: the first connection after an open is not a reconnect, so it
/// runs no reconnect pass over every held space, whether the host reports
/// the link offline first (a browser opens before it connects) or connected
/// at once; a connection that comes back after the session was online runs
/// the reconnect pass, even when the notices arrive together.
///
/// ```text
/// bob ──open, offline──► online: background pass only
/// bob ──open; online, offline, online before its first turn──► reconnect
///       pass S1…S3
/// ```
#[test]
fn the_first_connection_after_an_open_is_not_a_reconnect() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let reconnect_passes = |session: &Opened| {
            let (blocking, _) = split(session.work());
            blocking
                .into_iter()
                .filter(|(kind, _)| *kind == "pass")
                .map(|(_, space)| space)
                .collect::<BTreeSet<_>>()
        };

        let session = bob.open_quiet(&server);
        session.runtime.set_online(false);
        session.settle(&server);
        session.runtime.set_online(true);
        session.settle(&server);
        assert_eq!(reconnect_passes(&session), BTreeSet::new());
        session.close();

        // The first connection, a loss and a reconnect, told before the
        // runtime takes its first turn.
        let session = bob.open_quiet(&server);
        session.runtime.set_online(true);
        session.runtime.set_online(false);
        session.runtime.set_online(true);
        session.settle(&server);
        let held: BTreeSet<_> = spaces.iter().map(|space| session.address(*space)).collect();
        assert_eq!(reconnect_passes(&session), held);
        session.close();
    });
}

/// Contract: a read whose space's key cannot be obtained, waiting out its
/// back-off, does not hold back the background pass: in the same session
/// another space's pass still serves the member who lacks its key.
///
/// ```text
/// bob ──reads X: every acquisition fails──► X in back-off, its read kept
///     ──background pass──► carol served in S2
/// ```
#[test]
fn a_read_in_back_off_does_not_hold_back_the_background_pass() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();
        let adder = alice.open_quiet(&server);
        let stuck = adder.space_of(&server, &[alice.id(), bob.id()]);
        adder.add_member(&server, spaces[1], &carol.id());
        adder.close();

        let session = bob.open_quiet(&server);
        session.client.fail_acquisitions_for_test(u32::MAX);
        let _read = session.follow(
            &server,
            Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(stuck)))),
        );
        // The read's failure is the runtime's last error: run it turn by
        // turn instead of until it is idle and without error.
        let work = session.drive_until(&server, |_| {
            deliveries_to(&server, spaces[1], &carol.id()) == 1
        });
        let stuck = session.address(stuck);
        assert!(
            work.iter()
                .any(|entry| *entry == ("acquire", stuck.clone())),
            "the read's acquisition was tried"
        );
        session.close();
    });
}

/// Alice rotates S1 while Bob's app is closed; Bob's store syncs the
/// delivery before his runtime starts, so only his background pass acquires
/// it. Bob's quiet session, with the delivery stored.
fn bob_with_a_stored_delivery(
    server: &Db,
    dir: &Path,
) -> (
    Returning,
    Returning,
    Vec<uuid::Uuid>,
    Opened,
    jazz::db::SubscriptionStream,
) {
    let (alice, bob, spaces) = bob_holding(server, dir, 3);
    let session = alice.open(server);
    let rotated = session.address(spaces[0]);
    drive(
        server,
        &[&session.db],
        session.client.rotate(&session.db, &rotated),
    )
    .unwrap();
    session.write_note(server, spaces[0]);
    session.settle(server);
    session.close();
    let session = bob.open_quiet(server);
    let deliveries = session.follow(
        server,
        Query::from(DELIVERIES).filter(eq(
            col("recipientAccountId"),
            lit(Value::Uuid(bob.id().parse().unwrap())),
        )),
    );
    (alice, bob, spaces, session, deliveries)
}

/// Contract: a background step that failed is retried in the same session
/// after its wait, with no read asking: one failed acquisition of a stored
/// delivery, and the key is still acquired.
///
/// ```text
/// bob ──background step S1: acquire ✗──► wait ──► acquire ✓
/// ```
#[test]
fn a_failed_background_step_is_retried_in_the_session() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, _bob, spaces, session, _deliveries) =
            bob_with_a_stored_delivery(&server, dir.path());
        let rotated = session.address(spaces[0]);
        session.client.fail_acquisitions_for_test(1);
        let acquisitions = |work: &[(&'static str, SpaceAddress)]| {
            work.iter()
                .filter(|entry| **entry == ("acquire", rotated.clone()))
                .count()
        };
        let mut work = session.drive_until(&server, |work| acquisitions(work) == 1);
        // The step waits for its retry time: the runtime is idle meanwhile.
        for _ in 0..200 {
            session.runtime.drive();
            work.extend(session.work());
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        assert_eq!(acquisitions(&work), 1);
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        let address = jazz_e2ee::protocol::records::space::SpaceAddress::new(
            &rotated.scope_id,
            &rotated.identifier,
        )
        .unwrap();
        let versions = || {
            session.client.with_held(|held| {
                held.roots_of(&address)
                    .iter()
                    .map(|root| root.held().count())
                    .sum::<usize>()
            })
        };
        assert_eq!(versions(), 1);
        let more = session.drive_until(&server, |_| versions() == 2);
        assert_eq!(
            acquisitions(&more),
            1,
            "acquired by the retry, with no read"
        );
        session.close();
    });
}

/// Contract: a session that starts with the link down, whose host's first
/// notice is that it is online, still serves the member who lacks a key in
/// that session: the background steps that failed while the server was out
/// of reach run again at that notice.
///
/// ```text
/// alice ──adds carol to S2, dies
/// bob   ──starts, link down: background steps fail
///       ──link up, first notice "online"──► carol served
/// ```
#[test]
fn a_session_that_starts_unconnected_serves_at_its_first_online_notice() {
    within(|| {
        let settings = EncryptionSettings::default();
        let server = secure_authority_with(&settings, None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();
        let adder = alice.open_quiet(&server);
        adder.add_member(&server, spaces[1], &carol.id());
        adder.close();

        let session = bob.open_quiet(&server);
        assert!(session.db.detach_connection(&session._link));
        let target = session.address(spaces[1]);
        session.drive_until(&server, |work| {
            work.iter()
                .any(|entry| *entry == ("background", target.clone()))
        });
        for _ in 0..200 {
            session.runtime.drive();
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 0);

        let (_link, _) = link_as(&session.db, &server, bob.who);
        session.runtime.set_online(true);
        session.drive_until(&server, |_| {
            deliveries_to(&server, spaces[1], &carol.id()) == 1
        });
        session.close();
    });
}

/// Contract: a background step is never awaited ahead of a read: while a
/// step waits forever on the server, a read of another space whose delivery
/// is stored is settled at once.
///
/// ```text
/// bob ──background step (never answers)
///     ──app reads S1 (its new key only stored as a delivery)──► acquired
/// ```
#[test]
fn a_slow_background_step_does_not_delay_a_read() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, _bob, spaces, session, _deliveries) =
            bob_with_a_stored_delivery(&server, dir.path());
        let rotated = session.address(spaces[0]);
        session.client.hold_background_steps_for_test(true);
        session.drive_until(&server, |work| {
            work.iter().any(|(kind, _)| *kind == "background")
        });
        let _read = session.follow(
            &server,
            Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(spaces[0])))),
        );
        session.drive_until(&server, |work| {
            work.iter()
                .any(|entry| *entry == ("acquire", rotated.clone()))
        });
        session.close();
    });
}

/// Alice adds Carol to `space` and her app dies before it delivers.
fn carol_added_by_a_dead_adder(
    server: &Db,
    dir: &Path,
    alice: &Returning,
    space: uuid::Uuid,
) -> Returning {
    let carol = Returning::new(dir, account(0xc0), 3);
    carol.open(server).close();
    let adder = alice.open_quiet(server);
    adder.add_member(server, space, &carol.id());
    adder.close();
    assert_eq!(deliveries_to(server, space, &carol.id()), 0);
    carol
}

/// Alice adds three members to `space` and her app dies before it delivers.
fn three_added_by_a_dead_adder(
    server: &Db,
    dir: &Path,
    alice: &Returning,
    space: uuid::Uuid,
) -> Vec<Returning> {
    let added: Vec<_> = [(0xc0, 3), (0xd0, 4), (0xe0, 5)]
        .into_iter()
        .map(|(seed, node)| {
            let member = Returning::new(dir, account(seed), node);
            member.open(server).close();
            member
        })
        .collect();
    let adder = alice.open_quiet(server);
    for member in &added {
        adder.add_member(server, space, &member.id());
    }
    adder.close();
    added
}

/// Contract: a background step whose pass stops at its most batches with
/// members still owed the key stays queued, due again at once while each
/// pass finds fewer members lacking, until every one is served, with no
/// other trigger (protocol §3.4). Here each pass writes one delivery.
///
/// ```text
/// alice adds carol, dave and erin and dies
/// bob ──open: background step (1 delivery)──► still queued ──► step ──► step ──► all served
/// ```
#[test]
fn a_capped_background_step_stays_queued_until_every_member_is_served() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 1);
        let added = three_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[0]);
        let session = bob.open_quiet(&server);
        session.client.limit_passes_for_test(1, 1);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.drive_until(&server, |_| {
            added
                .iter()
                .all(|member| deliveries_to(&server, spaces[0], &member.id()) == 1)
        });
        session.close();
    });
}

/// Contract: a background step whose pass stops at its most batches and
/// finds as many members lacking as the one before (a server that keeps
/// hiding the deliveries) counts as a failure: it waits its back-off
/// instead of running again back to back (protocol §3.4).
///
/// ```text
/// bob ──step: 3 lacking (1 written, hidden)──► at once ──step: 3 lacking──► wait 2 s ──► step
/// ```
#[test]
fn a_capped_background_step_without_progress_backs_off() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 1);
        three_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[0]);
        let session = bob.open_quiet(&server);
        let address = session.address(spaces[0]);
        session.client.limit_passes_for_test(1, 1);
        session.client.hide_pass_writes_for_test(true);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        let steps = |work: &[(&'static str, SpaceAddress)]| {
            work.iter()
                .filter(|entry| **entry == ("background", address.clone()))
                .count()
        };
        let work = session.turn(&server, 300);
        assert_eq!(steps(&work), 2, "{work:?}");
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        let work = session.turn(&server, 300);
        assert_eq!(steps(&work), 1, "{work:?}");
        session.close();
    });
}

/// Contract: a reconnect pass that stops at its most batches with members
/// left is continued by the background pass until every member is served,
/// with no other trigger: a host that ticks only when the runtime asks (a
/// wake, or a deadline of now) serves all three members added (protocol
/// §3.4).
///
/// ```text
/// bob offline ──► alice adds carol, dave and erin and dies
/// bob reconnects ──reconnect pass (1 delivery)──► step ──► step ──► all served
/// ```
#[test]
fn a_capped_reconnect_pass_is_continued_until_every_member_is_served() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 1);
        let session = bob.open(&server);
        session.runtime.set_online(true);
        session.settle(&server);
        session.runtime.set_online(false);
        session.settle(&server);
        let added = three_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[0]);
        session.client.limit_passes_for_test(1, 1);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.work();
        let wakes = Rc::new(std::cell::Cell::new(0_usize));
        session.bridge.set_wake(Box::new({
            let wakes = wakes.clone();
            move || wakes.set(wakes.get() + 1)
        }));
        let due = Rc::new(std::cell::Cell::new(None));
        session.bridge.set_store_wake(Some(Box::new({
            let due = due.clone();
            move |wake| {
                if let StoreWake::Deadline(delay) = wake {
                    due.set(delay);
                }
            }
        })));
        session.runtime.set_online(true);
        session.runtime.drive();
        // A host that ticks only when asked.
        let served = || {
            added
                .iter()
                .map(|member| deliveries_to(&server, spaces[0], &member.id()))
                .collect::<Vec<_>>()
        };
        let mut ticks = 0;
        while served() != [1, 1, 1] {
            let asked = wakes.replace(0) > 0 || due.get() == Some(std::time::Duration::ZERO);
            assert!(
                asked,
                "the host was not asked to tick after {ticks} ticks: {:?}",
                served()
            );
            ticks += 1;
            assert!(ticks < 5_000, "not served: {:?}", served());
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
            block_on(session.db.tick()).unwrap();
            session.runtime.drive();
        }
        let (blocking, _) = split(session.work());
        assert!(
            blocking.iter().any(|(kind, _)| *kind == "pass"),
            "a reconnect pass ran: {blocking:?}"
        );
        session.close();
    });
}

/// Contract: the background pass counts as started only once its spaces
/// are listed: a listing that failed is tried again after its wait, in the
/// same session.
///
/// ```text
/// bob ──start: listing ✗──► wait ──► listing ✓ ──► carol served
/// ```
#[test]
fn a_failed_listing_of_the_background_pass_is_retried() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[1]);
        let session = bob.open_quiet(&server);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.fail_background_lists_for_test(1);
        for _ in 0..300 {
            session.runtime.drive();
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 0);
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        session.drive_until(&server, |_| {
            deliveries_to(&server, spaces[1], &carol.id()) == 1
        });
        session.close();
    });
}

/// Contract: the first connection runs the background steps that failed
/// for want of it: a host that reports the link down as the app opens and
/// up once connected still serves Carol in that session.
///
/// ```text
/// bob ──"offline", start: steps fail offline──► "online": steps run ──► carol served
/// ```
#[test]
fn the_first_connection_runs_the_steps_that_waited_for_it() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[1]);
        let session = bob.open_quiet(&server);
        session.runtime.set_online(false);
        session.settle(&server);
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 0);
        session.runtime.set_online(true);
        session.settle(&server);
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 1);
        let (blocking, _) = split(session.work());
        assert!(
            blocking.iter().all(|(kind, _)| *kind != "pass"),
            "no reconnect pass: {blocking:?}"
        );
        session.close();
    });
}

/// Contract: no background step runs while a read is due: a read whose
/// first settle failed is due again at the next turn, and no step starts
/// in between.
///
/// ```text
/// bob ──reads S1: acquire ✗ (due again)──► next turn: acquire ✓ ──► steps
/// ```
#[test]
fn no_background_step_runs_while_a_read_is_due() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, _bob, spaces, session, _deliveries) =
            bob_with_a_stored_delivery(&server, dir.path());
        let rotated = session.address(spaces[0]);
        session.client.fail_acquisitions_for_test(1);
        let _read = session.follow(
            &server,
            Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(spaces[0])))),
        );
        let acquire = ("acquire", rotated.clone());
        let work = session.drive_until(&server, |work| {
            work.iter().filter(|entry| **entry == acquire).count() == 2
        });
        let first = work.iter().position(|entry| *entry == acquire).unwrap();
        let second = work.iter().rposition(|entry| *entry == acquire).unwrap();
        assert!(
            work[first..second]
                .iter()
                .all(|(kind, _)| *kind != "background"),
            "{work:?}"
        );
        session.close();
    });
}

/// Contract: the background pass yields to the app's reads that wait for
/// the server: no step starts while one is in flight, and the pass goes on
/// once it ends. (Such a read takes the rows it left out off the runtime's
/// queue to fetch their keys itself, so the queue alone does not show it.)
///
/// ```text
/// bob ──waiting read in flight: no step──► read ends ──► background step
/// ```
#[test]
fn no_background_step_runs_while_a_waiting_read_is_in_flight() {
    use futures::FutureExt;
    use std::cell::Cell;
    use std::task::Poll;
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, _bob, _spaces, session, _deliveries) =
            bob_with_a_stored_delivery(&server, dir.path());
        let reader = session.runtime.waiting_reader();
        // A read whose run waits for the server until the test lets it end.
        let answered = Rc::new(Cell::new(false));
        let run = {
            let answered = answered.clone();
            move |_again: bool| {
                let answered = answered.clone();
                std::future::poll_fn(move |_| {
                    if answered.get() {
                        Poll::Ready(Ok((
                            jazz::db::SerializedReadResult::Rows(Vec::new()),
                            Vec::new(),
                        )))
                    } else {
                        Poll::Pending
                    }
                })
                .boxed_local()
            }
        };
        let mut read = reader.read(None, &run);
        // Held back, the loop asks for no turns of its own meanwhile.
        let asked = Rc::new(Cell::new(0));
        let count = Rc::clone(&asked);
        session
            .bridge
            .set_wake(Box::new(move || count.set(count.get() + 1)));
        let mut work = Vec::new();
        for _ in 0..200 {
            assert!((&mut read).now_or_never().is_none());
            session.runtime.drive();
            work.extend(session.work());
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        assert!(
            work.iter().all(|(kind, _)| *kind != "background"),
            "a step ran while the read was in flight: {work:?}"
        );
        assert!(asked.get() < 20, "the loop asked for {} turns", asked.get());
        answered.set(true);
        read.now_or_never().unwrap().unwrap();
        session.drive_until(&server, |work| {
            work.iter().any(|(kind, _)| *kind == "background")
        });
        session.close();
    });
}

/// Contract: a background step whose acquisition failed still runs its
/// pass with the keys already held: Carol is served before any retry.
///
/// ```text
/// bob ──background step S1: acquire ✗, pass with the held key──► carol served
/// ```
#[test]
fn a_failed_acquisition_does_not_stop_the_steps_pass() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, _bob, spaces, session, _deliveries) =
            bob_with_a_stored_delivery(&server, dir.path());
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[0]);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.fail_acquisitions_for_test(1);
        session.drive_until(&server, |_| {
            deliveries_to(&server, spaces[0], &carol.id()) > 0
        });
        session.close();
    });
}

/// Contract: the background pass also covers a space the device holds no
/// key of yet when a delivery to its account is stored: it acquires it with
/// no read.
///
/// ```text
/// alice ──new space Z, delivered to bob──► bob's store syncs it
/// bob   ──background step Z: acquire
/// ```
#[test]
fn a_stored_delivery_of_an_unheld_space_is_acquired_in_the_background() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, _spaces) = bob_holding(&server, dir.path(), 3);
        let holder = alice.open_quiet(&server);
        let unheld = holder.space_of(&server, &[alice.id(), bob.id()]);
        drive(
            &server,
            &[&holder.db],
            holder.client.deliver_keys(&holder.db),
        )
        .unwrap();
        pump(&server, &holder.db);
        holder.close();
        assert_eq!(deliveries_to(&server, unheld, &bob.id()), 1);

        let session = bob.open_quiet(&server);
        let target = session.address(unheld);
        let _deliveries = session.follow(
            &server,
            Query::from(DELIVERIES).filter(eq(
                col("recipientAccountId"),
                lit(Value::Uuid(bob.id().parse().unwrap())),
            )),
        );
        let work = session.drive_until(&server, |work| {
            work.iter()
                .any(|entry| *entry == ("acquire", target.clone()))
        });
        let at = work
            .iter()
            .position(|entry| *entry == ("acquire", target.clone()))
            .unwrap();
        assert_eq!(work[at - 1], ("background", target.clone()), "{work:?}");
        session.close();
    });
}

/// Contract: the deadline the runtime gives its host is the earliest of all
/// its pending work: a read in back-off still wakes the host on time while
/// a background step waits on the server.
///
/// ```text
/// bob ──reads S1: acquire ✗, ✗ (back-off)──► background step (never answers)
///     ──deadline told to the host: the read's retry
/// ```
#[test]
fn a_background_step_does_not_hide_a_reads_retry_deadline() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, _bob, spaces, session, _deliveries) =
            bob_with_a_stored_delivery(&server, dir.path());
        let rotated = session.address(spaces[0]);
        let told = Rc::new(std::cell::RefCell::new(Vec::new()));
        session.bridge.set_store_wake(Some(Box::new({
            let told = told.clone();
            move |wake| {
                if let StoreWake::Deadline(delay) = wake {
                    told.borrow_mut().push(delay);
                }
            }
        })));
        session.client.hold_background_steps_for_test(true);
        session.client.fail_acquisitions_for_test(2);
        let _read = session.follow(
            &server,
            Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(spaces[0])))),
        );
        let acquire = ("acquire", rotated.clone());
        let mut failed = 0;
        session.drive_until(&server, |work| {
            failed = work.iter().filter(|entry| **entry == acquire).count();
            failed == 2 && work.iter().any(|(kind, _)| *kind == "background")
        });
        let last = told.borrow().last().copied().flatten();
        assert!(
            last.is_some_and(|delay| delay <= std::time::Duration::from_secs(1)),
            "the host was told {last:?}, not the read's retry"
        );
        session.close();
    });
}

/// Contract: a connection notice abandons the background step running on
/// the old connection and puts its space back, so the work restarts on the
/// new one: Carol is served after the reconnect.
///
/// ```text
/// bob ──background step stuck on the old connection
///     ──offline, online──► step put back; reconnect pass ──► carol served
/// ```
#[test]
fn a_reconnect_restarts_a_step_left_on_the_old_connection() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[1]);
        let session = bob.open_quiet(&server);
        session.runtime.set_online(true);
        session.client.hold_background_steps_for_test(true);
        session.drive_until(&server, |work| {
            work.iter().any(|(kind, _)| *kind == "background")
        });
        for _ in 0..200 {
            session.runtime.drive();
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 0);

        // The connection drops and comes back; the stuck request is lost.
        session.runtime.set_online(false);
        session.runtime.set_online(true);
        session.client.hold_background_steps_for_test(false);
        session.drive_until(&server, |_| {
            deliveries_to(&server, spaces[1], &carol.id()) == 1
        });
        session.close();
    });
}

/// Contract: a step stopped midway, at any of its waits, for a read that
/// became due is put back and completes later in the session.
///
/// ```text
/// bob ──step S2: pass begins ──► app reads S1 (due) ──► step S2 dropped
///     ──read settled ──► step S2 again ──► carol served
/// ```
#[test]
fn a_step_stopped_midway_for_a_read_is_put_back_and_completes() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, _bob, spaces, session, _deliveries) =
            bob_with_a_stored_delivery(&server, dir.path());
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[1]);
        // A space Bob is a member of with no delivery to him: its read
        // stays due until settled.
        let holder = alice.open_quiet(&server);
        let keyless = holder.space_of(&server, &[alice.id(), _bob.id()]);
        holder.close();
        let target = session.address(spaces[1]);
        let mut work = session.drive_until(&server, |work| {
            work.iter().any(|entry| *entry == ("pass", target.clone()))
        });
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 0);
        let _read = session.follow(
            &server,
            Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(keyless)))),
        );
        work.extend(session.drive_until(&server, |_| {
            deliveries_to(&server, spaces[1], &carol.id()) == 1
        }));
        let steps = work
            .iter()
            .filter(|entry| **entry == ("background", target.clone()))
            .count();
        assert_eq!(steps, 2, "stopped midway, then run again: {work:?}");
        session.close();
    });
}

/// Contract: a step that keeps failing is retried all session but told
/// `delivery-failed` once per space while its reason stays the same.
///
/// ```text
/// bob ──step S1 ✗ (told) ──► retry ✗ ──► retry ✗ (not told again)
/// ```
#[test]
fn a_step_that_keeps_failing_is_told_once() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, _bob, spaces, session, _deliveries) =
            bob_with_a_stored_delivery(&server, dir.path());
        let rotated = session.address(spaces[0]);
        let heard = observe_reports(&session.client);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.fail_acquisitions_for_test(u32::MAX);
        let attempts = |work: &[(&'static str, SpaceAddress)]| {
            work.iter()
                .filter(|entry| **entry == ("background", rotated.clone()))
                .count()
        };
        let mut seen = 0;
        for _ in 0..3 {
            let work = session.drive_until(&server, |work| attempts(work) == 1);
            seen += attempts(&work);
            // Let the step finish failing before its wait is stepped over.
            for _ in 0..200 {
                session.runtime.drive();
                block_on(session.db.tick()).unwrap();
                block_on(server.tick()).unwrap();
            }
            session
                .client
                .advance_settle_clock(std::time::Duration::from_secs(40));
        }
        assert_eq!(seen, 3);
        let told = heard
            .borrow()
            .iter()
            .filter(|report| {
                matches!(report, jazz_e2ee_client::Report::DeliveryFailed { space, .. }
                    if *space == rotated)
            })
            .count();
        assert_eq!(told, 1);
        session.close();
    });
}

/// Contract: a background step never holds the runtime: while one waits
/// forever on the server, a local call (`deviceId`) and a read are both
/// answered at once.
///
/// ```text
/// bob ──background step (never answers)
///     ──deviceId ──► answered;  reads S1 ──► acquired
/// ```
#[test]
fn a_slow_background_step_does_not_hold_back_calls_or_reads() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, _bob, spaces, session, _deliveries) =
            bob_with_a_stored_delivery(&server, dir.path());
        let rotated = session.address(spaces[0]);
        session.client.hold_background_steps_for_test(true);
        session.drive_until(&server, |work| {
            work.iter().any(|(kind, _)| *kind == "background")
        });
        let mut call = session
            .runtime
            .call("deviceId".to_owned(), serde_json::json!({}));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut answer = None;
        for _ in 0..200 {
            if let std::task::Poll::Ready(result) = call.as_mut().poll(&mut cx) {
                answer = Some(result);
                break;
            }
            session.runtime.drive();
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        let device = session.client.device().unwrap().id.clone();
        assert_eq!(answer, Some(Ok(serde_json::json!(device))));
        let _read = session.follow(
            &server,
            Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(spaces[0])))),
        );
        session.drive_until(&server, |work| {
            work.iter()
                .any(|entry| *entry == ("acquire", rotated.clone()))
        });
        session.close();
    });
}

impl Opened {
    /// Runs the runtime and the sync for `turns` turns.
    fn turn(&self, server: &Db, turns: usize) -> Vec<(&'static str, SpaceAddress)> {
        let mut work = Vec::new();
        for _ in 0..turns {
            self.runtime.drive();
            work.extend(self.work());
            block_on(self.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        work
    }

    /// Calls `deviceId` and waits for its answer, driving the runtime.
    fn device_id(&self, server: &Db) -> Vec<(&'static str, SpaceAddress)> {
        let mut work = Vec::new();
        let mut call = self
            .runtime
            .call("deviceId".to_owned(), serde_json::json!({}));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..200 {
            if let std::task::Poll::Ready(answer) = call.as_mut().poll(&mut cx) {
                answer.unwrap();
                return work;
            }
            work.extend(self.turn(server, 1));
        }
        panic!("deviceId was not answered");
    }
}

/// Contract: background work never pre-empts background work: a retry that
/// comes due while another space's step is stalled waits for that step's
/// bound, and the runtime keeps a deadline for both; the retry then runs,
/// and the stalled space completes once its server answers.
///
/// ```text
/// bob ──step S1 ✗ (retry in 2 s) ──► step S2 stalls
///     ──3 s: S1 waits ──► 16 s: S2 timed out, S1 again ──► S2 answers ──► carol served
/// ```
#[test]
fn a_stalled_step_ends_at_its_bound_and_a_due_retry_runs() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, _bob, spaces, session, _deliveries) =
            bob_with_a_stored_delivery(&server, dir.path());
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[1]);
        let (retried, stalled) = (session.address(spaces[0]), session.address(spaces[1]));
        let told = Rc::new(std::cell::RefCell::new(Vec::new()));
        session.bridge.set_store_wake(Some(Box::new({
            let told = told.clone();
            move |wake| {
                if let StoreWake::Deadline(delay) = wake {
                    told.borrow_mut().push(delay);
                }
            }
        })));
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.fail_acquisitions_for_test(1);
        session
            .client
            .hold_background_step_of_for_test(Some(&stalled));
        let acquisitions = |work: &[(&'static str, SpaceAddress)]| {
            work.iter()
                .filter(|entry| **entry == ("acquire", retried.clone()))
                .count()
        };
        let mut work = session.drive_until(&server, |work| {
            acquisitions(work) == 1
                && work
                    .iter()
                    .any(|entry| *entry == ("background", stalled.clone()))
        });
        work.extend(session.turn(&server, 200));
        assert_eq!(acquisitions(&work), 1);
        let last = told.borrow().last().copied().flatten();
        assert!(
            last.is_some_and(|delay| delay <= std::time::Duration::from_secs(3)),
            "the host was told {last:?}, not the retry"
        );
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        assert_eq!(
            acquisitions(&session.turn(&server, 200)),
            0,
            "no pre-emption"
        );
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(13));
        session.drive_until(&server, |work| acquisitions(work) == 1);
        session.client.hold_background_step_of_for_test(None);
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        session.drive_until(&server, |_| {
            deliveries_to(&server, spaces[1], &carol.id()) == 1
        });
        session.close();
    });
}

/// Contract: two background retries that come due together both complete:
/// neither pre-empts the other.
///
/// ```text
/// bob ──steps S1, S2: acquire ✗ ✗ ──► 3 s ──► S1 ✓, S2 ✓
/// ```
#[test]
fn two_due_retries_both_complete() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let session = alice.open(&server);
        for space in &spaces[..2] {
            let address = session.address(*space);
            drive(
                &server,
                &[&session.db],
                session.client.rotate(&session.db, &address),
            )
            .unwrap();
        }
        session.settle(&server);
        session.close();
        let session = bob.open_quiet(&server);
        let _deliveries = session.follow(
            &server,
            Query::from(DELIVERIES).filter(eq(
                col("recipientAccountId"),
                lit(Value::Uuid(bob.id().parse().unwrap())),
            )),
        );
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.fail_acquisitions_for_test(2);
        let versions = |space: uuid::Uuid| {
            let address = session.address(space);
            let address = jazz_e2ee::protocol::records::space::SpaceAddress::new(
                &address.scope_id,
                &address.identifier,
            )
            .unwrap();
            session.client.with_held(|held| {
                held.roots_of(&address)
                    .iter()
                    .map(|root| root.held().count())
                    .sum::<usize>()
            })
        };
        session.drive_until(&server, |work| {
            work.iter().filter(|(kind, _)| *kind == "acquire").count() == 2
        });
        session.turn(&server, 200);
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        session.drive_until(&server, |_| {
            versions(spaces[0]) == 2 && versions(spaces[1]) == 2
        });
        session.close();
    });
}

/// Contract: a step stopped again and again goes behind the others: with a
/// slow first space and repeated local calls, the other spaces still
/// complete.
///
/// ```text
/// bob ──step S1 stalls ──► deviceId ×6 ──► S2, S3 run ──► carol served
/// ```
#[test]
fn repeated_calls_do_not_starve_the_other_spaces() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[1]);
        let session = bob.open_quiet(&server);
        let slow = session.address(spaces[0]);
        session.client.hold_background_step_of_for_test(Some(&slow));
        let mut work = session.drive_until(&server, |work| {
            work.iter()
                .any(|entry| *entry == ("background", slow.clone()))
        });
        for _ in 0..6 {
            work.extend(session.device_id(&server));
            work.extend(session.turn(&server, 50));
        }
        // The slow space was stopped by the calls and ran again, behind the
        // others, which completed.
        let runs = work
            .iter()
            .filter(|entry| **entry == ("background", slow.clone()))
            .count();
        assert!(runs >= 2, "{work:?}");
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 1);
        session.close();
    });
}

/// The `delivery-failed` reports of `space` a listener heard.
fn delivery_failures(
    heard: &std::cell::RefCell<Vec<jazz_e2ee_client::Report>>,
    space: &SpaceAddress,
) -> Vec<String> {
    heard
        .borrow()
        .iter()
        .filter_map(|report| match report {
            jazz_e2ee_client::Report::DeliveryFailed {
                space: failed,
                reason,
            } if failed == space => Some(reason.clone()),
            _ => None,
        })
        .collect()
}

/// Contract: a step that runs past its bound has failed: it is told
/// `delivery-failed` once (its reason a timeout), however often it times
/// out again.
///
/// ```text
/// bob ──step S1 stalls ──► 16 s: timed out (told) ──► retry stalls ──► 16 s: timed out
/// ```
#[test]
fn a_step_past_its_bound_is_told_failed_once() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let session = bob.open_quiet(&server);
        let heard = observe_reports(&session.client);
        let slow = session.address(spaces[0]);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.hold_background_step_of_for_test(Some(&slow));
        let steps = |work: &[(&'static str, SpaceAddress)]| {
            work.iter()
                .filter(|entry| **entry == ("background", slow.clone()))
                .count()
        };
        for _ in 0..2 {
            session.drive_until(&server, |work| steps(work) == 1);
            session.turn(&server, 50);
            session
                .client
                .advance_settle_clock(std::time::Duration::from_secs(16));
            session.turn(&server, 50);
            // Past the retry's wait.
            session
                .client
                .advance_settle_clock(std::time::Duration::from_secs(3));
        }
        let reasons = delivery_failures(&heard, &slow);
        assert_eq!(reasons.len(), 1, "{reasons:?}");
        assert!(reasons[0].contains("15 s"), "{reasons:?}");
        session.close();
    });
}

/// Contract: a step's bound counts from its first run: being stopped and
/// put back does not renew it.
///
/// ```text
/// bob ──step S1 stalls ──► (5 s, deviceId) ×4 ──► timed out at 20 s
/// ```
#[test]
fn stopping_a_step_does_not_renew_its_bound() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let session = bob.open_quiet(&server);
        let heard = observe_reports(&session.client);
        let slow = session.address(spaces[0]);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.hold_background_step_of_for_test(Some(&slow));
        session.drive_until(&server, |work| {
            work.iter()
                .any(|entry| *entry == ("background", slow.clone()))
        });
        for _ in 0..4 {
            session
                .client
                .advance_settle_clock(std::time::Duration::from_secs(5));
            let _ = session.device_id(&server);
            session.turn(&server, 50);
        }
        let reasons = delivery_failures(&heard, &slow);
        assert_eq!(reasons.len(), 1, "{reasons:?}");
        session.close();
    });
}

/// Contract: at the queue's real limit (10,000 rows left out), the report
/// of an entry the full queue evicts reaches the listeners even when a
/// settlement of thousands of rows follows it.
///
/// ```text
/// bob ──Y: 1 row, X: 10,000 rows queued (Y evicted, reported)
///     ──settle X offline ──► listeners hear Y and X
/// ```
#[test]
fn an_evicted_missing_key_is_reported_at_the_queue_limit() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, _spaces) = bob_holding(&server, dir.path(), 1);
        let holder = alice.open_quiet(&server);
        let keyless = holder.space_of(&server, &[alice.id(), bob.id()]);
        holder.close();
        let session = bob.open_quiet(&server);
        let heard = observe_reports(&session.client);
        let x = session.address(keyless);
        let y = SpaceAddress {
            scope_id: x.scope_id.clone(),
            identifier: uuid::Uuid::new_v4().to_string(),
        };
        let epoch = uuid::Uuid::new_v4().to_string();
        session
            .client
            .queue_missing_for_test("notes", &y, &epoch, 1);
        session
            .client
            .queue_missing_for_test("notes", &x, &epoch, jazz_e2ee_client::MAX_REPORTS);
        // Settled offline: no fetch runs, so nothing is delivered before the
        // settlement's own reports.
        session.client.set_online(false);
        let _ = drive(
            &server,
            &[&session.db],
            session.client.settle_reads(&session.db),
        );
        let missing: BTreeSet<_> = heard
            .borrow()
            .iter()
            .filter_map(|report| match report {
                jazz_e2ee_client::Report::MissingKey { space, .. } => Some(space.clone()),
                _ => None,
            })
            .collect();
        assert!(missing.contains(&y), "the evicted space's report was lost");
        assert!(missing.contains(&x));
        session.close();
    });
}

/// Contract: as above, online, when the settlement's fetch fails.
///
/// ```text
/// bob ──Y: 1 row, X: 10,000 rows queued (Y evicted, reported)
///     ──settle X, its fetch fails ──► listeners hear Y and X
/// ```
#[test]
fn an_evicted_missing_key_is_reported_when_the_settling_fetch_fails() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, _spaces) = bob_holding(&server, dir.path(), 1);
        let holder = alice.open_quiet(&server);
        let keyless = holder.space_of(&server, &[alice.id(), bob.id()]);
        holder.close();
        let session = bob.open_quiet(&server);
        let heard = observe_reports(&session.client);
        let x = session.address(keyless);
        let y = SpaceAddress {
            scope_id: x.scope_id.clone(),
            identifier: uuid::Uuid::new_v4().to_string(),
        };
        let epoch = uuid::Uuid::new_v4().to_string();
        session
            .client
            .queue_missing_for_test("notes", &y, &epoch, 1);
        session
            .client
            .queue_missing_for_test("notes", &x, &epoch, jazz_e2ee_client::MAX_REPORTS);
        // The fetch fails at once: nothing is delivered before the
        // settlement's own reports.
        session.client.fail_acquisitions_for_test(1);
        let _ = drive(
            &server,
            &[&session.db],
            session.client.settle_reads(&session.db),
        );
        let missing: BTreeSet<_> = heard
            .borrow()
            .iter()
            .filter_map(|report| match report {
                jazz_e2ee_client::Report::MissingKey { space, .. } => Some(space.clone()),
                _ => None,
            })
            .collect();
        assert!(missing.contains(&y), "the evicted space's report was lost");
        assert!(missing.contains(&x));
        session.close();
    });
}

/// Contract: every wake of a running step republishes the earliest deadline
/// of all pending work, the step's own bound included: once another
/// space's rotation alarm has fired, the host still has the step's bound.
///
/// ```text
/// bob ──rotation rest of S3 due in 2 s; step S1 stalls
///     ──the 2 s alarm fires ──► the host is told the step's bound (~13 s)
/// ```
#[test]
fn every_wake_republishes_the_next_deadline() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let session = bob.open_quiet(&server);
        let told = Rc::new(std::cell::RefCell::new(Vec::new()));
        session.bridge.set_store_wake(Some(Box::new({
            let told = told.clone();
            move |wake| {
                if let StoreWake::Deadline(delay) = wake {
                    told.borrow_mut().push(delay);
                }
            }
        })));
        let slow = session.address(spaces[0]);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.hold_background_step_of_for_test(Some(&slow));
        session.drive_until(&server, |work| {
            work.iter()
                .any(|entry| *entry == ("background", slow.clone()))
        });
        session
            .client
            .rotation_retry_in_for_test(
                &session.address(spaces[2]),
                std::time::Duration::from_secs(2),
            )
            .unwrap();
        session.turn(&server, 20);
        // The rotation's alarm fires.
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        session.turn(&server, 20);
        let last = told.borrow().last().copied().flatten();
        assert!(
            last.is_some_and(|delay| delay >= std::time::Duration::from_secs(5)),
            "the host was told {last:?}, not the step's bound"
        );
        session.close();
    });
}

/// Contract: a missing key's report is queued once however many rows of it
/// a full queue evicts: with 20,000 rows of the second key, the first key's
/// report is not pushed out, and both keys are reported.
///
/// ```text
/// bob ──Y: 1 row, X: 20,000 rows queued (Y and 10,000 X rows evicted)
///     ──settle X ──► listeners hear Y and X
/// ```
#[test]
fn many_evictions_of_one_key_do_not_push_out_another_keys_report() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, _spaces) = bob_holding(&server, dir.path(), 1);
        let holder = alice.open_quiet(&server);
        let keyless = holder.space_of(&server, &[alice.id(), bob.id()]);
        holder.close();
        let session = bob.open_quiet(&server);
        let heard = observe_reports(&session.client);
        let x = session.address(keyless);
        let y = SpaceAddress {
            scope_id: x.scope_id.clone(),
            identifier: uuid::Uuid::new_v4().to_string(),
        };
        let epoch = uuid::Uuid::new_v4().to_string();
        session
            .client
            .queue_missing_for_test("notes", &y, &epoch, 1);
        session.client.queue_missing_for_test(
            "notes",
            &x,
            &epoch,
            2 * jazz_e2ee_client::MAX_REPORTS,
        );
        let _ = drive(
            &server,
            &[&session.db],
            session.client.settle_reads(&session.db),
        );
        let missing: BTreeSet<_> = heard
            .borrow()
            .iter()
            .filter_map(|report| match report {
                jazz_e2ee_client::Report::MissingKey { space, .. } => Some(space.clone()),
                _ => None,
            })
            .collect();
        assert!(
            missing.contains(&y),
            "the first key's report was pushed out"
        );
        assert!(missing.contains(&x));
        session.close();
    });
}

/// The versions of `space` this device holds keys of.
fn held_versions(client: &E2eeClient, space: &SpaceAddress) -> usize {
    let address =
        jazz_e2ee::protocol::records::space::SpaceAddress::new(&space.scope_id, &space.identifier)
            .unwrap();
    client.with_held(|held| {
        held.roots_of(&address)
            .iter()
            .map(|root| root.held().count())
            .sum::<usize>()
    })
}

/// One app session of a returning device in a browser tab: the tab's
/// database (the runtime's, non-durable, empty at each open) syncs with a
/// worker's (keyless hooks), which syncs with the authority. The worker
/// starts empty too, as one whose store was cleared or never persisted.
struct TabSession {
    client: Rc<E2eeClient>,
    tab: Rc<Db>,
    worker: Db,
    _links: [Upstream; 2],
    runtime: Rc<Encryption>,
}

impl Returning {
    /// Opens the app in a tab behind a fresh worker, without running its
    /// runtime yet.
    fn open_tab(&self, server: &Db) -> TabSession {
        use jazz::db::{DbConfig, DbIdentity, RemoteLinkHint};
        use jazz::ids::NodeUuid;
        let settings = EncryptionSettings::default();
        let client = Rc::new(open_account(
            Rc::new(self.store.clone()),
            self.who,
            settings.clone(),
            None,
        ));
        let worker = block_on(Db::open(
            DbConfig::new(
                secure_schema_with(&settings),
                DbIdentity {
                    node: NodeUuid::from_bytes([self.node | 0x80; 16]),
                    author: self.who,
                },
            )
            .with_e2ee(jazz_e2ee_client::KeylessHooks::hooks(declarations_with(
                settings.clone(),
            ))),
        ))
        .unwrap();
        worker.defer_durability_acks();
        block_on(worker.set_remote_link_hint(RemoteLinkHint::Live));
        let (worker_link, _) = link_as(&worker, server, self.who);
        let tab = block_on(Db::open(
            DbConfig::new(
                secure_schema_with(&settings),
                DbIdentity {
                    node: NodeUuid::from_bytes([self.node | 0x40; 16]),
                    author: self.who,
                },
            )
            .with_e2ee(client.hooks()),
        ))
        .unwrap();
        block_on(tab.set_non_durable_client());
        block_on(tab.set_remote_link_hint(RemoteLinkHint::Live));
        let (tab_link, _) = link_as(&tab, &worker, self.who);
        for _ in 0..20 {
            block_on(tab.tick()).unwrap();
            block_on(worker.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        assert!(block_on(client.prepare(&tab)).unwrap());
        let status = drive(server, &[&tab, &worker], client.ensure_account(&tab));
        assert_eq!(status.unwrap(), AccountStatus::Active);
        let tab = Rc::new(tab);
        let runtime = Encryption::new(
            Built {
                spaces: serde_json::json!({}),
                client: client.clone(),
                reports: Rc::default(),
            },
            Rc::new(JsStore::default()),
            tab.clone(),
        );
        TabSession {
            client,
            tab,
            worker,
            _links: [worker_link, tab_link],
            runtime,
        }
    }
}

impl TabSession {
    /// Runs the runtime while the tab, worker and authority tick in an
    /// order `seed` picks, as a browser's do independently, until `done`;
    /// whether it got there.
    fn run_until(&self, server: &Db, seed: u64, mut done: impl FnMut() -> bool) -> bool {
        let mut state = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let mut next = move || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize
        };
        for _ in 0..3_000 {
            self.runtime.drive();
            let runtime = self.runtime.state();
            assert!(runtime["error"].is_null(), "{runtime}");
            if done() {
                return true;
            }
            let dbs = [&*self.tab, &self.worker, server];
            let mask = 1 + next() % 7;
            let mut order = [0usize, 1, 2];
            order.swap(0, next() % 3);
            order.swap(1, 1 + next() % 2);
            for i in order {
                if mask & (1 << i) != 0 {
                    block_on(dbs[i].tick()).unwrap();
                }
            }
        }
        false
    }

    fn close(self) {
        self.runtime.stop();
        drop(self);
    }
}

/// Contract: a browser tab opened after deliveries were made to it while
/// the app was closed (a rotation of a space it holds, an invitation to a
/// new one) acquires them with no read asking, whatever order its tab,
/// worker and server tick in. The tab's store starts empty and its watch's
/// opening comes from the worker later: what that opening holds is listed
/// for the background pass, not absorbed as already served.
///
/// ```text
/// alice ──rotates S1, invites bob to N──► server   (bob's app closed)
/// bob   ──opens a tab behind a fresh worker, no reads
///       ──holds S1's new version and N's key
/// ```
#[test]
fn a_tab_acquires_the_deliveries_made_while_it_was_closed() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let mut failed = Vec::new();
        for seed in 0..8u64 {
            let session = alice.open(&server);
            let rotated = session.address(spaces[0]);
            drive(
                &server,
                &[&session.db],
                session.client.rotate(&session.db, &rotated),
            )
            .unwrap();
            let invited = session.space_of(&server, &[alice.id(), bob.id()]);
            let invited = session.address(invited);
            session.settle(&server);
            session.close();

            let tab = bob.open_tab(&server);
            let before = held_versions(&tab.client, &rotated);
            let served = tab.run_until(&server, seed, || {
                held_versions(&tab.client, &rotated) == before + 1
                    && held_versions(&tab.client, &invited) == 1
            });
            if !served {
                failed.push((
                    seed,
                    held_versions(&tab.client, &rotated) - before,
                    held_versions(&tab.client, &invited),
                    tab.client.take_work_for_test(),
                ));
            }
            tab.close();
        }
        assert!(failed.is_empty(), "not acquired: {failed:?}");
    });
}

/// Contract: a delivery that arrives after the watch opened is a change,
/// served at once, even when the watch fell so far behind before its first
/// read that its opening came coalesced with it (more changed rows than
/// the backlog limit): a coalesced opening is not a baseline.
///
/// ```text
/// bob   ──watch opens, its first read waits (the sync failed)
/// alice ──rotates S1, S2──► bob's watch: opening + deltas coalesced
/// bob   ──next sync: acquires S1, S2 as changes (no background pass)
/// ```
#[test]
fn a_delivery_coalesced_into_the_watch_opening_is_a_change() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let session = bob.open_quiet(&server);
        session
            .db
            .set_subscription_backlog_limit(std::num::NonZeroUsize::new(1).unwrap());
        // The first turn opens the watch; its sync fails before it reads
        // the watch. The background pass never lists its spaces, so every
        // acquisition is the sync's.
        session.client.fail_next_sync_for_test();
        session.client.fail_background_lists_for_test(u32::MAX);
        session.runtime.drive();
        let rotator = alice.open_quiet(&server);
        let rotated: Vec<_> = spaces[..2]
            .iter()
            .map(|space| rotator.address(*space))
            .collect();
        for address in &rotated {
            drive(
                &server,
                &[&rotator.db],
                rotator.client.rotate(&rotator.db, address),
            )
            .unwrap();
            pump(&server, &rotator.db);
        }
        rotator.close();
        pump(&server, &session.db);
        session.work();
        let work = session.drive_until(&server, |_| {
            rotated
                .iter()
                .all(|address| held_versions(&session.client, address) == 2)
        });
        assert!(
            work.iter().all(|(kind, _)| *kind != "background"),
            "{work:?}"
        );
        session.close();
    });
}

/// Contract: steady read load does not starve the background pass: with a
/// read due at every turn, a step held back for its wait still runs to the
/// end, and the member who lacks a key is served without a
/// `delivery-failed`.
///
/// ```text
/// bob ──reads due at every turn (10 ms apart)
///     ──background step S1 waits ≤ 2 s, then runs unstopped──► carol served
/// ```
#[test]
fn steady_reads_do_not_starve_the_background_pass() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[0]);
        let session = bob.open_quiet(&server);
        let heard = observe_reports(&session.client);
        let target = session.address(spaces[0]);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        let mut served = false;
        for turn in 0..6_000 {
            // A read of a space this device knows nothing of: due now.
            let unknown = SpaceAddress {
                scope_id: target.scope_id.clone(),
                identifier: uuid::Uuid::new_v4().to_string(),
            };
            session.client.queue_missing_for_test(
                "notes",
                &unknown,
                &uuid::Uuid::new_v4().to_string(),
                1,
            );
            session.runtime.drive();
            session.work();
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
            session
                .client
                .advance_settle_clock(std::time::Duration::from_millis(10));
            if turn % 20 == 0 && deliveries_to(&server, spaces[0], &carol.id()) == 1 {
                served = true;
                break;
            }
        }
        assert!(served, "the background pass never served carol");
        assert_eq!(delivery_failures(&heard, &target), Vec::<String>::new());
        session.close();
    });
}

/// Contract: a step's 15 s bound counts the time it runs, not the time it
/// waits put back: a step stopped midway for a read, which then waits
/// behind another space's stalled step past its own bound, completes when
/// it runs again and is not told `delivery-failed`.
///
/// ```text
/// bob ──step A: pass begins ──► read due: A put back
///     ──step B stalls ──► 16 s: B timed out ──► A again ──► carol served
/// ```
#[test]
fn a_step_waiting_put_back_does_not_use_up_its_bound() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        // Carol is a member of every space, and lacks every key.
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();
        let adder = alice.open_quiet(&server);
        for space in &spaces {
            adder.add_member(&server, *space, &carol.id());
        }
        let keyless = adder.space_of(&server, &[alice.id(), bob.id()]);
        adder.close();

        let session = bob.open_quiet(&server);
        let heard = observe_reports(&session.client);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        let work =
            session.drive_until(&server, |work| work.iter().any(|(kind, _)| *kind == "pass"));
        let (_, first) = work.into_iter().find(|(kind, _)| *kind == "pass").unwrap();
        let first_space: uuid::Uuid = first.identifier.parse().unwrap();
        assert_eq!(deliveries_to(&server, first_space, &carol.id()), 0);
        // The steps after this one stall.
        session.client.hold_background_steps_for_test(true);
        let _read = session.follow(
            &server,
            Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(keyless)))),
        );
        let work = session.drive_until(&server, |work| {
            work.iter()
                .any(|(kind, space)| *kind == "background" && *space != first)
        });
        assert_eq!(deliveries_to(&server, first_space, &carol.id()), 0);
        let (_, stalled) = work
            .into_iter()
            .find(|(kind, space)| *kind == "background" && *space != first)
            .unwrap();
        session.turn(&server, 50);
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(16));
        session.client.hold_background_steps_for_test(false);
        session.drive_until(&server, |_| {
            deliveries_to(&server, first_space, &carol.id()) == 1
        });
        assert_eq!(delivery_failures(&heard, &first), Vec::<String>::new());
        assert_eq!(delivery_failures(&heard, &stalled).len(), 1);
        session.close();
    });
}

/// Contract: a key watch whose opening failed is opened again after a
/// wait the host is told, with nothing else waking the runtime, and the
/// session's background pass then runs: the member whose adder died is
/// served.
///
/// ```text
/// bob ──start: watch ✗ (host told: wake within 2 s)──► wait ──► watch ✓
///     ──background pass──► carol served
/// ```
#[test]
fn a_failed_watch_opening_is_retried_and_the_background_pass_runs() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[1]);
        let session = bob.open_quiet(&server);
        let told = Rc::new(std::cell::RefCell::new(Vec::new()));
        session.bridge.set_store_wake(Some(Box::new({
            let told = told.clone();
            move |wake| {
                if let StoreWake::Deadline(delay) = wake {
                    told.borrow_mut().push(delay);
                }
            }
        })));
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.fail_watch_opens_for_test(1);
        session.turn(&server, 50);
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 0);
        let last = told.borrow().last().copied().flatten();
        assert!(
            last.is_some_and(|delay| delay <= std::time::Duration::from_secs(2)),
            "the host was told {last:?}, not the watch's retry"
        );
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        session.drive_until(&server, |_| {
            deliveries_to(&server, spaces[1], &carol.id()) == 1
        });
        session.close();
    });
}

/// Contract: when the rest of a rotation gives up in a session (here, six
/// failed acquisitions in a row before its batch), the members it left are
/// not left to the next session: the runtime's background pass takes the
/// space, after its first retry wait, and its step delivers the new
/// version to them. The rotation's own batch is cut to two deliveries
/// here, so three other members leave one for the rest, as 101 would at
/// the release's batch of 100.
///
/// ```text
/// alice ──rotate: successor + 2──► authority          rest: 1 member
/// rest: acquire ✗ ×6 (2, 4, 8, 16, 32 s apart) ──► given up, nothing sent
/// background step over the space (2 s later) ──1 delivery──► authority
/// ```
#[test]
fn a_rotation_rest_that_gives_up_is_served_in_the_session() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let settings = EncryptionSettings::default();
        let alice = Returning::new(dir.path(), account(0xa1), 1);
        let mut members = vec![alice.id()];
        for seed in 1..=3 {
            let who = account(seed);
            let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
            let (db, _link) = session(&client, &server, who, &settings, 0x10 + seed, None);
            drive(&server, &[&db], client.ensure_account(&db)).unwrap();
            members.push(account_id(who));
        }
        let session = alice.open(&server);
        let space = session.space_of(&server, &members);
        session.settle(&server);
        let address = session.address(space);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.limit_rotation_first_batch_for_test(2);
        assert_eq!(
            drive(
                &server,
                &[&session.db],
                session.client.rotate(&session.db, &address)
            )
            .unwrap(),
            2
        );
        let [left] =
            <[String; 1]>::try_from(session.client.rotation_rest_for_test(&address).unwrap())
                .unwrap();
        let epoch = all(&server, Query::from("__e2ee_space_successors"))
            .unwrap()
            .remove(0)
            .cell("epochId")
            .unwrap();
        let sent_to_left = || {
            all(
                &server,
                Query::from(DELIVERIES)
                    .filter(eq(col("keyEpochId"), lit(epoch.clone())))
                    .filter(eq(
                        col("recipientAccountId"),
                        lit(Value::Uuid(left.parse().unwrap())),
                    )),
            )
            .unwrap()
            .len()
        };

        session.client.fail_acquisitions_for_test(6);
        let pending = || session.client.pending_rotation_for_test(&address).unwrap();
        for attempt in 1..=6 {
            let before = pending();
            assert!(before.is_some(), "given up before attempt {attempt}");
            session.drive_until(&server, |_| pending() != before);
            session
                .client
                .advance_settle_clock(std::time::Duration::from_secs(33));
        }
        assert_eq!(pending(), None, "the rest gave up");
        assert_eq!(sent_to_left(), 0, "nothing sent before the give-up");

        session.drive_until(&server, |_| sent_to_left() == 1);
        session.close();
    });
}

/// Contract: a pass that the reconnect pass runs and that fails is tried
/// again in the same session, after its wait, with no other trigger: Carol,
/// added while Bob's session ran, is served.
///
/// ```text
/// bob ──open, sweep done──► alice adds carol and dies
/// bob ──reconnect pass: ✗ for every space──► wait ──► background step ──► carol served
/// ```
#[test]
fn a_failed_reconnect_pass_is_retried_in_the_session() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let session = bob.open_quiet(&server);
        session.runtime.set_online(true);
        session.settle(&server);
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[1]);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.fail_passes_for_test(3);
        session.runtime.set_online(false);
        session.runtime.set_online(true);
        session.drive_until(&server, |work| {
            work.iter().filter(|(kind, _)| *kind == "pass").count() == 3
        });
        for _ in 0..200 {
            session.runtime.drive();
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 0);

        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        session.drive_until(&server, |_| {
            deliveries_to(&server, spaces[1], &carol.id()) == 1
        });
        session.close();
    });
}

/// Contract: a pass that a sync of the watched spaces runs and that fails
/// is tried again in the same session, after its wait, with no other
/// trigger: Carol, added to a space Bob's app has open, is served.
///
/// ```text
/// bob ──uses S2──► alice adds carol and dies
/// bob ──watch: S2's members changed──► pass ✗ ──► wait ──► background step ──► carol served
/// ```
#[test]
fn a_failed_pass_of_a_watched_space_is_retried_in_the_session() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let session = bob.open_quiet(&server);
        session.runtime.set_online(true);
        session
            .runtime
            .use_space(true, "projects".into(), spaces[1].to_string());
        session.settle(&server);
        session.work();
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.fail_passes_for_test(1);
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[1]);
        let used = session.address(spaces[1]);
        session.drive_until(&server, |work| {
            work.iter().any(|entry| *entry == ("pass", used.clone()))
        });
        for _ in 0..200 {
            session.runtime.drive();
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 0);

        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        session.drive_until(&server, |_| {
            deliveries_to(&server, spaces[1], &carol.id()) == 1
        });
        session.close();
    });
}

/// Contract: an acquisition that fails just before the pass a sync of the
/// watched spaces owes is a failed pass: it is told `delivery-failed` and
/// tried again in the same session, after its wait, with no other trigger.
/// Carol, added to a space Bob's app has open, is served.
///
/// ```text
/// bob ──uses S2──► alice adds carol and dies
/// bob ──watch: S2's members changed──► acquire ✗ (no pass) ──► told ──► wait ──► background step ──► carol served
/// ```
#[test]
fn a_failed_acquisition_before_a_watched_pass_is_retried_in_the_session() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let session = bob.open_quiet(&server);
        session.runtime.set_online(true);
        session
            .runtime
            .use_space(true, "projects".into(), spaces[1].to_string());
        session.settle(&server);
        session.work();
        let heard = observe_reports(&session.client);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.fail_acquisitions_for_test(1);
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[1]);
        let used = session.address(spaces[1]);
        session.drive_until(&server, |work| {
            work.iter().any(|entry| *entry == ("acquire", used.clone()))
        });
        for _ in 0..200 {
            session.runtime.drive();
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
        }
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 0);
        assert_eq!(delivery_failures(&heard, &used).len(), 1);

        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        session.drive_until(&server, |_| {
            deliveries_to(&server, spaces[1], &carol.id()) == 1
        });
        session.close();
    });
}

/// Contract: a sync of the watched spaces that fails asks the host to wake
/// the runtime again after a wait, 2 s after a first failure: with nothing
/// else pending, no other deadline would stand for the work it did not
/// reach. A sync that succeeds withdraws it.
///
/// ```text
/// bob ──idle, no deadline──► sync ✗ ──► host told: wake in 2 s
/// ```
#[test]
fn a_failed_sync_publishes_its_retry_deadline() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, bob, _spaces) = bob_holding(&server, dir.path(), 1);
        let session = bob.open(&server);
        let told = Rc::new(std::cell::RefCell::new(Vec::new()));
        session.bridge.set_store_wake(Some(Box::new({
            let told = told.clone();
            move |wake| {
                if let StoreWake::Deadline(delay) = wake {
                    told.borrow_mut().push(delay);
                }
            }
        })));
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.turn(&server, 20);
        assert_eq!(told.borrow().last().copied().flatten(), None);

        told.borrow_mut().clear();
        session.client.fail_next_sync_for_test();
        session.turn(&server, 20);
        // The next turn's sync succeeds and withdraws it.
        assert!(
            told.borrow().iter().flatten().any(|delay| {
                *delay > std::time::Duration::from_secs(1)
                    && *delay <= std::time::Duration::from_secs(2)
            }),
            "{:?}",
            told.borrow()
        );
        session.close();
    });
}

/// Contract: a member removal whose pass fails, served by the runtime's own
/// sync, marks its space anyway, is told `delivery-failed`, and joins the
/// background pass, which runs the pass again: nothing waits for a later
/// write to find it.
///
/// ```text
/// alice removes bob ──sync: pass ✗──► marked, told ──► background step over the space
/// ```
#[test]
fn a_failed_pass_after_a_removal_is_marked_told_and_retried_in_the_session() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 1);
        let session = alice.open(&server);
        let heard = observe_reports(&session.client);
        let address = session.address(spaces[0]);
        session.work();
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.fail_passes_for_test(1);
        block_on(session.db.delete(
            MEMBERS,
            member_row(&server, spaces[0], &bob.id()),
            Default::default(),
        ))
        .unwrap();
        pump(&server, &session.db);
        session.drive_until(&server, |work| {
            work.iter().any(|entry| *entry == ("pass", address.clone()))
        });
        session.turn(&server, 50);
        assert!(session.client.needs_rotation(&address).unwrap());
        assert_eq!(session.client.pending_member_removals(), 0);
        assert_eq!(delivery_failures(&heard, &address).len(), 1);
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        session.drive_until(&server, |work| {
            work.iter()
                .any(|entry| *entry == ("background", address.clone()))
        });
        session.close();
    });
}

/// Runs `session` as an idle host does until `done`: it serves its network
/// traffic as it arrives, and runs the runtime only at a wake, or when the
/// last deadline it was told comes due; a deadline already due when told
/// is dropped, as a host's timer drops one in the past. Panics when the
/// host is idle with nothing due. Returns how long the host waited.
fn run_as_idle_host(
    session: &Opened,
    server: &Db,
    mut done: impl FnMut() -> bool,
) -> std::time::Duration {
    let wakes = Rc::new(std::cell::Cell::new(0_usize));
    session.bridge.set_wake(Box::new({
        let wakes = wakes.clone();
        move || wakes.set(wakes.get() + 1)
    }));
    let clock = Rc::new(std::cell::Cell::new(std::time::Duration::ZERO));
    let due = Rc::new(std::cell::Cell::new(None));
    session.bridge.set_store_wake(Some(Box::new({
        let (clock, due) = (clock.clone(), due.clone());
        move |wake| {
            if let StoreWake::Deadline(delay) = wake {
                due.set(
                    delay
                        .filter(|delay| !delay.is_zero())
                        .map(|delay| clock.get() + delay),
                );
            }
        }
    })));
    session.runtime.drive();
    let mut turns = 0;
    loop {
        pump(server, &session.db);
        if done() {
            return clock.get();
        }
        if wakes.replace(0) == 0 {
            let at = due
                .take()
                .unwrap_or_else(|| panic!("idle with nothing due after {turns} turns"));
            // Its timer fires a little after the deadline, as a real one
            // does (the runtime measures the deadline on the real clock,
            // which runs on while the test holds the runtime's).
            let delay = at.saturating_sub(clock.get()) + std::time::Duration::from_millis(200);
            session.client.advance_settle_clock(delay);
            clock.set(clock.get() + delay);
        }
        turns += 1;
        assert!(turns < 5_000, "not done after {turns} turns");
        session.runtime.drive();
    }
}

/// Contract: a watch-driven pass over a space another member changed that
/// stops at its most batches with members left joins the background pass,
/// as a capped pass outside the watch does (protocol §3.4): due again at
/// once, then, while each pass finds as many members lacking as the one
/// before, after a back-off, never dropped. Here each pass writes one
/// delivery and a server hides it, so no pass makes progress.
///
/// ```text
/// bob uses the space ──► alice adds carol, dave and erin and dies
/// bob's watch ──pass: 3 lacking (1 written, hidden)──► step at once: 3 lacking ──► back-off ──► step
/// ```
#[test]
fn a_capped_watch_pass_over_a_space_another_member_changed_joins_the_background_pass() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 1);
        let session = bob.open_quiet(&server);
        session.runtime.set_online(true);
        session
            .runtime
            .use_space(true, "projects".into(), spaces[0].to_string());
        session.settle(&server);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.work();
        session.client.limit_passes_for_test(1, 1);
        session.client.hide_pass_writes_for_test(true);
        three_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[0]);
        let address = session.address(spaces[0]);
        let count = |work: &[(&'static str, SpaceAddress)], kind: &str| {
            work.iter()
                .filter(|entry| **entry == (kind, address.clone()))
                .count()
        };
        let mut work = session.drive_until(&server, |work| count(work, "pass") > 0);
        work.extend(session.turn(&server, 300));
        assert_eq!(count(&work, "background"), 1, "{work:?}");
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(5));
        let work = session.turn(&server, 300);
        assert_eq!(count(&work, "background"), 1, "{work:?}");
        session.close();
    });
}

/// Contract: a pass over a space whose members this client changed that
/// stops at its most batches with progress is continued with no other
/// trigger: the runtime asks its host for another turn at once (a deadline
/// of now would be dropped), and an idle host serves every member added.
/// Here each pass writes one delivery.
///
/// ```text
/// alice adds carol, dave and erin ──pass (1)──► wake ──pass (1)──► wake ──pass (1)──► all served
/// ```
#[test]
fn a_capped_member_pass_with_progress_wakes_an_idle_host() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, _bob, spaces) = bob_holding(&server, dir.path(), 1);
        let added: Vec<_> = [(0xc0, 3), (0xd0, 4), (0xe0, 5)]
            .into_iter()
            .map(|(seed, node)| {
                let member = Returning::new(dir.path(), account(seed), node);
                member.open(&server).close();
                member
            })
            .collect();
        let session = alice.open(&server);
        session.runtime.set_online(true);
        session.settle(&server);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.limit_passes_for_test(1, 1);
        for member in &added {
            session.add_member(&server, spaces[0], &member.id());
        }
        let waited = run_as_idle_host(&session, &server, || {
            added
                .iter()
                .all(|member| deliveries_to(&server, spaces[0], &member.id()) == 1)
        });
        assert_eq!(
            waited,
            std::time::Duration::ZERO,
            "a pass waited for a retry"
        );
        session.close();
    });
}

/// Contract: a pass over a space whose members this client changed that
/// gives up (here six capped passes in a row that find the same member
/// lacking, as when a server keeps hiding the deliveries) hands the space to
/// the background pass, as the rest of a rotation that gives up does: it is
/// not dropped.
///
/// ```text
/// alice adds carol ──pass ✗ (no progress) ×6, 2..32 s apart──► given up ──► background step
/// ```
#[test]
fn a_member_pass_that_gives_up_joins_the_background_pass() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, _bob, spaces) = bob_holding(&server, dir.path(), 1);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();
        let session = alice.open(&server);
        session.runtime.set_online(true);
        session.settle(&server);
        let address = session.address(spaces[0]);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.limit_passes_for_test(1, 1);
        session.client.hide_pass_writes_for_test(true);
        session.add_member(&server, spaces[0], &carol.id());
        session.work();
        let mut work = session.turn(&server, 100);
        for _ in 0..8 {
            if session
                .client
                .pending_member_pass_for_test(&address)
                .unwrap()
                .is_none()
            {
                break;
            }
            session
                .client
                .advance_settle_clock(std::time::Duration::from_secs(40));
            work.extend(session.turn(&server, 100));
        }
        assert_eq!(
            session
                .client
                .pending_member_pass_for_test(&address)
                .unwrap(),
            None,
            "given up"
        );
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        work.extend(session.turn(&server, 100));
        assert!(
            work.iter()
                .any(|entry| *entry == ("background", address.clone())),
            "{work:?}"
        );
        session.close();
    });
}

/// Contract: a background step whose pass runs before the authority
/// accepted the space's root has served nothing: the space stays queued,
/// retried with the back-off and never given up, until a pass serves it
/// (protocol §3.4). Here the project and its member rows exist before any
/// root: six member passes find no root and hand the space to the
/// background pass, whose step finds none either; the app's first write
/// then stages the root, the authority accepts it, and an idle host serves
/// Carol with no other trigger.
///
/// ```text
/// alice: project + members alice, carol ──pass (no root) ×6──► given up
///   ──► background step (no root): still queued
/// alice writes: root accepted ──back-off──► background step ──► carol served
/// ```
#[test]
fn a_pre_root_background_step_keeps_its_space_queued() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let alice = Returning::new(dir.path(), account(0xa1), 1);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();
        let session = alice.open(&server);
        let space = pre_root_space_in_background(&session, &server, &alice.id(), &carol.id());

        session.write_note(&server, space);
        run_as_idle_host(&session, &server, || {
            deliveries_to(&server, space, &carol.id()) == 1
        });
        session.close();
    });
}

/// Alice opens online, creates a project whose member rows (hers and
/// `carol`'s) the authority accepts before any root, and runs turns 40 s
/// apart until six member passes that find no root have handed the space
/// to the background pass and a background step of it has run. Nothing
/// has been delivered to Carol.
fn pre_root_space_in_background(
    session: &Opened,
    server: &Db,
    alice: &str,
    carol: &str,
) -> uuid::Uuid {
    session.runtime.set_online(true);
    session.settle(server);
    session
        .client
        .advance_settle_clock(std::time::Duration::ZERO);
    let space = project(&session.db, "plans");
    pump(server, &session.db);
    session.add_member(server, space, alice);
    session.add_member(server, space, carol);
    let address = session.address(space);
    session.work();
    let stepped = |work: &[(&str, SpaceAddress)]| {
        work.iter()
            .any(|entry| *entry == ("background", address.clone()))
    };
    let mut work = session.turn(server, 100);
    for _ in 0..12 {
        let given_up = session
            .client
            .pending_member_pass_for_test(&address)
            .unwrap()
            .is_none();
        if given_up && stepped(&work) {
            break;
        }
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(40));
        work.extend(session.turn(server, 100));
    }
    assert_eq!(
        session
            .client
            .pending_member_pass_for_test(&address)
            .unwrap(),
        None,
        "given up"
    );
    assert!(stepped(&work), "a background step ran: {work:?}");
    assert_eq!(deliveries_to(server, space, carol), 0);
    space
}

/// Contract: a version this device holds but the authority refused is no
/// accepted root: a background step over a space whose first write was
/// refused still finds no root at the authority, so the space stays
/// queued, and once a later write's root is accepted an idle host serves
/// Carol with no other trigger.
///
/// ```text
/// alice: project + members alice, carol ──pass (no root) ×6──► background
/// alice's first write refused (refused + unpublished keys) ──40 s ×2──► still queued
/// alice writes: root accepted ──back-off──► background step ──► carol served
/// ```
#[test]
fn a_background_step_after_a_refused_first_write_keeps_its_space_queued() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let alice = Returning::new(dir.path(), account(0xa1), 1);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();
        let session = alice.open(&server);
        let space = pre_root_space_in_background(&session, &server, &alice.id(), &carol.id());
        let address = session.address(space);

        // A write whose row the schema rejects: the root staged for it is
        // refused.
        let mut invalid = note(space, SECRET);
        invalid.insert("title".to_owned(), Value::I32(1));
        assert!(
            drive(
                &server,
                &[&session.db],
                session
                    .client
                    .prepare_host_write(&session.db, &address, None)
            )
            .unwrap()
        );
        assert!(block_on(session.db.insert("notes", invalid, Default::default())).is_err());
        assert!(
            drive(
                &server,
                &[&session.db],
                session
                    .client
                    .prepare_host_write(&session.db, &address, None)
            )
            .unwrap()
        );
        let held_address = jazz_e2ee::protocol::records::space::SpaceAddress::new(
            &address.scope_id,
            &address.identifier,
        )
        .unwrap();
        let marks = session.client.with_held(|held| {
            held.roots_of(&held_address)
                .into_iter()
                .flat_map(|root| root.held().map(|(_, mark)| format!("{mark:?}")))
                .collect::<Vec<_>>()
        });
        assert!(marks.iter().any(|mark| mark == "Refused"), "{marks:?}");
        assert!(!marks.iter().any(|mark| mark == "Published"), "{marks:?}");
        for _ in 0..2 {
            session
                .client
                .advance_settle_clock(std::time::Duration::from_secs(40));
            session.turn(&server, 100);
        }
        assert_eq!(deliveries_to(&server, space, &carol.id()), 0);

        session.write_note(&server, space);
        run_as_idle_host(&session, &server, || {
            deliveries_to(&server, space, &carol.id()) == 1
        });
        session.close();
    });
}

/// Contract: whether a background step is done with a space is decided by
/// this account's member row at the authority, not by the keys this
/// device holds. Alice leaves a space before its first root was accepted,
/// so she holds no accepted version of it; once the authority has
/// accepted the deletion of her member row, her background step over it
/// is done and is not retried on later turns.
///
/// ```text
/// alice: project + members alice, carol ──pass (no root) ×6──► background, still queued
/// alice deletes her member row ──accepted──► background step (not a member) ──► done
///   ──40 s ×6──► no further steps
/// ```
#[test]
fn a_background_step_over_a_space_left_before_its_root_is_not_retried() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let alice = Returning::new(dir.path(), account(0xa1), 1);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();
        let session = alice.open(&server);
        let space = pre_root_space_in_background(&session, &server, &alice.id(), &carol.id());
        let address = session.address(space);

        let row = member_row(&server, space, &alice.id());
        block_on(session.db.delete(MEMBERS, row, Default::default())).unwrap();
        pump(&server, &session.db);
        assert!(
            all(&server, Query::from(MEMBERS))
                .unwrap()
                .iter()
                .all(|member| member.row_uuid() != row),
            "the authority accepted the deletion"
        );
        // The step due next finds her no longer a member.
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(40));
        session.turn(&server, 100);
        session.work();
        let mut steps = 0;
        for _ in 0..6 {
            session
                .client
                .advance_settle_clock(std::time::Duration::from_secs(40));
            steps += session
                .turn(&server, 100)
                .iter()
                .filter(|entry| **entry == ("background", address.clone()))
                .count();
        }
        assert_eq!(steps, 0, "a space she left is retried");
        assert_eq!(deliveries_to(&server, space, &carol.id()), 0);
        session.close();
    });
}

/// Contract: a background step over a space whose accepted root shows no
/// member row of this account (it was removed) has nothing to deliver: the
/// space leaves the queue, and is not retried for the rest of the session
/// as a step that ran before the root was accepted would be.
///
/// ```text
/// alice removes bob ──► bob opens: background step (not a member) ──► done; no retries
/// ```
#[test]
fn a_background_step_over_a_space_left_is_not_retried() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 1);
        let holder = alice.open(&server);
        holder.settle(&server);
        let row = member_row(&server, spaces[0], &bob.id());
        block_on(holder.db.delete(MEMBERS, row, Default::default())).unwrap();
        pump(&server, &holder.db);
        holder.settle(&server);
        holder.close();

        let session = bob.open(&server);
        session.runtime.set_online(true);
        let address = session.address(spaces[0]);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        let mut work = session.turn(&server, 100);
        for _ in 0..6 {
            session
                .client
                .advance_settle_clock(std::time::Duration::from_secs(40));
            work.extend(session.turn(&server, 100));
        }
        let steps = work
            .iter()
            .filter(|entry| **entry == ("background", address.clone()))
            .count();
        assert_eq!(steps, 1, "{work:?}");
        session.close();
    });
}

/// Contract: a retry queued for the background pass before its spaces are
/// listed stays queued when the listing arrives, even for a space the
/// listing leaves out: Carol uses a space she holds no key of and has no
/// delivery for, her first listing fails, and meanwhile her acquisition of
/// that space fails; when the listing succeeds, the space's retry still
/// runs.
///
/// ```text
/// carol ──listing ✗ (retry in 2 s)──► sync: acquire S2 ✗ ──► S2 queued
/// 3 s later ──listing ✓ (no S2)──► background step over S2
/// ```
#[test]
fn a_retry_queued_before_the_background_listing_stays_queued() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, _bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = carol_added_by_a_dead_adder(&server, dir.path(), &alice, spaces[1]);
        let session = carol.open_quiet(&server);
        let used = session.address(spaces[1]);
        session.runtime.set_online(true);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session.client.fail_background_lists_for_test(1);
        session.client.fail_acquisitions_for_test(1);
        session
            .runtime
            .use_space(true, "projects".into(), spaces[1].to_string());
        let work = session.turn(&server, 300);
        assert!(
            work.iter().any(|entry| *entry == ("acquire", used.clone())),
            "{work:?}"
        );
        assert!(
            !work
                .iter()
                .any(|entry| *entry == ("background", used.clone())),
            "{work:?}"
        );
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        let work = session.turn(&server, 300);
        assert!(
            work.iter()
                .any(|entry| *entry == ("background", used.clone())),
            "{work:?}"
        );
        session.close();
    });
}

/// Contract: an idle host retries a failed pass over a space whose members
/// this client changed with no other trigger: the runtime publishes the
/// retry's deadline, and a host that ticks only when asked (a wake, or that
/// deadline coming due) serves the member added.
///
/// ```text
/// alice adds carol ──pass ✗──► deadline in 2 s ──host waits it out──► pass ──► carol served
/// ```
#[test]
fn an_idle_host_is_woken_to_retry_a_failed_member_pass() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, _bob, spaces) = bob_holding(&server, dir.path(), 1);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();
        let session = alice.open(&server);
        session.runtime.set_online(true);
        session.settle(&server);
        let wakes = Rc::new(std::cell::Cell::new(0_usize));
        session.bridge.set_wake(Box::new({
            let wakes = wakes.clone();
            move || wakes.set(wakes.get() + 1)
        }));
        // The host's clock (time it let pass) and the deadline it was last
        // told, on that clock: kept until it fires or is replaced.
        let clock = Rc::new(std::cell::Cell::new(std::time::Duration::ZERO));
        let due = Rc::new(std::cell::Cell::new(None));
        session.bridge.set_store_wake(Some(Box::new({
            let (clock, due) = (clock.clone(), due.clone());
            move |wake| {
                if let StoreWake::Deadline(delay) = wake {
                    due.set(delay.map(|delay| clock.get() + delay));
                }
            }
        })));
        session.client.fail_passes_for_test(1);
        session.add_member(&server, spaces[0], &carol.id());
        // The runtime's clock is held from here, after the setup, and a
        // minute ahead of the real clock the bridge measures deadlines on:
        // however long a loaded machine takes to reach the failing pass,
        // its retry is still ahead when the host is told it.
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(60));
        session.runtime.drive();

        // A host that runs the runtime only when asked: at a wake, or when
        // the deadline it was told comes due. Its network traffic is served
        // as it arrives.
        let mut turns = 0;
        loop {
            pump(&server, &session.db);
            if deliveries_to(&server, spaces[0], &carol.id()) == 1 {
                break;
            }
            if wakes.replace(0) == 0 {
                let at = due
                    .take()
                    .unwrap_or_else(|| panic!("idle with nothing due after {turns} turns"));
                // Its timer fires a little after the deadline, as a real
                // one does (the runtime measures the deadline on the real
                // clock, which runs on while the test holds the runtime's).
                let delay = at.saturating_sub(clock.get()) + std::time::Duration::from_millis(200);
                session.client.advance_settle_clock(delay);
                clock.set(clock.get() + delay);
            }
            turns += 1;
            assert!(turns < 5_000, "carol was not served");
            session.runtime.drive();
        }
        let waited = clock.get();
        assert!(waited >= std::time::Duration::from_secs(2), "{waited:?}");
        session.close();
    });
}

/// Contract: a failed pass over a space whose members this client changed
/// whose turn runs on past the retry's wait is still retried, with nothing
/// else waking the runtime. Its retry, already due when the turn ends, is
/// no deadline the host could be told: the runtime asks for the next tick
/// itself, and a host that ticks only when asked, with no time passing,
/// serves the member added.
///
/// ```text
/// alice adds carol ──pass ✗ (retry in 2 s)──► turn runs on 3 s ──► wake ──► pass ──► carol served
/// ```
#[test]
fn a_failed_member_pass_whose_turn_outlasts_its_wait_is_retried() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, _bob, spaces) = bob_holding(&server, dir.path(), 1);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();
        let session = alice.open(&server);
        session.runtime.set_online(true);
        session.settle(&server);
        let wakes = Rc::new(std::cell::Cell::new(0_usize));
        session.bridge.set_wake(Box::new({
            let wakes = wakes.clone();
            move || wakes.set(wakes.get() + 1)
        }));
        let due = Rc::new(std::cell::Cell::new(None));
        session.bridge.set_store_wake(Some(Box::new({
            let due = due.clone();
            move |wake| {
                if let StoreWake::Deadline(delay) = wake {
                    due.set(delay);
                }
            }
        })));
        session.client.fail_passes_for_test(1);
        session
            .client
            .outlast_next_retry_wait_for_test(std::time::Duration::from_secs(3));
        session.add_member(&server, spaces[0], &carol.id());
        // Held a minute ahead of the bridge's real clock: no deadline comes
        // due on its own while the test runs.
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(60));
        session.runtime.drive();

        // A host that ticks only when asked, and never lets time pass.
        let address = session.address(spaces[0]);
        let mut failed = false;
        let mut ticks = 0;
        loop {
            pump(&server, &session.db);
            let pending = session
                .client
                .pending_member_pass_for_test(&address)
                .unwrap();
            failed |= matches!(pending, Some((1, _)));
            if pending.is_none() && deliveries_to(&server, spaces[0], &carol.id()) == 1 {
                break;
            }
            let asked = wakes.replace(0) > 0 || due.get() == Some(std::time::Duration::ZERO);
            assert!(asked, "the host was not asked to tick after {ticks} ticks");
            ticks += 1;
            assert!(ticks < 5_000, "carol was not served");
            session.runtime.drive();
        }
        assert!(failed, "the first pass did not fail");
        session.close();
    });
}

/// Contract: a failed attempt at the rest of a rotation whose turn runs on
/// past the retry's wait is still retried, with nothing else waking the
/// runtime, as for a member pass: a host that ticks only when asked, with
/// no time passing, sees the member left for the rest served.
///
/// ```text
/// alice ──rotate: successor + 2──► authority          rest: 1 member
/// rest: acquire ✗ ──► 3 s later: acquire ✗ (retry in 4 s) ──► turn runs on 5 s
///     ──► wake ──► rest: 1 delivery
/// ```
#[test]
fn a_failed_rotation_rest_whose_turn_outlasts_its_wait_is_retried() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let settings = EncryptionSettings::default();
        let alice = Returning::new(dir.path(), account(0xa1), 1);
        let mut members = vec![alice.id()];
        for seed in 1..=3 {
            let who = account(seed);
            let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
            let (db, _link) = session(&client, &server, who, &settings, 0x10 + seed, None);
            drive(&server, &[&db], client.ensure_account(&db)).unwrap();
            members.push(account_id(who));
        }
        let session = alice.open(&server);
        session.runtime.set_online(true);
        let space = session.space_of(&server, &members);
        session.settle(&server);
        let address = session.address(space);
        let wakes = Rc::new(std::cell::Cell::new(0_usize));
        session.bridge.set_wake(Box::new({
            let wakes = wakes.clone();
            move || wakes.set(wakes.get() + 1)
        }));
        let due = Rc::new(std::cell::Cell::new(None));
        session.bridge.set_store_wake(Some(Box::new({
            let due = due.clone();
            move |wake| {
                if let StoreWake::Deadline(delay) = wake {
                    due.set(delay);
                }
            }
        })));
        // Held a minute ahead of the bridge's real clock: no deadline comes
        // due on its own while the test runs.
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(60));
        session.client.limit_rotation_first_batch_for_test(2);
        assert_eq!(
            drive(
                &server,
                &[&session.db],
                session.client.rotate(&session.db, &address)
            )
            .unwrap(),
            2
        );
        let [left] =
            <[String; 1]>::try_from(session.client.rotation_rest_for_test(&address).unwrap())
                .unwrap();
        // A first attempt fails, and the rotation's own traffic settles
        // while the rest waits out its retry.
        session.client.fail_acquisitions_for_test(1);
        session.turn(&server, 100);
        assert!(
            matches!(
                session.client.pending_rotation_for_test(&address).unwrap(),
                Some((1, Some(wait))) if wait > std::time::Duration::ZERO
            ),
            "the rest's first attempt did not fail"
        );
        // Its retry fails too, in a turn that runs on past the next wait.
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(3));
        session.client.fail_acquisitions_for_test(1);
        session
            .client
            .outlast_next_retry_wait_for_test(std::time::Duration::from_secs(5));
        wakes.set(0);
        session.runtime.drive();

        // A host that ticks only when asked, and never lets time pass.
        let mut failed = false;
        let mut ticks = 0;
        loop {
            pump(&server, &session.db);
            let pending = session.client.pending_rotation_for_test(&address).unwrap();
            failed |= matches!(pending, Some((2, _)));
            if pending.is_none() {
                break;
            }
            let asked = wakes.replace(0) > 0 || due.get() == Some(std::time::Duration::ZERO);
            assert!(asked, "the host was not asked to tick after {ticks} ticks");
            ticks += 1;
            assert!(ticks < 5_000, "the rest was not served");
            session.runtime.drive();
        }
        assert!(failed, "the rest's retry did not fail");
        assert_eq!(deliveries_to(&server, space, &left), 2);
        session.close();
    });
}

/// Contract: the rest of a fresh rotation needs no unrelated wake. The app
/// rotates a space with three other members through the runtime's own
/// call, its own batch cut to two deliveries (as 101 members would leave
/// one at the release's batch of 100); a host that ticks only when the
/// runtime asks (a wake, or a deadline that comes due) still sees the
/// member left for the rest served, with nothing else happening.
///
/// ```text
/// app ──keysRotate (3 members)──► successor + 2 deliveries
/// host ticks only on the runtime's wakes ──► rest: 1 delivery
/// ```
#[test]
fn the_rest_of_a_fresh_rotation_is_served_without_an_unrelated_wake() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let settings = EncryptionSettings::default();
        let alice = Returning::new(dir.path(), account(0xa1), 1);
        let mut members = vec![alice.id()];
        for seed in 1..=3 {
            let who = account(seed);
            let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
            let (db, _link) = session(&client, &server, who, &settings, 0x10 + seed, None);
            drive(&server, &[&db], client.ensure_account(&db)).unwrap();
            members.push(account_id(who));
        }
        let session = alice.open(&server);
        let space = session.space_of(&server, &members);
        session.settle(&server);
        let address = session.address(space);

        let wakes = Rc::new(std::cell::Cell::new(0_usize));
        session.bridge.set_wake(Box::new({
            let wakes = wakes.clone();
            move || wakes.set(wakes.get() + 1)
        }));
        let due = Rc::new(std::cell::Cell::new(None));
        session.bridge.set_store_wake(Some(Box::new({
            let due = due.clone();
            move |wake| {
                if let StoreWake::Deadline(delay) = wake {
                    due.set(delay);
                }
            }
        })));
        session.client.limit_rotation_first_batch_for_test(2);
        // The app's call, as a host makes it: driven to its end, then one
        // drive of the runtime.
        let mut call = session.runtime.call_driven(
            "keysRotate".into(),
            serde_json::json!({ "table": "projects", "id": space.to_string() }),
        );
        let delivered = drive(&server, &[&session.db], async {
            loop {
                if let std::task::Poll::Ready(result) = futures::poll!(call.as_mut()) {
                    break result;
                }
                futures::pending!();
            }
        })
        .unwrap();
        assert_eq!(delivered["delivered"], 2);
        let [left] =
            <[String; 1]>::try_from(session.client.rotation_rest_for_test(&address).unwrap())
                .unwrap();

        // A host that ticks only when asked.
        let mut ticks = 0;
        while !session
            .client
            .rotation_rest_for_test(&address)
            .unwrap()
            .is_empty()
        {
            let asked = wakes.replace(0) > 0 || due.get() == Some(std::time::Duration::ZERO);
            assert!(asked, "the host was not asked to tick after {ticks} ticks");
            ticks += 1;
            assert!(ticks < 5_000, "the rest was not served");
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
            block_on(session.db.tick()).unwrap();
            session.runtime.drive();
        }
        assert_eq!(deliveries_to(&server, space, &left), 2);
        session.close();
    });
}

/// Contract: when a batch of an older rotation's rest fails after a newer
/// rotation replaced that rest, the newer rest is still served with
/// nothing else waking the runtime. The failure is the older rotation's,
/// so the newer rest counts no failure and waits for no retry; a host that
/// ticks only when the runtime asks still sees it served.
///
/// ```text
/// alice ──rotate v1──► authority                  rest: [bob] (v1)
/// turn: v1 batch ✗ (held before its outcome)
/// app ──keysRotate v2──► authority                rest: [bob] (v2)
/// turn ends ──► wake ──► v2 batch: bob
/// ```
#[test]
fn a_newer_rest_is_served_after_an_older_batch_fails_against_it() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let settings = EncryptionSettings::default();
        let alice = Returning::new(dir.path(), account(0xa1), 1);
        let who = account(0xb0);
        let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
        let (db, _link) = session(&client, &server, who, &settings, 0x20, None);
        drive(&server, &[&db], client.ensure_account(&db)).unwrap();
        let bob = account_id(who);
        let session = alice.open(&server);
        let space = session.space_of(&server, &[alice.id(), bob.clone()]);
        session.settle(&server);
        let address = session.address(space);
        let wakes = Rc::new(std::cell::Cell::new(0_usize));
        session.bridge.set_wake(Box::new({
            let wakes = wakes.clone();
            move || wakes.set(wakes.get() + 1)
        }));
        let due = Rc::new(std::cell::Cell::new(None));
        session.bridge.set_store_wake(Some(Box::new({
            let due = due.clone();
            move |wake| {
                if let StoreWake::Deadline(delay) = wake {
                    due.set(delay);
                }
            }
        })));

        // v1 leaves Bob for its rest; the runtime's turn takes it, and its
        // batch fails and waits before its outcome is applied.
        session.client.limit_rotation_first_batch_for_test(0);
        assert_eq!(
            drive(
                &server,
                &[&session.db],
                session.client.rotate(&session.db, &address)
            )
            .unwrap(),
            0
        );
        session.client.fail_rotation_batches_for_test(1);
        session.client.hold_rotation_batches_for_test(true);
        let mut turns = 0;
        while !session.client.rotation_batch_held_for_test() {
            session.runtime.drive();
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
            turns += 1;
            assert!(turns < 2_000, "v1's batch never ran");
        }

        // v2, the app's call, replaces the rest; then v1's batch goes on.
        let before = deliveries_to(&server, space, &bob);
        assert_eq!(
            drive(
                &server,
                &[&session.db],
                session.client.rotate(&session.db, &address)
            )
            .unwrap(),
            0
        );
        assert_eq!(
            session.client.rotation_rest_for_test(&address).unwrap(),
            std::slice::from_ref(&bob)
        );
        session.client.hold_rotation_batches_for_test(false);
        wakes.set(0);
        due.set(None);
        session.runtime.drive();

        // A host that ticks only when asked.
        let mut ticks = 0;
        while !session
            .client
            .rotation_rest_for_test(&address)
            .unwrap()
            .is_empty()
        {
            let asked = wakes.replace(0) > 0 || due.get() == Some(std::time::Duration::ZERO);
            assert!(asked, "the host was not asked to tick after {ticks} ticks");
            ticks += 1;
            assert!(ticks < 5_000, "the rest was not served");
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
            block_on(session.db.tick()).unwrap();
            session.runtime.drive();
        }
        assert_eq!(deliveries_to(&server, space, &bob), before + 1);
        session.close();
    });
}

/// Contract: a rotation that stores its rest after a background pass found
/// the same rest again keeps that pass's claim on it, so the rest's members
/// get one delivery from this device. Alice's rotation v1 delivers to one
/// member first (Bob, say) and leaves the other (Carol) to its rest; before
/// it has stored the rest, Bob delivers v1 to Carol, and Alice's background
/// pass finds the rest (Carol, with no delivery of v1 from Alice) and
/// starts Carol's batch. v1 then stores its rest, and another finisher
/// leaves it to the batch in flight.
///
/// ```text
/// alice ──rotate v1, v1→bob──► authority     (v1 has not stored its rest)
/// bob ──v1→carol──► authority
/// alice background pass: rest [carol] ──v1→carol, in flight
/// v1 stores rest [carol] ──another finisher: batch in flight, nothing sent
/// ```
#[test]
fn a_rotation_storing_its_rest_keeps_a_batch_in_flight() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let alice = Returning::new(dir.path(), account(0xa1), 1);
        let members = [
            Returning::new(dir.path(), account(0xb0), 2),
            Returning::new(dir.path(), account(0xc0), 3),
        ];
        for member in &members {
            member.open(&server).close();
        }
        let holder = alice.open(&server);
        let space = holder.space_of(&server, &[alice.id(), members[0].id(), members[1].id()]);
        holder.settle(&server);
        holder.close();
        for member in &members {
            let session = member.open(&server);
            assert_eq!(session.notes(&server, space), 1);
            session.close();
        }
        let held = |member: &Returning| deliveries_to(&server, space, &member.id());
        let before = [held(&members[0]), held(&members[1])];

        let session = alice.open_quiet(&server);
        let address = session.address(space);
        let successors = || all(&server, Query::from("__e2ee_space_successors")).unwrap();
        session.client.limit_rotation_first_batch_for_test(1);
        let mut v1 = Box::pin(session.client.rotate(&session.db, &address));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        let mut turns = 0;
        while successors().is_empty() {
            assert!(
                v1.as_mut().poll(&mut cx).is_pending(),
                "v1 finished before its commit reached the authority"
            );
            block_on(session.db.tick()).unwrap();
            block_on(server.tick()).unwrap();
            turns += 1;
            assert!(turns < 2_000, "v1 never reached the authority");
        }
        // The first batch's member is Bob, the rest's Carol.
        let (bob, carol, carol_before) = if held(&members[0]) > before[0] {
            (&members[0], &members[1], before[1])
        } else {
            (&members[1], &members[0], before[0])
        };
        assert_eq!(held(carol), carol_before, "v1's first batch served both");
        bob.open(&server).close();
        assert_eq!(
            held(carol),
            carol_before + 1,
            "bob did not deliver v1 to carol"
        );

        session.client.hold_rotation_batches_for_test(true);
        session.drive_until(&server, |_| session.client.rotation_batch_held_for_test());
        assert_eq!(held(carol), carol_before + 2, "no batch of the found rest");

        assert_eq!(drive(&server, &[&session.db], v1).unwrap(), 1);
        assert_eq!(
            session.client.rotation_rest_for_test(&address).unwrap(),
            [carol.id()]
        );
        session.client.hold_rotation_batches_for_test(false);
        assert_eq!(
            drive(
                &server,
                &[&session.db],
                session
                    .client
                    .finish_rotation_for_test(&session.db, &address)
            )
            .unwrap(),
            0,
            "a second batch of the rest went out while the first was in flight"
        );
        pump(&server, &session.db);
        assert_eq!(held(carol), carol_before + 2);
        session.settle(&server);
        assert!(
            session
                .client
                .rotation_rest_for_test(&address)
                .unwrap()
                .is_empty()
        );
        session.close();
    });
}

/// Bob holds two versions of S1 (alice rotated it once while he was
/// away and he acquired it), and S2's first. Alice then rotates S1 again
/// and makes S3 for him while he is away.
fn bob_holding_older_versions(
    server: &Db,
    dir: &Path,
) -> (Returning, Returning, Vec<uuid::Uuid>, uuid::Uuid) {
    let (alice, bob, spaces) = bob_holding(server, dir, 2);
    let rotate = |space: uuid::Uuid| {
        let session = alice.open(server);
        let address = session.address(space);
        drive(
            server,
            &[&session.db],
            session.client.rotate(&session.db, &address),
        )
        .unwrap();
        session.write_note(server, space);
        session.settle(server);
        session.close();
    };
    rotate(spaces[0]);
    let session = bob.open(server);
    assert_eq!(session.notes(server, spaces[0]), 2);
    session.close();
    rotate(spaces[0]);
    let holder = alice.open_quiet(server);
    let fresh = holder.space_of(server, &[alice.id(), bob.id()]);
    drive(
        server,
        &[&holder.db],
        holder.client.deliver_keys(&holder.db),
    )
    .unwrap();
    pump(server, &holder.db);
    holder.close();
    (alice, bob, spaces, fresh)
}

/// Every delivery to `account` on the authority, unfiltered.
fn every_delivery_to(server: &Db, account: &str) -> Vec<jazz::db::CurrentRow> {
    all(
        server,
        Query::from(DELIVERIES).filter(eq(
            col("recipientAccountId"),
            lit(Value::Uuid(account.parse().unwrap())),
        )),
    )
    .unwrap()
}

/// A delivery's space and version.
fn delivery_of(row: &jazz::db::CurrentRow) -> (String, String, String) {
    let cell = |name: &str| match row.cell(name) {
        Some(Value::Uuid(id)) => id.to_string(),
        other => panic!("{name}: {other:?}"),
    };
    (cell("scopeId"), cell("identifier"), cell("keyEpochId"))
}

/// The deliveries the runtime uses, by the rules it acts on, written out
/// here on their own: its listing counts a delivery of a version this
/// device does not hold, and a held root's deepest version is the one
/// whose deliveries can still change what it holds.
fn used_by_the_runtime(
    client: &E2eeClient,
    every: &[jazz::db::CurrentRow],
) -> BTreeSet<(String, String, String)> {
    client.with_held(|held| {
        let mut holds: BTreeSet<(String, String, String)> = BTreeSet::new();
        let mut deepest: BTreeSet<(String, String, String)> = BTreeSet::new();
        for root in held.spaces() {
            let address = root.address();
            let key = |epoch: &str| {
                (
                    address.scope_id.clone(),
                    address.identifier.clone(),
                    epoch.to_owned(),
                )
            };
            for (depth, _) in root.held() {
                holds.insert(key(root.epoch_at(depth).unwrap()));
            }
            if let Some((depth, _)) = root.held().last() {
                deepest.insert(key(root.epoch_at(depth).unwrap()));
            }
        }
        every
            .iter()
            .map(delivery_of)
            .filter(|delivery| !holds.contains(delivery) || deepest.contains(delivery))
            .collect()
    })
}

/// Contract: the deliveries the runtime asks for never leave out one it
/// uses: every delivery of a version it does not hold, and of each held
/// root's deepest version, is in what it asks for; only deliveries of the
/// older versions it holds are left out.
#[test]
fn the_deliveries_asked_for_include_every_one_the_runtime_uses() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, bob, _spaces, _fresh) = bob_holding_older_versions(&server, dir.path());
        let every = every_delivery_to(&server, &bob.id());
        // Before this session acquires anything, then once it holds every
        // version.
        let session = bob.open_quiet(&server);
        for _ in 0..2 {
            let asked: BTreeSet<_> = all(&server, session.client.own_deliveries().unwrap())
                .unwrap()
                .iter()
                .map(delivery_of)
                .collect();
            let every_one: BTreeSet<_> = every.iter().map(delivery_of).collect();
            assert!(asked.is_subset(&every_one));
            let used = used_by_the_runtime(&session.client, &every);
            let missing: Vec<_> = used.difference(&asked).collect();
            assert!(missing.is_empty(), "left out: {missing:?}");
            assert!(
                asked.len() < every_one.len(),
                "the older held versions are left out: {} of {}",
                asked.len(),
                every_one.len()
            );
            session.settle(&server);
        }
        session.close();
    });
}

/// Contract: beside the older versions it holds, a delivery made while
/// the app was closed (a new version of a held space, a new space) is
/// still acquired with no read asking.
///
/// ```text
/// bob   holds S1 v0, v1 (v0's delivery is no longer asked for)
/// alice ──rotates S1 to v2, makes S3 for bob──► bob is away
/// bob   ──opens: acquires S1 v2 and S3
/// ```
#[test]
fn a_delivery_made_while_closed_is_acquired_beside_settled_versions() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, bob, spaces, fresh) = bob_holding_older_versions(&server, dir.path());
        let session = bob.open_quiet(&server);
        let rotated = session.address(spaces[0]);
        let made = session.address(fresh);
        session.drive_until(&server, |work| {
            [&rotated, &made]
                .iter()
                .all(|space| work.contains(&("acquire", (*space).clone())))
        });
        session.settle(&server);
        assert_eq!(session.notes(&server, spaces[0]), 3);
        assert_eq!(session.notes(&server, fresh), 1);
        session.close();
    });
}

/// Contract: a device that holds older versions is not sent their
/// deliveries: a new database file for the same device (its held keys
/// kept) stores, after a session, no delivery of an older version it
/// holds, while it still stores the deepest's.
#[test]
fn deliveries_of_older_held_versions_are_not_sent() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, bob, spaces, _fresh) = bob_holding_older_versions(&server, dir.path());
        bob.open(&server).close();
        let anew = Returning {
            path: dir.path().join("bob-anew.db"),
            store: bob.store.clone(),
            ..bob
        };
        let session = anew.open(&server);
        let every = every_delivery_to(&server, &anew.id());
        let used = used_by_the_runtime(&session.client, &every);
        let stored: BTreeSet<_> = all(
            &session.db,
            Query::from(DELIVERIES).filter(eq(
                col("recipientAccountId"),
                lit(Value::Uuid(anew.id().parse().unwrap())),
            )),
        )
        .unwrap()
        .iter()
        .map(delivery_of)
        .collect();
        let settled: Vec<_> = every
            .iter()
            .map(delivery_of)
            .filter(|delivery| !used.contains(delivery))
            .collect();
        assert_eq!(settled.len(), 2, "S1's v0 and v1: {settled:?}");
        let sent: Vec<_> = settled.iter().filter(|d| stored.contains(*d)).collect();
        assert!(sent.is_empty(), "sent: {sent:?}");
        let rotated = session.address(spaces[0]);
        assert!(
            stored
                .iter()
                .any(|(_, identifier, _)| *identifier == rotated.identifier),
            "the deepest version's delivery is stored: {stored:?}"
        );
        session.close();
    });
}

/// Contract: a device that holds every version of its spaces acquires
/// nothing when it opens again: no delivery to it is of a version it does
/// not hold, so the background pass marks no space as newer.
#[test]
fn a_device_holding_every_version_acquires_nothing_at_reopen() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, bob, _spaces, _fresh) = bob_holding_older_versions(&server, dir.path());
        let session = bob.open(&server);
        session.work();
        session.close();
        let session = bob.open(&server);
        let every = every_delivery_to(&server, &bob.id());
        let held: BTreeSet<_> = session.client.with_held(|held| {
            held.spaces()
                .iter()
                .flat_map(|root| {
                    root.held()
                        .map(|(depth, _)| {
                            let address = root.address();
                            (
                                address.scope_id.clone(),
                                address.identifier.clone(),
                                root.epoch_at(depth).unwrap().to_owned(),
                            )
                        })
                        .collect::<Vec<_>>()
                })
                .collect()
        });
        let unheld: Vec<_> = every
            .iter()
            .map(delivery_of)
            .filter(|delivery| !held.contains(delivery))
            .collect();
        assert!(unheld.is_empty(), "{unheld:?}");
        let work = session.work();
        assert!(!work.iter().any(|(kind, _)| *kind == "acquire"), "{work:?}");
        session.close();
    });
}

/// Alice's `spaces` one-row spaces, each with her as its only member, and
/// her device that opened once since.
fn alice_alone_holding(server: &Db, dir: &Path, spaces: usize) -> (Returning, Vec<uuid::Uuid>) {
    let alice = Returning::new(dir, account(0xa1), 1);
    let session = alice.open(server);
    let created = (0..spaces)
        .map(|_| session.space_of(server, &[alice.id()]))
        .collect();
    session.settle(server);
    session.close();
    (alice, created)
}

/// The account rows a reopen of Alice's device is shipped: her one row in
/// each of these tables, once per read of her public account.
const ACCOUNT_TABLES: [&str; 3] = [
    "__e2ee_account_keys",
    "__e2ee_device_keys",
    "__e2ee_account_roots",
];

/// Contract: a returning device's background pass reads the accounts its
/// spaces name once per batch of spaces, not once per space (protocol
/// §3.4): its spaces share one transaction, whose read set still holds
/// each account the batch reads. Alice holds 32 spaces, so 2 batches; the
/// session's own account reads add 3. A reopen is shipped each of her
/// account rows 5 times, where a transaction per space ships it 35 times,
/// and the rows it is shipped stay under 3.5 KB per space (about 3 KB:
/// each space's root and member rows, and the accounts once per batch;
/// about 7.6 KB with a transaction per space).
///
/// ```text
/// alice ──32 spaces, alone──► server
/// alice ──reopen: 2 batches of 16──► each account row shipped 3 + 2 times
/// ```
#[test]
fn a_reopen_reads_each_account_once_per_batch_of_spaces() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, spaces) = alice_alone_holding(&server, dir.path(), 32);
        for reopen in 0..2 {
            count_shipped_rows();
            let session = alice.open(&server);
            let shipped = shipped_rows();
            let (_, background) = split(session.work());
            assert_eq!(background.len(), 32, "reopen {reopen}");
            for table in ACCOUNT_TABLES {
                assert_eq!(
                    shipped.get(table).map(|(rows, _)| *rows),
                    Some(5),
                    "reopen {reopen}: {table}: {shipped:?}"
                );
            }
            // Her device's two published post-quantum keys.
            assert_eq!(
                shipped.get("__e2ee_commitments").map(|(rows, _)| *rows),
                Some(10),
                "reopen {reopen}: {shipped:?}"
            );
            let (_, bytes) = shipped["Rows"];
            assert!(
                bytes / spaces.len() < 3_500,
                "reopen {reopen}: {} B of rows per space: {shipped:?}",
                bytes / spaces.len()
            );
            session.close();
        }
    });
}

/// Contract: a space whose pass fails in a batch holds back no other
/// space's deliveries: the batch writes nothing, every space of it runs its
/// own step, and only the failing one fails.
///
/// ```text
/// alice ──adds carol to S1, S2, S3, then dies
/// bob   ──background steps [S1 ✕, S2, S3]──► carol served in S2 and S3; S1 failed
/// ```
#[test]
fn a_space_failing_in_a_batch_holds_back_no_other_spaces_deliveries() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();
        let adder = alice.open_quiet(&server);
        for space in &spaces {
            adder.add_member(&server, *space, &carol.id());
        }
        adder.close();

        let session = bob.open_quiet(&server);
        let addresses: Vec<_> = spaces.iter().map(|space| session.address(*space)).collect();
        session
            .client
            .fail_passes_of_for_test(Some(&addresses[0]))
            .unwrap();
        let outcomes = drive(
            &server,
            &[&session.db],
            session
                .client
                .background_steps_for_test(&session.db, &addresses),
        )
        .unwrap();
        assert!(matches!(outcomes[0], Some(Err(_))), "{outcomes:?}");
        assert!(matches!(outcomes[1], Some(Ok(true))), "{outcomes:?}");
        assert!(matches!(outcomes[2], Some(Ok(true))), "{outcomes:?}");
        pump(&server, &session.db);
        assert_eq!(deliveries_to(&server, spaces[0], &carol.id()), 0);
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 1);
        assert_eq!(deliveries_to(&server, spaces[2], &carol.id()), 1);
        session.close();
    });
}

/// Contract: offline, every space of a batch fails with the offline
/// reason, as a single space's step does (jazz#6648).
#[test]
fn offline_every_space_of_a_batch_fails_with_the_offline_reason() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let session = bob.open_quiet(&server);
        let addresses: Vec<_> = spaces.iter().map(|space| session.address(*space)).collect();
        session.client.set_online(false);
        let outcomes = drive(
            &server,
            &[&session.db],
            session
                .client
                .background_steps_for_test(&session.db, &addresses),
        )
        .unwrap();
        assert_eq!(outcomes.len(), 3);
        for outcome in &outcomes {
            let error = outcome
                .as_ref()
                .expect("run")
                .as_ref()
                .expect_err("offline");
            assert!(
                error.to_string().contains("this client is offline"),
                "{outcomes:?}"
            );
        }
        session.close();
    });
}

/// Bob's background pass over three spaces carol was added to, the space
/// at `stalled` stalling in every pass, on the held clock: rounds that
/// pass each space's bound and back-off. What carol got, per space, and
/// the `delivery-failed` reasons told, per space.
fn serve_with_one_space_stalled(stalled: usize) -> (Vec<usize>, Vec<Vec<String>>) {
    {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 3);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();
        let adder = alice.open_quiet(&server);
        for space in &spaces {
            adder.add_member(&server, *space, &carol.id());
        }
        adder.close();

        let session = bob.open_quiet(&server);
        let addresses: Vec<_> = spaces.iter().map(|space| session.address(*space)).collect();
        let heard = observe_reports(&session.client);
        session
            .client
            .advance_settle_clock(std::time::Duration::ZERO);
        session
            .client
            .stall_passes_of_for_test(Some(&addresses[stalled]))
            .unwrap();
        session.turn(&server, 200);
        for _ in 0..6 {
            for wait in [16, 70] {
                session
                    .client
                    .advance_settle_clock(std::time::Duration::from_secs(wait));
                session.turn(&server, 200);
            }
        }
        let served = spaces
            .iter()
            .map(|space| deliveries_to(&server, *space, &carol.id()))
            .collect();
        let told = addresses
            .iter()
            .map(|address| delivery_failures(&heard, address))
            .collect();
        session.close();
        (served, told)
    }
}

/// Contract: a space whose pass stalls in a batch of the background pass
/// fails alone at its bound: every other space of the batch is served,
/// and only the stalled one is told `delivery-failed`.
///
/// Revert check: charging the batch's time to every step and failing the
/// whole batch at the bound (`b5a0afa4dc`) serves carol nothing in the
/// spaces batched with the stalled one (`[0, 0, 0]`, `[1, 0, 0]`) and tells
/// each of them `delivery-failed`.
#[test]
fn a_space_stalling_in_a_batch_fails_alone_and_the_others_are_served() {
    within(|| {
        for stalled in [0, 1] {
            let (served, told) = serve_with_one_space_stalled(stalled);
            let mut expected = vec![1, 1, 1];
            expected[stalled] = 0;
            assert_eq!(served, expected, "space {stalled} stalled");
            for (at, reasons) in told.iter().enumerate() {
                if at == stalled {
                    assert!(
                        reasons.iter().any(|reason| reason.contains("15 s bound")),
                        "space {stalled} stalled: {told:?}"
                    );
                } else {
                    assert!(reasons.is_empty(), "space {stalled} stalled: {told:?}");
                }
            }
        }
    });
}

/// Contract: a batch ends at the first space that writes deliveries, so a
/// transaction writes at most one space's: that space's own step goes on
/// with it, and the spaces after it are not run.
///
/// Revert check: without the batch's end at a space that wrote, the
/// second space is run in the same transaction (`Some`).
#[test]
fn a_batch_ends_at_the_first_space_that_writes() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (alice, bob, spaces) = bob_holding(&server, dir.path(), 2);
        let carol = Returning::new(dir.path(), account(0xc0), 3);
        carol.open(&server).close();
        let adder = alice.open_quiet(&server);
        for space in &spaces {
            adder.add_member(&server, *space, &carol.id());
        }
        adder.close();

        let session = bob.open_quiet(&server);
        let addresses: Vec<_> = spaces.iter().map(|space| session.address(*space)).collect();
        let outcomes = drive(
            &server,
            &[&session.db],
            session
                .client
                .background_steps_for_test(&session.db, &addresses),
        )
        .unwrap();
        assert!(matches!(outcomes[0], Some(Ok(true))), "{outcomes:?}");
        assert!(outcomes[1].is_none(), "{outcomes:?}");
        pump(&server, &session.db);
        assert_eq!(deliveries_to(&server, spaces[0], &carol.id()), 1);
        assert_eq!(deliveries_to(&server, spaces[1], &carol.id()), 0);
        session.close();
    });
}

/// Bob's session over three spaces carol was added to, not yet run, on the
/// held clock: the server, carol, the spaces and their addresses.
fn bob_owing_carol_three(
    server: &Db,
    dir: &Path,
) -> (Returning, Opened, Vec<uuid::Uuid>, Vec<SpaceAddress>) {
    let (alice, bob, spaces) = bob_holding(server, dir, 3);
    let carol = Returning::new(dir, account(0xc0), 3);
    carol.open(server).close();
    let adder = alice.open_quiet(server);
    for space in &spaces {
        adder.add_member(server, *space, &carol.id());
    }
    adder.close();
    let session = bob.open_quiet(server);
    let addresses = spaces.iter().map(|space| session.address(*space)).collect();
    session
        .client
        .advance_settle_clock(std::time::Duration::ZERO);
    (carol, session, spaces, addresses)
}

/// Contract: a batch whose transaction never begins (it never gets the
/// write lock, say) fails its first space at its bound, which is told and
/// runs alone from then on, as a single step charged with that wait is:
/// the batch does not time out over and over with no space failing.
///
/// Revert check: without the first space charged from the batch's start,
/// each timeout fails no step and puts every one back: carol is served
/// nothing and no `delivery-failed` is told.
#[test]
fn a_batch_that_never_begins_fails_its_first_space_at_its_bound() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (carol, session, spaces, addresses) = bob_owing_carol_three(&server, dir.path());
        let heard = observe_reports(&session.client);
        session.client.stall_batches_for_test(true);
        session.turn(&server, 200);
        for _ in 0..6 {
            for wait in [16, 70] {
                session
                    .client
                    .advance_settle_clock(std::time::Duration::from_secs(wait));
                session.turn(&server, 200);
            }
        }
        let told: Vec<_> = addresses
            .iter()
            .map(|address| delivery_failures(&heard, address))
            .collect();
        assert!(
            told.iter()
                .flatten()
                .any(|reason| reason.contains("15 s bound")),
            "{told:?}"
        );
        let served: Vec<_> = spaces
            .iter()
            .map(|space| deliveries_to(&server, *space, &carol.id()))
            .collect();
        assert_eq!(served, [1, 1, 1], "{told:?}");
        session.close();
    });
}

/// Contract: a space that ran past its bound in a batch runs alone from
/// then on: it never joins a batch again, even when other spaces are due
/// with it.
///
/// Revert check: without the step marked to run alone, the stalled space
/// is batched again with the failing one once both are due.
#[test]
fn a_space_that_stalled_never_joins_a_batch_again() {
    within(|| {
        let server = secure_authority_with(&EncryptionSettings::default(), None);
        let dir = tempfile::tempdir().unwrap();
        let (_carol, session, _spaces, addresses) = bob_owing_carol_three(&server, dir.path());
        let heard = observe_reports(&session.client);
        session
            .client
            .stall_passes_of_for_test(Some(&addresses[0]))
            .unwrap();
        // Due again and again, with its back-off: a step to batch with.
        session
            .client
            .fail_passes_of_for_test(Some(&addresses[1]))
            .unwrap();
        session.turn(&server, 200);
        session
            .client
            .advance_settle_clock(std::time::Duration::from_secs(16));
        session.turn(&server, 200);
        assert!(
            delivery_failures(&heard, &addresses[0])
                .iter()
                .any(|reason| reason.contains("15 s bound")),
            "the stalled space failed at its bound"
        );
        session.client.take_batched_for_test();
        let mut work = Vec::new();
        for _ in 0..4 {
            for wait in [16, 70] {
                session
                    .client
                    .advance_settle_clock(std::time::Duration::from_secs(wait));
                work.extend(session.turn(&server, 200));
            }
        }
        assert!(
            work.contains(&("background", addresses[0].clone())),
            "the stalled space runs again: {work:?}"
        );
        let batched = session.client.take_batched_for_test();
        assert!(!batched.contains(&addresses[0]), "batched: {batched:?}");
        session.close();
    });
}
