//! Delivery compaction against a real authority with the system tables:
//! the rotation's author removes the deliveries of the version it replaced
//! once its delivery pass has nothing left to deliver, any member clears
//! older versions with `compact`, and a member never loses a key it could
//! obtain before. Every test runs on system policies version 2, the first
//! that lets members delete a superseded delivery, but the last two, which
//! check what a client does on another version. Each runs on its own thread
//! with a time limit.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use common::*;
use jazz::db::{Db, Outcome, SyncMessage, WireError, block_on};
use jazz::e2ee::{EncryptionSettings, SpaceAddress};
use jazz::ids::AuthorSubject;
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::PolicyExpr;
use jazz::tools::deployment::artifact::system_tables::{
    COMPACTION_SYSTEM_POLICIES, MEMBERS, SPACE_DELIVERIES, SPACE_SUCCESSORS, SPACES,
    derive_e2ee_policies, with_e2ee_fragment,
};
use jazz_e2ee::OsRandom;
use jazz_e2ee::protocol::space::members::DELIVERY_BATCH;
use jazz_e2ee::registry::Registry;
use jazz_e2ee_client::{
    AccountStatus, ClientConfig, ClientError, Compaction, E2eeClient, MemoryStore, PendingApproval,
    PrivateStore, Report,
};

/// The app's encryption settings on the system policies version that lets
/// members delete superseded deliveries: every test here runs on it.
fn compacting() -> EncryptionSettings {
    EncryptionSettings {
        system_policies: COMPACTION_SYSTEM_POLICIES,
        ..Default::default()
    }
}

/// Runs `test` on its own thread; a hang fails after five minutes, saying so.
fn within(test: impl FnOnce() + Send + 'static) {
    let (done, finished) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    match finished.recv_timeout(std::time::Duration::from_secs(300)) {
        Ok(()) => thread.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => thread.join().unwrap(),
        Err(_) => panic!("the test did not finish in five minutes: something waited forever"),
    }
}

/// One device of an account: its runtime and its client database.
struct Device {
    who: AuthorSubject,
    client: E2eeClient,
    db: Db,
    _link: jazz::db::Upstream,
}

fn device_on(server: &Db, who: AuthorSubject, store: Rc<dyn PrivateStore>, node: u8) -> Device {
    let settings = compacting();
    let client = open_account(store, who, settings.clone(), None);
    let (db, link) = session(&client, server, who, &settings, node, None);
    Device {
        who,
        client,
        db,
        _link: link,
    }
}

/// An active device of `who`, founding the account the first time.
fn active(server: &Db, who: AuthorSubject, node: u8) -> Device {
    let device = device_on(server, who, Rc::new(MemoryStore::new()), node);
    assert_eq!(device.status(server, &[]), AccountStatus::Active);
    device
}

impl Device {
    fn id(&self) -> String {
        account_id(self.who)
    }

    fn status(&self, server: &Db, others: &[&Device]) -> AccountStatus {
        let mut dbs: Vec<&Db> = vec![&self.db];
        dbs.extend(others.iter().map(|device| &device.db));
        drive(server, &dbs, self.client.ensure_account(&self.db)).unwrap()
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

    fn rotate(&self, server: &Db, space: uuid::Uuid) -> usize {
        drive(
            server,
            &[&self.db],
            self.client.rotate(&self.db, &self.address(space)),
        )
        .unwrap()
    }

    /// This device's delivery pass over `space`, as at start or when the
    /// app asks: how many deliveries it wrote.
    fn pass(&self, server: &Db, space: uuid::Uuid) -> Result<usize, ClientError> {
        drive(
            server,
            &[&self.db],
            deliver_for(&self.client, &self.db, &self.address(space)),
        )
    }

    fn compact(&self, server: &Db, space: uuid::Uuid) -> Result<Compaction, ClientError> {
        drive(
            server,
            &[&self.db],
            self.client.compact(&self.db, &self.address(space)),
        )
    }

    fn write(&self, server: &Db, space: uuid::Uuid, body: &str) {
        drive(
            server,
            &[&self.db],
            host_write(&self.client, &self.db, async || {
                self.db
                    .insert("notes", note(space, body), Default::default())
                    .await
            }),
        )
        .unwrap();
        pump(server, &self.db);
    }

    /// The bodies of `space`'s notes this device reads.
    fn bodies(&self, server: &Db, space: uuid::Uuid) -> BTreeSet<String> {
        let query = Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(space))));
        let prepared = self.db.prepare_query(&query).unwrap();
        let stream = block_on(self.db.subscribe(&prepared, Default::default())).unwrap();
        pump(server, &self.db);
        let rows = drive(
            server,
            &[&self.db],
            host_read(&self.client, &self.db, async || {
                self.db.all(&prepared, local()).await
            }),
        )
        .unwrap();
        drop(stream);
        rows.iter()
            .map(|row| match row.cell("body") {
                Some(Value::String(body)) => body,
                other => panic!("a note this device cannot read: {other:?}"),
            })
            .collect()
    }
}

/// A project `creator` made, with its creator's member row.
fn new_project(server: &Db, creator: &Device) -> uuid::Uuid {
    let space = project(&creator.db, "plans");
    pump(server, &creator.db);
    add_member(server, creator, space, &creator.id());
    space
}

/// A member row of `space` for `account`, written by the authority.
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
}

fn remove_member(server: &Db, space: uuid::Uuid, account: &str) {
    let account = Value::Uuid(uuid::Uuid::parse_str(account).unwrap());
    let row = all(
        server,
        Query::from(MEMBERS)
            .filter(eq(col("identifier"), lit(Value::Uuid(space))))
            .filter(eq(col("accountId"), lit(account))),
    )
    .unwrap()
    .into_iter()
    .next()
    .unwrap()
    .row_uuid();
    block_on(server.delete(MEMBERS, row, Default::default())).unwrap();
}

/// The space's versions in chain order: the root's epoch, then each
/// successor's.
fn versions(server: &Db, space: uuid::Uuid) -> Vec<Value> {
    let of = |table| {
        all(
            server,
            Query::from(table).filter(eq(col("identifier"), lit(Value::Uuid(space)))),
        )
        .unwrap()
    };
    let roots = of(SPACES);
    assert_eq!(roots.len(), 1);
    let mut chain = vec![roots[0].cell("epochId").unwrap()];
    let successors = of(SPACE_SUCCESSORS);
    while let Some(next) = successors
        .iter()
        .find(|row| row.cell("predecessor").as_ref() == chain.last())
    {
        chain.push(next.cell("epochId").unwrap());
    }
    assert_eq!(chain.len(), successors.len() + 1);
    chain
}

/// The live deliveries of `space` on the authority, by version in chain
/// order: each version's recipients.
fn live(server: &Db, space: uuid::Uuid) -> Vec<BTreeSet<String>> {
    let rows = all(
        server,
        Query::from(SPACE_DELIVERIES).filter(eq(col("identifier"), lit(Value::Uuid(space)))),
    )
    .unwrap();
    let versions = versions(server, space);
    let mut out = vec![BTreeSet::new(); versions.len()];
    for row in rows {
        let at = versions
            .iter()
            .position(|epoch| Some(epoch) == row.cell("keyEpochId").as_ref())
            .expect("a delivery of a version of the chain");
        let Some(Value::Uuid(recipient)) = row.cell("recipientAccountId") else {
            panic!("a delivery without a recipient");
        };
        assert!(
            out[at].insert(recipient.to_string()),
            "one delivery per recipient and version"
        );
    }
    out
}

/// For each version in chain order, the positions at which its deleted
/// deliveries were deleted on the authority.
fn deleted_at(server: &Db, space: uuid::Uuid) -> Vec<BTreeSet<jazz::db::Pos>> {
    let mut opts = local();
    opts.read_view.include_deleted = true;
    let query =
        Query::from(SPACE_DELIVERIES).filter(eq(col("identifier"), lit(Value::Uuid(space))));
    let rows = block_on(server.all(&server.prepare_query(&query).unwrap(), opts)).unwrap();
    let versions = versions(server, space);
    let mut out = vec![BTreeSet::new(); versions.len()];
    for row in rows.iter().filter(|row| row.is_deleted()) {
        let at = versions
            .iter()
            .position(|epoch| Some(epoch) == row.cell("keyEpochId").as_ref())
            .unwrap();
        out[at].insert(row.seq());
    }
    out
}

fn ids(devices: &[&Device]) -> BTreeSet<String> {
    devices.iter().map(|device| device.id()).collect()
}

/// Approves `second` from `first`: challenge, answer, both codes shown and
/// compared, approval.
fn approve(server: &Db, first: &Device, second: &Device) -> PendingApproval {
    let both = [&first.db, &second.db];
    let second_id = second.client.device().unwrap().id.clone();
    let pending = drive(
        server,
        &both,
        first.client.challenge_device(&first.db, &second_id),
    )
    .unwrap();
    let shown = drive(server, &both, second.client.answer_challenge(&second.db)).unwrap();
    let computed = drive(
        server,
        &both,
        first.client.approval_code_of(&first.db, &pending),
    )
    .unwrap()
    .expect("the proof is there");
    assert_eq!(shown, computed, "the two devices show one code");
    drive(
        server,
        &both,
        first.client.approve_device(&first.db, &pending, &shown),
    )
    .unwrap();
    pending
}

/// A new, approved device of `first`'s account with no local state.
fn new_device(server: &Db, first: &Device, node: u8) -> Device {
    let second = device_on(server, first.who, Rc::new(MemoryStore::new()), node);
    assert_eq!(
        second.status(server, &[first]),
        AccountStatus::AwaitingApproval
    );
    approve(server, first, &second);
    assert_eq!(second.status(server, &[first]), AccountStatus::Active);
    second
}

/// Contract (the issue's example): carol creates the space and delivers
/// version 1 to alice and bob; bob writes a row; alice rotates to version 2
/// and delivers it to bob and carol. Bob's and carol's passes delete
/// nothing; once alice's pass has nothing left to deliver, both version-1
/// deliveries are gone, version 2's two remain, and
/// a new device of bob, with no local state, opens version 2 from his
/// delivery, version 1 through the successor's history, and reads every
/// row. Two further passes by every holder deliver nothing.
///
/// ```text
/// carol ──root v1, deliveries→alice,bob──► server ◄──row under v1── bob
/// alice ──successor v2, deliveries→bob,carol──► server
/// alice pass ──delete v1→alice, v1→bob──► server
/// bob's new device ──v2 delivery──► v2 ──history──► v1 ──► every row
/// ```
#[test]
fn the_issue_example_leaves_one_versions_deliveries_and_a_new_device_reads_everything() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let carol = active(&server, account(0xc0), 3);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let space = new_project(&server, &carol);
        add_member(&server, &carol, space, &alice.id());
        add_member(&server, &carol, space, &bob.id());
        carol.write(&server, space, "carol under v1");
        assert_eq!(carol.pass(&server, space).unwrap(), 2);
        bob.write(&server, space, "bob under v1");
        assert_eq!(live(&server, space), [ids(&[&alice, &bob])]);

        assert_eq!(alice.rotate(&server, space), 2);
        alice.write(&server, space, "alice under v2");
        assert_eq!(
            live(&server, space),
            [ids(&[&alice, &bob]), ids(&[&bob, &carol])]
        );
        // Only the rotation's author compacts after a pass: the other
        // holders' passes leave version 1 alone.
        for holder in [&bob, &carol] {
            assert_eq!(holder.pass(&server, space).unwrap(), 0);
        }
        assert_eq!(
            live(&server, space),
            [ids(&[&alice, &bob]), ids(&[&bob, &carol])]
        );
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(
            live(&server, space),
            [BTreeSet::new(), ids(&[&bob, &carol])]
        );

        // Compaction causes no delivery.
        for _ in 0..2 {
            for holder in [&alice, &bob, &carol] {
                assert_eq!(holder.pass(&server, space).unwrap(), 0);
            }
        }
        assert_eq!(
            live(&server, space),
            [BTreeSet::new(), ids(&[&bob, &carol])]
        );

        let bobs_new = new_device(&server, &bob, 4);
        assert_eq!(
            bobs_new.bodies(&server, space),
            BTreeSet::from([
                "carol under v1".to_owned(),
                "bob under v1".to_owned(),
                "alice under v2".to_owned(),
            ])
        );
    });
}

/// Bob has two devices before the space exists: his first reads the space
/// under version 1, his second never opens it. Alice rotates, and her pass
/// deletes version 1's delivery to Bob. Both of Bob's devices then read
/// every row: the first from the keys it holds, the second from Bob's
/// version-2 delivery and the successor's history.
///
/// ```text
/// alice ──root v1, delivery→bob──► server ◄──reads v1── bob (device 1)
/// alice ──successor v2, delivery→bob; delete v1→bob──► server
/// bob (device 1), bob (device 2) ──► every row
/// ```
#[test]
fn both_of_a_recipients_devices_read_every_version_after_compaction() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let bobs_second = new_device(&server, &bob, 3);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        alice.write(&server, space, "under v1");
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        let v1 = BTreeSet::from(["under v1".to_owned()]);
        assert_eq!(bob.bodies(&server, space), v1);

        assert_eq!(alice.rotate(&server, space), 1);
        alice.write(&server, space, "under v2");
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(live(&server, space), [BTreeSet::new(), ids(&[&bob])]);

        let every = BTreeSet::from(["under v1".to_owned(), "under v2".to_owned()]);
        assert_eq!(bob.bodies(&server, space), every);
        assert_eq!(bobs_second.bodies(&server, space), every);
    });
}

/// Alice and Bob rotate the space at the same time, each from version 1.
/// Their rotations commit one after the other, so the chain stays linear,
/// and their passes leave only the current version's deliveries. Every
/// member, and a new device of Carol's, reads every row.
///
/// ```text
/// alice ──rotate──┐
/// bob   ──rotate──┴─► server: v1 → v2 → v3
/// passes ──delete v1, v2 deliveries──► only v3's live
/// ```
#[test]
fn concurrent_rotations_leave_the_current_versions_deliveries_and_every_row_readable() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let carol = active(&server, account(0xc0), 3);
        let space = new_project(&server, &alice);
        for member in [&bob, &carol] {
            add_member(&server, &alice, space, &member.id());
        }
        alice.write(&server, space, "under v1");
        assert_eq!(alice.pass(&server, space).unwrap(), 2);
        for member in [&bob, &carol] {
            assert_eq!(
                member.bodies(&server, space),
                BTreeSet::from(["under v1".to_owned()])
            );
        }

        let (by_alice, by_bob) = drive(
            &server,
            &[&alice.db, &bob.db],
            futures::future::join(
                alice.client.rotate(&alice.db, &alice.address(space)),
                bob.client.rotate(&bob.db, &bob.address(space)),
            ),
        );
        assert_eq!(by_alice.unwrap(), 2);
        assert_eq!(by_bob.unwrap(), 2);
        assert_eq!(
            versions(&server, space).len(),
            3,
            "two rotations, in a line"
        );
        alice.write(&server, space, "after both");
        for _ in 0..2 {
            for member in [&alice, &bob, &carol] {
                member.pass(&server, space).unwrap();
            }
        }
        let live = live(&server, space);
        // The later rotation's author holds its version as the author;
        // the other two members hold it by a delivery.
        assert_eq!(live.last().map(BTreeSet::len), Some(2), "{live:?}");
        assert!(
            live[..live.len() - 1].iter().all(BTreeSet::is_empty),
            "{live:?}"
        );

        let every = BTreeSet::from(["under v1".to_owned(), "after both".to_owned()]);
        for member in [&alice, &bob, &carol] {
            assert_eq!(member.bodies(&server, space), every);
        }
        assert_eq!(new_device(&server, &carol, 4).bodies(&server, space), every);
    });
}

/// Contract: an author that goes offline after its rotation's first batch
/// finishes on its next start. Alice rotates a space of 101 other members:
/// the rotation delivers to 100 and leaves one for the background pass, but
/// she goes offline first, so nothing of the old version is deleted. A new
/// runtime of hers on the same store delivers the last key at start and
/// then deletes every delivery of the replaced version, in two
/// transactions.
///
/// ```text
/// alice ──successor + 100 deliveries──► server     (offline: no pass)
/// alice restarts ──pass: 1 delivery──► server
///                ──delete 100, then 1 of the old version──► server
/// ```
#[test]
fn an_author_offline_after_the_first_batch_compacts_on_its_next_start() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let store: Rc<dyn PrivateStore> = Rc::new(MemoryStore::new());
        let alice = device_on(&server, account(0xa1), store.clone(), 0xa1);
        assert_eq!(alice.status(&server, &[]), AccountStatus::Active);
        let space = new_project(&server, &alice);
        let mut members = BTreeSet::new();
        for seed in 1..=u8::try_from(DELIVERY_BATCH + 1).unwrap() {
            let member = active(&server, account(seed), seed);
            add_member(&server, &alice, space, &member.id());
            members.insert(member.id());
        }
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), DELIVERY_BATCH + 1);

        assert_eq!(alice.rotate(&server, space), DELIVERY_BATCH);
        alice.client.set_online(false);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        drive(
            &server,
            &[&alice.db],
            alice.client.sync_spaces(&alice.db, &mut watch),
        )
        .unwrap();
        let before = live(&server, space);
        assert_eq!(before[0], members);
        assert_eq!(before[1].len(), DELIVERY_BATCH);
        drop(watch);
        drop(alice);

        let alice = device_on(&server, account(0xa1), store, 0xa2);
        assert_eq!(alice.status(&server, &[]), AccountStatus::Active);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        assert_eq!(live(&server, space), [BTreeSet::new(), members]);
    });
}

/// Contract: two devices of alice compacting the same space at once delete
/// each delivery once: the first to commit wins, the other finds its read
/// changed, reads again and finds nothing left.
///
/// ```text
/// alice#1 ──read, delete v1→bob,carol──► server ✓
/// alice#2 ──read, delete v1→bob,carol──► server ✗ conflict ──read again──► nothing
/// ```
#[test]
fn two_devices_compacting_at_once_delete_each_delivery_once() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let first = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let carol = active(&server, account(0xc0), 3);
        let space = new_project(&server, &first);
        add_member(&server, &first, space, &bob.id());
        add_member(&server, &first, space, &carol.id());
        pump(&server, &first.db);
        first.write(&server, space, SECRET);
        assert_eq!(first.pass(&server, space).unwrap(), 2);
        assert_eq!(first.rotate(&server, space), 2);
        let second = new_device(&server, &first, 4);
        assert_eq!(
            live(&server, space),
            [ids(&[&bob, &carol]), ids(&[&bob, &carol])]
        );

        let (one, two) = drive(
            &server,
            &[&first.db, &second.db],
            futures::future::join(
                first.client.compact(&first.db, &first.address(space)),
                second.client.compact(&second.db, &second.address(space)),
            ),
        );
        let (one, two) = (one.unwrap(), two.unwrap());
        assert!(one.complete && two.complete);
        assert_eq!(
            BTreeSet::from([one.deleted, two.deleted]),
            BTreeSet::from([0, 2])
        );
        assert_eq!(
            live(&server, space),
            [BTreeSet::new(), ids(&[&bob, &carol])]
        );
    });
}

/// Contract: versions an author never compacted are cleared by `compact`.
/// Alice rotates the space five times with no pass and never returns, so
/// versions 0 to 5 keep every delivery. Bob's `compact` clears versions 0
/// to 4, oldest first, and a new device of carol still reads rows written
/// under versions 0 and 3.
///
/// ```text
/// alice ──rotate ×5 (no pass)──► v0..v5 all kept
/// bob ──compact──► delete v0..v4 ──► only v5's deliveries live
/// ```
#[test]
fn compact_clears_versions_an_author_left_behind() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let carol = active(&server, account(0xc0), 3);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        add_member(&server, &alice, space, &carol.id());
        pump(&server, &alice.db);
        alice.write(&server, space, "under v0");
        assert_eq!(alice.pass(&server, space).unwrap(), 2);
        for version in 1..=5 {
            assert_eq!(alice.rotate(&server, space), 2);
            if version == 3 {
                alice.write(&server, space, "under v3");
            }
        }
        let both = ids(&[&bob, &carol]);
        assert_eq!(live(&server, space), vec![both.clone(); 6]);

        assert_eq!(
            bob.compact(&server, space).unwrap(),
            Compaction {
                deleted: 10,
                complete: true,
                skipped: Default::default(),
            }
        );
        let mut compacted = vec![BTreeSet::new(); 5];
        compacted.push(both);
        assert_eq!(live(&server, space), compacted);
        // Oldest first: each version's deliveries go in a transaction of
        // their own, after the version below it.
        let deleted = deleted_at(&server, space);
        for pair in deleted[..5].windows(2) {
            assert_eq!(pair[0].len(), 1, "{deleted:?}");
            assert!(pair[0].last() < pair[1].first(), "{deleted:?}");
        }
        assert_eq!(
            bob.compact(&server, space).unwrap(),
            Compaction {
                deleted: 0,
                complete: true,
                skipped: Default::default(),
            }
        );

        let carols_new = new_device(&server, &carol, 4);
        assert_eq!(
            carols_new.bodies(&server, space),
            BTreeSet::from(["under v0".to_owned(), "under v3".to_owned()])
        );
    });
}

/// Contract: compacting a backlog reads, per transaction, the deliveries
/// of the version it compacts and of the next one, however many versions
/// lie above. Alice rotates eight times without a pass; her `compact` then
/// deletes v0..v7 in eight transactions, each reading two versions of two
/// deliveries: 32 delivery rows in all, where reading the whole run above
/// each version would read 86. Bob, removed for v1 and back from v2, is
/// read further alone (his own deliveries), and his v0 delivery still goes.
///
/// ```text
/// v0 → bob, carol; bob removed; v1 → carol; bob back; v2..v8 → bob, carol
/// alice compact ──8 transactions, each: read v(k), v(k+1)──► only v8 live
/// ```
#[test]
fn compacting_a_backlog_reads_two_versions_per_transaction() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let carol = active(&server, account(0xc0), 3);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        add_member(&server, &alice, space, &carol.id());
        pump(&server, &alice.db);
        alice.write(&server, space, "under v0");
        assert_eq!(alice.pass(&server, space).unwrap(), 2);
        for version in 1..=8 {
            if version == 1 {
                remove_member(&server, space, &bob.id());
                pump(&server, &alice.db);
            }
            assert_eq!(
                alice.rotate(&server, space),
                if version == 1 { 1 } else { 2 }
            );
            if version == 1 {
                add_member(&server, &alice, space, &bob.id());
                pump(&server, &alice.db);
            }
        }
        let both = ids(&[&bob, &carol]);
        let mut backlog = vec![both.clone(); 9];
        backlog[1] = ids(&[&carol]);
        assert_eq!(live(&server, space), backlog);

        alice.client.take_delivery_reads();
        assert_eq!(
            alice.compact(&server, space).unwrap(),
            Compaction {
                deleted: 15,
                complete: true,
                skipped: Default::default(),
            }
        );
        let mut compacted = vec![BTreeSet::new(); 8];
        compacted.push(both);
        assert_eq!(live(&server, space), compacted);
        // v0: 2 + 1 rows, and bob's own 8 deliveries; v1: 1 + 2; v2..v7:
        // 2 + 2 each. Alice wrote every successor, so her own read is
        // empty, as is every read of a compacted version.
        let (rows, _, _) = alice.client.take_delivery_reads();
        assert_eq!(rows, 3 + 8 + 3 + 6 * 4);
    });
}

/// Contract: live deliveries stay proportional to members. After each of
/// eight rotations of a four-member space and the author's pass, exactly
/// the current version's three deliveries are live.
#[test]
fn rotations_leave_only_the_current_versions_deliveries_live() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let others: Vec<_> = (2..=4)
            .map(|seed| active(&server, account(seed), seed))
            .collect();
        let space = new_project(&server, &alice);
        for other in &others {
            add_member(&server, &alice, space, &other.id());
        }
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 3);
        let everyone: BTreeSet<_> = others.iter().map(Device::id).collect();
        for rotation in 1..=8 {
            assert_eq!(alice.rotate(&server, space), 3);
            assert_eq!(alice.pass(&server, space).unwrap(), 0);
            let mut expected = vec![BTreeSet::new(); rotation];
            expected.push(everyone.clone());
            assert_eq!(live(&server, space), expected);
        }
        assert_eq!(count(&server, SPACE_DELIVERIES), 3);
    });
}

/// Contract: a member's newest delivery is never deleted, nor any delivery
/// of the current version. Bob, removed and added back while alice rotated,
/// holds only version 0: carol's `compact` keeps his version-0 delivery and
/// deletes the others. Dave, removed while holding the current version,
/// keeps that delivery, so the space still needs rotation. Alice's pass
/// delivers version 1 to bob and only then deletes his version-0 delivery;
/// once she rotates past dave, his old delivery goes too.
///
/// ```text
/// v0 → bob, carol, dave; bob removed; alice rotates (v1 → carol, dave); bob back
/// carol compact ──delete v0→carol, v0→dave──► server  (v0→bob kept)
/// dave removed; carol compact ──nothing──► (v1 → dave kept: current)
/// alice pass ──v1→bob──► then ──delete v0→bob──► server; needs rotation
/// alice rotates (v2 → bob, carol); pass ──delete every v1──► server
/// ```
#[test]
fn a_members_newest_delivery_and_the_current_versions_are_kept() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let carol = active(&server, account(0xc0), 3);
        let dave = active(&server, account(0xd0), 4);
        let space = new_project(&server, &alice);
        for member in [&bob, &carol, &dave] {
            add_member(&server, &alice, space, &member.id());
        }
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 3);
        remove_member(&server, space, &bob.id());
        pump(&server, &alice.db);
        assert_eq!(alice.rotate(&server, space), 2);
        add_member(&server, &alice, space, &bob.id());

        assert_eq!(carol.compact(&server, space).unwrap().deleted, 2);
        assert_eq!(live(&server, space), [ids(&[&bob]), ids(&[&carol, &dave])]);

        remove_member(&server, space, &dave.id());
        assert_eq!(carol.compact(&server, space).unwrap().deleted, 0);
        assert_eq!(live(&server, space), [ids(&[&bob]), ids(&[&carol, &dave])]);
        pump(&server, &alice.db);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        assert_eq!(
            live(&server, space),
            [BTreeSet::new(), ids(&[&bob, &carol, &dave])]
        );
        assert!(alice.client.needs_rotation(&alice.address(space)).unwrap());

        assert_eq!(alice.rotate(&server, space), 2);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(
            live(&server, space),
            [BTreeSet::new(), BTreeSet::new(), ids(&[&bob, &carol])]
        );
        assert_eq!(
            bob.bodies(&server, space),
            BTreeSet::from([SECRET.to_owned()])
        );
    });
}

/// The secure schema with delivery deletes refused by a policy that allows
/// nothing. It is not the literal `false`, which core refuses before any
/// policy as under the first system policies, so the refusal is a policy
/// denial.
fn authority_refusing_delivery_deletes() -> Db {
    let settings = compacting();
    let mut schema = with_e2ee_fragment(&app_schema());
    for (table, policies) in
        derive_e2ee_policies(&schema, &declarations().tables, &settings).unwrap()
    {
        schema.get_mut(&table).unwrap().policies = policies;
    }
    let deliveries = schema
        .get_mut(&jazz::tools::public_schema::TableName::from(
            SPACE_DELIVERIES,
        ))
        .unwrap();
    deliveries.policies = deliveries
        .policies
        .clone()
        .with_delete(PolicyExpr::And(vec![PolicyExpr::False]));
    let server = block_on(Db::open(jazz::db::DbConfig::new(
        JazzSchema::new(&schema).unwrap(),
        identity(0),
    )))
    .unwrap();
    block_on(server.set_authority()).unwrap();
    server
}

/// Contract: a refused delete stops nothing else. On an authority that
/// refuses delivery deletes, alice's pass after her rotation still
/// succeeds, reports the refusal once and makes no further attempt in this
/// run; rotation and delivery keep working, and an explicit `compact`
/// always attempts and returns the refusal.
#[test]
fn a_refused_compaction_stops_nothing_else() {
    within(|| {
        let server = authority_refusing_delivery_deletes();
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        let reports = observe_reports(&alice.client);
        let failures = || {
            reports
                .borrow()
                .iter()
                .filter(|report| matches!(report, Report::CompactionFailed { .. }))
                .count()
        };

        assert_eq!(alice.rotate(&server, space), 1);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(failures(), 1);
        assert_eq!(alice.rotate(&server, space), 1);
        alice.write(&server, space, "after the refusal");
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(failures(), 1, "no further attempt in this run");
        assert_eq!(live(&server, space), vec![ids(&[&bob]); 3]);
        assert_eq!(
            bob.bodies(&server, space),
            BTreeSet::from([SECRET.to_owned(), "after the refusal".to_owned()])
        );

        let refused = alice.compact(&server, space).unwrap_err();
        assert!(
            matches!(&refused, ClientError::Database(error)
                if error.reason == Some(jazz::db::Reason::AuthorizationDenied)),
            "{refused:?}"
        );
        assert_eq!(live(&server, space), vec![ids(&[&bob]); 3]);
    });
}

/// A denied delete as an authority without compaction sends it: its core
/// guard refuses before any policy, with a message and no reason.
fn without_reason(mut message: SyncMessage) -> SyncMessage {
    if let SyncMessage::Fate {
        outcome:
            Outcome::Refused {
                error: WireError::Rejected { reason, message },
                ..
            },
        ..
    } = &mut message
        && message.contains("DELETE policy denied")
    {
        *reason = None;
        *message = format!(
            "rows of `{SPACE_DELIVERIES}` are never deleted: it is one of Jazz's system tables"
        );
    }
    message
}

/// Contract: a refusal without a reason, as an older authority's core guard
/// sends, is remembered like a policy's: alice's pass reports it once and
/// later passes make no further attempt in this run.
#[test]
fn a_refusal_without_a_reason_is_remembered() {
    within(|| {
        let server = authority_refusing_delivery_deletes();
        let settings = compacting();
        let who = account(0xa1);
        let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
        let (db, link, _) = session_with(
            &client,
            &server,
            who,
            &settings,
            1,
            None,
            Some(without_reason),
        );
        let alice = Device {
            who,
            client,
            db,
            _link: link,
        };
        assert_eq!(alice.status(&server, &[]), AccountStatus::Active);
        let bob = active(&server, account(0xb0), 2);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        let reports = observe_reports(&alice.client);
        let failures = || {
            reports
                .borrow()
                .iter()
                .filter(|report| matches!(report, Report::CompactionFailed { .. }))
                .count()
        };

        assert_eq!(alice.rotate(&server, space), 1);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(failures(), 1);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(failures(), 1, "no further attempt in this run");

        let refused = alice.compact(&server, space).unwrap_err();
        assert!(
            matches!(&refused, ClientError::Database(error)
                if error.reason.is_none() && error.message.contains("never deleted")),
            "{refused:?}"
        );
    });
}

/// Contract: a version a recovery rotation skipped keeps every delivery.
/// Bob, removed while alice rotated to version 1 and then added back, holds
/// only version 0 and makes a recovery rotation to version 2 that wraps
/// version 0; alice's pass delivers the skipped version 1 to him. Carol's
/// and bob's `compact` delete version 0's deliveries, which version 1 opens,
/// and keep version 1's, and a new device of carol reads the rows written
/// under versions 0 and 1.
///
/// ```text
/// v0 → bob, carol; bob removed; alice rotates (v1 → carol); bob back
/// bob ──recovery successor v2 (history wraps v0) → alice, carol──► server
/// alice pass ──v1 → bob──► server
/// carol, bob compact ──delete v0's──► server   (v1's kept: skipped)
/// carol's new device ──v2 → v0; v1 from her delivery──► every row
/// ```
#[test]
fn a_version_a_recovery_rotation_skipped_keeps_its_deliveries() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let carol = active(&server, account(0xc0), 3);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        add_member(&server, &alice, space, &carol.id());
        pump(&server, &alice.db);
        alice.write(&server, space, "under v0");
        assert_eq!(alice.pass(&server, space).unwrap(), 2);
        remove_member(&server, space, &bob.id());
        pump(&server, &alice.db);
        assert_eq!(alice.rotate(&server, space), 1);
        alice.write(&server, space, "under v1");
        add_member(&server, &alice, space, &bob.id());
        pump(&server, &bob.db);

        let recovered = drive(
            &server,
            &[&bob.db],
            bob.client.recover_rotation(&bob.db, &bob.address(space)),
        )
        .unwrap();
        assert_eq!(recovered, 2);
        pump(&server, &alice.db);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        assert_eq!(
            live(&server, space),
            [
                ids(&[&bob, &carol]),
                ids(&[&bob, &carol]),
                ids(&[&alice, &carol])
            ]
        );

        assert_eq!(carol.compact(&server, space).unwrap().deleted, 2);
        assert_eq!(bob.compact(&server, space).unwrap().deleted, 0);
        assert_eq!(
            live(&server, space),
            [
                BTreeSet::new(),
                ids(&[&bob, &carol]),
                ids(&[&alice, &carol])
            ]
        );
        let carols_new = new_device(&server, &carol, 4);
        assert_eq!(
            carols_new.bodies(&server, space),
            BTreeSet::from(["under v0".to_owned(), "under v1".to_owned()])
        );
    });
}

/// The accounts `db` holds a member row of `space` for: on a client, its
/// own copy, which can be behind the authority.
fn member_rows(db: &Db, space: uuid::Uuid) -> BTreeSet<String> {
    all(
        db,
        Query::from(MEMBERS).filter(eq(col("identifier"), lit(Value::Uuid(space)))),
    )
    .unwrap()
    .iter()
    .map(|row| match row.cell("accountId") {
        Some(Value::Uuid(account)) => account.to_string(),
        other => panic!("a member row without an account: {other:?}"),
    })
    .collect()
}

/// Contract: a member removed while a holder does not watch the space gets
/// no key from that holder's next rotation or delivery pass, and the
/// rotation or pass still serves the remaining members. The holder's own
/// copy still has the removed member's row when each of them starts.
///
/// What keeps the removed member out on purpose is the authority: it
/// refuses a delivery to an account without a member row (R17), whatever a
/// client's copy says.
///
/// For the rotation or pass to succeed, the client must also pick the right
/// recipients, and there we rely on something nothing promises: fetching the
/// space's roots, which comes first, also drops the removed member's row
/// from the client's copy. That did not depend on the fetch being unpinned;
/// it also happened with another read ahead of it. The pinned read of the
/// member rows cannot be counted on to drop anything
/// (https://github.com/garden-co/jazz/issues/6399). If the row stayed, the
/// client would address the removed member, the authority would refuse the
/// whole commit, and this test would fail.
///
/// ```text
/// authority: delete bob's member row      alice (not watching): still has it
/// alice rotate ──► v2 to carol only
///
/// authority: delete bob's member row      bob, dave: no account yet
/// bob, dave found accounts
/// alice pass ──► v1 to dave only
/// ```
#[test]
fn a_member_removed_unseen_gets_no_key_from_a_rotation_or_a_pass() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let carol = active(&server, account(0xca), 3);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        add_member(&server, &alice, space, &carol.id());
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        assert_eq!(alice.pass(&server, space).unwrap(), 2);

        remove_member(&server, space, &bob.id());
        pump(&server, &alice.db);
        assert!(member_rows(&alice.db, space).contains(&bob.id()));
        assert_eq!(alice.rotate(&server, space), 1);
        assert_eq!(live(&server, space), [ids(&[&bob, &carol]), ids(&[&carol])]);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert!(!live(&server, space)[1].contains(&bob.id()));
    });
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let space = new_project(&server, &alice);
        let (bobs, daves) = (account(0xb0), account(0xda));
        add_member(&server, &alice, space, &account_id(bobs));
        add_member(&server, &alice, space, &account_id(daves));
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        drive(&server, &[&alice.db], alice.client.reconcile(&alice.db)).unwrap();
        // Neither has an account to seal to yet.
        assert_eq!(alice.pass(&server, space).unwrap(), 0);

        remove_member(&server, space, &account_id(bobs));
        pump(&server, &alice.db);
        let _bob = active(&server, bobs, 2);
        let dave = active(&server, daves, 4);
        assert!(member_rows(&alice.db, space).contains(&account_id(bobs)));
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        assert_eq!(live(&server, space), [ids(&[&dave])]);
    });
}

/// Contract: a rotation that delivers to every member in its own
/// transaction still leads to the author's step. Alice rotates a space of
/// ten members; the rotation delivers to all nine others at once, so no
/// batch is left for the background. With no space in use and no explicit
/// pass, the runtime's next sync deletes the replaced version's deliveries;
/// a further sync changes nothing.
///
/// ```text
/// alice ──successor + 9 deliveries──► server        (nothing left to deliver)
/// alice sync, no space in use ──pass: 0 deliveries──► server
///                              ──delete v0→9 members──► server
/// ```
#[test]
fn a_rotation_that_delivers_to_everyone_at_once_compacts_on_the_next_sync() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let space = new_project(&server, &alice);
        let mut members = BTreeSet::new();
        for seed in 2..=10 {
            let member = active(&server, account(seed), seed);
            add_member(&server, &alice, space, &member.id());
            members.insert(member.id());
        }
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 9);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        drive(
            &server,
            &[&alice.db],
            alice.client.sync_spaces(&alice.db, &mut watch),
        )
        .unwrap();

        assert_eq!(alice.rotate(&server, space), 9);
        assert_eq!(live(&server, space), [members.clone(), members.clone()]);
        for _ in 0..2 {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap();
            assert_eq!(live(&server, space), [BTreeSet::new(), members.clone()]);
        }
    });
}

/// Contract: a rotation too large for one transaction still leads to the
/// author's step without another trigger. Alice rotates a space of 101
/// other members: the rotation delivers to 100 and leaves one. With no
/// space in use and no explicit pass, the next sync sends the last
/// delivery in a batch of its own and deletes nothing; the sync after it
/// deletes every delivery of the replaced version, and is not reported as
/// a delivery. A further sync changes nothing.
///
/// ```text
/// alice ──successor + 100 deliveries──► server
/// alice sync ──batch: 1 delivery──► server              (no pass)
/// alice sync ──delete 100, then 1 of the old version──► server
/// ```
#[test]
fn a_rotation_that_leaves_a_rest_compacts_once_the_rest_is_sent() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 0xa1);
        let space = new_project(&server, &alice);
        let mut members = BTreeSet::new();
        for seed in 1..=u8::try_from(DELIVERY_BATCH + 1).unwrap() {
            let member = active(&server, account(seed), seed);
            add_member(&server, &alice, space, &member.id());
            members.insert(member.id());
        }
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), DELIVERY_BATCH + 1);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        let mut sync = || {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap()
        };
        sync();

        assert_eq!(alice.rotate(&server, space), DELIVERY_BATCH);
        let first = sync();
        assert!(
            matches!(first.as_slice(), [(at, Ok(_))] if *at == alice.address(space)),
            "{first:?}"
        );
        assert_eq!(live(&server, space), [members.clone(), members.clone()]);
        assert!(sync().is_empty());
        assert_eq!(live(&server, space), [BTreeSet::new(), members.clone()]);
        assert!(sync().is_empty());
        assert_eq!(live(&server, space), [BTreeSet::new(), members]);
    });
}

/// Contract: the rest of a rotation that a failing sync sends still leads
/// to the author's step. Alice rotates a space of 101 other members, so one
/// is left. Her next sync fails before it serves anything, and still sends
/// that last delivery, with no pass after it; it deletes nothing. Her next
/// sync deletes every delivery of the replaced version.
///
/// ```text
/// alice ──successor + 100 deliveries──► server
/// alice sync ✗ early ──batch: 1 delivery──► server     (no pass)
/// alice sync ──delete 100, then 1 of the old version──► server
/// ```
#[test]
fn a_rest_sent_by_a_failing_sync_compacts_on_the_next_sync() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 0xa1);
        let space = new_project(&server, &alice);
        let mut members = BTreeSet::new();
        for seed in 1..=u8::try_from(DELIVERY_BATCH + 1).unwrap() {
            let member = active(&server, account(seed), seed);
            add_member(&server, &alice, space, &member.id());
            members.insert(member.id());
        }
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), DELIVERY_BATCH + 1);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        let mut sync = || {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
        };
        sync().unwrap();

        assert_eq!(alice.rotate(&server, space), DELIVERY_BATCH);
        let current = versions(&server, space).pop().unwrap();
        let delivered = || {
            all(
                &server,
                Query::from(SPACE_DELIVERIES).filter(eq(col("keyEpochId"), lit(current.clone()))),
            )
            .unwrap()
            .len()
        };
        assert_eq!(delivered(), DELIVERY_BATCH);
        alice.client.fail_next_sync_for_test();
        assert!(sync().is_err());
        assert_eq!(delivered(), DELIVERY_BATCH + 1);
        assert_eq!(live(&server, space), [members.clone(), members.clone()]);
        sync().unwrap();
        assert_eq!(live(&server, space), [BTreeSet::new(), members]);
    });
}

/// Contract: an author's step that a sync ran after a rotation's rest
/// counts as done for that version, as one a pass ran does. Alice's failing
/// sync sends her rotation's last delivery and her next sync's step deletes
/// the replaced version's deliveries. A delayed copy of one of them then
/// reaches the server: her next pass skips the step and keeps it, for her
/// next rotation's step or an explicit `compact`.
///
/// ```text
/// alice ──successor + 100 deliveries──► server
/// alice sync ✗ early ──batch: 1 delivery──► server     (no pass)
/// alice sync ──delete 101 of the old version──► server
/// a delayed copy of one v0 delivery reaches the server
/// alice pass ──nothing deleted──► server               (v0: 1 left)
/// ```
#[test]
fn a_step_after_a_failing_syncs_rest_is_not_run_again_by_the_next_pass() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 0xa1);
        let space = new_project(&server, &alice);
        let mut members = BTreeSet::new();
        for seed in 1..=u8::try_from(DELIVERY_BATCH + 1).unwrap() {
            let member = active(&server, account(seed), seed);
            add_member(&server, &alice, space, &member.id());
            members.insert(member.id());
        }
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), DELIVERY_BATCH + 1);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        let mut sync = || {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
        };
        sync().unwrap();
        let old = all(
            &server,
            Query::from(SPACE_DELIVERIES)
                .filter(eq(col("identifier"), lit(Value::Uuid(space))))
                .filter(eq(
                    col("keyEpochId"),
                    lit(versions(&server, space)[0].clone()),
                )),
        )
        .unwrap();
        assert_eq!(old.len(), DELIVERY_BATCH + 1);
        let Some(Value::Uuid(first)) = old[0].cell("recipientAccountId") else {
            panic!("a delivery without a recipient");
        };
        let first = first.to_string();
        let copy: BTreeMap<String, Value> = old[0]
            .cells()
            .filter(|(name, _)| {
                [
                    "scopeId",
                    "identifier",
                    "keyEpochId",
                    "senderAccountId",
                    "recipientAccountId",
                    "recipientAccountEpochId",
                    "envelope",
                ]
                .contains(name)
            })
            .map(|(name, value)| (name.to_owned(), value.cloned().unwrap()))
            .collect();
        assert_eq!(copy.len(), 7);

        assert_eq!(alice.rotate(&server, space), DELIVERY_BATCH);
        alice.client.fail_next_sync_for_test();
        assert!(sync().is_err());
        assert_eq!(live(&server, space), [members.clone(), members.clone()]);
        sync().unwrap();
        assert_eq!(live(&server, space), [BTreeSet::new(), members.clone()]);

        block_on(server.insert(SPACE_DELIVERIES, copy, Default::default())).unwrap();
        pump(&server, &alice.db);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(
            live(&server, space),
            [BTreeSet::from([first]), members],
            "the next pass ran the step again"
        );
    });
}

/// Alice may compact her empty space. Bob cannot compact it even when the
/// membership policy hides its root from him.
#[test]
fn compaction_requires_membership_when_the_root_is_hidden() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let space = new_project(&server, &alice);
        assert!(alice.compact(&server, space).unwrap().complete);
        alice.write(&server, space, SECRET);
        let error = bob.compact(&server, space).unwrap_err();
        assert!(
            matches!(error, ClientError::Protocol(error) if error.code() == Some("not-a-member"))
        );
    });
}

/// Alice retains Bob's and Carol's deliveries when their histories become
/// unreadable. Repeated passes report each cause once and still compact Dan.
#[test]
fn compaction_reports_skipped_recipients_and_keeps_their_deliveries() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.sqlite");
        let store: Rc<dyn PrivateStore> = Rc::new(MemoryStore::new());
        let space = {
            let server = secure_authority_with(&compacting(), Some(&path));
            let bob = active(&server, account(0xb0), 2);
            let carol = active(&server, account(0xc0), 3);
            let dan = active(&server, account(0xd0), 4);
            let alice = device_on(&server, account(0xa1), Rc::clone(&store), 1);
            assert_eq!(alice.status(&server, &[]), AccountStatus::Active);
            let space = new_project(&server, &alice);
            for recipient in [&bob, &carol, &dan] {
                add_member(&server, &alice, space, &recipient.id());
            }
            alice.write(&server, space, SECRET);
            assert_eq!(alice.pass(&server, space).unwrap(), 3);
            assert_eq!(alice.rotate(&server, space), 3);
            space
        };
        // Bob's root was the first inserted, Carol's device keys the second.
        // Only the authority can manufacture these malformed account histories.
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            upgrade_first_account_root(&conn);
            assert_eq!(conn.execute(
                "DELETE FROM __e2ee_device_keys WHERE rowid = (SELECT rowid FROM __e2ee_device_keys ORDER BY rowid LIMIT 1 OFFSET 1)",
                [],
            ).unwrap(), 1);
        }
        let server = secure_authority_with(&compacting(), Some(&path));
        let alice = device_on(&server, account(0xa1), store, 5);
        assert_eq!(alice.status(&server, &[]), AccountStatus::Active);
        let reports = observe_reports(&alice.client);
        let expected = BTreeSet::from([
            jazz_e2ee_client::SkippedRecipient {
                account_id: account_id(account(0xb0)),
                reason: "ledger-version",
            },
            jazz_e2ee_client::SkippedRecipient {
                account_id: account_id(account(0xc0)),
                reason: "missing-root-key",
            },
        ]);
        for deleted in [1, 0] {
            let result = alice.compact(&server, space).unwrap();
            assert_eq!(result.skipped, expected);
            assert_eq!(result.deleted, deleted);
            assert!(result.complete);
        }
        assert_eq!(
            live(&server, space)[0],
            expected.iter().map(|r| r.account_id.clone()).collect()
        );
        let address = alice.address(space);
        let mut reasons: Vec<_> = reports
            .borrow()
            .iter()
            .filter_map(|report| match report {
                Report::CompactionSkipped { space, reason } if *space == address => Some(*reason),
                _ => None,
            })
            .collect();
        reasons.sort();
        assert_eq!(reasons, ["ledger-version", "missing-root-key"]);
    });
}

struct WakeHost {
    runtime: Rc<jazz_e2ee_client::host::runtime::Encryption>,
    client: Rc<E2eeClient>,
    db: Rc<Db>,
    asked: Rc<std::cell::Cell<bool>>,
    _link: jazz::db::Upstream,
}

impl WakeHost {
    fn new(device: Device) -> Self {
        use jazz_e2ee_client::host::{
            bridge::JsStore,
            runtime::{Built, Encryption},
        };
        let db = Rc::new(device.db);
        let client = Rc::new(device.client);
        let bridge = Rc::new(JsStore::default());
        let asked = Rc::new(std::cell::Cell::new(false));
        let flag = asked.clone();
        bridge.set_wake(Box::new(move || flag.set(true)));
        let runtime = Encryption::new(
            Built {
                spaces: serde_json::json!({}),
                client: client.clone(),
                reports: Rc::default(),
            },
            bridge,
            db.clone(),
        );
        Self {
            runtime,
            client,
            db,
            asked,
            _link: device._link,
        }
    }

    fn call(&self, server: &Db, op: &str, space: uuid::Uuid) -> Result<serde_json::Value, String> {
        drive(
            server,
            &[&self.db],
            self.runtime.call(
                op.into(),
                serde_json::json!({ "table": "projects", "id": space.to_string() }),
            ),
        )
    }

    /// Transport replies drive an in-progress turn. A wake from the final
    /// poll tells the idle host to start another one.
    fn turn(&self, server: &Db) {
        drive(server, &[&self.db], async {
            loop {
                self.asked.set(false);
                self.runtime.drive();
                if self.runtime.state()["stage"] == "idle" {
                    break;
                }
                futures::pending!();
            }
        });
    }
}

impl Drop for WakeHost {
    fn drop(&mut self) {
        self.runtime.stop();
    }
}

/// Alice rotates with one delivery left after the first batch. Once the host
/// sends it, only a wake requested by the idle runtime may start another turn.
///
/// rotation → last delivery → idle host → requested wake → old delivery removed
#[test]
fn idle_host_wakes_to_compact_after_sending_the_last_rotation_delivery() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 0xa1);
        let space = new_project(&server, &alice);
        alice.write(&server, space, SECRET);
        let bob = active(&server, account(1), 1);
        add_member(&server, &alice, space, &bob.id());
        assert_eq!(alice.pass(&server, space).unwrap(), 1);

        let host = WakeHost::new(alice);
        let turn = || {
            host.turn(&server);
            assert!(
                host.runtime.state()["error"].is_null(),
                "{}",
                host.runtime.state()
            );
        };
        turn();
        for seed in 2..=u8::try_from(DELIVERY_BATCH + 1).unwrap() {
            let member = active(&server, account(seed), seed);
            add_member(&server, &bob, space, &member.id());
        }
        let rotated = host.call(&server, "keysRotate", space).unwrap();
        assert_eq!(rotated["delivered"], DELIVERY_BATCH);
        turn();
        let rows = live(&server, space);
        assert_eq!(rows[0], ids(&[&bob]));
        assert_eq!(rows[1].len(), DELIVERY_BATCH + 1);
        assert!(
            host.asked.get(),
            "the idle host received no wake after the final delivery"
        );
        turn();
        assert!(live(&server, space)[0].is_empty());
    });
}

/// Alice finds a fully compacted space without fetching any delivery rows
/// or reading each empty epoch individually.
#[test]
fn compacted_prefix_needs_no_delivery_reads() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        for _ in 0..4 {
            assert_eq!(alice.rotate(&server, space), 1);
        }
        assert_eq!(alice.compact(&server, space).unwrap().deleted, 4);
        alice.client.take_delivery_reads();
        assert!(alice.compact(&server, space).unwrap().complete);
        assert_eq!(alice.client.take_delivery_reads(), (0, 0, 0));
    });
}

/// Bob's read in a second space gets its key while his compact call is
/// clearing several versions of Alice's first space.
///
/// first delete → host settles Bob's missing key → remaining deletes
#[test]
fn a_read_gets_its_key_between_compaction_batches() {
    use jazz_e2ee_client::host::{
        bridge::JsStore,
        runtime::{Built, Encryption},
    };
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let backlog = new_project(&server, &alice);
        add_member(&server, &alice, backlog, &bob.id());
        alice.write(&server, backlog, SECRET);
        assert_eq!(alice.pass(&server, backlog).unwrap(), 1);
        let reading = new_project(&server, &alice);
        add_member(&server, &alice, reading, &bob.id());
        alice.write(&server, reading, "waiting for a key");
        assert_eq!(alice.pass(&server, reading).unwrap(), 1);
        for _ in 0..4 {
            assert_eq!(alice.rotate(&server, backlog), 1);
        }

        let db = Rc::new(bob.db);
        let runtime = Encryption::new(
            Built {
                spaces: serde_json::json!({}),
                client: Rc::new(bob.client),
                reports: Rc::default(),
            },
            Rc::new(JsStore::default()),
            db.clone(),
        );
        let query = Query::from("notes").filter(eq(col("projectId"), lit(Value::Uuid(reading))));
        let prepared = db.prepare_query(&query).unwrap();
        let _stream = block_on(db.subscribe(&prepared, Default::default())).unwrap();
        pump(&server, &db);
        assert!(block_on(db.all(&prepared, local())).unwrap().is_empty());
        let args = serde_json::json!({ "table": "projects", "id": backlog.to_string() });
        let mut compact = runtime.call("keysCompact".into(), args);
        let mut served = false;
        let result = drive(&server, &[&db], async {
            loop {
                let poll = futures::poll!(&mut compact);
                if let std::task::Poll::Ready(result) = poll {
                    return result.unwrap();
                }
                runtime.drive();
                if !served {
                    let rows = db.all(&prepared, local()).await.unwrap();
                    if let Some(row) = rows.first() {
                        assert_eq!(row.cell("body"), Some(text("waiting for a key")));
                        let versions = live(&server, backlog);
                        assert!(versions[0].is_empty());
                        assert!(
                            !versions[3].is_empty(),
                            "the read waited until the last delete"
                        );
                        served = true;
                    }
                }
                futures::pending!();
            }
        });
        assert!(served, "the read was still waiting when compact returned");
        assert_eq!(
            result,
            serde_json::json!({ "deleted": 4, "complete": true, "skipped": [] })
        );
        runtime.stop();
    });
}

/// Bob joined the authority first. Change just his account root to a ledger
/// version Alice cannot interpret when she next opens the space.
fn upgrade_first_account_root(conn: &rusqlite::Connection) {
    let column: String = conn.query_row(
                "SELECT name FROM pragma_table_info('__e2ee_account_roots') WHERE name LIKE 'ledgerVersion%'",
                [], |row| row.get(0),
            ).unwrap();
    assert_eq!(conn.execute(&format!(
                r#"UPDATE __e2ee_account_roots SET "{column}" = 2 WHERE rowid = (SELECT min(rowid) FROM __e2ee_account_roots)"#
            ), []).unwrap(), 1);
}

/// Alice's host refuses compaction while offline even if transport is still
/// connected. Reconnecting lets the same public operation delete Bob's old delivery.
#[test]
fn keys_compact_refuses_offline_and_returns_the_committed_result_online() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        assert_eq!(alice.rotate(&server, space), 1);
        let before = live(&server, space);
        let host = WakeHost::new(alice);
        let compact = || host.call(&server, "keysCompact", space);
        host.runtime.set_online(false);
        let err = compact().unwrap_err();
        assert!(err.contains("this client is offline"), "{err}");
        assert_eq!(live(&server, space), before);
        host.runtime.set_online(true);
        assert_eq!(
            compact().unwrap(),
            serde_json::json!({"deleted":1,"complete":true,"skipped":[]})
        );
        assert_eq!(live(&server, space), [BTreeSet::new(), ids(&[&bob])]);
    });
}

/// Bob authored the last successor. If Alice cannot evaluate his history,
/// even a known ordinary prefix keeps all its deliveries.
#[test]
fn an_unresolved_successor_leaves_the_whole_space_alone() {
    within(|| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.sqlite");
        let store: Rc<dyn PrivateStore> = Rc::new(MemoryStore::new());
        let (space, before) = {
            let server = secure_authority_with(&compacting(), Some(&path));
            let bob = active(&server, account(0xb0), 2);
            let alice = device_on(&server, account(0xa1), store.clone(), 1);
            assert_eq!(alice.status(&server, &[]), AccountStatus::Active);
            let space = new_project(&server, &alice);
            add_member(&server, &alice, space, &bob.id());
            alice.write(&server, space, SECRET);
            assert_eq!(alice.pass(&server, space).unwrap(), 1);
            assert_eq!(alice.rotate(&server, space), 1);
            assert_eq!(bob.rotate(&server, space), 1);
            (space, live(&server, space))
        };
        upgrade_first_account_root(&rusqlite::Connection::open(&path).unwrap());
        let server = secure_authority_with(&compacting(), Some(&path));
        let alice = device_on(&server, account(0xa1), store, 3);
        assert_eq!(alice.status(&server, &[]), AccountStatus::Active);
        let done = alice.compact(&server, space).unwrap();
        assert!(done.complete);
        assert_eq!(done.deleted, 0);
        assert_eq!(live(&server, space), before);
    });
}

/// After Alice exhausts retries on conflicting deletes, her next automatic
/// pass still attempts compaction and reports its outcome.
#[test]
fn compaction_conflicts_do_not_disable_the_next_author_pass() {
    fn conflict(mut message: SyncMessage) -> SyncMessage {
        if let SyncMessage::Fate {
            outcome:
                Outcome::Refused {
                    error: WireError::Rejected { reason, message },
                    ..
                },
            ..
        } = &mut message
            && message.contains("DELETE policy denied")
        {
            *reason = Some(jazz::db::Reason::SerializationConflict.as_str().into());
            *message = "competing commit".into();
        }
        message
    }
    within(|| {
        let server = authority_refusing_delivery_deletes();
        let settings = compacting();
        let who = account(0xa1);
        let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
        let (db, link, _) = session_with(&client, &server, who, &settings, 1, None, Some(conflict));
        let alice = Device {
            who,
            client,
            db,
            _link: link,
        };
        assert_eq!(alice.status(&server, &[]), AccountStatus::Active);
        let bob = active(&server, account(0xb0), 2);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        assert_eq!(alice.rotate(&server, space), 1);
        let err = alice.compact(&server, space).unwrap_err();
        assert!(
            matches!(err, ClientError::Database(ref e) if e.is_serialization_conflict()),
            "{err:?}"
        );
        let reports = observe_reports(&alice.client);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert!(reports.borrow().iter().any(|report| matches!(report,
            Report::CompactionFailed { space: at, reason } if *at == alice.address(space) && reason.contains("competing commit"))),
            "the author must retry after conflicts");
    });
}

/// A newer membership schema lets a row omit the account ID Alice's
/// decoder requires. Alice cannot infer Bob's absence, but Carol's newer
/// delivery still permits deletion of her old one.
#[test]
fn an_undecodable_member_preserves_deliveries_without_a_known_member_row() {
    within(|| {
        let mut schema = secure_schema_with(&compacting()).public_schema().clone();
        let members = schema
            .get_mut(&jazz::tools::public_schema::TableName::from(MEMBERS))
            .unwrap();
        let index = members.columns.column_index("accountId").unwrap();
        members.columns.columns[index].nullable = true;
        let schema = JazzSchema::new(&schema).unwrap();
        let server = block_on(Db::open(jazz::db::DbConfig::new(
            schema.clone(),
            identity(0),
        )))
        .unwrap();
        block_on(server.set_authority()).unwrap();
        let device = |seed, node| {
            let who = account(seed);
            let client = open_account(Rc::new(MemoryStore::new()), who, compacting(), None);
            let (db, link, _) =
                recorded_session_with(&client, &server, who, schema.clone(), node, None);
            let device = Device {
                who,
                client,
                db,
                _link: link,
            };
            assert_eq!(device.status(&server, &[]), AccountStatus::Active);
            device
        };
        let alice = device(0xa1, 1);
        let bob = device(0xb0, 2);
        let carol = device(0xc0, 3);
        let space = new_project(&server, &alice);
        for member in [&bob, &carol] {
            add_member(&server, &alice, space, &member.id());
        }
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 2);
        remove_member(&server, space, &bob.id());
        assert_eq!(alice.rotate(&server, space), 1);
        let scope = block_on(alice.db.table_identity("projects"))
            .unwrap()
            .unwrap()
            .0;
        block_on(server.insert(
            MEMBERS,
            BTreeMap::from([
                ("scopeId".into(), Value::Uuid(scope)),
                ("identifier".into(), Value::Uuid(space)),
            ]),
            Default::default(),
        ))
        .unwrap();
        let reports = observe_reports(&alice.client);
        let done = alice.compact(&server, space).unwrap();
        alice.client.flush_reports();
        assert!(reports.borrow().iter().any(
            |r| matches!(r, Report::SkippedRecord { document, .. } if document.starts_with(MEMBERS))
        ));
        assert_eq!(done.deleted, 1);
        assert_eq!(live(&server, space), [ids(&[&bob]), ids(&[&carol])]);
    });
}

/// A newer successor schema lets a row omit columns Alice's decoder
/// requires. Alice cannot tell where the chain goes past it, so her
/// compaction deletes nothing, though without the row Bob's newer
/// delivery would let her delete his old one.
#[test]
fn an_undecodable_successor_leaves_the_space_as_it_is() {
    within(|| {
        let mut schema = secure_schema_with(&compacting()).public_schema().clone();
        let successors = schema
            .get_mut(&jazz::tools::public_schema::TableName::from(
                SPACE_SUCCESSORS,
            ))
            .unwrap();
        for column in &mut successors.columns.columns {
            if !matches!(column.name.as_str(), "scopeId" | "identifier") {
                column.nullable = true;
            }
        }
        let schema = JazzSchema::new(&schema).unwrap();
        let server = block_on(Db::open(jazz::db::DbConfig::new(
            schema.clone(),
            identity(0),
        )))
        .unwrap();
        block_on(server.set_authority()).unwrap();
        let device = |seed, node| {
            let who = account(seed);
            let client = open_account(Rc::new(MemoryStore::new()), who, compacting(), None);
            let (db, link, _) =
                recorded_session_with(&client, &server, who, schema.clone(), node, None);
            let device = Device {
                who,
                client,
                db,
                _link: link,
            };
            assert_eq!(device.status(&server, &[]), AccountStatus::Active);
            device
        };
        let alice = device(0xa1, 1);
        let bob = device(0xb0, 2);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        assert_eq!(alice.rotate(&server, space), 1);
        let deliveries = || {
            all(
                &server,
                Query::from(SPACE_DELIVERIES)
                    .filter(eq(col("identifier"), lit(Value::Uuid(space)))),
            )
            .unwrap()
            .len()
        };
        // Bob's deliveries of both versions; Alice's pass hasn't run yet.
        assert_eq!(deliveries(), 2);
        let scope = block_on(alice.db.table_identity("projects"))
            .unwrap()
            .unwrap()
            .0;
        block_on(server.insert(
            SPACE_SUCCESSORS,
            BTreeMap::from([
                ("scopeId".into(), Value::Uuid(scope)),
                ("identifier".into(), Value::Uuid(space)),
            ]),
            Default::default(),
        ))
        .unwrap();
        let reports = observe_reports(&alice.client);
        let done = alice.compact(&server, space).unwrap();
        alice.client.flush_reports();
        assert!(reports.borrow().iter().any(|r| matches!(r,
            Report::SkippedRecord { document, .. } if document.starts_with(SPACE_SUCCESSORS))));
        assert_eq!(done.deleted, 0);
        assert_eq!(deliveries(), 2, "both of Bob's deliveries stay");
    });
}

/// Carol joined after Alice rotated. Bob delivered the current version to
/// Carol while Alice was away. On startup Alice sends her own envelope and
/// queues compaction for another host turn.
#[test]
fn startup_queues_an_author_step_after_finishing_a_rotations_rest() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let store: Rc<dyn PrivateStore> = Rc::new(MemoryStore::new());
        let who = account(0xa1);
        let alice = device_on(&server, who, store.clone(), 1);
        assert_eq!(alice.status(&server, &[]), AccountStatus::Active);
        let bob = active(&server, account(0xb0), 2);
        let carol = active(&server, account(0xc0), 3);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        assert_eq!(alice.rotate(&server, space), 1);
        drop(alice);
        add_member(&server, &bob, space, &carol.id());
        assert!(bob.bodies(&server, space).contains(SECRET));
        assert_eq!(bob.pass(&server, space).unwrap(), 1);

        let alice = device_on(&server, who, store, 4);
        let host = WakeHost::new(alice);
        host.turn(&server);
        assert!(
            host.runtime.state()["error"].is_null(),
            "{}",
            host.runtime.state()
        );
        let epoch = versions(&server, space).pop().unwrap();
        let to_carol = Query::from(SPACE_DELIVERIES)
            .filter(eq(col("keyEpochId"), lit(epoch)))
            .filter(eq(
                col("recipientAccountId"),
                lit(Value::Uuid(uuid::Uuid::parse_str(&carol.id()).unwrap())),
            ));
        assert_eq!(
            all(&server, to_carol).unwrap().len(),
            2,
            "both Bob and Alice delivered"
        );
        assert!(
            host.asked.get(),
            "startup did not queue a turn after sending Alice's delivery"
        );
        host.client.take_delivery_reads();
        host.turn(&server);
        assert_eq!(
            host.client.take_delivery_reads(),
            (0, 0, 1),
            "the author checked the replaced epoch"
        );
    });
}

/// Contract: the author's step queued after a rest runs whether or not the
/// space is in use. In the fixture above, Alice's startup pass runs the step
/// before it sends the rest, then queues the step. A delayed copy of Bob's
/// version-0 delivery reaches the server before the queued turn. That turn
/// deletes it, with or without a space watch opened on the space first, and
/// when the pass over the watched space fails before its step: only a step
/// that completed after the rest counts, not a pass that served the space.
///
/// ```text
/// v0 → bob; alice rotates (v1 → bob), stops; bob delivers v1 → carol
/// alice starts: pass ──delete v0→bob──► server; rest ──v1→carol──► server
/// a delayed copy of v0→bob reaches the server; [alice opens the space]
/// alice's queued turn [pass ✗] ──delete v0→bob──► server
/// ```
#[test]
fn the_step_queued_after_a_rest_runs_even_for_a_space_in_use() {
    for (in_use, failing_pass) in [(false, false), (true, false), (true, true)] {
        within(move || {
            let server = secure_authority_with(&compacting(), None);
            let store: Rc<dyn PrivateStore> = Rc::new(MemoryStore::new());
            let who = account(0xa1);
            let alice = device_on(&server, who, store.clone(), 1);
            assert_eq!(alice.status(&server, &[]), AccountStatus::Active);
            let bob = active(&server, account(0xb0), 2);
            let carol = active(&server, account(0xc0), 3);
            let space = new_project(&server, &alice);
            add_member(&server, &alice, space, &bob.id());
            alice.write(&server, space, SECRET);
            assert_eq!(alice.pass(&server, space).unwrap(), 1);
            let first = all(
                &server,
                Query::from(SPACE_DELIVERIES)
                    .filter(eq(col("identifier"), lit(Value::Uuid(space)))),
            )
            .unwrap();
            assert_eq!(first.len(), 1);
            let copy: BTreeMap<String, Value> = first[0]
                .cells()
                .filter(|(name, _)| {
                    [
                        "scopeId",
                        "identifier",
                        "keyEpochId",
                        "senderAccountId",
                        "recipientAccountId",
                        "recipientAccountEpochId",
                        "envelope",
                    ]
                    .contains(name)
                })
                .map(|(name, value)| (name.to_owned(), value.cloned().unwrap()))
                .collect();
            assert_eq!(copy.len(), 7);
            let v0 = versions(&server, space).pop().unwrap();
            let left = || {
                all(
                    &server,
                    Query::from(SPACE_DELIVERIES).filter(eq(col("keyEpochId"), lit(v0.clone()))),
                )
                .unwrap()
                .len()
            };
            assert_eq!(alice.rotate(&server, space), 1);
            drop(alice);
            add_member(&server, &bob, space, &carol.id());
            assert!(bob.bodies(&server, space).contains(SECRET));
            assert_eq!(bob.pass(&server, space).unwrap(), 1);

            let alice = device_on(&server, who, store, 4);
            let host = WakeHost::new(alice);
            host.turn(&server);
            assert!(
                host.runtime.state()["error"].is_null(),
                "{}",
                host.runtime.state()
            );
            assert!(host.asked.get(), "startup queued no turn for the step");
            assert_eq!(left(), 0);

            block_on(server.insert(SPACE_DELIVERIES, copy, Default::default())).unwrap();
            pump(&server, &host.db);
            assert_eq!(left(), 1);
            if in_use {
                host.runtime
                    .use_space(true, "projects".into(), space.to_string());
            }
            if failing_pass {
                host.client.fail_passes_for_test(1);
            }
            host.client.take_work_for_test();
            host.turn(&server);
            if in_use {
                assert!(
                    host.client
                        .take_work_for_test()
                        .iter()
                        .any(|(kind, _)| *kind == "pass"),
                    "the queued turn ran no pass over the space in use"
                );
            }
            assert_eq!(
                left(),
                0,
                "the queued step did not run (space in use: {in_use}, failing pass: {failing_pass})"
            );
        });
    }
}

/// Alice's host leaves an author's step queued when sync fails, and waits for
/// an external wake before retrying. A persistent sync failure must not spin.
#[test]
fn failed_sync_does_not_wake_itself_to_retry_compaction() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        let host = WakeHost::new(alice);
        host.turn(&server);
        let rotated = host.call(&server, "keysRotate", space).unwrap();
        assert_eq!(rotated["delivered"], 1);
        // A transport batch may still need a wake. With sync repeatedly
        // failing, an idle host must stop once those messages are drained.
        for _ in 0..5 {
            host.client.fail_next_sync_for_test();
            host.turn(&server);
            assert!(
                host.runtime.state()["error"]
                    .as_str()
                    .unwrap()
                    .contains("sync failed")
            );
            if !host.asked.get() {
                break;
            }
            pump(&server, &host.db);
        }
        assert!(
            !host.asked.get(),
            "a failed sync must wait for another trigger"
        );
        assert_eq!(live(&server, space)[0], ids(&[&bob]));
        host.turn(&server);
        assert!(live(&server, space)[0].is_empty());
    });
}

/// On an app on system policies 1, a rotation that delivered to every
/// member at once leaves nothing queued: there is no author's step to
/// run, so it costs the next sync nothing. Version 2 queues the step (see
/// the tests of queued author's steps).
#[test]
fn a_first_version_apps_rotation_queues_no_author_step() {
    within(|| {
        let settings = EncryptionSettings::default();
        let server = secure_authority_with(&settings, None);
        let device = |who, node| {
            let client = open_account(Rc::new(MemoryStore::new()), who, settings.clone(), None);
            let (db, link) = session(&client, &server, who, &settings, node, None);
            let device = Device {
                who,
                client,
                db,
                _link: link,
            };
            assert_eq!(device.status(&server, &[]), AccountStatus::Active);
            device
        };
        let alice = device(account(0xa1), 1);
        let bob = device(account(0xb0), 2);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        assert_eq!(alice.rotate(&server, space), 1);
        assert_eq!(
            alice
                .client
                .queued_rotation_version_for_test(&alice.address(space))
                .unwrap(),
            None
        );
    });
}

/// Contract: a client checks the app's system policies version itself, not
/// only through the server's refusal. Alice's and Bob's clients read
/// version 1 from the app's settings, while the authority and their own
/// databases run version 2's rules, which would accept the deletes: alice
/// rotates and runs her pass, both call `compact`, and every delivery of
/// both versions stays live.
///
/// ```text
/// alice (client: policies 1) ──rotate, pass──► server (policies 2)
/// alice, bob compact() ──Unsupported──✗  no delete sent
/// server: v0 → bob, v1 → bob, both live
/// ```
#[test]
fn a_first_version_apps_client_never_sends_a_compaction_delete() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let device = |who, node| {
            let client = open_account(
                Rc::new(MemoryStore::new()),
                who,
                EncryptionSettings::default(),
                None,
            );
            let (db, link) = session(&client, &server, who, &compacting(), node, None);
            let device = Device {
                who,
                client,
                db,
                _link: link,
            };
            assert_eq!(device.status(&server, &[]), AccountStatus::Active);
            device
        };
        let alice = device(account(0xa1), 1);
        let bob = device(account(0xb0), 2);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        assert_eq!(alice.rotate(&server, space), 1);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        for device in [&alice, &bob] {
            let error = device.compact(&server, space).unwrap_err();
            assert!(
                matches!(&error, ClientError::Unsupported(message) if message.contains("systemPolicies 2")),
                "{error:?}"
            );
        }
        pump(&server, &alice.db);
        pump(&server, &bob.db);
        assert_eq!(live(&server, space), vec![ids(&[&bob]), ids(&[&bob])]);
        assert!(deleted_at(&server, space).iter().all(BTreeSet::is_empty));
        assert_eq!(
            bob.bodies(&server, space),
            BTreeSet::from([SECRET.to_owned()])
        );
    });
}

/// Contract: a client opens only on a system policies version it knows.
/// Alice's app names a version newer than her runtime: the open fails as
/// unsupported, saying to upgrade, rather than following another
/// version's rules. Version 0 is no version at all.
#[test]
fn a_client_refuses_a_system_policies_version_it_does_not_know() {
    let open = |version| {
        block_on(E2eeClient::open(ClientConfig {
            store: Rc::new(MemoryStore::new()),
            declarations: declarations_with(EncryptionSettings {
                system_policies: version,
                ..Default::default()
            }),
            account_id: account_id(account(0xa1)),
            registry: Registry::builtin(),
            random: Box::new(OsRandom),
            device_account: None,
        }))
        .err()
        .unwrap_or_else(|| panic!("a client opened on system policies {version}"))
    };
    let error = open(COMPACTION_SYSTEM_POLICIES + 1);
    assert!(
        matches!(&error, ClientError::Unsupported(message)
            if message.contains("version 3 is newer than this client supports (up to 2)")
                && message.contains("upgrade the client")),
        "{error:?}"
    );
    let error = open(0);
    assert!(matches!(error, ClientError::Settings(_)), "{error:?}");
}

/// Contract: the author's step runs once per version, not at every pass.
/// Alice rotated, and her pass compacted what the old version left. Her
/// later passes over the space read no more than Bob's, whose passes never
/// compact; her next rotation runs the step again.
#[test]
fn the_authors_step_runs_once_per_version_not_at_every_pass() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let carol = active(&server, account(0xc0), 3);
        let space = new_project(&server, &alice);
        for member in [&bob, &carol] {
            add_member(&server, &alice, space, &member.id());
        }
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 2);
        assert_eq!(alice.rotate(&server, space), 2);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(
            live(&server, space),
            vec![BTreeSet::new(), ids(&[&bob, &carol])]
        );
        assert_eq!(
            bob.bodies(&server, space),
            BTreeSet::from([SECRET.to_owned()])
        );

        let queries = |device: &Device| {
            device.client.take_delivery_reads();
            for _ in 0..3 {
                assert_eq!(device.pass(&server, space).unwrap(), 0);
            }
            device.client.take_delivery_reads().2
        };
        assert_eq!(
            queries(&alice),
            queries(&bob),
            "alice's passes compacted again"
        );

        assert_eq!(alice.rotate(&server, space), 2);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(
            live(&server, space),
            vec![BTreeSet::new(), BTreeSet::new(), ids(&[&bob, &carol])],
            "the next version's step ran"
        );
    });
}

/// Contract: closing the client between two compaction transactions stops
/// the call cleanly. Bob's `compact` clears four versions of a backlog, one
/// transaction each; his host stops the runtime after the first: the call
/// returns `closed`, and no later version's delivery is deleted.
///
/// ```text
/// bob compact ──delete v0──► host stops the runtime ──► "closed: …"
/// server: v0 gone; v1, v2, v3 kept
/// ```
#[test]
fn closing_the_client_between_compaction_transactions_stops_it() {
    use jazz_e2ee_client::host::{
        bridge::JsStore,
        runtime::{Built, Encryption},
    };
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let backlog = new_project(&server, &alice);
        add_member(&server, &alice, backlog, &bob.id());
        alice.write(&server, backlog, SECRET);
        assert_eq!(alice.pass(&server, backlog).unwrap(), 1);
        for _ in 0..4 {
            assert_eq!(alice.rotate(&server, backlog), 1);
        }
        assert!(live(&server, backlog)[..4].iter().all(|v| v.len() == 1));
        let first = versions(&server, backlog)[0].clone();

        let db = Rc::new(bob.db);
        let runtime = Encryption::new(
            Built {
                spaces: serde_json::json!({}),
                client: Rc::new(bob.client),
                reports: Rc::default(),
            },
            Rc::new(JsStore::default()),
            db.clone(),
        );
        // Bob's own copy of the first version's deliveries, which his
        // transaction deletes at its commit.
        let first_version = Query::from(SPACE_DELIVERIES)
            .filter(eq(col("identifier"), lit(Value::Uuid(backlog))))
            .filter(eq(col("keyEpochId"), lit(first)));
        let prepared = db.prepare_query(&first_version).unwrap();
        let _stream = block_on(db.subscribe(&prepared, Default::default())).unwrap();
        pump(&server, &db);
        assert_eq!(block_on(db.all(&prepared, local())).unwrap().len(), 1);
        let args = serde_json::json!({ "table": "projects", "id": backlog.to_string() });
        let mut compact = runtime.call("keysCompact".into(), args);
        let mut stopped = false;
        let result = drive(&server, &[&db], async {
            loop {
                if let std::task::Poll::Ready(result) = futures::poll!(&mut compact) {
                    return result;
                }
                runtime.drive();
                if !stopped && db.all(&prepared, local()).await.unwrap().is_empty() {
                    runtime.stop();
                    stopped = true;
                }
                futures::pending!();
            }
        });
        assert!(
            stopped,
            "compact returned before its first delete: {result:?}"
        );
        let error = result.unwrap_err();
        assert!(error.starts_with("closed:"), "{error}");
        pump(&server, &db);
        let versions = live(&server, backlog);
        assert!(versions[0].is_empty(), "the first transaction's delete");
        assert!(
            versions[1..4].iter().all(|v| v.len() == 1),
            "a delete after the client closed: {versions:?}"
        );
    });
}

/// Contract: the author's step after a rotation also removes a superseded
/// delivery of an older version than the one the rotation replaced. Bob's
/// version-0 delivery arrives again, delayed, after Alice's step for
/// version 1 completed: her later passes, which skip the completed step,
/// leave it, and her next rotation's step deletes it with the version-1
/// deliveries. The later passes leaving it only shows that they skip the
/// step, which saves reads; the protocol lets any later step delete it
/// (§3.5).
///
/// ```text
/// v0 → bob; alice rotates (v1 → bob); pass ──delete v0→bob──► server
/// a delayed copy of v0→bob reaches the server; alice's pass skips the step
/// alice rotates (v2 → bob); pass ──delete v0→bob, v1→bob──► server
/// ```
#[test]
fn the_next_rotations_step_removes_an_older_delivery_that_arrived_again() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let bob = active(&server, account(0xb0), 2);
        let space = new_project(&server, &alice);
        add_member(&server, &alice, space, &bob.id());
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        let first = all(
            &server,
            Query::from(SPACE_DELIVERIES).filter(eq(col("identifier"), lit(Value::Uuid(space)))),
        )
        .unwrap();
        assert_eq!(first.len(), 1);
        let copy: BTreeMap<String, Value> = first[0]
            .cells()
            .filter(|(name, _)| {
                [
                    "scopeId",
                    "identifier",
                    "keyEpochId",
                    "senderAccountId",
                    "recipientAccountId",
                    "recipientAccountEpochId",
                    "envelope",
                ]
                .contains(name)
            })
            .map(|(name, value)| (name.to_owned(), value.cloned().unwrap()))
            .collect();
        assert_eq!(copy.len(), 7);

        assert_eq!(alice.rotate(&server, space), 1);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(live(&server, space), [BTreeSet::new(), ids(&[&bob])]);

        block_on(server.insert(SPACE_DELIVERIES, copy, Default::default())).unwrap();
        pump(&server, &alice.db);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(live(&server, space), [ids(&[&bob]), ids(&[&bob])]);

        assert_eq!(alice.rotate(&server, space), 1);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(
            live(&server, space),
            [BTreeSet::new(), BTreeSet::new(), ids(&[&bob])],
            "the next rotation's step left the older delivery"
        );
        assert_eq!(
            bob.bodies(&server, space),
            BTreeSet::from([SECRET.to_owned()])
        );
    });
}

/// Contract: a rest that a watched sync sends leads to its author's step,
/// even when a step completed for the version before the rest was sent.
/// Alice rotates a space of 101 other members, so one is left; Bob delivers
/// the new version to that member, and Alice's pass, finding nothing left,
/// runs the step. A delayed copy of a version-0 delivery then reaches the
/// server. Alice's sync, with the space in use, sends her own delivery to
/// the last member; by the sync after it, the copy is gone.
///
/// ```text
/// alice ──successor + 100 deliveries──► server; bob ──v1→last──► server
/// alice pass ──delete 101 of v0──► server
/// a delayed copy of one v0 delivery reaches the server
/// alice sync, space in use ──batch: v1→last──► server
/// alice sync ──delete the v0 copy──► server
/// ```
#[test]
fn a_rest_sent_by_a_watched_sync_runs_its_step_after_an_earlier_completion() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 0xa1);
        let space = new_project(&server, &alice);
        let mut others = Vec::new();
        for seed in 1..=u8::try_from(DELIVERY_BATCH + 1).unwrap() {
            let member = active(&server, account(seed), seed);
            add_member(&server, &alice, space, &member.id());
            others.push(member);
        }
        let members: BTreeSet<String> = others.iter().map(Device::id).collect();
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), DELIVERY_BATCH + 1);
        let v0 = versions(&server, space)[0].clone();
        let of = |epoch: &Value| {
            all(
                &server,
                Query::from(SPACE_DELIVERIES).filter(eq(col("keyEpochId"), lit(epoch.clone()))),
            )
            .unwrap()
        };
        let old = of(&v0);
        assert_eq!(old.len(), DELIVERY_BATCH + 1);
        let copy: BTreeMap<String, Value> = old[0]
            .cells()
            .filter(|(name, _)| {
                [
                    "scopeId",
                    "identifier",
                    "keyEpochId",
                    "senderAccountId",
                    "recipientAccountId",
                    "recipientAccountEpochId",
                    "envelope",
                ]
                .contains(name)
            })
            .map(|(name, value)| (name.to_owned(), value.cloned().unwrap()))
            .collect();
        assert_eq!(copy.len(), 7);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();

        assert_eq!(alice.rotate(&server, space), DELIVERY_BATCH);
        let v1 = versions(&server, space).pop().unwrap();
        let recipients = |rows: Vec<jazz::db::CurrentRow>| -> BTreeSet<String> {
            rows.iter()
                .map(|row| match row.cell("recipientAccountId") {
                    Some(Value::Uuid(id)) => id.to_string(),
                    other => panic!("a delivery without a recipient: {other:?}"),
                })
                .collect()
        };
        let served = recipients(of(&v1));
        let last: Vec<&String> = members.difference(&served).collect();
        assert_eq!(last.len(), 1);
        let bob = others
            .iter()
            .find(|member| served.contains(&member.id()))
            .unwrap();
        assert!(bob.bodies(&server, space).contains(SECRET));
        assert_eq!(bob.pass(&server, space).unwrap(), 1);
        pump(&server, &alice.db);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert!(of(&v0).is_empty(), "the pass ran no step");

        block_on(server.insert(SPACE_DELIVERIES, copy, Default::default())).unwrap();
        pump(&server, &alice.db);
        assert_eq!(of(&v0).len(), 1);
        watch.use_space(&alice.address(space));
        let mut sync = || {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap()
        };
        sync();
        assert_eq!(of(&v1).len(), DELIVERY_BATCH + 2, "the rest was not sent");
        sync();
        assert!(
            of(&v0).is_empty(),
            "the step of the rest a watched sync sent did not run"
        );
    });
}

/// Contract: the author's step of a rotation counts as done only once a
/// step completed for that rotation's version or a later one. Alice rotates
/// a space of ten members twice, each rotation delivering to all nine
/// others at once. With no space in use, the sync after the first deletes
/// the version-0 deliveries; the sync after the second deletes version 1's,
/// though a step completed for version 1; a further sync changes nothing.
///
/// ```text
/// alice ──successor v1 + 9 deliveries──► server
/// alice sync ──delete v0→9 members──► server
/// alice ──successor v2 + 9 deliveries──► server
/// alice sync ──delete v1→9 members──► server
/// ```
#[test]
fn a_second_rotations_step_runs_after_the_first_ones_completed() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let space = new_project(&server, &alice);
        let mut members = BTreeSet::new();
        for seed in 2..=10 {
            let member = active(&server, account(seed), seed);
            add_member(&server, &alice, space, &member.id());
            members.insert(member.id());
        }
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 9);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        let mut sync = || {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap()
        };
        sync();

        assert_eq!(alice.rotate(&server, space), 9);
        sync();
        assert_eq!(live(&server, space), [BTreeSet::new(), members.clone()]);

        assert_eq!(alice.rotate(&server, space), 9);
        for _ in 0..2 {
            sync();
            assert_eq!(
                live(&server, space),
                [BTreeSet::new(), BTreeSet::new(), members.clone()],
                "the second rotation's step did not run"
            );
        }
    });
}

/// The cells of `delivery` a server would store again for a delayed copy of
/// it: everything but its row ID.
fn delayed_copy(delivery: &jazz::db::CurrentRow) -> BTreeMap<String, Value> {
    let copy: BTreeMap<String, Value> = delivery
        .cells()
        .filter(|(name, _)| {
            [
                "scopeId",
                "identifier",
                "keyEpochId",
                "senderAccountId",
                "recipientAccountId",
                "recipientAccountEpochId",
                "envelope",
            ]
            .contains(name)
        })
        .map(|(name, value)| (name.to_owned(), value.cloned().unwrap()))
        .collect();
    assert_eq!(copy.len(), 7);
    copy
}

/// The deliveries of `space` of the version `epoch` on the authority.
fn deliveries_of(server: &Db, space: uuid::Uuid, epoch: &Value) -> Vec<jazz::db::CurrentRow> {
    all(
        server,
        Query::from(SPACE_DELIVERIES)
            .filter(eq(col("identifier"), lit(Value::Uuid(space))))
            .filter(eq(col("keyEpochId"), lit(epoch.clone()))),
    )
    .unwrap()
}

/// Polls `future` until `held` says it waits at a test hold point.
fn drive_until_held<F: std::future::Future>(
    server: &Db,
    db: &Db,
    mut future: std::pin::Pin<&mut F>,
    held: impl Fn() -> bool,
) {
    drive(
        server,
        &[db],
        futures::future::poll_fn(|cx| {
            if held() {
                return std::task::Poll::Ready(());
            }
            assert!(future.as_mut().poll(cx).is_pending(), "it ended unheld");
            std::task::Poll::Pending
        }),
    );
}

/// Contract: the author's step a delivery pass runs after its last batch
/// waits for the authority like the batches; when the server goes silent
/// and the client goes offline, the pass answers at once instead of
/// waiting for the next connection, and the step runs again online.
///
/// ```text
/// alice ──rotate──► v1; pass: batches done, step reads (server silent)
/// offline ──► pass answers 0
/// online: pass ──step──► only v1's deliveries live
/// ```
#[test]
fn a_passs_author_step_waiting_for_the_authority_ends_offline() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let space = new_project(&server, &alice);
        let mut members = BTreeSet::new();
        for seed in 2..=4 {
            let member = active(&server, account(seed), seed);
            add_member(&server, &alice, space, &member.id());
            members.insert(member.id());
        }
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 3);
        assert_eq!(alice.rotate(&server, space), 3);
        let address = alice.address(space);

        alice.client.hold_pass_author_steps_for_test(true);
        let mut pass = std::pin::pin!(deliver_for(&alice.client, &alice.db, &address));
        drive_until_held(&server, &alice.db, pass.as_mut(), || {
            alice.client.pass_author_step_held_for_test()
        });
        alice.client.hold_pass_author_steps_for_test(false);
        // The server stops answering: only Alice's store runs from here.
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for _ in 0..200 {
            assert!(
                pass.as_mut().poll(&mut context).is_pending(),
                "the step reads the authority"
            );
            block_on(alice.db.tick()).unwrap();
        }
        alice.client.set_online(false);
        let std::task::Poll::Ready(answer) = pass.as_mut().poll(&mut context) else {
            panic!("the pass still waits offline");
        };
        assert_eq!(answer.unwrap(), 0);

        alice.client.set_online(true);
        assert_eq!(alice.pass(&server, space).unwrap(), 0);
        assert_eq!(live(&server, space), [BTreeSet::new(), members]);
    });
}

/// Contract: a batch of a rotation's rest takes its members off that
/// rotation's rest only, never off a newer rotation's that replaced it
/// while the batch was in flight. Alice rotates a space with Bob, leaving
/// Bob to the rest; the rest's batch commits Bob's version-1 delivery, and
/// before it is acknowledged Alice rotates again, again leaving Bob to the
/// rest. Bob gets his version-2 delivery.
///
/// ```text
/// alice ──successor v1, no deliveries──► server      (rest: bob)
/// alice rest ──v1→bob──► server ┐ acknowledgement held
/// alice ──successor v2, no deliveries──► server      (rest: bob)
///                               ┘ acknowledged: v2's rest keeps bob
/// alice rest ──v2→bob──► server
/// ```
#[test]
fn a_batchs_acknowledgement_leaves_a_newer_rotations_rest_alone() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let space = new_project(&server, &alice);
        let bob = active(&server, account(0xb0), 2);
        add_member(&server, &alice, space, &bob.id());
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        let address = alice.address(space);
        alice.client.limit_rotation_first_batch_for_test(0);

        assert_eq!(alice.rotate(&server, space), 0);
        assert!(
            alice
                .client
                .rotation_rest_for_test(&address)
                .unwrap()
                .contains(&bob.id())
        );
        alice.client.hold_rotation_batches_for_test(true);
        let mut rest = std::pin::pin!(alice.client.finish_rotation_for_test(&alice.db, &address));
        drive_until_held(&server, &alice.db, rest.as_mut(), || {
            alice.client.rotation_batch_held_for_test()
        });
        assert!(live(&server, space)[1].contains(&bob.id()));

        assert_eq!(alice.rotate(&server, space), 0);
        assert!(
            alice
                .client
                .rotation_rest_for_test(&address)
                .unwrap()
                .contains(&bob.id())
        );
        alice.client.hold_rotation_batches_for_test(false);
        drive(&server, &[&alice.db], rest).unwrap();
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        for _ in 0..2 {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap();
        }
        assert!(
            live(&server, space)[2].contains(&bob.id()),
            "bob got no delivery of version 2"
        );
    });
}

/// Contract: a pass's author's step counts as done at the version its own
/// last transaction read, not at the one the pass read before it. Alice
/// rotates a space of four members to version 1; her pass reads version 1
/// and, before its step runs, she rotates to version 2. The step reads
/// version 2 and deletes every delivery of versions 0 and 1. A delayed copy
/// of a version-0 delivery then reaches the server: the step of version 2
/// completed, so Alice's next syncs leave it.
///
/// The copy is a probe for whether a completed step runs again, which this
/// client avoids to save reads. Its survival is not a protocol guarantee:
/// any later step may delete an eligible copy (protocol §3.5).
///
/// ```text
/// alice ──successor v1 + 3 deliveries──► server
/// alice pass ── reads v1, nothing to deliver ── step held ┐
/// alice ──successor v2 + 3 deliveries──► server            │
///                     step reads v2 ──delete v0, v1──► server ┘
/// a delayed copy of a v0 delivery reaches the server
/// alice sync, sync ── the copy stays
/// ```
#[test]
fn a_passs_step_counts_at_the_version_it_compacted_at() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let space = new_project(&server, &alice);
        let mut members = BTreeSet::new();
        for seed in 2..=4 {
            let member = active(&server, account(seed), seed);
            add_member(&server, &alice, space, &member.id());
            members.insert(member.id());
        }
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 3);
        let v0 = versions(&server, space)[0].clone();
        let copy = delayed_copy(&deliveries_of(&server, space, &v0)[0]);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        let mut sync = || {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap()
        };
        sync();

        assert_eq!(alice.rotate(&server, space), 3);
        let address = alice.address(space);
        alice.client.hold_pass_author_steps_for_test(true);
        let mut pass = std::pin::pin!(deliver_for(&alice.client, &alice.db, &address));
        drive_until_held(&server, &alice.db, pass.as_mut(), || {
            alice.client.pass_author_step_held_for_test()
        });
        assert_eq!(alice.rotate(&server, space), 3);
        alice.client.hold_pass_author_steps_for_test(false);
        assert_eq!(drive(&server, &[&alice.db], pass).unwrap(), 0);
        assert_eq!(
            live(&server, space),
            [BTreeSet::new(), BTreeSet::new(), members.clone()]
        );

        block_on(server.insert(SPACE_DELIVERIES, copy, Default::default())).unwrap();
        pump(&server, &alice.db);
        assert_eq!(deliveries_of(&server, space, &v0).len(), 1);
        sync();
        sync();
        assert_eq!(
            deliveries_of(&server, space, &v0).len(),
            1,
            "version 2's step ran again after it completed"
        );
    });
}

/// Contract: a rest that sent nothing leaves a completed author's step
/// completed. Alice rotates a space of ten members, delivering to all nine
/// others at once, so only the step is queued. The runtime's background
/// pass over the space runs the step, then finds the rotation's rest with
/// nothing to send. A delayed copy of a version-0 delivery then reaches the
/// server: the step completed, so Alice's next syncs leave it.
///
/// The copy is a probe for whether a completed step runs again, which this
/// client avoids to save reads. Its survival is not a protocol guarantee:
/// any later step may delete an eligible copy (protocol §3.5).
///
/// ```text
/// alice ──successor v1 + 9 deliveries──► server        (step queued)
/// alice background ── pass: step ──delete v0→9 members──► server
///                  ── rest: nothing to send
/// a delayed copy of a v0 delivery reaches the server
/// alice sync, sync ── the copy stays
/// ```
#[test]
fn a_background_pass_over_a_queued_step_leaves_it_completed() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let space = new_project(&server, &alice);
        let mut members = BTreeSet::new();
        for seed in 2..=10 {
            let member = active(&server, account(seed), seed);
            add_member(&server, &alice, space, &member.id());
            members.insert(member.id());
        }
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 9);
        let v0 = versions(&server, space)[0].clone();
        let copy = delayed_copy(&deliveries_of(&server, space, &v0)[0]);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        let mut sync = || {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap()
        };
        sync();

        assert_eq!(alice.rotate(&server, space), 9);
        assert!(
            drive(
                &server,
                &[&alice.db],
                alice
                    .client
                    .background_step_for_test(&alice.db, &alice.address(space)),
            )
            .unwrap()
        );
        assert_eq!(live(&server, space), [BTreeSet::new(), members.clone()]);

        block_on(server.insert(SPACE_DELIVERIES, copy, Default::default())).unwrap();
        pump(&server, &alice.db);
        assert_eq!(deliveries_of(&server, space, &v0).len(), 1);
        sync();
        sync();
        assert_eq!(
            deliveries_of(&server, space, &v0).len(),
            1,
            "the step ran again after the background pass completed it"
        );
    });
}

/// Contract: an author's step completed on one chain of a space never
/// counts for a step on another chain at the same depth: another branch of
/// a fork, or another root of the address, which a server can switch a
/// device to. Alice rotates two spaces of four members to version 1, each
/// delivering to all three others at once. Her client then holds, for
/// each, a completed step at depth 1 of another chain: for the first, the
/// same root with another version 1; for the second, another root. Her
/// next sync runs both queued steps.
///
/// A completion on another chain is recorded through a test hook: making a
/// real server switch a device to a fork or a second root takes a server
/// that leaves rows out of reads, which this suite has no harness for.
///
/// ```text
/// alice ──successor v1 + 3 deliveries──► server     (each space)
/// alice holds: step done at [root, v0, v1'] / at [root', v0, v1]
/// alice sync ──delete v0→3 members──► server         (each space)
/// ```
#[test]
fn a_step_completed_on_another_chain_does_not_count() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let spaces = [new_project(&server, &alice), new_project(&server, &alice)];
        let mut members = BTreeSet::new();
        for seed in 2..=4 {
            let member = active(&server, account(seed), seed);
            for space in spaces {
                add_member(&server, &alice, space, &member.id());
            }
            members.insert(member.id());
        }
        pump(&server, &alice.db);
        for space in spaces {
            alice.write(&server, space, SECRET);
            assert_eq!(alice.pass(&server, space).unwrap(), 3);
        }
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        let mut sync = || {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap()
        };
        sync();

        for (at, space) in spaces.into_iter().enumerate() {
            assert_eq!(alice.rotate(&server, space), 3);
            let address = alice.address(space);
            let (mut root, mut epochs) = alice
                .client
                .queued_rotation_version_for_test(&address)
                .unwrap()
                .unwrap();
            assert_eq!(epochs.len(), 2);
            if at == 0 {
                epochs[1] = uuid::Uuid::new_v4().to_string();
            } else {
                root = uuid::Uuid::new_v4().to_string();
            }
            alice
                .client
                .record_author_step_for_test(&address, root, epochs)
                .unwrap();
        }
        sync();
        for space in spaces {
            assert_eq!(
                live(&server, space),
                [BTreeSet::new(), members.clone()],
                "a step completed on another chain counted"
            );
        }
    });
}

/// Contract: one member of a rotation's rest gets one delivery of its
/// version from this device, however the finishers of the rest overlap.
/// Alice rotates a space with Bob to version 1 with no deliveries of her
/// own, leaving Bob to the rest. Her sync's batch to Bob commits; before it
/// is acknowledged, the runtime's background pass over the space runs its
/// pass and the rest. Bob has one delivery of version 1.
///
/// ```text
/// alice ──successor v1, no deliveries──► server       (rest: bob)
/// alice sync rest ──v1→bob──► server ┐ acknowledgement held
/// alice background ── pass, rest: in flight, nothing sent
///                       acknowledged ┘
/// ```
#[test]
fn a_background_pass_leaves_a_batch_in_flight_to_its_finisher() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let alice = active(&server, account(0xa1), 1);
        let space = new_project(&server, &alice);
        let bob = active(&server, account(0xb0), 2);
        add_member(&server, &alice, space, &bob.id());
        pump(&server, &alice.db);
        alice.write(&server, space, SECRET);
        assert_eq!(alice.pass(&server, space).unwrap(), 1);
        let address = alice.address(space);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        alice.client.limit_rotation_first_batch_for_test(0);

        assert_eq!(alice.rotate(&server, space), 0);
        let v1 = versions(&server, space).pop().unwrap();
        alice.client.hold_rotation_batches_for_test(true);
        let mut sync = std::pin::pin!(alice.client.sync_spaces(&alice.db, &mut watch));
        drive_until_held(&server, &alice.db, sync.as_mut(), || {
            alice.client.rotation_batch_held_for_test()
        });
        assert_eq!(deliveries_of(&server, space, &v1).len(), 1);
        alice.client.hold_rotation_batches_for_test(false);
        assert!(
            drive(
                &server,
                &[&alice.db],
                alice.client.background_step_for_test(&alice.db, &address),
            )
            .unwrap()
        );
        drive(&server, &[&alice.db], sync).unwrap();
        assert_eq!(
            deliveries_of(&server, space, &v1).len(),
            1,
            "bob got a second delivery of version 1"
        );
        assert!(
            alice
                .client
                .rotation_rest_for_test(&address)
                .unwrap()
                .is_empty()
        );
    });
}

/// Alice's project with three other members and a note, each member
/// holding version 0: the server, Alice, the members' account IDs and the
/// project.
fn alice_and_three(server: &Db) -> (Device, BTreeSet<String>, uuid::Uuid) {
    let alice = active(server, account(0xa1), 1);
    let space = new_project(server, &alice);
    let mut members = BTreeSet::new();
    for seed in 2..=4 {
        let member = active(server, account(seed), seed);
        add_member(server, &alice, space, &member.id());
        members.insert(member.id());
    }
    pump(server, &alice.db);
    alice.write(server, space, SECRET);
    assert_eq!(alice.pass(server, space).unwrap(), 3);
    (alice, members, space)
}

/// Contract: a pass's author's step does not run once another step
/// completed at the version the pass read while it waited. Alice rotates a
/// space of four members to version 1, delivering to all three others at
/// once, so the step is queued. Her pass reads version 1 and, before its
/// step's first transaction, her sync runs the queued step, which
/// completes. A delayed copy of a version-0 delivery then reaches the
/// server; the pass's step, resumed, leaves it.
///
/// The check that stops the pass's step saves reads and is not a protocol
/// guarantee: a step already inside its transaction when the other one
/// completes may still delete the copy, which the protocol allows (§3.5).
/// What a racing step may delete is in
/// `a_racing_step_deletes_only_what_its_own_read_allows`.
///
/// ```text
/// alice ──successor v1 + 3 deliveries──► server      (step queued)
/// alice pass ── reads v1, nothing to deliver ── step held ┐
/// alice sync ──delete v0→3 members──► server: step done at v1
/// a delayed copy of a v0 delivery reaches the server      │
///                         step resumed ── the copy stays ─┘
/// ```
#[test]
fn a_passs_step_stops_once_another_step_completed_at_its_version() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let (alice, members, space) = alice_and_three(&server);
        let v0 = versions(&server, space)[0].clone();
        let copy = delayed_copy(&deliveries_of(&server, space, &v0)[0]);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        let mut sync = || {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap()
        };
        sync();

        assert_eq!(alice.rotate(&server, space), 3);
        let address = alice.address(space);
        alice.client.hold_pass_author_steps_for_test(true);
        let mut pass = std::pin::pin!(deliver_for(&alice.client, &alice.db, &address));
        drive_until_held(&server, &alice.db, pass.as_mut(), || {
            alice.client.pass_author_step_held_for_test()
        });
        alice.client.hold_pass_author_steps_for_test(false);
        sync();
        assert_eq!(live(&server, space), [BTreeSet::new(), members.clone()]);

        block_on(server.insert(SPACE_DELIVERIES, copy, Default::default())).unwrap();
        pump(&server, &alice.db);
        assert_eq!(deliveries_of(&server, space, &v0).len(), 1);
        assert_eq!(drive(&server, &[&alice.db], pass).unwrap(), 0);
        assert_eq!(
            deliveries_of(&server, space, &v0).len(),
            1,
            "the pass's step ran after the sync's completed at version 1"
        );
    });
}

/// Contract: an author's step that races another for the same version
/// deletes only what the rule allows at its own transaction's cut, never
/// a recipient's only route to a key. Alice rotates a space of four members
/// to version 1, delivering to all three others at once, so the step is
/// queued. Her pass reads version 1, passes its last check and waits on
/// its transaction's reads while her sync runs the queued step, which
/// completes. Delayed copies of Bob's and Carol's version-0 deliveries then
/// reach the server, and Carol's version-1 delivery is gone from it. The
/// pass's step resumes: it deletes Bob's copy (he holds version 1, which
/// opens version 0), and keeps Carol's, her only delivery of the space.
///
/// ```text
/// alice ──successor v1 + 3 deliveries──► server      (step queued)
/// alice pass ── reads v1 ── step past its check, reads waiting ┐
/// alice sync ──delete v0→3 members──► server: step done at v1   │
/// copies of v0→bob, v0→carol reach the server; v1→carol gone    │
///                step resumed ──delete v0→bob──► server; v0→carol stays ┘
/// ```
#[test]
fn a_racing_step_deletes_only_what_its_own_read_allows() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let (alice, members, space) = alice_and_three(&server);
        let v0 = versions(&server, space)[0].clone();
        let old = deliveries_of(&server, space, &v0);
        let (holding, lacking) = (delayed_copy(&old[0]), delayed_copy(&old[1]));
        let recipient = |copy: &BTreeMap<String, Value>| copy["recipientAccountId"].clone();
        let reports = observe_reports(&alice.client);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        let mut sync = || {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap()
        };
        sync();

        assert_eq!(alice.rotate(&server, space), 3);
        let address = alice.address(space);
        alice.client.hold_pass_author_steps_for_test(true);
        let mut pass = std::pin::pin!(deliver_for(&alice.client, &alice.db, &address));
        drive_until_held(&server, &alice.db, pass.as_mut(), || {
            alice.client.pass_author_step_held_for_test()
        });
        alice.client.hold_pass_author_steps_for_test(false);
        // One poll with no database turn: the step passes its check and
        // its transaction waits for the server.
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(pass.as_mut().poll(&mut cx).is_pending());
        sync();
        assert_eq!(live(&server, space), [BTreeSet::new(), members.clone()]);

        let v1 = versions(&server, space)[1].clone();
        let carols = deliveries_of(&server, space, &v1)
            .into_iter()
            .find(|row| row.cell("recipientAccountId") == Some(recipient(&lacking)))
            .unwrap()
            .row_uuid();
        block_on(server.delete(SPACE_DELIVERIES, carols, Default::default())).unwrap();
        for copy in [holding, lacking.clone()] {
            block_on(server.insert(SPACE_DELIVERIES, copy, Default::default())).unwrap();
        }
        pump(&server, &alice.db);
        assert_eq!(deliveries_of(&server, space, &v0).len(), 2);

        assert_eq!(drive(&server, &[&alice.db], pass).unwrap(), 0);
        let left: Vec<_> = deliveries_of(&server, space, &v0)
            .iter()
            .map(|row| row.cell("recipientAccountId"))
            .collect();
        assert_eq!(
            left,
            [Some(recipient(&lacking))],
            "the racing step deleted a delivery its own read did not allow, or \
             left the one it allowed"
        );
        assert!(
            !reports
                .borrow()
                .iter()
                .any(|report| matches!(report, Report::CompactionFailed { .. })),
            "{:?}",
            reports.borrow()
        );
    });
}

/// Contract: a late batch of an older rotation's rest leaves a newer
/// rotation's completed step completed. Alice rotates a space of four
/// members to version 1 with no deliveries of her own, so all three are
/// left to the rest. Her sync's batch of that rest commits; before it is
/// acknowledged she rotates to version 2, delivering to all three at once,
/// and her pass runs version 2's step, which completes. A delayed copy of
/// a version-0 delivery then reaches the server. The sync resumes, having
/// sent three deliveries of version 1; her next syncs leave the copy.
///
/// The copy is a probe for whether a completed step runs again, which this
/// client avoids to save reads. Its survival is not a protocol guarantee:
/// any later step may delete an eligible copy (protocol §3.5).
///
/// ```text
/// alice ──successor v1, no deliveries──► server       (rest: 3 members)
/// alice sync rest ──v1→3 members──► server ┐ acknowledgement held
/// alice ──successor v2 + 3 deliveries──► server       │
/// alice pass ──delete v0, v1──► server: step done at v2
/// a delayed copy of a v0 delivery reaches the server  │
///                       acknowledged: 3 sent of v1 ───┘
/// alice sync, sync ── the copy stays
/// ```
#[test]
fn a_late_batch_of_an_older_rest_leaves_a_newer_step_completed() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let (alice, members, space) = alice_and_three(&server);
        let v0 = versions(&server, space)[0].clone();
        let copy = delayed_copy(&deliveries_of(&server, space, &v0)[0]);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        drive(
            &server,
            &[&alice.db],
            alice.client.sync_spaces(&alice.db, &mut watch),
        )
        .unwrap();

        alice.client.limit_rotation_first_batch_for_test(0);
        assert_eq!(alice.rotate(&server, space), 0);
        alice.client.hold_rotation_batches_for_test(true);
        {
            let mut sync = std::pin::pin!(alice.client.sync_spaces(&alice.db, &mut watch));
            drive_until_held(&server, &alice.db, sync.as_mut(), || {
                alice.client.rotation_batch_held_for_test()
            });
            assert_eq!(live(&server, space)[1], members);
            alice.client.hold_rotation_batches_for_test(false);
            alice
                .client
                .limit_rotation_first_batch_for_test(DELIVERY_BATCH);
            assert_eq!(alice.rotate(&server, space), 3);
            assert_eq!(alice.pass(&server, space).unwrap(), 0);
            assert_eq!(
                live(&server, space),
                [BTreeSet::new(), BTreeSet::new(), members.clone()]
            );

            block_on(server.insert(SPACE_DELIVERIES, copy, Default::default())).unwrap();
            pump(&server, &alice.db);
            drive(&server, &[&alice.db], sync).unwrap();
        }
        assert_eq!(deliveries_of(&server, space, &v0).len(), 1);
        for _ in 0..2 {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap();
        }
        assert_eq!(
            deliveries_of(&server, space, &v0).len(),
            1,
            "version 1's late batch made version 2's completed step run again"
        );
    });
}

/// Contract: a queued author's step stays queued until it has run, so a
/// sync dropped while it runs leaves it to the next. Alice rotates a space
/// of four members to version 1, delivering to all three others at once,
/// so the step is queued. Her sync begins the step and is dropped before
/// its first transaction; her next syncs run it.
///
/// ```text
/// alice ──successor v1 + 3 deliveries──► server      (step queued)
/// alice sync ── step held ── dropped
/// alice sync ──delete v0→3 members──► server
/// ```
#[test]
fn a_sync_dropped_during_a_queued_step_leaves_it_for_the_next() {
    within(|| {
        let server = secure_authority_with(&compacting(), None);
        let (alice, members, space) = alice_and_three(&server);
        let mut watch = block_on(alice.client.watch_spaces(&alice.db)).unwrap();
        drive(
            &server,
            &[&alice.db],
            alice.client.sync_spaces(&alice.db, &mut watch),
        )
        .unwrap();

        assert_eq!(alice.rotate(&server, space), 3);
        alice.client.hold_queued_author_steps_for_test(true);
        {
            let mut sync = std::pin::pin!(alice.client.sync_spaces(&alice.db, &mut watch));
            drive_until_held(&server, &alice.db, sync.as_mut(), || {
                alice.client.queued_author_step_held_for_test()
            });
        }
        alice.client.hold_queued_author_steps_for_test(false);
        assert_eq!(live(&server, space), [members.clone(), members.clone()]);
        for _ in 0..2 {
            drive(
                &server,
                &[&alice.db],
                alice.client.sync_spaces(&alice.db, &mut watch),
            )
            .unwrap();
        }
        assert_eq!(
            live(&server, space),
            [BTreeSet::new(), members],
            "the dropped sync's step was lost"
        );
    });
}
