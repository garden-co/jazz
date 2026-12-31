//! A page's first edits in a draft, made by two people who have not seen each
//! other's, all survive (SPEC 11 §11.4, "two writers' first edits of an
//! inherited document both survive"), however often each saves before
//! syncing, and with an edit of main made meanwhile.
//!
//! ```text
//! main:   page ──────────────┬──────────── edit ─►
//! draft:       alice: a0 a1 ─┘ (lands first)
//!              bob:   b0 b1 ─────► merged over alice's, both saves
//! ```

use crate::common::{allow_all_policies, compile_schema};
use jazz_types::legacy_test_future::ResultFutureExt;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::rc::Rc;

use jazz::db::{
    Db, DbConfig, DbIdentity, ExactWriteTarget, FileOptions, InsertOptions, ReadOpts,
    RemoteLinkHint, SubscriptionStream, SyncMessage, Transport, TransportError, UpdateOptions,
    Upstream, WriteTarget, block_on, decode_message, encode_frames_for_peer,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::protocol::{BranchSelector, BranchViewBase};
use jazz::query::Query;
use jazz::records::Value;
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, RowDescriptor, Schema, TableName,
    TableSchema,
};
use jazz::wire::{WireFeatures, current_wire_features};

type Frames = Rc<RefCell<VecDeque<Vec<u8>>>>;

/// One end of a link that carries real frames under `features`, what both
/// ends' versions have in common.
struct Pipe {
    out: Frames,
    inbound: Frames,
    features: WireFeatures,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        let frames = encode_frames_for_peer(message, self.features)?;
        assert_eq!(frames.len(), 1, "small messages");
        self.out.borrow_mut().extend(frames);
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        let frame = self.inbound.borrow_mut().pop_front()?;
        Some(decode_message(&frame).unwrap())
    }

    fn features(&self) -> WireFeatures {
        self.features
    }
}

/// Connect `client` to `server`, which serves it as `author`.
fn link(client: &Db, server: &Db, author: AuthorSubject, features: WireFeatures) -> Upstream {
    let (up, down) = (Frames::default(), Frames::default());
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        features,
    })));
    let served = Pipe {
        out: down,
        inbound: up,
        features,
    };
    server.accept_subscriber(Box::new(served), author).unwrap();
    block_on(client.set_remote_link_hint(RemoteLinkHint::Live));
    upstream
}

/// A page's merging `body`, a plain `title`, and its branch.
fn open(node: u8) -> Db {
    open_in(node, None)
}

/// [`open`], its store in a file at `path`.
fn open_in(node: u8, path: Option<&Path>) -> Db {
    let schema = compile_schema(&Schema::from([(
        TableName::new("pages"),
        TableSchema {
            columns: RowDescriptor::new(vec![
                ColumnDescriptor::new("body", ColumnType::Text)
                    .merge_strategy(ColumnMergeStrategy::Text),
                ColumnDescriptor::new("title", ColumnType::Text),
                ColumnDescriptor::new("branch_id", ColumnType::Uuid),
            ]),
            indexed_columns: None,
            composite_indexes: Vec::new(),
            policies: allow_all_policies(),
            sharding: None,
            branch_by: vec!["branch_id".into()],
            history: Default::default(),
        },
    )]));
    let identity = DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author: author(node),
    };
    let config = DbConfig::new(schema, identity);
    match path {
        Some(path) => block_on(Db::open_at(config, path, FileOptions::default())).unwrap(),
        None => block_on(Db::open(config)).unwrap(),
    }
}

/// The server's node acts as the system, each other as its own user.
fn author(node: u8) -> AuthorSubject {
    match node {
        SERVER => AuthorSubject::SYSTEM,
        node => AuthorSubject::for_test_bytes([node; 16]),
    }
}

const SERVER: u8 = 0xc0;
const ALICE: usize = 0;
const BOB: usize = 1;

fn branch(byte: u8) -> BranchSelector {
    let id = Value::Uuid(uuid::Uuid::from_bytes([byte; 16]));
    BranchSelector::new([("branch_id", id)])
}

/// Main, branch 1.
fn main() -> (BranchSelector, Option<BranchViewBase>) {
    (branch(1), None)
}

/// The draft, branch 2, over the live main.
fn draft() -> (BranchSelector, Option<BranchViewBase>) {
    (branch(2), Some(BranchViewBase::Current(branch(1))))
}

/// A server and alice and bob, who both watch the draft of the one page.
struct Net {
    server: Db,
    users: [Db; 2],
    page: RowUuid,
    /// What the draft is a view over: main as it is, or as it was at a cut.
    base: BranchViewBase,
    _links: Vec<(Upstream, SubscriptionStream)>,
}

impl Net {
    fn new(body: &str) -> Self {
        Self::with(open(SERVER), body)
    }

    fn with(server: Db, body: &str) -> Self {
        block_on(server.set_authority()).unwrap();
        let users = [10, 11].map(open);
        let mut links = Vec::new();
        for (db, node) in users.iter().zip([10, 11]) {
            let up = link(db, &server, author(node), current_wire_features());
            let query = db.prepare_query(&Query::from("pages")).unwrap();
            let (head, base) = draft();
            let options = ReadOpts::default().branch_view(head, base);
            links.push((up, block_on(db.subscribe(&query, options)).unwrap()));
        }
        let cells = BTreeMap::from([
            ("body".to_owned(), Value::String(body.to_owned())),
            ("title".to_owned(), Value::String("title".to_owned())),
        ]);
        let options = InsertOptions {
            target: ExactWriteTarget::Branch(branch(1)),
            ..Default::default()
        };
        let page = block_on(server.insert("pages", cells, options)).unwrap();
        let net = Net {
            server,
            users,
            page: page.row_uuid(),
            base: BranchViewBase::Current(branch(1)),
            _links: links,
        };
        net.sync();
        net
    }

    /// The draft is a view over main as it is now, from here on.
    fn freeze(&mut self) {
        self.base = BranchViewBase::Snapshot {
            branch: branch(1),
            snapshot: block_on(self.server.capture_snapshot()).unwrap(),
        };
    }

    /// Everything sent arrives, and is answered.
    fn sync(&self) {
        for _ in 0..12 {
            self.sync_one(ALICE);
            self.sync_one(BOB);
        }
    }

    fn sync_one(&self, user: usize) {
        block_on(self.users[user].tick()).unwrap();
        block_on(self.server.tick()).unwrap();
    }

    fn write(
        &self,
        db: &Db,
        (head, base): (BranchSelector, Option<BranchViewBase>),
        column: &str,
        text: String,
    ) {
        let options = UpdateOptions {
            target: WriteTarget::BranchView { head, base },
            ..Default::default()
        };
        let cells = BTreeMap::from([(column.to_owned(), Value::String(text))]);
        block_on(db.update("pages", self.page, cells, options)).unwrap();
    }

    /// The page as `db` shows it in the draft.
    fn shown(&self, db: &Db) -> String {
        let query = db.prepare_query(&Query::from("pages")).unwrap();
        let options = ReadOpts::default().branch_view(branch(2), Some(self.base.clone()));
        let rows = block_on(db.all(&query, options)).unwrap();
        match rows[0].cell("body") {
            Some(Value::String(text)) => text,
            other => panic!("{other:?}"),
        }
    }

    /// The page's body on main, at `db`.
    fn main_on(&self, db: &Db) -> String {
        let query = db.prepare_query(&Query::from("pages")).unwrap();
        let options = ReadOpts::default().branch_view(branch(1), None);
        match block_on(db.all(&query, options)).unwrap()[0].cell("body") {
            Some(Value::String(text)) => text,
            other => panic!("{other:?}"),
        }
    }

    /// Whether the draft has its own copy of the page at the server.
    fn draft_has_its_own(&self) -> bool {
        let query = self.server.prepare_query(&Query::from("pages")).unwrap();
        let options = ReadOpts::default().branch_view(branch(2), None);
        !block_on(self.server.all(&query, options))
            .unwrap()
            .is_empty()
    }

    /// `user` saves the draft's page as `text`.
    fn save_as(&self, user: usize, text: String) {
        let draft = (branch(2), Some(self.base.clone()));
        self.write(&self.users[user], draft, "body", text);
    }

    /// `user` saves the draft's page with `from` replaced by `to`.
    fn save(&self, user: usize, from: &str, to: &str) {
        let db = &self.users[user];
        let text = self.shown(db);
        assert!(text.contains(from), "{from:?} in {text:?}");
        self.save_as(user, text.replacen(from, to, 1));
    }

    /// The draft's page, which everyone must show alike.
    fn end(&self) -> String {
        self.sync();
        let end = self.shown(&self.server);
        for db in &self.users {
            assert_eq!(self.shown(db), end);
            assert_eq!(db.pending_upload_count(), 0);
        }
        end
    }
}

/// Alice saves the page up to three times and bob up to three times, neither
/// seeing the other's; alice's saves reach the server first. Every word of
/// both is there once, in a draft over main as it is and over a cut of it.
#[test]
fn every_save_of_two_first_editors_survives() {
    let saves = [(1, 1), (2, 1), (1, 2), (2, 2), (1, 3), (3, 3)];
    for (frozen, (alices, bobs)) in [false, true]
        .into_iter()
        .flat_map(|f| saves.map(|s| (f, s)))
    {
        let mut net = Net::new("[a0] [a1] [a2] | [b0] [b1] [b2]");
        if frozen {
            net.freeze();
        }
        for (user, name, saves) in [(ALICE, "a", alices), (BOB, "b", bobs)] {
            for nth in 0..saves {
                net.save(
                    user,
                    &format!("[{name}{nth}]"),
                    &format!("{name}{nth} typed"),
                );
            }
        }
        let typed = |name: &str, saves: usize| {
            let part = |nth| match nth < saves {
                true => format!("{name}{nth} typed"),
                false => format!("[{name}{nth}]"),
            };
            [0, 1, 2].map(part).join(" ")
        };
        let want = format!("{} | {}", typed("a", alices), typed("b", bobs));
        assert_eq!(
            net.end(),
            want,
            "frozen {frozen}, alice {alices}, bob {bobs}"
        );
    }
}

/// A draft over a cut of main that main has not moved past, or has: alice's
/// and bob's first edits merge over the page the draft shows, main's newest
/// at the cut, never an older one.
#[test]
fn first_edits_over_a_cut_merge_over_the_page_it_shows() {
    for moves_on in [false, true] {
        let mut net = Net::new("old");
        let now = "new | [a] | [b]";
        net.write(&net.server, main(), "body", now.to_owned());
        net.sync();
        net.freeze();
        if moves_on {
            net.write(&net.server, main(), "body", "later".to_owned());
            net.sync();
        }
        for (user, from, to) in [(ALICE, "[a]", "alice"), (BOB, "[b]", "bob")] {
            net.save_as(user, now.replace(from, to));
        }
        assert_eq!(net.end(), "new | alice | bob", "main moves on {moves_on}");
    }
}

/// Bob saves a title between two saves of the page, over alice's page: the
/// server merges his last save over the page as he last sent it.
#[test]
fn a_save_of_another_column_in_between_loses_no_word() {
    let net = Net::new("[a] | [b0] [b1]");
    net.save(ALICE, "[a]", "alice");
    net.save(BOB, "[b0]", "bob");
    net.write(&net.users[BOB], draft(), "title", "bob's".to_owned());
    net.save(BOB, "[b1]", "again");
    assert_eq!(net.end(), "alice | bob again");
}

/// Bob alone makes the draft's first edits, twice, while carol edits the page
/// on main. The draft gets her words with his first save, as from one save,
/// and his second keeps them.
#[test]
fn an_edit_of_main_made_meanwhile_stays_in_the_draft() {
    let net = Net::new("[c] | [b0] [b1]");
    let carols = "carol | [b0] [b1]".to_owned();
    net.write(&net.server, main(), "body", carols);
    net.save(BOB, "[b0]", "bob");
    net.save(BOB, "[b1]", "again");
    assert_eq!(net.end(), "carol | bob again");
}

/// Bob starts the draft from live main. Carol edits main and Bob receives
/// her edit before committing. The draft must keep both writers' text.
///
/// Bob    stage draft ──────────────► commit
/// Carol               edit main ──┘
#[test]
fn a_first_draft_transaction_merges_a_base_edit_received_before_commit() {
    let net = Net::new("[c] | [b0] [b1]");
    let bob = &net.users[BOB];
    let tx = block_on(bob.mergeable_tx()).unwrap();
    let (head, base) = draft();
    block_on(tx.update(
        "pages",
        net.page,
        BTreeMap::from([(
            "body".to_owned(),
            Value::String("[c] | bob [b1]".to_owned()),
        )]),
        UpdateOptions {
            target: WriteTarget::BranchView { head, base },
            ..Default::default()
        },
    ))
    .unwrap();
    net.write(&net.server, main(), "body", "carol | [b0] [b1]".to_owned());
    net.sync();
    assert_eq!(net.main_on(bob), "carol | [b0] [b1]");
    assert!(!net.draft_has_its_own());

    block_on(tx.commit()).unwrap();
    assert_eq!(net.end(), "carol | bob [b1]");
}

/// Bob stages a title then a body for the draft's first copy. Carol edits
/// main on the same local store before he commits.
///
/// Bob    stage draft title and body ──────────────► commit
/// Carol                               edit main ──┘
#[test]
fn a_first_local_draft_transaction_merges_a_base_edit_before_commit() {
    let net = Net::new("[c] | [b0] [b1]");
    let db = &net.server;
    let tx = block_on(db.mergeable_tx()).unwrap();
    let (head, base) = draft();
    let options = UpdateOptions {
        target: WriteTarget::BranchView { head, base },
        ..Default::default()
    };
    for (column, content) in [("title", "bob's title"), ("body", "[c] | bob [b1]")] {
        block_on(tx.update(
            "pages",
            net.page,
            BTreeMap::from([(column.to_owned(), Value::String(content.to_owned()))]),
            options.clone(),
        ))
        .unwrap();
    }
    net.write(db, main(), "body", "carol | [b0] [b1]".to_owned());

    block_on(tx.commit()).unwrap();
    assert_eq!(net.end(), "carol | bob [b1]");
    assert_eq!(net.main_on(db), "carol | [b0] [b1]");
}

/// What a writer takes out stays out: bob, over alice's words, saves a word
/// and then takes it out again, and alice cuts a word both had inherited.
#[test]
fn words_taken_out_by_a_later_save_stay_out() {
    let net = Net::new("one two | three four");
    net.save(ALICE, "two", "alice");
    net.save(ALICE, "one ", "");
    net.save(BOB, "three", "three bob");
    net.save(BOB, " bob", "");
    net.save(BOB, "four", "4");
    assert_eq!(net.end(), "alice | three 4");
}

/// Bob edits main's page and then, before he syncs, saves it in the draft,
/// once or twice, while carol's edit of main lands first. His edit of main is
/// merged with hers, so his draft copies a page he never saw: her words stay
/// with his second save as with his first.
#[test]
fn a_copy_of_the_writer_s_own_merged_edit_of_main_keeps_every_word() {
    for (saves, last) in [(1, "[b1]"), (2, "again")] {
        let net = Net::new("[c] | [m] [b0] [b1]");
        let carols = "carol | [m] [b0] [b1]".to_owned();
        net.write(&net.server, main(), "body", carols);
        let bobs = "[c] | bob [b0] [b1]".to_owned();
        net.write(&net.users[BOB], main(), "body", bobs);
        net.save(BOB, "[b0]", "draft");
        if saves == 2 {
            net.save(BOB, "[b1]", "again");
        }
        let want = format!("carol | bob draft {last}");
        assert_eq!(net.end(), want, "{saves} saves");
    }
}

/// Random drafts of one writer: bob edits main's page a few times and then
/// saves it in the draft, over main as it is, while carol edits main all along
/// and he syncs now and then. The draft ends with his half as he last saved it
/// and hers as it was on main when his first save landed: whatever he saves
/// later, her words neither go nor change.
#[test]
fn random_drafts_of_one_writer_keep_what_their_first_save_landed_on() {
    let var = |name: &str, or: u64| std::env::var(name).map_or(or, |v| v.parse().unwrap());
    let start = var("DRAFT_RANDOM_START", 0);
    let mut wrong = Vec::new();
    for seed in start..start + var("DRAFT_RANDOM_N", 60) {
        let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let net = Net::new("carol0 | b1 b2 b3");
        let on_main = random.below(4);
        let (mut carols, mut bobs, mut saves) = ("carol0".to_owned(), String::new(), 0);
        let mut landed_on = None;
        let mut log = Vec::new();
        for step in 0..12 {
            match random.below(6) {
                0 | 1 => {
                    log.push(format!("carol{step}"));
                    let text = net.main_on(&net.server);
                    net.write(
                        &net.server,
                        main(),
                        "body",
                        text.replace(&carols, &format!("carol{step}")),
                    );
                    carols = format!("carol{step}");
                }
                2 => {
                    log.push("sync".to_owned());
                    net.sync_one(BOB);
                }
                _ => {
                    let text = net.shown(&net.users[BOB]);
                    let (hers, his) = text.split_once(" | ").unwrap();
                    let mut words: Vec<&str> = his.split(' ').collect();
                    let word = format!("add{step}");
                    let at = random.below(words.len());
                    match random.below(3) {
                        0 if words.len() > 1 => drop(words.remove(at)),
                        1 => words[at] = &word,
                        _ => words.insert(at, &word),
                    }
                    bobs = words.join(" ");
                    let text = format!("{hers} | {bobs}");
                    log.push(format!(
                        "{} {text}",
                        ["draft", "main"][(saves < on_main) as usize]
                    ));
                    match saves < on_main {
                        true => net.write(&net.users[BOB], main(), "body", text),
                        false => net.save_as(BOB, text),
                    }
                    saves += 1;
                }
            }
            if landed_on.is_none() && net.draft_has_its_own() {
                landed_on = Some(carols.clone());
            }
        }
        let end = net.end();
        let want = format!("{} | {bobs}", landed_on.unwrap_or(carols));
        if saves > on_main && end != want {
            wrong.push(format!("seed {seed}: {end:?}, not {want:?}: {log:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Random drafts: alice types in the left half of a page and bob in the
/// right, adding, replacing and taking out words, each going offline for a
/// while from before the first save on; carol edits main meanwhile, which the
/// draft is a view over as it is or as of a cut. A half
/// has one writer, so it must end exactly as they last saved it: a lost, a
/// doubled or a returned word each shows. `DRAFT_RANDOM_N` and
/// `DRAFT_RANDOM_START` run other seeds.
#[test]
fn random_first_drafts_end_as_each_writer_left_their_half() {
    let var = |name: &str, or: u64| std::env::var(name).map_or(or, |v| v.parse().unwrap());
    let start = var("DRAFT_RANDOM_START", 0);
    let mut wrong = Vec::new();
    let seeds = start..start + var("DRAFT_RANDOM_N", 60);
    let all = seeds.clone().count();
    for seed in seeds {
        let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut net = Net::new("carol0\n|\na1 a2 a3 a4\n|\nb1 b2 b3 b4");
        if random.below(2) == 0 {
            net.freeze();
        }
        let mut halves = ["a1 a2 a3 a4", "b1 b2 b3 b4"].map(str::to_owned);
        let mut log = Vec::new();
        for step in 0..14 {
            let user = random.below(2);
            match random.below(8) {
                0 => {
                    log.push("carol edits main".to_owned());
                    let text = format!("carol{step}\n|\na1 a2 a3 a4\n|\nb1 b2 b3 b4");
                    net.write(&net.server, main(), "body", text);
                }
                1 | 2 => {
                    log.push(format!("{user} syncs"));
                    for _ in 0..1 + random.below(3) {
                        net.sync_one(user);
                    }
                }
                _ => {
                    let db = &net.users[user];
                    let text = net.shown(db);
                    let mut parts: Vec<&str> = text.split("\n|\n").collect();
                    let mut words: Vec<String> =
                        parts[1 + user].split(' ').map(str::to_owned).collect();
                    let at = random.below(words.len());
                    match random.below(4) {
                        0 if words.len() > 1 => drop(words.remove(at)),
                        1 => words[at] = format!("new{step}"),
                        _ => words.insert(at, format!("add{step}")),
                    }
                    let half = words.join(" ");
                    parts[1 + user] = &half;
                    log.push(format!("{user} saves {half}"));
                    net.save_as(user, parts.join("\n|\n"));
                    halves[user] = half;
                }
            }
        }
        let end = net.end();
        let parts: Vec<&str> = end.split("\n|\n").collect();
        if parts.len() != 3 || parts[1..] != halves || parts[0].split(' ').count() != 1 {
            wrong.push(format!("seed {seed}: {end:?}, not {halves:?}: {log:?}"));
        }
    }
    let first = wrong.first();
    assert!(wrong.is_empty(), "{} of {all}: {first:?}", wrong.len());
}

/// A xorshift generator.
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// White-box, to pin a stored encoding (SPEC 4 §4.6): a draft's first copy
/// keeps `_base` 0 when it landed over an edit its writer never saw, and none
/// otherwise.
#[test]
fn a_first_copy_over_an_unseen_edit_keeps_base_0() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server.sqlite");
    let net = Net::with(open_in(SERVER, Some(&path)), "[a] | [b0] [b1]");
    net.save(ALICE, "[a]", "alice");
    net.save(BOB, "[b0]", "bob");
    net.save(BOB, "[b1]", "again");
    net.sync();
    let file = rusqlite::Connection::open(&path).unwrap();
    let mut bases = Vec::new();
    for table in ["pages__h", "pages"] {
        let sql = format!(
            "SELECT _clock, _base FROM {table} WHERE _clock > 0 AND instr(_branch, ?1) > 0 ORDER BY 1"
        );
        let mut versions = file.prepare(&sql).unwrap();
        let rows = versions.query_map([vec![2u8; 16]], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?))
        });
        bases.extend(rows.unwrap().map(Result::unwrap));
    }
    let [(_, alices), (bobs_at, bobs), (_, again)] = bases[..] else {
        panic!("{bases:?}");
    };
    assert_eq!((alices, bobs, again), (None, Some(0), Some(-bobs_at)));
}
