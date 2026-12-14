//! Encrypted text merges under editors (E2EE protocol §5.7, "Equivalence
//! with plaintext"; `INV-E2EE-MERGE-3`): several writers type into their
//! own paragraphs of one note through editors that build every write on
//! what they show, and at the end every paragraph holds exactly what its
//! writer typed, on every device, in the encrypted app and in its
//! plaintext twin.
//!
//! ```text
//!   keystrokes (seeded) ──┬─► encrypted world: authority + W writers + 1 reader (real hooks, resolving)
//!                         └─► plaintext twin:  authority + W writers + 1 reader
//!   every 100 ms a writer's editor writes what it typed as a text edit of
//!   what it shows (`editedFrom`), retrying while the store refuses;
//!   live values replace what an editor shows, its own echoes aside
//!   (`textFieldSync`); links deliver after 40 ms ± 10 ms
//!   at the end, all online: each paragraph == what its writer typed,
//!   every device shows the same note, both worlds the same note
//! ```
//!
//! The equivalence fuzz (`e2ee_text_merge_equivalence.rs`) replays the same
//! written values in both worlds, so a write built on a wrong shown value
//! is replayed faithfully in both and goes unseen. Here the oracle is what
//! the writers typed. Notes start past the 64 KiB inline limit of a sealed
//! cell, so resolutions are stored chunked, and every device resolves (the
//! writer at once, the others after the delay), with the mismatch check on:
//! no device may report `merge-mismatch` or `merge-resolution-unreadable`.
//!
//! CI runs seeds 1 and 2 (a test each) with 3 writers on an 80 KB note
//! for 3 s. `JAZZ_E2EE_EDITORS_SEEDS=<n>` runs seeds 1..=n instead and
//! `JAZZ_E2EE_EDITORS_SEED=<n>` one seed (a failure prints the line that
//! replays it), scaled by `JAZZ_E2EE_EDITORS_WRITERS`, `JAZZ_E2EE_EDITORS_KB`
//! and `JAZZ_E2EE_EDITORS_SECS`: the nightly runs more seeds, more writers,
//! larger notes and longer typing.

// Behind the `e2ee-text-merge` gate (this crate's feature): CI runs it in its
// own gate-on step, so the workspace build keeps testing the gate off.
#![cfg(feature = "e2ee-text-merge")]

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;
use std::time::Duration;

use jazz::db::{
    Db, DbConfig, DbIdentity, InsertOptions, LargeValueUpdate, ReadOpts, ReadTier, SyncMessage,
    Transport, TransportError, UpdateOptions, Upstream, block_on,
};
use jazz::e2ee::{E2eeDeclarations, EncryptedColumn, EncryptionEntry, PlainType, TextMerge};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::Query;
use jazz::records::Value;
use jazz::schema::JazzSchema;
use jazz::tools::deployment::artifact::system_tables::{
    MERGE_RESOLUTIONS, merge_resolutions_table,
};
use jazz::tools::{
    ColumnDescriptor, ColumnMergeStrategy, ColumnType, Operation, PolicyExpr, RowDescriptor,
    Schema, TableName, TablePolicies, TableSchema,
};
use jazz::wire::{WireFeatures, current_wire_features};
use jazz_e2ee::OsRandom;
use jazz_e2ee::registry::Registry;
use jazz_e2ee_client::{ClientConfig, E2eeClient, MemoryStore, Report};
use jazz_sim::distributions::Lcg;

const ACCOUNT: &str = "a11ce000-0000-5000-8000-00000000a11c";
const ENVIRONMENT: &str = "sim";
const PROJECT: [u8; 16] = [
    0x01, 0x9a, 0x00, 0x00, 0x00, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x70,
];
const DOC: [u8; 16] = [
    0x01, 0x9a, 0x00, 0x00, 0x00, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0d, 0x0c,
];
/// One step of virtual time.
const STEP_MS: u64 = 10;
/// How often an editor writes what was typed since its last write.
const FLUSH_MS: u64 = 100;
/// One-way link latency, and its jitter (each way, per message).
const ONE_WAY_MS: u64 = 40;
const JITTER_MS: u64 = 10;
/// Virtual time after the typing stops for every device to settle.
const DRAIN_MS: u64 = 15_000;

fn app_id() -> jazz::app_id::AppId {
    jazz::app_id::AppId::from_name("jazz-sim-e2ee-text-merge-editors")
}

fn schema(encrypted: bool) -> JazzSchema {
    let all = TablePolicies::new()
        .with_insert(PolicyExpr::True)
        .with_update(Some(PolicyExpr::True), PolicyExpr::True)
        .with_delete(PolicyExpr::True)
        .with_select(PolicyExpr::True);
    let table = |columns: Vec<ColumnDescriptor>| TableSchema {
        columns: RowDescriptor::new(columns),
        indexed_columns: None,
        composite_indexes: Vec::new(),
        policies: all.clone(),
        branch_by: Vec::new(),
        history: Default::default(),
    };
    let body = match encrypted {
        true => ColumnDescriptor::new("body", ColumnType::Bytea),
        false => ColumnDescriptor::new("body", ColumnType::Text),
    }
    .merge_strategy(ColumnMergeStrategy::Markdown);
    let mut schema = Schema::from([
        (
            TableName::new("projects"),
            table(vec![ColumnDescriptor::new("name", ColumnType::Text)]),
        ),
        (
            TableName::new("docs"),
            table(vec![
                ColumnDescriptor::new("projectId", ColumnType::Uuid).references("projects"),
                body,
            ]),
        ),
    ]);
    if encrypted {
        let mut merges = merge_resolutions_table();
        merges.policies = TablePolicies::new().with_select(PolicyExpr::InheritsFrom {
            operation: Operation::Select,
            table_column: "tableId".to_owned(),
            id_column: "rowId".to_owned(),
            tables: vec!["docs".to_owned()],
            branch_column: Some("branch".to_owned()),
        });
        schema.insert(TableName::from(MERGE_RESOLUTIONS), merges);
    }
    JazzSchema::new(&schema).unwrap()
}

fn declarations() -> E2eeDeclarations {
    E2eeDeclarations {
        app_id: app_id(),
        environment: ENVIRONMENT.to_owned(),
        settings: Default::default(),
        tables: BTreeMap::from([(
            "docs".to_owned(),
            EncryptionEntry {
                space: "projectId".to_owned(),
                scope: "projects".to_owned(),
                columns: BTreeMap::from([(
                    "body".to_owned(),
                    EncryptedColumn {
                        plain: PlainType {
                            column_type: ColumnType::Text,
                            nullable: false,
                            default: None,
                        },
                        sealed_type: None,
                        merge: Some(TextMerge {
                            strategy: ColumnMergeStrategy::Markdown,
                            function: jazz_text::MERGE_FN,
                        }),
                    },
                )]),
                equality: Vec::new(),
            },
        )]),
    }
}

fn author(device: usize) -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa0 + device as u8; 16])
}

fn identity(node: u8, author: AuthorSubject) -> DbIdentity {
    DbIdentity {
        node: NodeUuid::from_bytes([node; 16]),
        author,
    }
}

// ---- the network: in-order links with seeded latency ----

/// One direction of a link: messages with the virtual time they arrive.
type Queue = Rc<RefCell<VecDeque<(u64, SyncMessage)>>>;

struct Pipe {
    out: Queue,
    inbound: Queue,
    clock: Rc<Cell<u64>>,
    rng: Rc<RefCell<Lcg>>,
}

impl Transport for Pipe {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        let mut out = self.out.borrow_mut();
        let jitter = self.rng.borrow_mut().usize(2 * JITTER_MS as usize + 1) as u64;
        // In order: never before the message ahead of it.
        let at = (self.clock.get() + ONE_WAY_MS + jitter - JITTER_MS)
            .max(out.back().map_or(0, |(at, _)| *at));
        out.push_back((at, message));
        Ok(())
    }

    fn try_recv(&mut self) -> Option<SyncMessage> {
        let mut inbound = self.inbound.borrow_mut();
        match inbound.front() {
            Some((at, _)) if *at <= self.clock.get() => inbound.pop_front().map(|(_, m)| m),
            _ => None,
        }
    }

    fn features(&self) -> WireFeatures {
        current_wire_features()
    }
}

fn link(
    server: &Db,
    client: &Db,
    who: AuthorSubject,
    clock: &Rc<Cell<u64>>,
    rng: &Rc<RefCell<Lcg>>,
) -> Upstream {
    let up: Queue = Rc::default();
    let down: Queue = Rc::default();
    let upstream = block_on(client.connect_upstream(Box::new(Pipe {
        out: up.clone(),
        inbound: down.clone(),
        clock: clock.clone(),
        rng: rng.clone(),
    })));
    block_on(server.accept_subscriber_with_claims(
        Box::new(Pipe {
            out: down,
            inbound: up,
            clock: clock.clone(),
            rng: rng.clone(),
        }),
        who,
        Some(BTreeMap::new()),
    ))
    .unwrap();
    upstream
}

// ---- the note and the typing ----

fn marker(writer: usize) -> String {
    format!("[w{writer}] ")
}

/// A markdown note of about `bytes` bytes of pseudo-words, with each
/// writer's (empty) paragraph spread evenly through it.
fn initial_note(bytes: usize, writers: usize, rng: &mut Lcg) -> String {
    let mut lines = Vec::new();
    let mut size = 0;
    while size < bytes {
        let words: Vec<String> = (0..rng.range_usize(6, 18))
            .map(|_| {
                (0..rng.range_usize(2, 10))
                    .map(|_| (b'a' + rng.usize(26) as u8) as char)
                    .collect()
            })
            .collect();
        let line = words.join(" ");
        size += line.len() + 1;
        lines.push(line);
    }
    let every = (lines.len() / writers).max(1);
    for writer in (0..writers).rev() {
        lines.insert(
            (writer * every + every / 2).min(lines.len()),
            marker(writer),
        );
    }
    lines.join("\n")
}

/// Keystroke `n` of writer `w`: pseudo-random letters and spaces.
fn keystroke(w: usize, n: u64) -> char {
    let mut z = ((w as u64) << 32 | n).wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    let h = z ^ (z >> 31);
    if h.is_multiple_of(6) {
        ' '
    } else {
        (b'a' + (h % 26) as u8) as char
    }
}

/// What writer `w`'s paragraph of `note` holds past its marker.
fn paragraph(note: &str, w: usize) -> Option<&str> {
    let marker = marker(w);
    let at = note.find(&marker)? + marker.len();
    let rest = &note[at..];
    Some(&rest[..rest.find('\n').unwrap_or(rest.len())])
}

// ---- one world ----

struct Device {
    db: Db,
    client: Option<E2eeClient>,
    _link: Upstream,
    live: jazz::db::SubscriptionStream,
    /// What the device shows (a writer: its editor's field).
    shown: String,
    /// The editor's own writes not yet seen back, oldest first.
    pending: Vec<String>,
}

struct Writer {
    /// Keystrokes per second.
    rate: u64,
    next_key_ms: u64,
    typed: u64,
    flushed: u64,
    /// The flush phase within FLUSH_MS.
    phase_ms: u64,
    /// Its last write was refused: it tries again next step.
    retry: bool,
}

struct World {
    encrypted: bool,
    clock: Rc<Cell<u64>>,
    server: Db,
    devices: Vec<Device>,
    writers: Vec<Writer>,
    reports: Rc<RefCell<Vec<Report>>>,
}

impl World {
    fn new(encrypted: bool, seed: u64, writers: usize, kb: usize) -> World {
        let clock = Rc::new(Cell::new(0));
        let rng = Rc::new(RefCell::new(Lcg::new(seed ^ 0x11e)));
        let server = block_on(Db::open(DbConfig::new(
            schema(encrypted),
            identity(0, AuthorSubject::SYSTEM),
        )))
        .unwrap();
        block_on(server.set_authority()).unwrap();
        block_on(server.insert(
            "projects",
            BTreeMap::from([("name".to_owned(), Value::String("plans".to_owned()))]),
            InsertOptions {
                row_id: Some(RowUuid::from_bytes(PROJECT)),
                ..Default::default()
            },
        ))
        .unwrap();
        let reports: Rc<RefCell<Vec<Report>>> = Rc::default();
        let mut world = World {
            encrypted,
            clock,
            server,
            devices: Vec::new(),
            writers: Vec::new(),
            reports,
        };
        let mut held = None;
        let mut opened = Vec::new();
        // The writers, then one reader.
        for i in 0..=writers {
            let client = encrypted.then(|| {
                let client = block_on(E2eeClient::open(ClientConfig {
                    store: Rc::new(MemoryStore::new()),
                    declarations: declarations(),
                    account_id: ACCOUNT.to_owned(),
                    registry: Registry::builtin(),
                    random: Box::new(OsRandom),
                    device_account: None,
                }))
                .unwrap();
                client.advance_settle_clock(Duration::ZERO);
                client.set_merge_mismatch_check(true);
                let sink = world.reports.clone();
                client.on_report(move |report| sink.borrow_mut().push(report.clone()));
                client
            });
            let mut config = DbConfig::new(schema(encrypted), identity(1 + i as u8, author(i)));
            if let Some(client) = &client {
                config = config.with_e2ee(client.hooks());
            }
            let db = block_on(Db::open(config)).unwrap();
            let upstream = link(&world.server, &db, author(i), &world.clock, &rng);
            opened.push((db, client, upstream));
            world.settle_links(&opened, 500);
            let (db, client, _) = opened.last().unwrap();
            if let Some(client) = client {
                let mut ready = false;
                for _ in 0..50 {
                    if block_on(client.prepare(db)).unwrap() {
                        ready = true;
                        break;
                    }
                    world.settle_links(&opened, 100);
                }
                assert!(ready, "device {i} learns the catalogue");
                let scope = block_on(db.table_identity("projects")).unwrap().unwrap().0;
                let address = jazz_e2ee::protocol::records::space::SpaceAddress::new(
                    &scope.to_string(),
                    &uuid::Uuid::from_bytes(PROJECT).to_string(),
                )
                .unwrap();
                let key = held
                    .get_or_insert_with(|| {
                        jazz_e2ee_client::testing::fixture_space_key(
                            &client.device().unwrap(),
                            &address,
                            &app_id(),
                            ENVIRONMENT,
                            ACCOUNT,
                        )
                    })
                    .clone();
                client.record_fixture_rotation_check(key.address());
                block_on(client.keep(key)).unwrap();
            }
        }
        let note = initial_note(kb * 1024, writers, &mut Lcg::new(seed ^ 0xd0c));
        block_on(opened[0].0.insert(
            "docs",
            BTreeMap::from([
                (
                    "projectId".to_owned(),
                    Value::Uuid(uuid::Uuid::from_bytes(PROJECT)),
                ),
                ("body".to_owned(), Value::String(note)),
            ]),
            InsertOptions {
                row_id: Some(RowUuid::from_bytes(DOC)),
                ..Default::default()
            },
        ))
        .unwrap();
        world.settle_links(&opened, 2_000);
        for (db, client, upstream) in opened {
            let live = block_on(db.subscribe(
                &db.prepare_query(&Query::from("docs")).unwrap(),
                ReadOpts::for_read_tier(ReadTier::LocalFirst),
            ))
            .unwrap();
            world.devices.push(Device {
                db,
                client,
                _link: upstream,
                live,
                shown: String::new(),
                pending: Vec::new(),
            });
        }
        let mut typing = Lcg::new(seed ^ 0x7e7);
        world.writers = (0..writers)
            .map(|_| {
                let rate = typing.range_usize(5, 11) as u64;
                Writer {
                    rate,
                    next_key_ms: typing.usize(1000 / rate as usize) as u64,
                    typed: 0,
                    flushed: 0,
                    phase_ms: typing.usize((FLUSH_MS / STEP_MS) as usize) as u64 * STEP_MS,
                    retry: false,
                }
            })
            .collect();
        world.run_for(1_000, false);
        for (i, device) in world.devices.iter().enumerate() {
            assert!(!device.shown.is_empty(), "device {i} shows the note");
        }
        world
    }

    /// Before the editors exist: tick the server and `devices` for `ms`.
    fn settle_links(&self, devices: &[(Db, Option<E2eeClient>, Upstream)], ms: u64) {
        for _ in 0..ms / STEP_MS {
            self.clock.set(self.clock.get() + STEP_MS);
            block_on(self.server.tick()).unwrap();
            for (db, ..) in devices {
                block_on(db.tick()).unwrap();
            }
        }
    }

    fn run_for(&mut self, ms: u64, typing: bool) {
        let until = self.clock.get() + ms;
        while self.clock.get() < until {
            self.step(typing);
        }
    }

    /// One step: keystrokes, editor writes, the network, resolve passes,
    /// and what each device's live query shows.
    fn step(&mut self, typing: bool) {
        let now = self.clock.get() + STEP_MS;
        self.clock.set(now);
        if typing {
            for writer in &mut self.writers {
                while writer.next_key_ms <= now {
                    writer.typed += 1;
                    writer.next_key_ms += 1000 / writer.rate;
                }
            }
        }
        for w in 0..self.writers.len() {
            let writer = &self.writers[w];
            if writer.typed > writer.flushed
                && (writer.retry || (now + writer.phase_ms).is_multiple_of(FLUSH_MS))
            {
                self.flush(w);
            }
        }
        block_on(self.server.tick()).unwrap();
        for device in &self.devices {
            block_on(device.db.tick()).unwrap();
            if let Some(client) = &device.client {
                client.advance_settle_clock(Duration::from_millis(STEP_MS));
                block_on(client.resolve_merges(&device.db)).unwrap();
            }
        }
        self.read_live();
    }

    /// Writer `w`'s editor writes what was typed since its last write at
    /// the end of its paragraph of what it shows, as a text edit of it.
    fn flush(&mut self, w: usize) {
        let writer = &mut self.writers[w];
        let device = &mut self.devices[w];
        let before = device.shown.clone();
        let marker = marker(w);
        let at = before.find(&marker).expect("the writer's paragraph") + marker.len();
        let end = at + before[at..].find('\n').unwrap_or(before.len() - at);
        let typed: String = (writer.flushed..writer.typed)
            .map(|n| keystroke(w, n))
            .collect();
        let after = format!("{}{typed}{}", &before[..end], &before[end..]);
        let written = block_on(device.db.update_with_large_value_mutations(
            "docs",
            RowUuid::from_bytes(DOC),
            BTreeMap::new(),
            vec![LargeValueUpdate::TextEdit {
                column: "body".to_owned(),
                text: after.clone(),
                edited_from: before,
            }],
            UpdateOptions::default(),
        ));
        match written {
            Ok(_) => {}
            // Chunks not here yet, or the note is `merge-pending` here: the
            // store refuses, and the editor tries again next step.
            Err(error) if error.code == jazz::db::ErrorCode::NotObserved => {
                writer.retry = true;
                return;
            }
            Err(error) => panic!("writer {w}'s editor write: {error:?}"),
        }
        writer.retry = false;
        writer.flushed = writer.typed;
        // Local first: the editor shows its write at once.
        device.pending.push(after.clone());
        device.shown = after;
    }

    /// Each device takes its live query's newest value, as `textFieldSync`
    /// applies it: one of the editor's own writes coming back is an echo.
    fn read_live(&mut self) {
        for device in &mut self.devices {
            let mut latest = None;
            while let Some(event) = device.live.try_next_event() {
                let jazz::db::SubscriptionEvent::Delta { added, updated, .. } = event else {
                    continue;
                };
                for row in added.iter().chain(updated.iter()) {
                    latest = Some(row.row.cell("body"));
                }
            }
            let Some(Some(value)) = latest else {
                continue;
            };
            let text = match value {
                Value::String(text) => text,
                Value::Nullable(Some(inner)) => match *inner {
                    Value::String(text) => text,
                    other => panic!("body {other:?}"),
                },
                other => panic!("body {other:?}"),
            };
            if let Some(echoed) = device.pending.iter().rposition(|mine| *mine == text) {
                device.pending.drain(..=echoed);
                continue;
            }
            device.pending.clear();
            device.shown = text;
        }
    }

    /// Everything that is wrong with the world's notes: a paragraph that is
    /// not exactly what its writer typed, or a device that differs.
    fn problems(&self) -> Vec<String> {
        let world = if self.encrypted {
            "encrypted"
        } else {
            "plaintext"
        };
        let mut problems = Vec::new();
        for (i, device) in self.devices.iter().enumerate() {
            for (w, writer) in self.writers.iter().enumerate() {
                let typed: String = (0..writer.typed).map(|n| keystroke(w, n)).collect();
                let shown = paragraph(&device.shown, w);
                if shown != Some(typed.as_str()) {
                    problems.push(format!(
                        "{world}: device {i} shows writer {w}'s paragraph as {shown:?}, typed {typed:?}"
                    ));
                }
            }
            if device.shown != self.devices[0].shown {
                problems.push(format!("{world}: device {i} differs from device 0"));
            }
        }
        for report in self.reports.borrow().iter() {
            if matches!(
                report,
                Report::MergeMismatch { .. } | Report::MergeResolutionUnreadable { .. }
            ) {
                problems.push(format!("{world}: reported {report:?}"));
            }
        }
        problems
    }
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn run_seed(seed: u64, writers: usize, kb: usize, secs: u64) {
    let mut problems = Vec::new();
    let mut notes = Vec::new();
    for encrypted in [true, false] {
        let mut world = World::new(encrypted, seed, writers, kb);
        world.run_for(secs * 1000, true);
        // The editors write what is left, then everything settles.
        while world.writers.iter().any(|w| w.typed > w.flushed) {
            world.step(false);
            assert!(
                world.clock.get() < (secs + 60) * 1000,
                "the editors' last writes never went through"
            );
        }
        world.run_for(DRAIN_MS, false);
        problems.extend(world.problems());
        notes.push(world.devices[0].shown.clone());
    }
    if notes[0] != notes[1] {
        problems.push("the encrypted note differs from the plaintext one".to_owned());
    }
    assert!(
        problems.is_empty(),
        "seed {seed} ({writers} writers, {kb} KB, {secs} s): {} problems:\n{}\nreplay: \
         JAZZ_E2EE_EDITORS_SEED={seed} JAZZ_E2EE_EDITORS_WRITERS={writers} \
         JAZZ_E2EE_EDITORS_KB={kb} JAZZ_E2EE_EDITORS_SECS={secs}",
        problems.len(),
        problems
            .iter()
            .take(12)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

/// The run's scale, and the seeds `default` stands for unless the
/// environment names others (`None`: another test runs them).
fn scale(default: u64) -> Option<(Vec<u64>, usize, usize, u64)> {
    let writers = env("JAZZ_E2EE_EDITORS_WRITERS", 3) as usize;
    let kb = env("JAZZ_E2EE_EDITORS_KB", 80) as usize;
    let secs = env("JAZZ_E2EE_EDITORS_SECS", 3);
    let seeds = match (
        std::env::var("JAZZ_E2EE_EDITORS_SEED"),
        std::env::var("JAZZ_E2EE_EDITORS_SEEDS"),
    ) {
        (Ok(seed), _) if default == 1 => vec![seed.parse().expect("a seed")],
        (_, Ok(count)) if default == 1 => (1..=count.parse().expect("a count")).collect(),
        (Err(_), Err(_)) => vec![default],
        _ => return None,
    };
    Some((seeds, writers, kb, secs))
}

/// Contract: editors that build every write on what they show lose and
/// double nothing, encrypted as in plaintext, with resolutions stored
/// chunked and every device resolving. (Seed 2 caught the chunked
/// resolution corruption of the load bench.) A seed per test, so each
/// stays well inside CI's per-test watchdog.
#[test]
fn editors_keep_exactly_what_was_typed() {
    let Some((seeds, writers, kb, secs)) = scale(1) else {
        return;
    };
    for seed in seeds {
        run_seed(seed, writers, kb, secs);
    }
}

/// [`editors_keep_exactly_what_was_typed`], seed 2 (the environment's
/// seeds all run there).
#[test]
fn editors_keep_exactly_what_was_typed_seed_2() {
    let Some((seeds, writers, kb, secs)) = scale(2) else {
        return;
    };
    for seed in seeds {
        run_seed(seed, writers, kb, secs);
    }
}
