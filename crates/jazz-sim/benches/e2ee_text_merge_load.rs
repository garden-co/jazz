//! Encrypted text merges under concurrent heavy editing (design §13.1,
//! plan step 11): where phase 1 (whole-value encrypted text merges) stops
//! being good enough.
//!
//! ```text
//!   schedule (seeded) ──┬─► encrypted world: authority + W writers + 1 reader (real E2EE clients)
//!                       └─► plaintext twin:  authority + W writers + 1 reader
//!   each writer types 5–10 keystrokes/s into its own paragraph of one doc;
//!   its editor flushes what it typed every FLUSH ms (100 by default) as a
//!   text edit of what it shows; every device holds the doc live.
//! ```
//!
//! Measured per world: the share of uploaded writes that took the merge
//! path (marks, encrypted; merges, plaintext), the authority's marks and
//! resolutions, unresolved marks over time (count and oldest age, summed
//! over devices), time from a flush to every other device showing it
//! (virtual network time: no CPU, no bandwidth), time from a flush to the
//! authority accepting it, how long editor writes waited for chunks, CPU
//! per node (wall time in ticks and resolve passes, the longest step, steps
//! over 16 and 50 ms), bytes up and down by message kind, resolutions by
//! trigger, and merge-budget fallbacks.
//!
//! **The editor.** It keeps its field as `textFieldSync` does (an edit of the
//! value it last wrote or applied; its own writes coming back are echoes),
//! but batches keystrokes: `textFieldSync` writes on every input event, this
//! editor every `JAZZ_TM_FLUSH_MS` (100 ms by default), a fixed stand-in for
//! a typing app's render loop. A write refused for chunks not yet local, or
//! while the note is merge-pending, is tried again on the next step.
//!
//! **Fidelity.** Every writer types its own pseudo-random sequence, so the
//! final note is fully determined: the first note with each writer's
//! paragraph holding exactly what it typed. Each device's store is read once
//! more at the end and compared whole. `JAZZ_TM_ASSERT_EXACT=1` fails the run
//! (exit 1, after both worlds ran) otherwise: the regression check for lost,
//! doubled or damaged text.
//!
//! Scenarios (env):
//! - `JAZZ_TM_WRITERS` (2), `JAZZ_TM_READERS` (1), `JAZZ_TM_DOC_KB` (10),
//!   `JAZZ_TM_SECS` (10), `JAZZ_TM_FLUSH_MS` (100), `JAZZ_TM_DRAIN_SECS` (6),
//!   `JAZZ_SEED`;
//! - `JAZZ_TM_OFFLINE_SECS` (0), `JAZZ_TM_OFFLINE_WRITERS` (1),
//!   `JAZZ_TM_STAGGER_MS` (2000): the first writers are cut off for this long
//!   while everyone types, then reconnect one after another (offline chains);
//! - `JAZZ_TM_RESOLVE` (1), `JAZZ_TM_WRITERS_RESOLVE` (1): who runs resolve
//!   passes; `JAZZ_TM_MISMATCH_CHECK`: clients check stored resolutions;
//! - `JAZZ_TM_WORLDS` (`both`, `encrypted`, `plain`);
//! - `JAZZ_TM_TRACE_MS`: what each device shows of each paragraph, every so
//!   often; `JAZZ_TM_DUMP=<dir>`: each device's final note;
//! - `JAZZ_TM_DIR`: where the nodes' stores go (875 KB notes need disk);
//! - `JAZZ_TM_REPETITIVE`: a 16-word note and periodic typing, a worst case
//!   for diff alignment.
//!
//! One JSON line per world on stdout.

#[cfg(not(feature = "e2ee-text-merge"))]
fn main() {
    eprintln!("e2ee_text_merge_load needs --features e2ee-text-merge");
}

#[cfg(feature = "e2ee-text-merge")]
fn main() {
    load::main();
}

#[cfg(feature = "e2ee-text-merge")]
mod load {
    use std::collections::{BTreeMap, VecDeque};
    use std::rc::Rc;
    use std::time::{Duration, Instant};

    use jazz::db::{
        Db, DbConfig, DbIdentity, InsertOptions, LargeValueUpdate, ReadOpts, ReadTier,
        SubscriptionStream, UpdateOptions, block_on,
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
    use jazz::tx::DurabilityTier;
    use jazz_e2ee::OsRandom;
    use jazz_e2ee::registry::Registry;
    use jazz_e2ee_client::{ClientConfig, E2eeClient, MemoryStore};
    use jazz_sim::distributions::Lcg;
    use jazz_sim::{Latencies, PauseMode, PeerProfile, Sim, SimulatorTransportCodec, env_u64};
    use serde_json::{Value as JsonValue, json};

    const ACCOUNT: &str = "a11ce000-0000-5000-8000-00000000a11c";
    const ENVIRONMENT: &str = "sim";
    const PROJECT: [u8; 16] = [
        0x01, 0x9a, 0x00, 0x00, 0x00, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x70,
    ];
    const DOC: [u8; 16] = [
        0x01, 0x9a, 0x00, 0x00, 0x00, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0d,
        0x0c,
    ];
    const STEP_MS: u64 = 10;
    const SAMPLE_MS: u64 = 100;

    fn app_id() -> jazz::app_id::AppId {
        jazz::app_id::AppId::from_name("jazz-sim-e2ee-text-merge-load")
    }

    #[derive(Clone, Debug)]
    struct Config {
        seed: u64,
        writers: usize,
        readers: usize,
        doc_bytes: usize,
        secs: u64,
        drain_secs: u64,
        flush_ms: u64,
        offline_secs: u64,
        /// How many writers (0, 1, ...) go offline; writer k reconnects
        /// `k * stagger_ms` after the first.
        offline_writers: usize,
        stagger_ms: u64,
        link: PeerProfile,
        /// Readers and writers run resolve passes (off: nobody resolves).
        resolve: bool,
        /// Writers run resolve passes too.
        writers_resolve: bool,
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
        let body = if encrypted {
            ColumnDescriptor::new("body", ColumnType::Bytea)
                .merge_strategy(ColumnMergeStrategy::Markdown)
        } else {
            ColumnDescriptor::new("body", ColumnType::Text)
                .merge_strategy(ColumnMergeStrategy::Markdown)
        };
        let mut schema = Schema::from([
            (
                TableName::new("projects"),
                table(vec![ColumnDescriptor::new("name", ColumnType::Text)]),
            ),
            (
                TableName::new("docs"),
                table(vec![
                    ColumnDescriptor::new("projectId", ColumnType::Uuid).references("projects"),
                    ColumnDescriptor::new("title", ColumnType::Text),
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

    fn name(device: usize) -> String {
        format!("d{device}")
    }

    fn marker(writer: usize) -> String {
        format!("[w{writer}] ")
    }

    /// A markdown note of about `bytes` bytes, with each writer's paragraph
    /// spread evenly through it.
    fn initial_doc(bytes: usize, writers: usize, rng: &mut Lcg) -> String {
        const WORDS: [&str; 16] = [
            "lorem",
            "ipsum",
            "dolor",
            "sit",
            "amet",
            "notes",
            "jazz",
            "merge",
            "*text*",
            "**bold**",
            "`code`",
            "list",
            "the",
            "and",
            "with",
            "[link](x)",
        ];
        let vocabulary: Vec<String> = if std::env::var_os("JAZZ_TM_REPETITIVE").is_some() {
            WORDS.iter().map(|w| w.to_string()).collect()
        } else {
            // A few thousand pseudo-words, Zipf-ish by reuse, plus the
            // markdown ones.
            let mut words: Vec<String> = (0..4000)
                .map(|_| {
                    let n = rng.range_usize(2, 10);
                    (0..n)
                        .map(|_| (b'a' + rng.usize(26) as u8) as char)
                        .collect()
                })
                .collect();
            words.extend(WORDS.iter().map(|w| w.to_string()));
            words
        };
        let zipf = jazz_sim::distributions::Zipf::new(vocabulary.len(), 1.0);
        let mut lines = Vec::new();
        let mut size = 0;
        while size < bytes {
            let line = if rng.chance(1, 12) {
                format!("## heading {}", lines.len())
            } else {
                let prefix = if rng.chance(1, 4) { "- " } else { "" };
                let n = rng.range_usize(6, 18);
                let words: Vec<&str> = (0..n)
                    .map(|_| vocabulary[zipf.sample(rng)].as_str())
                    .collect();
                format!("{prefix}{}", words.join(" "))
            };
            size += line.len() + 1;
            lines.push(line);
        }
        let every = (lines.len() / writers).max(1);
        for writer in (0..writers).rev() {
            let at = (writer * every + every / 2).min(lines.len());
            lines.insert(at, marker(writer));
        }
        lines.join("\n")
    }

    /// What each writer's paragraph holds past its marker, by length.
    fn regions(text: &str, writers: usize) -> Vec<usize> {
        (0..writers)
            .map(|writer| {
                let marker = marker(writer);
                match text.find(&marker) {
                    Some(at) => {
                        let rest = &text[at + marker.len()..];
                        rest.find('\n').unwrap_or(rest.len())
                    }
                    None => 0,
                }
            })
            .collect()
    }

    /// The text a writer types: keystroke `n` of writer `w`. Pseudo-random
    /// letters with a space every 4–8 (`JAZZ_TM_REPETITIVE=1`: the old
    /// periodic `abcdef hij…`, a worst case for diff alignment).
    fn keystroke(w: usize, n: u64) -> char {
        if std::env::var_os("JAZZ_TM_REPETITIVE").is_some() {
            return if n % 7 == 6 {
                ' '
            } else {
                (b'a' + (n % 26) as u8) as char
            };
        }
        let mix = |x: u64| {
            let mut z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };
        let h = mix((w as u64) << 32 | n);
        if h % 6 == 0 {
            ' '
        } else {
            (b'a' + (h % 26) as u8) as char
        }
    }

    struct Device {
        client: Option<E2eeClient>,
        live: SubscriptionStream,
        /// What the device shows of the doc's body (a writer: its editor
        /// field, kept as `textFieldSync` keeps it).
        shown: String,
        /// The editor's own writes not yet seen back, oldest first.
        pending: Vec<String>,
        /// Live values that were echoes of the editor's own writes.
        echoes: u64,
        /// Each writer's paragraph length in it.
        regions: Vec<usize>,
        /// Resolve passes' wall time.
        resolve_time: Duration,
        /// Ticks' wall time.
        tick_time: Duration,
        /// The longest single step (tick + resolve pass), and when.
        worst_step: (Duration, u64),
        /// Steps over 16 ms and over 50 ms (a dropped frame, a long task).
        long_steps: (u64, u64),
        /// Its own live reads' delta handling (copying the shown value).
        updates: u64,
    }

    struct Writer {
        /// Keystrokes per second.
        rate: u64,
        /// When the next keystroke falls, virtual ms.
        next_key_ms: u64,
        /// Keystrokes typed, flushed or not.
        typed: u64,
        /// Keystrokes flushed.
        flushed: u64,
        /// The flush phase within FLUSH.
        phase_ms: u64,
        /// Flushes waiting for every other device to show them:
        /// (paragraph length, flushed at).
        waiting: VecDeque<(usize, u64)>,
        /// Commits waiting for the authority: (tx, flushed at).
        unaccepted: VecDeque<(u64, u64)>,
        online: bool,
    }

    struct World {
        /// The note as first written: with what each writer typed in its
        /// paragraph, what every device must end with.
        initial: String,
        /// What the clients reported, by kind.
        reports: Rc<std::cell::RefCell<BTreeMap<String, u64>>>,
        _dir: tempfile::TempDir,
        encrypted: bool,
        config: Config,
        sim: Sim,
        devices: Vec<Device>,
        writers: Vec<Writer>,
        /// Flush to every other device showing it, virtual ms.
        shown_latency: Latencies,
        /// Flush to the authority accepting it, virtual ms.
        accept_latency: Latencies,
        /// Samples every SAMPLE_MS: (t, unresolved marks summed over devices,
        /// oldest unresolved, ms).
        samples: Vec<(u64, usize, u64)>,
        flushes: u64,
        keystrokes: u64,
        flush_time: Duration,
        reads_time: Duration,
        server_time: Duration,
        server_worst: Duration,
        /// Every TRACE_MS: what each device shows of each paragraph.
        trace: Vec<JsonValue>,
        trace_ms: u64,
        /// The sim's clock when the run's clock starts.
        t0: u64,
        /// Editor writes refused for chunks not yet local, retried.
        write_retries: u64,
        /// Editor writes refused while the doc was merge-pending locally.
        write_pending_refusals: u64,
        retry: std::collections::BTreeSet<usize>,
        retry_since: BTreeMap<usize, u64>,
        /// How long refused editor writes waited for their chunks.
        retry_delay: Latencies,
    }

    impl World {
        fn new(encrypted: bool, config: &Config) -> World {
            let mut sim = Sim::new(config.seed, SimulatorTransportCodec::WireFrames);
            sim.negotiate_current_features();
            sim.count_bytes_by_kind();
            let dir = tempfile::tempdir_in(
                std::env::var("JAZZ_TM_DIR")
                    .unwrap_or_else(|_| std::env::temp_dir().display().to_string()),
            )
            .unwrap();
            let server = block_on(Db::open_at(
                DbConfig::new(schema(encrypted), identity(0, AuthorSubject::SYSTEM)),
                &dir.path().join("server.db"),
                jazz::db::FileOptions::default(),
            ))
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
            sim.add("server", server);
            let devices_n = config.writers + config.readers;
            let mut clients = Vec::new();
            let reports: Rc<std::cell::RefCell<BTreeMap<String, u64>>> = Rc::default();
            let mut held = None;
            for i in 0..devices_n {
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
                    if std::env::var_os("JAZZ_TM_MISMATCH_CHECK").is_some() {
                        client.set_merge_mismatch_check(true);
                    }
                    let sink = reports.clone();
                    client.on_report(move |report| {
                        let kind = format!("{report:?}");
                        let kind = kind
                            .split(|c: char| !c.is_alphanumeric())
                            .next()
                            .unwrap_or_default()
                            .to_owned();
                        *sink.borrow_mut().entry(kind).or_default() += 1;
                    });
                    client
                });
                let mut db_config =
                    DbConfig::new(schema(encrypted), identity(1 + i as u8, author(i)));
                if let Some(client) = &client {
                    db_config = db_config.with_e2ee(client.hooks());
                }
                let db = block_on(Db::open_at(
                    db_config,
                    &dir.path().join(format!("{}.db", name(i))),
                    jazz::db::FileOptions::default(),
                ))
                .unwrap();
                sim.add(name(i), db);
                sim.connect(&name(i), "server", author(i), config.link.clone());
                sim.settle();
                if let Some(client) = &client {
                    let db = sim.db(&name(i));
                    let mut ready = false;
                    for _ in 0..50 {
                        if block_on(client.prepare(sim.db(&name(i)))).unwrap() {
                            ready = true;
                            break;
                        }
                        sim.advance(100);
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
                clients.push(client);
            }
            // The doc, written by writer 0.
            let mut rng = Lcg::new(config.seed ^ 0xd0c);
            let text = initial_doc(config.doc_bytes, config.writers, &mut rng);
            let initial = text.clone();
            block_on(sim.db(&name(0)).insert(
                "docs",
                BTreeMap::from([
                    (
                        "projectId".to_owned(),
                        Value::Uuid(uuid::Uuid::from_bytes(PROJECT)),
                    ),
                    ("title".to_owned(), Value::String("note".to_owned())),
                    ("body".to_owned(), Value::String(text)),
                ]),
                InsertOptions {
                    row_id: Some(RowUuid::from_bytes(DOC)),
                    ..Default::default()
                },
            ))
            .unwrap();
            sim.settle();
            let mut devices = Vec::new();
            for (i, client) in clients.into_iter().enumerate() {
                let db = sim.db(&name(i));
                let live = block_on(db.subscribe(
                    &db.prepare_query(&Query::from("docs")).unwrap(),
                    ReadOpts::for_read_tier(ReadTier::LocalFirst),
                ))
                .unwrap();
                devices.push(Device {
                    client,
                    live,
                    shown: String::new(),
                    pending: Vec::new(),
                    echoes: 0,
                    regions: vec![0; config.writers],
                    resolve_time: Duration::ZERO,
                    tick_time: Duration::ZERO,
                    worst_step: (Duration::ZERO, 0),
                    long_steps: (0, 0),
                    updates: 0,
                });
            }
            let mut rng = Lcg::new(config.seed ^ 0x7e7);
            let writers = (0..config.writers)
                .map(|_| {
                    let rate = rng.range_usize(5, 11) as u64;
                    Writer {
                        rate,
                        next_key_ms: rng.usize(1000 / rate as usize) as u64,
                        typed: 0,
                        flushed: 0,
                        phase_ms: rng.usize(config.flush_ms as usize / STEP_MS as usize) as u64
                            * STEP_MS,
                        waiting: VecDeque::new(),
                        unaccepted: VecDeque::new(),
                        online: true,
                    }
                })
                .collect();
            let mut world = World {
                initial,
                reports,
                _dir: dir,
                encrypted,
                config: config.clone(),
                sim,
                devices,
                writers,
                shown_latency: Latencies::default(),
                accept_latency: Latencies::default(),
                samples: Vec::new(),
                flushes: 0,
                keystrokes: 0,
                flush_time: Duration::ZERO,
                reads_time: Duration::ZERO,
                server_time: Duration::ZERO,
                server_worst: Duration::ZERO,
                trace: Vec::new(),
                trace_ms: env_u64("JAZZ_TM_TRACE_MS", 0),
                t0: 0,
                write_retries: 0,
                write_pending_refusals: 0,
                retry: Default::default(),
                retry_since: BTreeMap::new(),
                retry_delay: Latencies::default(),
            };
            world.t0 = world.sim.now_ms();
            world.settle_quiet(2_000);
            world.read_live();
            for device in &world.devices {
                assert!(!device.shown.is_empty(), "every device shows the doc");
            }
            world.sim.reset_stats();
            world.t0 = world.sim.now_ms();
            for writer in &mut world.writers {
                writer.next_key_ms %= 1000;
            }
            world.sim.time_ticks();
            world.sim.take_tick_times();
            for device in &mut world.devices {
                device.resolve_time = Duration::ZERO;
                device.tick_time = Duration::ZERO;
                device.worst_step = (Duration::ZERO, 0);
                device.long_steps = (0, 0);
            }
            world.server_time = Duration::ZERO;
            world.server_worst = Duration::ZERO;
            world
        }

        /// Let time pass with nobody typing.
        fn settle_quiet(&mut self, ms: u64) {
            for _ in 0..ms / STEP_MS {
                self.step(false);
            }
        }

        fn now(&self) -> u64 {
            self.sim.now_ms() - self.t0
        }

        /// One step of STEP_MS: keystrokes, flushes, the network, resolve
        /// passes, live reads, and what reached whom.
        fn step(&mut self, typing: bool) {
            let now = self.now();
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
                    && ((now + writer.phase_ms).is_multiple_of(self.config.flush_ms)
                        || self.retry.contains(&w))
                {
                    self.flush(w);
                }
            }
            self.sim.advance(STEP_MS);
            let ticks = self.sim.take_tick_times();
            let server = ticks.get("server").copied().unwrap_or_default();
            self.server_time += server;
            self.server_worst = self.server_worst.max(server);
            for (i, device) in self.devices.iter_mut().enumerate() {
                if let Some(client) = &device.client {
                    client.advance_settle_clock(Duration::from_millis(STEP_MS));
                }
                let mut spent = ticks.get(&name(i)).copied().unwrap_or_default();
                device.tick_time += spent;
                // `JAZZ_TM_WRITERS_RESOLVE=0`: writers never resolve (a
                // writer that closes the tab right after typing), so only
                // live readers' fallback resolver does.
                let resolves = self.config.resolve
                    && (i >= self.config.writers || self.config.writers_resolve);
                if resolves && let Some(client) = &device.client {
                    let started = Instant::now();
                    block_on(client.resolve_merges(self.sim.db(&name(i)))).unwrap();
                    let resolving = started.elapsed();
                    device.resolve_time += resolving;
                    spent += resolving;
                }
                if spent > device.worst_step.0 {
                    device.worst_step = (spent, now);
                }
                if spent > Duration::from_millis(16) {
                    device.long_steps.0 += 1;
                }
                if spent > Duration::from_millis(50) {
                    device.long_steps.1 += 1;
                }
            }
            self.read_live();
            self.note_arrivals();
            if self.trace_ms > 0 && now.is_multiple_of(self.trace_ms) {
                let shown: Vec<JsonValue> = self
                    .devices
                    .iter()
                    .map(|device| json!(device.regions))
                    .collect();
                let typed: Vec<u64> = self.writers.iter().map(|writer| writer.flushed).collect();
                let online: Vec<bool> = self.writers.iter().map(|writer| writer.online).collect();
                self.trace
                    .push(json!({"t": now, "typed": typed, "online": online, "shown": shown}));
            }
            if now.is_multiple_of(SAMPLE_MS) {
                let mut unresolved = 0;
                let mut oldest = 0;
                for device in &self.devices {
                    if let Some(client) = &device.client {
                        let metrics = client.merge_resolution_metrics();
                        unresolved += metrics.unresolved;
                        oldest = oldest.max(
                            metrics
                                .oldest_unresolved
                                .map(|age| age.as_millis() as u64)
                                .unwrap_or(0),
                        );
                    }
                }
                self.samples.push((now, unresolved, oldest));
            }
        }

        /// Writer `w`'s editor writes what was typed since its last flush,
        /// at the end of its paragraph of what it shows.
        fn flush(&mut self, w: usize) {
            let started = Instant::now();
            let now = self.now();
            let writer = &mut self.writers[w];
            let device = &self.devices[w];
            let before = device.shown.clone();
            let marker = marker(w);
            let at = before.find(&marker).expect("the writer's paragraph") + marker.len();
            let end = at + before[at..].find('\n').unwrap_or(before.len() - at);
            let typed: String = (writer.flushed..writer.typed)
                .map(|n| keystroke(w, n))
                .collect();
            let mut after = String::with_capacity(before.len() + typed.len());
            after.push_str(&before[..end]);
            after.push_str(&typed);
            after.push_str(&before[end..]);
            let written = block_on(self.sim.db(&name(w)).update_with_large_value_mutations(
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
            let handle = match written {
                Ok(handle) => handle,
                Err(error) if error.code == jazz::db::ErrorCode::NotObserved => {
                    // Chunks not here yet: the editor tries again next step.
                    self.write_retries += 1;
                    self.retry.insert(w);
                    self.retry_since.entry(w).or_insert(now);
                    self.flush_time += started.elapsed();
                    return;
                }
                Err(error) if error.message.contains("cannot open") => {
                    // The doc is merge-pending here (inputs not yet local):
                    // the write is refused; the editor tries again next step.
                    self.write_pending_refusals += 1;
                    self.retry.insert(w);
                    self.retry_since.entry(w).or_insert(now);
                    self.flush_time += started.elapsed();
                    return;
                }
                Err(error) => panic!("the editor's write: {error:?}"),
            };
            self.retry.remove(&w);
            let first_try = self.retry_since.remove(&w).unwrap_or(now);
            if first_try < now {
                self.retry_delay.record(now - first_try);
            }
            self.keystrokes += writer.typed - writer.flushed;
            writer.flushed = writer.typed;
            let length = end - at + typed.len();
            writer.waiting.push_back((length, first_try));
            writer
                .unaccepted
                .push_back((handle.mergeable_tx_id(), first_try));
            self.flushes += 1;
            // Local first: the writer shows its write at once.
            let device = &mut self.devices[w];
            device.pending.push(after.clone());
            device.regions = regions(&after, self.config.writers);
            device.shown = after;
            self.flush_time += started.elapsed();
        }

        fn read_live(&mut self) {
            let started = Instant::now();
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
                if let Some(Some(value)) = latest {
                    let text = match value {
                        Value::String(text) => text,
                        Value::Nullable(Some(inner)) => match *inner {
                            Value::String(text) => text,
                            other => panic!("body {other:?}"),
                        },
                        other => panic!("body {other:?}"),
                    };
                    device.updates += 1;
                    // textFieldSync's `apply`: one of the field's own writes
                    // coming back is an echo, not a change.
                    let echoed = if device.pending.last() == Some(&text) {
                        Some(device.pending.len() - 1)
                    } else {
                        device.pending.iter().position(|mine| *mine == text)
                    };
                    if let Some(echoed) = echoed {
                        device.pending.drain(..=echoed);
                        device.echoes += 1;
                        continue;
                    }
                    device.pending.clear();
                    device.regions = regions(&text, self.config.writers);
                    device.shown = text;
                }
            }
            self.reads_time += started.elapsed();
        }

        fn note_arrivals(&mut self) {
            let now = self.now();
            for w in 0..self.writers.len() {
                while let Some(&(length, at)) = self.writers[w].waiting.front() {
                    let everyone = self
                        .devices
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| *i != w)
                        .all(|(_, device)| device.regions[w] >= length);
                    if !everyone {
                        break;
                    }
                    self.shown_latency.record(now - at);
                    self.writers[w].waiting.pop_front();
                }
                let db = self.sim.db(&name(w));
                while let Some(&(tx, at)) = self.writers[w].unaccepted.front() {
                    match db
                        .observe_transaction(tx, DurabilityTier::Global)
                        .poll_once_now()
                    {
                        Some(_) => {
                            self.accept_latency.record(now - at);
                            self.writers[w].unaccepted.pop_front();
                        }
                        None => break,
                    }
                }
            }
        }

        fn run(&mut self) -> JsonValue {
            let started = Instant::now();
            let typing_steps = self.config.secs * 1000 / STEP_MS;
            let offline_until = self.config.offline_secs * 1000 / STEP_MS;
            let mut reconnect_at = None;
            let offline = if self.config.offline_secs > 0 {
                self.config.offline_writers
            } else {
                0
            };
            for w in 0..offline {
                self.sim.pause(&name(w), PauseMode::Disconnect);
                self.writers[w].online = false;
            }
            let mut stats_at_reconnect = None;
            let mut n = 0;
            let mut reconnect = |world: &mut World, n: u64| {
                for w in 0..offline {
                    let due = offline_until + w as u64 * world.config.stagger_ms / STEP_MS;
                    if n == due && !world.writers[w].online {
                        if reconnect_at.is_none() {
                            stats_at_reconnect = Some((world.sim.total_stats(), world.server_time));
                            reconnect_at = Some(world.now());
                        }
                        world.sim.resume(&name(w));
                        world.writers[w].online = true;
                    }
                }
            };
            while n < typing_steps {
                reconnect(self, n);
                self.step(true);
                n += 1;
            }
            let typed_until = self.now();
            // Drain: nobody types; marks resolve, everyone converges.
            let drain_steps = self.config.drain_secs * 1000 / STEP_MS;
            let mut converged_at = None;
            for _ in 0..drain_steps {
                reconnect(self, n);
                n += 1;
                self.step(false);
                if converged_at.is_none() && self.converged() {
                    converged_at = Some(self.now());
                }
            }
            let wall = started.elapsed();
            let fidelity = self.fidelity();
            if let Ok(dir) = std::env::var("JAZZ_TM_DUMP") {
                let world = if self.encrypted {
                    "encrypted"
                } else {
                    "plaintext"
                };
                for (i, device) in self.devices.iter().enumerate() {
                    std::fs::write(format!("{dir}/{world}-d{i}.md"), &device.shown).unwrap();
                }
            }
            let mut out = self.summary(
                typed_until,
                converged_at,
                reconnect_at,
                stats_at_reconnect,
                wall,
            );
            out["fidelity"] = fidelity;
            out
        }

        /// Whether every device ends with exactly the note its writers made:
        /// the first note with each writer's paragraph holding what it typed,
        /// nothing lost, doubled or damaged anywhere (`INV-E2EE-MERGE-3` as a
        /// user sees it). Read once more from each device's store, not from
        /// its live query.
        fn fidelity(&self) -> JsonValue {
            let mut expected = self.initial.clone();
            for (w, writer) in self.writers.iter().enumerate() {
                let marker = marker(w);
                let typed: String = (0..writer.flushed).map(|n| keystroke(w, n)).collect();
                expected = expected.replacen(&marker, &format!("{marker}{typed}"), 1);
            }
            let stored: Vec<Option<String>> = (0..self.devices.len())
                .map(|i| {
                    let db = self.sim.db(&name(i));
                    let rows = block_on(db.all(
                        &db.prepare_query(&Query::from("docs")).unwrap(),
                        ReadOpts::for_read_tier(ReadTier::LocalOnly),
                    ))
                    .ok()?;
                    match rows.first()?.cell("body")? {
                        Value::String(text) => Some(text),
                        Value::Nullable(Some(inner)) => match *inner {
                            Value::String(text) => Some(text),
                            _ => None,
                        },
                        _ => None,
                    }
                })
                .collect();
            let agree = stored.iter().all(|text| *text == stored[0]);
            let devices: Vec<JsonValue> = stored
                .iter()
                .map(|text| match text {
                    None => json!({"read": false}),
                    Some(text) => json!({
                        "exact": *text == expected,
                        "bytes": text.len(),
                        "regions": regions(text, self.config.writers),
                    }),
                })
                .collect();
            let exact = stored
                .iter()
                .all(|text| text.as_deref() == Some(expected.as_str()));
            json!({
                "devices_agree": agree,
                "exact": exact,
                "expected_bytes": expected.len(),
                "typed": self.writers.iter().map(|writer| writer.flushed).collect::<Vec<_>>(),
                "devices": devices,
            })
        }

        fn converged(&self) -> bool {
            let first = &self.devices[0].shown;
            self.writers.iter().all(|writer| writer.waiting.is_empty())
                && self.devices.iter().all(|device| &device.shown == first)
        }

        fn summary(
            &mut self,
            typed_until: u64,
            converged_at: Option<u64>,
            reconnect_at: Option<u64>,
            at_reconnect: Option<((jazz_sim::LinkStats, jazz_sim::LinkStats), Duration)>,
            wall: Duration,
        ) -> JsonValue {
            let server = self.sim.db("server");
            let decisions = server.merge_decisions_for_test();
            let mut chain_max = 0;
            for decision in &decisions {
                chain_max = chain_max.max(decision.chain.len());
            }
            let (up, down) = self.sim.total_stats();
            // Merges past the work budget, where a write stood as sent.
            let mut fallbacks = 0u64;
            for node in
                std::iter::once("server".to_owned()).chain((0..self.devices.len()).map(name))
            {
                let (kept, dropped) = self.sim.db(&node).take_merge_fallbacks();
                fallbacks += kept.len() as u64 + dropped;
            }
            // The authority's own count of marks and resolutions.
            let mut roles = BTreeMap::<String, u64>::new();
            if self.encrypted {
                let rows = block_on(
                    server.all(
                        &server
                            .prepare_query(&Query::from(MERGE_RESOLUTIONS))
                            .unwrap(),
                        ReadOpts::for_read_tier(ReadTier::LocalOnly),
                    ),
                )
                .unwrap();
                for row in &rows {
                    let role = match row.cell("role") {
                        Some(Value::String(role)) => role,
                        other => format!("{other:?}"),
                    };
                    *roles.entry(role).or_default() += 1;
                }
            }
            let mut resolved = json!({});
            if self.encrypted {
                let mut by = BTreeMap::<&str, u64>::new();
                for device in &self.devices {
                    let metrics = device.client.as_ref().unwrap().merge_resolution_metrics();
                    *by.entry("writer").or_default() += metrics.resolved_by_writer;
                    *by.entry("write").or_default() += metrics.resolved_by_write;
                    *by.entry("fallback").or_default() += metrics.resolved_by_fallback;
                    *by.entry("adopted").or_default() += metrics.adopted;
                    *by.entry("retried").or_default() += metrics.retried;
                    *by.entry("refused").or_default() += metrics.refused;
                    *by.entry("unresolved_end").or_default() += metrics.unresolved as u64;
                    *by.entry("in_flight_end").or_default() += metrics.in_flight as u64;
                }
                resolved = json!(by);
            }
            let typing_ms = typed_until.max(1);
            let devices = self.devices.len() as f64;
            let ms = |d: Duration| d.as_secs_f64() * 1000.0;
            let per_device: Vec<JsonValue> = self
                .devices
                .iter()
                .enumerate()
                .map(|(i, device)| {
                    json!({
                        "device": i,
                        "writer": i < self.config.writers,
                        "tick_ms": ms(device.tick_time),
                        "resolve_ms": ms(device.resolve_time),
                        "worst_step_ms": ms(device.worst_step.0),
                        "worst_step_at_ms": device.worst_step.1,
                        "steps_over_16ms": device.long_steps.0,
                        "steps_over_50ms": device.long_steps.1,
                        "updates_seen": device.updates,
                        "echoes": device.echoes,
                    })
                })
                .collect();
            let reader_cpu_ms: f64 = self
                .devices
                .iter()
                .map(|device| ms(device.tick_time + device.resolve_time))
                .sum::<f64>()
                / devices;
            let max_unresolved = self.samples.iter().map(|s| s.1).max().unwrap_or(0);
            let max_age = self.samples.iter().map(|s| s.2).max().unwrap_or(0);
            let unresolved_at_end_of_typing = self
                .samples
                .iter()
                .rev()
                .find(|s| s.0 <= typed_until)
                .map(|s| (s.1, s.2));
            let timeline: Vec<JsonValue> = self
                .samples
                .iter()
                .step_by(10)
                .map(|(t, n, age)| json!([t, n, age]))
                .collect();
            let mut out = json!({
                "world": if self.encrypted { "encrypted" } else { "plaintext" },
                "writers": self.config.writers,
                "readers": self.config.readers,
                "doc_kb": self.config.doc_bytes / 1024,
                "doc_bytes_end": self.devices[0].shown.len(),
                "flush_ms": self.config.flush_ms,
                "typing_s": self.config.secs,
                "offline_s": self.config.offline_secs,
                "resolve": self.config.resolve,
                "link": {
                    "one_way_ms": self.config.link.one_way_latency_ms,
                    "jitter_ms": self.config.link.jitter_ms,
                },
                "keystrokes": self.keystrokes,
                "typed_per_writer": self.writers.iter().map(|writer| writer.flushed).collect::<Vec<_>>(),
                "editor_write_retries": self.write_retries,
                "editor_write_pending_refusals": self.write_pending_refusals,
                "editor_write_blocked": self.retry_delay.json_fields("ms"),
                "flushes": self.flushes,
                "merge_decisions": decisions.len(),
                "merge_budget_fallbacks": fallbacks,
                "client_reports": *self.reports.borrow(),
                "authority_merge_rows_by_role": roles,
                "merge_share": decisions.len() as f64 / self.flushes.max(1) as f64,
                "chain_max": chain_max,
                "converged_after_typing_ms": converged_at.map(|t| t - typed_until),
                "shown_latency": self.shown_latency.json_fields("ms"),
                "accept_latency": self.accept_latency.json_fields("ms"),
                "unresolved": {
                    "max_sum_over_devices": max_unresolved,
                    "max_oldest_ms": max_age,
                    "at_end_of_typing": unresolved_at_end_of_typing,
                    "timeline_t_count_oldest_ms_every_1s": timeline,
                },
                "resolutions": resolved,
                "cpu": {
                    "server_ms": ms(self.server_time),
                    "server_ms_per_s": ms(self.server_time) / (typing_ms as f64 / 1000.0),
                    "server_worst_step_ms": ms(self.server_worst),
                    "device_avg_ms": reader_cpu_ms,
                    "device_avg_ms_per_s": reader_cpu_ms / (typing_ms as f64 / 1000.0),
                    "editor_flush_ms": ms(self.flush_time),
                    "live_read_copy_ms": ms(self.reads_time),
                    "devices": per_device,
                    "wall_s": wall.as_secs_f64(),
                },
                "bytes": {
                    "up": up.bytes,
                    "down": down.bytes,
                    "up_per_keystroke": up.bytes as f64 / self.keystrokes.max(1) as f64,
                    "down_per_keystroke": down.bytes as f64 / self.keystrokes.max(1) as f64,
                    "up_by_kind": up.bytes_by_kind,
                    "down_by_kind": down.bytes_by_kind,
                    "up_msgs_by_kind": up.by_kind,
                    "down_msgs_by_kind": down.by_kind,
                },
            });
            if let (Some(at), Some(((up0, down0), server0))) = (reconnect_at, at_reconnect) {
                out["reconnect"] = json!({
                    "at_ms": at,
                    "bytes_up_before": up0.bytes,
                    "bytes_down_before": down0.bytes,
                    "server_ms_before": ms(server0),
                    "bytes_up_after": up.bytes - up0.bytes,
                    "bytes_down_after": down.bytes - down0.bytes,
                    "server_ms_after": ms(self.server_time - server0),
                });
            }
            if !self.trace.is_empty() {
                out["trace"] = json!(self.trace);
            }
            out
        }
    }

    trait PollOnce: std::future::Future + Sized {
        fn poll_once_now(self) -> Option<Self::Output> {
            let mut future = std::pin::pin!(self);
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            match future.as_mut().poll(&mut context) {
                std::task::Poll::Ready(out) => Some(out),
                std::task::Poll::Pending => None,
            }
        }
    }
    impl<F: std::future::Future> PollOnce for F {}

    pub fn main() {
        jazz_benchmark_guard::refuse_contaminated_measurement();
        let config = Config {
            seed: env_u64("JAZZ_SEED", 0x11_7e47),
            writers: env_u64("JAZZ_TM_WRITERS", 2) as usize,
            readers: env_u64("JAZZ_TM_READERS", 1) as usize,
            doc_bytes: env_u64("JAZZ_TM_DOC_KB", 10) as usize * 1024,
            secs: env_u64("JAZZ_TM_SECS", 10),
            drain_secs: env_u64("JAZZ_TM_DRAIN_SECS", 6),
            flush_ms: env_u64("JAZZ_TM_FLUSH_MS", 100),
            offline_secs: env_u64("JAZZ_TM_OFFLINE_SECS", 0),
            offline_writers: env_u64("JAZZ_TM_OFFLINE_WRITERS", 1) as usize,
            stagger_ms: env_u64("JAZZ_TM_STAGGER_MS", 2_000),
            link: PeerProfile::new(
                "regional",
                env_u64("JAZZ_LINK_ONE_WAY_MS", 40),
                env_u64("JAZZ_LINK_JITTER_MS", 10),
                0,
            ),
            resolve: env_u64("JAZZ_TM_RESOLVE", 1) == 1,
            writers_resolve: env_u64("JAZZ_TM_WRITERS_RESOLVE", 1) == 1,
        };
        let worlds = std::env::var("JAZZ_TM_WORLDS").unwrap_or_else(|_| "both".to_owned());
        let assert_exact = env_u64("JAZZ_TM_ASSERT_EXACT", 0) == 1;
        let mut inexact = false;
        for encrypted in [false, true] {
            match (worlds.as_str(), encrypted) {
                ("encrypted", false) | ("plain", true) => continue,
                _ => {}
            }
            let mut world = World::new(encrypted, &config);
            let out = world.run();
            println!("{}", serde_json::to_string(&out).unwrap());
            // The regression check: `JAZZ_TM_ASSERT_EXACT=1` fails the run,
            // after both worlds ran, when any device's note is not exactly
            // what was typed.
            if assert_exact && out["fidelity"]["exact"] != json!(true) {
                eprintln!(
                    "{} world: the note is not what was typed: {}",
                    out["world"], out["fidelity"]
                );
                inexact = true;
            }
        }
        if inexact {
            std::process::exit(1);
        }
    }
}
