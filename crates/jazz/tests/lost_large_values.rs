//! A waiting write whose long text the store no longer holds: one disk
//! error keeps the store from saving that the server accepted the write, a
//! later edit lets the text go, and the store opens again with the write
//! still waiting. The store never sends such a write. It asks the server for
//! the row's history, settles the write where that names it, and otherwise
//! keeps it, and what may rest on it, among its pending uploads.
//!
//! Most tests build the device's file as such an error left it. Others fail
//! chosen operations on it, through a SQLite VFS.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::ffi::{c_char, c_int, c_void};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::OnceLock;

use jazz::db::{
    Db, DbConfig, DbIdentity, ErrorCode, FileOptions, InsertOptions, Journal, ReadOpts, Reason,
    SyncMessage, Transport, Upstream, block_on,
};
use jazz::ids::{AuthorSubject, NodeUuid, RowUuid};
use jazz::query::{Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::{ColumnType, PolicyExpr, SchemaBuilder, TablePolicies, TableSchemaBuilder};
use jazz::tx::DurabilityTier;
use jazz::wire::{TransportError, WireFeatures, current_wire_features};
use rusqlite::ffi;

use crate::common::compile_schema;

// ---- a disk whose writes fail when told to --------------------------------

thread_local! {
    /// The writes left until one fails (0: none does), whether reads, syncs
    /// and truncates count with them, and how many failed.
    static FAIL_IN: Cell<u32> = const { Cell::new(0) };
    static EVERY: Cell<bool> = const { Cell::new(false) };
    static FAILED: Cell<u32> = const { Cell::new(0) };
}

static SYSTEM_VFS: OnceLock<usize> = OnceLock::new();
static SYSTEM_IO: OnceLock<usize> = OnceLock::new();

/// Whether this operation is the one to fail.
fn fails(write: bool) -> bool {
    let left = FAIL_IN.get();
    if left == 0 || !(write || EVERY.get()) {
        return false;
    }
    FAIL_IN.set(left - 1);
    if left == 1 {
        FAILED.set(FAILED.get() + 1);
    }
    left == 1
}

fn io() -> &'static ffi::sqlite3_io_methods {
    let io = *SYSTEM_IO.get().expect("a file is open") as *const ffi::sqlite3_io_methods;
    // SAFETY: a copy of the system VFS's methods, never freed.
    unsafe { &*io }
}

// SAFETY, for each: the system VFS's own method, on a file that VFS opened.
unsafe extern "C" fn write(
    file: *mut ffi::sqlite3_file,
    bytes: *const c_void,
    len: c_int,
    at: i64,
) -> c_int {
    if fails(true) {
        return ffi::SQLITE_FULL;
    }
    unsafe { io().xWrite.expect("xWrite")(file, bytes, len, at) }
}

unsafe extern "C" fn read(
    file: *mut ffi::sqlite3_file,
    bytes: *mut c_void,
    len: c_int,
    at: i64,
) -> c_int {
    if fails(false) {
        return ffi::SQLITE_IOERR_READ;
    }
    unsafe { io().xRead.expect("xRead")(file, bytes, len, at) }
}

unsafe extern "C" fn sync(file: *mut ffi::sqlite3_file, flags: c_int) -> c_int {
    if fails(false) {
        return ffi::SQLITE_IOERR_FSYNC;
    }
    unsafe { io().xSync.expect("xSync")(file, flags) }
}

unsafe extern "C" fn truncate(file: *mut ffi::sqlite3_file, len: i64) -> c_int {
    if fails(false) {
        return ffi::SQLITE_IOERR_TRUNCATE;
    }
    unsafe { io().xTruncate.expect("xTruncate")(file, len) }
}

unsafe extern "C" fn open_file(
    _: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    let vfs = *SYSTEM_VFS.get().expect("registered") as *mut ffi::sqlite3_vfs;
    // SAFETY: the system VFS opens the file; its methods are copied with
    // some replaced, and the copy lives as long as the process.
    unsafe {
        let opened = (*vfs).xOpen.expect("xOpen")(vfs, name, file, flags, out);
        if !(*file).pMethods.is_null() {
            let mut io = std::ptr::read((*file).pMethods);
            SYSTEM_IO.get_or_init(|| Box::leak(Box::new(std::ptr::read(&io))) as *const _ as usize);
            io.xWrite = Some(write);
            io.xRead = Some(read);
            io.xSync = Some(sync);
            io.xTruncate = Some(truncate);
            // No memory-mapped access past these.
            io.iVersion = io.iVersion.min(2);
            (*file).pMethods = Box::leak(Box::new(io));
        }
        opened
    }
}

fn on_failing_disk() -> FileOptions {
    static REGISTERED: OnceLock<()> = OnceLock::new();
    // SAFETY: a copy of the system VFS under another name, registered once
    // and never freed.
    REGISTERED.get_or_init(|| unsafe {
        let system = ffi::sqlite3_vfs_find(std::ptr::null());
        SYSTEM_VFS.set(system as usize).expect("set once");
        let mut vfs = std::ptr::read(system);
        vfs.zName = c"lost_large_values".as_ptr();
        vfs.pNext = std::ptr::null_mut();
        vfs.xOpen = Some(open_file);
        assert_eq!(ffi::sqlite3_vfs_register(Box::leak(Box::new(vfs)), 0), 0);
    });
    FileOptions {
        vfs: Some("lost_large_values"),
        journal: Journal::Wal,
        ..FileOptions::default()
    }
}

/// Runs `work` with its `nth` disk operation of any kind failing. Whether
/// there was one.
fn failing_operation(nth: u32, work: impl FnOnce()) -> bool {
    EVERY.set(true);
    let failed = failing_write(nth, work);
    EVERY.set(false);
    failed
}

/// Runs `work` with its `nth` disk write failing. Whether there was one.
fn failing_write(nth: u32, work: impl FnOnce()) -> bool {
    FAILED.set(0);
    FAIL_IN.set(nth);
    work();
    FAIL_IN.set(0);
    FAILED.get() > 0
}

// ---- stores and links -----------------------------------------------------

type Messages = Rc<RefCell<VecDeque<SyncMessage>>>;

/// What a device sent on a link: the reads of a history and the commits.
#[derive(Clone, Default)]
struct Sent {
    history_reads: Rc<Cell<usize>>,
    commits: Rc<Cell<usize>>,
    /// Whether the link answers the reads of a history with a storage error.
    history_fails: Rc<Cell<bool>>,
}

struct Link {
    out: Messages,
    inbound: Messages,
    sent: Sent,
}

impl Transport for Link {
    fn send(&mut self, message: SyncMessage) -> Result<(), TransportError> {
        match &message {
            SyncMessage::Read { query, .. } if query.table.starts_with("history.") => {
                self.sent
                    .history_reads
                    .set(self.sent.history_reads.get() + 1);
                if self.sent.history_fails.get()
                    && let SyncMessage::Read { id, .. } = message
                {
                    self.inbound.borrow_mut().push_back(SyncMessage::Refused {
                        id,
                        code: ErrorCode::Storage,
                        message: "the disk failed".to_owned(),
                    });
                    return Ok(());
                }
            }
            SyncMessage::Commit { .. } => self.sent.commits.set(self.sent.commits.get() + 1),
            _ => {}
        }
        self.out.borrow_mut().push_back(message);
        Ok(())
    }
    fn try_recv(&mut self) -> Option<SyncMessage> {
        self.inbound.borrow_mut().pop_front()
    }
    fn features(&self) -> WireFeatures {
        current_wire_features()
    }
    fn features_known(&self) -> bool {
        true
    }
}

fn alice() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xa1; 16])
}

fn bob() -> AuthorSubject {
    AuthorSubject::for_test_bytes([0xb0; 16])
}

/// `notes(title, folder, shown)`: a note is read while it is shown, and only
/// one not titled "refused" is taken. `pins(note)` keeps only the latest
/// version of a pin.
fn config(node: u8, author: AuthorSubject) -> DbConfig {
    let taken = PolicyExpr::Not(Box::new(PolicyExpr::eq_literal(
        "title",
        jazz::tools::Value::Text("refused".to_owned()),
    )));
    let shown = PolicyExpr::eq_literal("shown", jazz::tools::Value::Boolean(true));
    let schema = SchemaBuilder::new()
        .table(
            TableSchemaBuilder::new("notes")
                .column("title", ColumnType::Text)
                .nullable_column("folder", ColumnType::Uuid)
                .column("shown", ColumnType::Boolean)
                .policies(
                    TablePolicies::new()
                        .with_select(shown)
                        .with_insert(taken.clone())
                        .with_update(Some(PolicyExpr::True), taken)
                        .with_delete(PolicyExpr::True),
                ),
        )
        .table(
            TableSchemaBuilder::new("pins")
                .column("note", ColumnType::Uuid)
                .latest_only()
                .policies(
                    TablePolicies::new()
                        .with_select(PolicyExpr::True)
                        .with_insert(PolicyExpr::True),
                ),
        )
        .build();
    DbConfig::new(
        compile_schema(&schema),
        DbIdentity {
            node: NodeUuid::from_bytes([node; 16]),
            author,
        },
    )
}

fn server(path: &Path) -> Db {
    let db = block_on(Db::open_at(
        config(0xee, AuthorSubject::SYSTEM),
        path,
        FileOptions::default(),
    ))
    .unwrap();
    block_on(db.set_authority()).unwrap();
    db
}

fn device(path: &Path) -> Db {
    let db = block_on(Db::open_at(config(1, alice()), path, on_failing_disk())).unwrap();
    block_on(db.become_replica());
    db
}

fn in_memory(node: u8, author: AuthorSubject) -> Db {
    let db = block_on(Db::open(config(node, author))).unwrap();
    block_on(db.become_replica());
    db
}

fn connect(client: &Db, server: &Db, author: AuthorSubject) -> (Upstream, Sent) {
    let (up, down) = (Messages::default(), Messages::default());
    let sent = Sent::default();
    let upstream = block_on(client.connect_upstream(Box::new(Link {
        out: up.clone(),
        inbound: down.clone(),
        sent: sent.clone(),
    })));
    block_on(server.accept_subscriber(
        Box::new(Link {
            out: down,
            inbound: up,
            sent: Sent::default(),
        }),
        author,
    ))
    .unwrap();
    (upstream, sent)
}

fn settle(stores: &[&Db]) {
    for _ in 0..12 {
        for store in stores {
            block_on(store.tick()).unwrap();
        }
    }
}

fn long(first: &str) -> String {
    format!("{first} {}", "word ".repeat(16_000))
}

fn note(title: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([
        ("title".to_owned(), Value::String(title.to_owned())),
        ("folder".to_owned(), Value::Nullable(None)),
        ("shown".to_owned(), Value::Bool(true)),
    ])
}

fn titled(title: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("title".to_owned(), Value::String(title.to_owned()))])
}

fn insert(db: &Db, title: &str) -> RowUuid {
    block_on(db.insert("notes", note(title), Default::default()))
        .unwrap()
        .row_uuid()
}

fn update(db: &Db, row: RowUuid, title: &str) {
    block_on(db.update("notes", row, titled(title), Default::default())).unwrap();
}

/// The first word of every note's title, sorted.
fn titles(db: &Db) -> Vec<String> {
    read_titles(db, &Query::from("notes"))
}

fn read_titles(db: &Db, query: &Query) -> Vec<String> {
    let query = db.prepare_query(query).unwrap();
    let rows = block_on(db.all(&query, ReadOpts::default())).unwrap();
    let mut titles: Vec<String> = rows
        .iter()
        .map(|row| match row.cell("title") {
            Some(Value::String(title)) => title.split(' ').next().unwrap().to_owned(),
            other => panic!("{other:?}"),
        })
        .collect();
    titles.sort();
    titles
}

/// The titles `row` ever had on `db`, sorted: a write taken twice shows twice.
fn versions(db: &Db, row: RowUuid) -> Vec<String> {
    let query = Query::from("history.notes").filter(eq(col("id"), lit(Value::Uuid(row.0))));
    read_titles(db, &query)
}

struct Files {
    dir: tempfile::TempDir,
}

impl Files {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
        }
    }
    fn at(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }
    /// Copies store `from`, which must be closed, to `to`.
    fn copy(&self, from: &str, to: &str) {
        std::fs::copy(self.at(from), self.at(to)).unwrap();
    }
    /// Puts the writes that wait in store `waiting` back into store
    /// `device`, which has their answers. Releases up to beta.12 left a file
    /// so when a disk error kept the answers from being saved: they went on
    /// as if it had been, and let the texts go with the next edit.
    fn lose_answers(&self) {
        let store = rusqlite::Connection::open(self.at("device")).unwrap();
        let waiting = self.at("waiting");
        store
            .execute("ATTACH ?1 AS waiting", [waiting.to_str().unwrap()])
            .unwrap();
        let tables: Vec<String> = store
            .prepare(
                "SELECT name FROM waiting.sqlite_master WHERE type = 'table' \
                 AND (name GLOB '_jazz_pending*' OR name = '_jazz_lv_unpushed')",
            )
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        for table in tables {
            let back = format!("INSERT INTO main.{table} SELECT * FROM waiting.{table}");
            store.execute(&back, []).unwrap();
        }
        store
            .execute_batch(
                "INSERT INTO main.notes SELECT * FROM waiting.notes \
                 WHERE id NOT IN (SELECT id FROM main.notes); \
                 DELETE FROM notes__h WHERE _clock IN (SELECT t FROM _jazz_transactions \
                 WHERE tx IN (SELECT tx FROM waiting._jazz_pending)); \
                 DELETE FROM _jazz_transactions WHERE tx IN (SELECT tx FROM waiting._jazz_pending); \
                 DELETE FROM _jazz_lv_epoch WHERE root IN (SELECT hash FROM waiting._jazz_lv_unpushed); \
                 DELETE FROM _jazz_lv_root WHERE root IN (SELECT hash FROM waiting._jazz_lv_unpushed); \
                 DELETE FROM _jazz_lv_receipt WHERE hash IN (SELECT hash FROM waiting._jazz_lv_unpushed); \
                 DELETE FROM _jazz_lv_node WHERE hash IN (SELECT hash FROM waiting._jazz_lv_unpushed); \
                 DELETE FROM _jazz_lv_reclaim;",
            )
            .unwrap();
    }
}

/// Alice's device writes a long note and sends it. Its store does not keep
/// the server's answer, and she then does `then` on the running app, which
/// must edit the note: its first text is gone from the closed device's file,
/// while the write of it still waits there.
fn lose_text(files: &Files, server: &Db, then: impl FnOnce(&Db, RowUuid)) -> RowUuid {
    let app = device(&files.at("device"));
    let link = connect(&app, server, alice());
    settle(&[&app, server]);
    let row = insert(&app, &long("first"));
    drop((link, app));
    files.copy("device", "waiting");

    let app = device(&files.at("device"));
    let link = connect(&app, server, alice());
    settle(&[&app, server]);
    then(&app, row);
    settle(&[&app, server]);
    drop((link, app));
    files.lose_answers();
    row
}

// ---- tests ----------------------------------------------------------------

/// Alice writes a long note, one disk write fails as her app saves the
/// server's answer, whichever it is, and she edits the note. After a restart
/// her edit and what she writes from then on arrive, each once.
///
/// ```text
/// alice ──long note──► server
///       ◄──accepted─── server     ✗ one disk write
/// alice edits the note, restarts
///       ──is it in the history?──► server
///       ◄────────yes────────────── server
///       ──edit, later note───────► server
/// ```
#[test]
fn uploads_go_on_after_any_failed_write_of_an_answer() {
    let mut tried = 0;
    for nth in 1.. {
        let files = Files::new();
        let server = server(&files.at("server"));
        let app = device(&files.at("device"));
        let link = connect(&app, &server, alice());
        settle(&[&app, &server]);
        let row = insert(&app, &long("first"));
        block_on(app.tick()).unwrap();
        block_on(server.tick()).unwrap();
        let failed = failing_write(nth, || {
            let _ = block_on(app.tick());
        });
        update(&app, row, "edited");
        settle(&[&app, &server]);
        drop((link, app));

        let app = device(&files.at("device"));
        let _link = connect(&app, &server, alice());
        insert(&app, "later");
        settle(&[&app, &server]);
        assert_eq!(app.pending_upload_count(), 0, "failed write {nth}");
        assert_eq!(titles(&server), ["edited", "later"], "failed write {nth}");
        assert_eq!(titles(&app), ["edited", "later"], "failed write {nth}");
        assert_eq!(versions(&server, row), ["edited", "first"]);
        if !failed {
            break;
        }
        tried += 1;
    }
    assert!(tried > 5, "only {tried} writes to fail");
}

/// Alice's device is put back to a backup made while the write was lost. By
/// then the server took it, and more of what she wrote since. The restored app
/// settles it too, shows everything, and what she writes next arrives. Nothing
/// is taken twice.
///
/// ```text
/// device: first (lost) ─ edited ──► server ─ again, later ──► server
///            └── backup ─ restored ─ next ─────────────────► server
/// ```
#[test]
fn a_device_restored_from_a_backup_settles_the_lost_write() {
    let files = Files::new();
    let core = server(&files.at("server"));
    let row = lose_text(&files, &core, |app, row| update(app, row, "edited"));
    files.copy("device", "backup");
    let app = device(&files.at("device"));
    let link = connect(&app, &core, alice());
    settle(&[&app, &core]);
    update(&app, row, "again");
    insert(&app, "later");
    settle(&[&app, &core]);
    assert_eq!(titles(&core), ["again", "later"]);
    drop((link, app));

    let app = device(&files.at("backup"));
    let _link = connect(&app, &core, alice());
    let notes = app.prepare_query(&Query::from("notes")).unwrap();
    let _live = block_on(app.subscribe(&notes, ReadOpts::default())).unwrap();
    insert(&app, "next");
    settle(&[&app, &core]);
    assert_eq!(app.pending_upload_count(), 0);
    assert_eq!(titles(&core), ["again", "later", "next"]);
    assert_eq!(titles(&app), ["again", "later", "next"]);
    assert_eq!(versions(&core, row), ["again", "edited", "first"]);
}

/// The disk fails a second time, at any read, write or sync, while the
/// reopened app settles the lost write. It settles after another restart, and
/// nothing is lost or taken twice.
#[test]
fn a_second_disk_error_while_it_settles_loses_nothing() {
    const THREADS: u32 = 4;
    let files = Files::new();
    let core = server(&files.at("server"));
    let row = lose_text(&files, &core, |app, row| update(app, row, "edited"));
    drop(core);
    let files = &files;
    // The failing disk is each thread's own.
    let tried: u32 = std::thread::scope(|threads| {
        let running: Vec<_> = (1..=THREADS)
            .map(|first| {
                threads.spawn(move || {
                    (first..)
                        .step_by(THREADS as usize)
                        .take_while(|nth| settle_with_an_error(files, row, *nth))
                        .count() as u32
                })
            })
            .collect();
        running
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .sum()
    });
    assert!(tried > 20, "only {tried} operations to fail");
}

/// Settles copies of the device's and the server's stores, the `nth` disk
/// operation failing. Whether there was one.
fn settle_with_an_error(files: &Files, row: RowUuid, nth: u32) -> bool {
    let (again, server_again) = (format!("again-{nth}"), format!("server-again-{nth}"));
    files.copy("device", &again);
    files.copy("server", &server_again);
    let core = server(&files.at(&server_again));
    let app = device(&files.at(&again));
    let link = connect(&app, &core, alice());
    insert(&app, "later");
    let failed = failing_operation(nth, || {
        for _ in 0..12 {
            let _ = block_on(app.tick());
            block_on(core.tick()).unwrap();
        }
    });
    drop((link, app));
    let app = device(&files.at(&again));
    let _link = connect(&app, &core, alice());
    settle(&[&app, &core]);
    assert_eq!(app.pending_upload_count(), 0, "failed operation {nth}");
    assert_eq!(titles(&core), ["edited", "later"], "failed operation {nth}");
    assert_eq!(titles(&app), ["edited", "later"], "failed operation {nth}");
    assert_eq!(versions(&core, row), ["edited", "first"]);
    failed
}

/// Mallory's server lacks what Alice's device waits for: it is restored from
/// a backup made before the write. The device sends neither that write nor
/// any after it, reports all of them as pending, and still reads its notes.
/// The app is told once, naming the note, that the write's outcome is unknown,
/// a wait for its writes ends so, and nothing counts as refused. Once it
/// reaches a server that has the write, all of it arrives, and waits end well.
#[test]
fn a_server_that_lacks_the_write_is_sent_nothing_and_nothing_is_lost() {
    let files = Files::new();
    drop({
        let core = server(&files.at("server"));
        let other = in_memory(9, bob());
        let link = connect(&other, &core, bob());
        settle(&[&other, &core]);
        drop(link);
        core
    });
    files.copy("server", "backup");
    let core = server(&files.at("server"));
    let row = lose_text(&files, &core, |app, row| update(app, row, "edited"));

    let restored = server(&files.at("backup"));
    let app = device(&files.at("device"));
    app.track_upstream_rejections();
    let (link, sent) = connect(&app, &restored, alice());
    let later = block_on(app.insert("notes", note("later"), Default::default()));
    let later = later.unwrap().mergeable_tx_id();
    settle(&[&app, &restored]);
    assert_eq!(sent.commits.get(), 0);
    let told = app.take_upstream_rejections();
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!(told[0].error.reason, Some(Reason::OutcomeUnknown));
    let rows: Vec<_> = told[0].rows.iter().map(|told| told.row).collect();
    assert_eq!(rows, [row]);
    // So does a wait for a write behind it.
    let waited = block_on(app.wait_for_transaction(later, DurabilityTier::Global));
    assert_eq!(waited.unwrap_err().reason, Some(Reason::OutcomeUnknown));
    let waited = block_on(app.wait_for_sync(DurabilityTier::Global, None));
    assert_eq!(waited.unwrap_err().reason, Some(Reason::OutcomeUnknown));
    assert_eq!(app.upload_status().rejected, 0);
    assert!(titles(&restored).is_empty());
    assert_eq!(app.pending_upload_count(), 2);
    assert!(app.pending_upload_rows("notes").unwrap().contains(&row));
    assert_eq!(titles(&app), ["edited", "later"]);
    drop(link);

    let _link = connect(&app, &core, alice());
    settle(&[&app, &core]);
    assert_eq!(app.pending_upload_count(), 0);
    assert_eq!(titles(&core), ["edited", "later"]);
    block_on(app.wait_for_sync(DurabilityTier::Global, None)).unwrap();
    assert!(app.take_upstream_rejections().is_empty());
}

/// What an app writes on Alice's device behind a lost write.
#[derive(Clone, Copy, Debug)]
enum Next {
    /// A pin of the lost note, and one of another note.
    PinOfIt,
    Pin,
    /// A note with the lost one as its folder, and one on its own.
    NoteInIt,
    Note,
    /// A pin of each in one transaction.
    Both,
}

impl Next {
    const ALL: [Self; 5] = [
        Self::PinOfIt,
        Self::Pin,
        Self::NoteInIt,
        Self::Note,
        Self::Both,
    ];

    /// The rows written on `app`, by table.
    fn write(self, app: &Db, lost: RowUuid, other: RowUuid) -> Vec<(&'static str, RowUuid)> {
        let insert = |table, cells| {
            let written = block_on(app.insert(table, cells, Default::default()));
            vec![(table, written.unwrap().row_uuid())]
        };
        match self {
            Self::PinOfIt => insert("pins", pin(lost)),
            Self::Pin => insert("pins", pin(other)),
            Self::Note => insert("notes", note("free")),
            Self::NoteInIt => {
                let mut cells = note("inside");
                let folder = Value::Nullable(Some(Box::new(Value::Uuid(lost.0))));
                cells.insert("folder".to_owned(), folder);
                insert("notes", cells)
            }
            Self::Both => block_on(async {
                let tx = app.mergeable_tx().await.unwrap();
                let mut rows = Vec::new();
                for of in [lost, other] {
                    let written = tx.insert("pins", pin(of), InsertOptions::default()).await;
                    rows.push(("pins", written.unwrap().row_uuid()));
                }
                tx.commit().await.unwrap();
                rows
            }),
        }
    }
}

fn pin(of: RowUuid) -> BTreeMap<String, Value> {
    BTreeMap::from([("note".to_owned(), Value::Uuid(of.0))])
}

fn has_row(db: &Db, table: &str, row: RowUuid) -> bool {
    let rows = db.prepare_query(&Query::from(table)).unwrap();
    let rows = block_on(db.all(&rows, ReadOpts::default())).unwrap();
    rows.iter().any(|found| found.row_uuid() == row)
}

/// Bob hides the note whose write Alice's device lost, so the server names
/// that write no longer, though it names a later one. All she writes next
/// waits, in whatever order she writes to normal tables and to one that keeps
/// only the latest version, and the app hears of the lost write at every
/// start. Once Bob shows the note again, every row arrives: the server took
/// none for a repeat of one it has.
///
/// ```text
/// device ──first (lost), edited, after──► server
/// server hides the note: device asks, and holds back all it writes next
/// server shows it: device asks, the write settles, and all of it arrives
/// ```
#[test]
fn what_follows_an_unnamed_write_waits_and_arrives_in_order() {
    for first in Next::ALL {
        for second in Next::ALL {
            let files = Files::new();
            let core = server(&files.at("server"));
            let mut other = None;
            let row = lose_text(&files, &core, |app, row| {
                update(app, row, "edited");
                other = Some(insert(app, "after"));
            });
            let show = |shown| {
                let shown = BTreeMap::from([("shown".to_owned(), Value::Bool(shown))]);
                block_on(core.update("notes", row, shown, Default::default())).unwrap();
            };
            show(false);

            let mut written = Vec::new();
            for start in 0..2 {
                let app = device(&files.at("device"));
                app.track_upstream_rejections();
                if start == 0 {
                    for next in [first, second, Next::Pin] {
                        written.extend(next.write(&app, row, other.unwrap()));
                    }
                }
                let (_link, sent) = connect(&app, &core, alice());
                settle(&[&app, &core]);
                assert_eq!(sent.commits.get(), 0, "{first:?}, {second:?}");
                assert_eq!(app.pending_upload_count(), 4);
                let told = app.take_upstream_rejections();
                assert_eq!(told.len(), 1, "{told:?}");
                assert_eq!(told[0].error.reason, Some(Reason::OutcomeUnknown));
                assert_eq!(told[0].rows[0].row, row);
            }

            show(true);
            let app = device(&files.at("device"));
            let _link = connect(&app, &core, alice());
            settle(&[&app, &core]);
            assert_eq!(app.pending_upload_count(), 0);
            for (table, row) in &written {
                assert!(has_row(&core, table, *row), "{first:?}, {second:?}");
            }
        }
    }
}

/// Bob edits `row` twice and its history is cut to those edits.
fn cut_history(server: &Db, row: RowUuid) {
    let other = in_memory(2, bob());
    let _link = connect(&other, server, bob());
    let notes = other.prepare_query(&Query::from("notes")).unwrap();
    let _notes = block_on(other.subscribe(&notes, ReadOpts::default())).unwrap();
    settle(&[&other, server]);
    for title in ["bob-1", "bob-2"] {
        update(&other, row, title);
        settle(&[&other, server]);
    }
    block_on(server.truncate_history("notes", &[row])).unwrap();
    assert!(!versions(server, row).contains(&"first".to_owned()));
}

/// Bob hides the note, so Alice may no longer read its history. That says
/// nothing about her lost write: it stays pending, and the device learns
/// nothing of what Bob wrote.
#[test]
fn a_history_alice_may_not_read_settles_nothing() {
    let files = Files::new();
    let core = server(&files.at("server"));
    let row = lose_text(&files, &core, |app, row| update(app, row, "edited"));
    let hidden = BTreeMap::from([
        ("title".to_owned(), Value::String("secret".to_owned())),
        ("shown".to_owned(), Value::Bool(false)),
    ]);
    block_on(core.update("notes", row, hidden, Default::default())).unwrap();

    let app = device(&files.at("device"));
    let (_link, sent) = connect(&app, &core, alice());
    settle(&[&app, &core]);
    assert_eq!(sent.commits.get(), 0);
    assert_eq!(app.pending_upload_count(), 1);
    assert!(!titles(&app).contains(&"secret".to_owned()));
}

/// The history no longer names Alice's lost write, and then Bob hides the
/// note. The device drops the server's version, and nothing is left to show
/// of its own: her lists leave the note out and go on, also after a restart.
/// Once Bob shows the note again, it is back as the server has it.
///
/// ```text
/// alice: "first" (lost, waits) ─ online: bob-2
/// bob:                             hides the note ─► alice: [] ─ restart ─ [later]
///                                  shows it again ─► alice: [later, shown-again]
/// ```
#[test]
fn a_hidden_note_whose_text_is_lost_leaves_the_lists() {
    let files = Files::new();
    let core = server(&files.at("server"));
    let row = lose_text(&files, &core, |app, row| update(app, row, "edited"));
    cut_history(&core, row);
    let show = |title: &str, shown| {
        let cells = BTreeMap::from([
            ("title".to_owned(), Value::String(title.to_owned())),
            ("shown".to_owned(), Value::Bool(shown)),
        ]);
        block_on(core.update("notes", row, cells, Default::default())).unwrap();
    };

    let app = device(&files.at("device"));
    let link = connect(&app, &core, alice());
    let notes = app.prepare_query(&Query::from("notes")).unwrap();
    let live = block_on(app.subscribe(&notes, ReadOpts::default())).unwrap();
    settle(&[&app, &core]);
    assert_eq!(titles(&app), ["bob-2"]);
    show("secret", false);
    settle(&[&app, &core]);
    assert_eq!(titles(&app), [""; 0]);
    insert(&app, "later");
    assert_eq!(titles(&app), ["later"]);
    assert_eq!(app.pending_upload_count(), 2);
    drop((live, link, app));

    let app = device(&files.at("device"));
    assert_eq!(titles(&app), ["later"]);
    assert_eq!(app.pending_upload_count(), 2);
    let _link = connect(&app, &core, alice());
    let notes = app.prepare_query(&Query::from("notes")).unwrap();
    let _live = block_on(app.subscribe(&notes, ReadOpts::default())).unwrap();
    settle(&[&app, &core]);
    assert_eq!(titles(&app), ["later"]);
    show("shown-again", true);
    settle(&[&app, &core]);
    assert_eq!(titles(&app), ["later", "shown-again"]);
}

/// Alice's store holds a note only she has, without its text. She may read it,
/// so the note stays: its other columns are read, and she writes a new title.
#[test]
fn an_unsent_note_whose_text_is_lost_stays_and_takes_a_new_title() {
    let files = Files::new();
    let app = device(&files.at("device"));
    let row = insert(&app, &long("first"));
    drop(app);
    rusqlite::Connection::open(files.at("device"))
        .unwrap()
        .execute("DELETE FROM _jazz_lv_node", [])
        .unwrap();

    let app = device(&files.at("device"));
    let shown = Query::from("notes").select(["shown"]);
    let shown = app.prepare_query(&shown).unwrap();
    let rows = block_on(app.all(&shown, ReadOpts::default())).unwrap();
    assert_eq!(rows[0].cell("shown"), Some(Value::Bool(true)));
    update(&app, row, "renamed");
    assert_eq!(titles(&app), ["renamed"]);
    assert_eq!(app.pending_upload_count(), 2);
}

/// Bob deletes the note before Alice's device comes back. Its history still
/// names her lost write, so that settles; her edit meets the deletion as any
/// late edit does, and nothing waits.
#[test]
fn a_deleted_notes_history_settles_the_write() {
    let files = Files::new();
    let core = server(&files.at("server"));
    let row = lose_text(&files, &core, |app, row| update(app, row, "edited"));
    block_on(core.delete("notes", row, Default::default())).unwrap();

    let app = device(&files.at("device"));
    let _link = connect(&app, &core, alice());
    insert(&app, "later");
    settle(&[&app, &core]);
    assert_eq!(app.pending_upload_count(), 0);
    assert_eq!(titles(&core), ["later"]);
    assert_eq!(titles(&app), ["later"]);
}

/// The server refused the long note, and the device could not save that. The
/// history names no such write, so the device can't tell it from one that is
/// unknown: it stays pending and is not sent again. Where the device is a
/// worker and its tab wrote the note, it is sent again, and refused again.
#[test]
fn a_refused_write_is_never_taken_for_an_accepted_one() {
    for through_a_tab in [false, true] {
        let files = Files::new();
        let core = server(&files.at("server"));
        let row = lose_refused_text(&files, &core, through_a_tab);
        let app = device(&files.at("device"));
        let waiting = app.pending_upload_count();
        assert!(waiting > 0);
        let (_link, sent) = connect(&app, &core, alice());
        settle(&[&app, &core]);
        assert!(!versions(&core, row).contains(&"first".to_owned()));
        assert!(!titles(&core).contains(&"refused".to_owned()));
        let left = if through_a_tab { 0 } else { waiting };
        assert_eq!(app.pending_upload_count(), left);
        assert_eq!(sent.commits.get(), waiting - left);
    }
}

/// As [`lose_text`], for a long text in a transaction the server refuses for
/// its other note.
fn lose_refused_text(files: &Files, core: &Db, through_a_tab: bool) -> RowUuid {
    let tab = through_a_tab.then(|| {
        let tab = in_memory(3, alice());
        block_on(tab.set_non_durable_client());
        tab
    });
    // Runs the app, with its tab, until all is settled. Without the server,
    // what `work` writes stays on the device.
    let run = |online: bool, work: &dyn Fn(&Db)| {
        let app = device(&files.at("device"));
        let _core = online.then(|| connect(&app, core, alice()));
        let _tab = tab.as_ref().map(|tab| connect(tab, &app, alice()));
        let writer = tab.as_ref().unwrap_or(&app);
        settle(&[writer, &app, core]);
        work(writer);
        settle(&[writer, &app, core]);
    };
    let row = Cell::new(None);
    run(true, &|writer| row.set(Some(insert(writer, "base"))));
    let row = row.get().unwrap();
    run(false, &|writer| {
        block_on(async {
            let tx = writer.mergeable_tx().await.unwrap();
            tx.update("notes", row, titled(&long("first")), Default::default())
                .await
                .unwrap();
            tx.insert("notes", note("refused"), InsertOptions::default())
                .await
                .unwrap();
            tx.commit().await.unwrap();
        });
    });
    files.copy("device", "waiting");
    run(true, &|writer| update(writer, row, "edited"));
    files.lose_answers();
    row
}

/// Two long notes in one transaction and a third on its own are lost
/// together. Each commit settles where the server took it.
#[test]
fn several_lost_writes_settle_one_after_another() {
    let files = Files::new();
    let core = server(&files.at("server"));
    let app = device(&files.at("device"));
    let link = connect(&app, &core, alice());
    settle(&[&app, &core]);
    let mut rows = vec![RowUuid::from_bytes([1; 16]), RowUuid::from_bytes([2; 16])];
    block_on(async {
        let tx = app.mergeable_tx().await.unwrap();
        for row in &rows {
            let at = InsertOptions {
                row_id: Some(*row),
                ..InsertOptions::default()
            };
            tx.insert("notes", note(&long("both")), at).await.unwrap();
        }
        tx.commit().await.unwrap();
    });
    rows.push(insert(&app, &long("third")));
    drop((link, app));
    files.copy("device", "waiting");
    let app = device(&files.at("device"));
    let link = connect(&app, &core, alice());
    settle(&[&app, &core]);
    for row in &rows {
        update(&app, *row, "edited");
    }
    settle(&[&app, &core]);
    drop((link, app));
    files.lose_answers();

    let app = device(&files.at("device"));
    let (_link, sent) = connect(&app, &core, alice());
    insert(&app, "later");
    settle(&[&app, &core]);
    assert_eq!(app.pending_upload_count(), 0);
    assert_eq!(sent.history_reads.get(), 2, "one read for each commit");
    assert_eq!(titles(&core), ["edited", "edited", "edited", "later"]);
    assert_eq!(versions(&core, rows[0]), ["both", "edited"]);
}

/// A long note whose text is still there is sent as ever, with no read of
/// its history.
#[test]
fn a_waiting_write_with_its_text_reads_no_history() {
    let files = Files::new();
    let core = server(&files.at("server"));
    drop({
        let app = device(&files.at("device"));
        insert(&app, &long("first"));
        app
    });
    let app = device(&files.at("device"));
    let (_link, sent) = connect(&app, &core, alice());
    settle(&[&app, &core]);
    assert_eq!(sent.history_reads.get(), 0);
    assert_eq!(app.pending_upload_count(), 0);
    assert_eq!(titles(&core), ["first"]);
}

/// The browser worker lost the text of a note one tab wrote, and the server
/// can no longer name that write. It has it, though, so the worker sends the
/// write without its text and the server answers as before. That tab's later
/// edit and the notes of a tab opened later arrive.
///
/// ```text
/// tab ──first (lost), edited──► worker ──► server, history cut
/// tab opened later ──note──► worker ──► server: arrives
/// ```
#[test]
fn a_worker_that_lost_a_tabs_text_holds_nothing_back() {
    let files = Files::new();
    let core = server(&files.at("server"));
    let row = {
        let worker = device(&files.at("device"));
        let _up = connect(&worker, &core, alice());
        let tab = in_memory(3, alice());
        block_on(tab.set_non_durable_client());
        let _tab = connect(&tab, &worker, alice());
        settle(&[&tab, &worker, &core]);
        let row = insert(&tab, &long("first"));
        block_on(tab.tick()).unwrap();
        block_on(worker.tick()).unwrap();
        block_on(core.tick()).unwrap();
        assert!(failing_write(1, || {
            block_on(worker.tick()).unwrap_err();
        }));
        update(&tab, row, "edited");
        settle(&[&tab, &worker, &core]);
        row
    };
    cut_history(&core, row);

    for start in 0..3 {
        let worker = device(&files.at("device"));
        assert_eq!(worker.pending_upload_count() > 0, start == 0);
        let _up = connect(&worker, &core, alice());
        let tab = in_memory(10 + start, alice());
        block_on(tab.set_non_durable_client());
        let _tab = connect(&tab, &worker, alice());
        settle(&[&tab, &worker, &core]);
        let note = format!("note-{start}");
        insert(&tab, &note);
        settle(&[&tab, &worker, &core]);
        assert!(titles(&core).contains(&note));
        assert_eq!(worker.pending_upload_count(), 0);
    }
}

/// The server's side fails to read the history: that says nothing about the
/// write, so the app is told nothing, and the next link settles it.
#[test]
fn a_history_read_that_fails_tells_the_app_nothing() {
    let files = Files::new();
    let core = server(&files.at("server"));
    let row = lose_text(&files, &core, |app, row| update(app, row, "edited"));

    let app = device(&files.at("device"));
    app.track_upstream_rejections();
    let (link, sent) = connect(&app, &core, alice());
    sent.history_fails.set(true);
    settle(&[&app, &core]);
    assert!(sent.history_reads.get() > 0);
    assert!(app.take_upstream_rejections().is_empty());
    assert!(app.pending_upload_count() > 0);

    drop(link);
    let _link = connect(&app, &core, alice());
    settle(&[&app, &core]);
    assert!(app.take_upstream_rejections().is_empty());
    assert_eq!(app.pending_upload_count(), 0);
    assert_eq!(versions(&core, row), ["edited", "first"]);
}

/// Alice's long edit fails to save and she is told so. It was never sent, so
/// the server is not asked about it, and the note keeps showing its saved
/// text. She edits the note again and writes others: after a restart those
/// arrive, and the list can be read.
#[test]
fn an_edit_that_failed_to_save_is_not_asked_about() {
    for nth in [1, 5, 20] {
        for next in [long("next"), "next".to_owned()] {
            let files = Files::new();
            let core = server(&files.at("server"));
            {
                let app = device(&files.at("device"));
                app.track_upstream_rejections();
                let (_link, sent) = connect(&app, &core, alice());
                let row = insert(&app, "base");
                settle(&[&app, &core]);
                assert!(failing_write(nth, || {
                    let edit =
                        app.update("notes", row, titled(&long("failed")), Default::default());
                    assert!(block_on(edit).is_err());
                }));
                settle(&[&app, &core]);
                assert_eq!(sent.history_reads.get(), 0);
                assert!(app.take_upstream_rejections().is_empty());
                assert_eq!(titles(&app), ["base"]);
                update(&app, row, &next);
                insert(&app, "note");
                settle(&[&app, &core]);
            }
            for start in 0..2 {
                let app = device(&files.at("device"));
                let _link = connect(&app, &core, alice());
                settle(&[&app, &core]);
                insert(&app, &format!("later-{start}"));
                settle(&[&app, &core]);
                assert_eq!(app.pending_upload_count(), 0);
                assert_eq!(titles(&app), titles(&core));
            }
            let arrived = titles(&core);
            for note in ["note", "later-0", "later-1"] {
                assert!(arrived.contains(&note.to_owned()), "{note} of {arrived:?}");
            }
        }
    }
}
